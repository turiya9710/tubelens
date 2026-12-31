"""Concurrency & bandwidth safeguards: RateLimiter, CircuitBreaker, and ProxyMeter."""

from __future__ import annotations

import json
import random
import threading
import time
from datetime import datetime
from pathlib import Path

from tqdm import tqdm

from tubelens.errors import BudgetExceeded, RunAbort
from tubelens.storage.local import atomic_write


class RateLimiter:
    """Global throttle for calls touching YouTube: consecutive requests start at least
    `delay` seconds (+ random jitter) apart across all worker threads."""

    def __init__(self, delay: float, jitter: float = 0.5):
        self.delay = max(delay, 0.0)
        self.jitter = max(jitter, 0.0)
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next)
            self._next = start + self.delay + random.uniform(0, self.jitter)
        if start > now:
            time.sleep(start - now)


class CircuitBreaker:
    """Pauses all workers after `threshold` consecutive IP-block errors, with doubling
    cool-down; aborts once tripped more than `max_trips` times."""

    def __init__(self, threshold: int = 5, cooldown: float = 60.0, max_trips: int = 3):
        self.threshold = threshold
        self.cooldown = cooldown
        self.max_trips = max_trips
        self._lock = threading.Lock()
        self._consecutive = 0
        self._trips = 0
        self._paused_until = 0.0

    def success(self) -> None:
        with self._lock:
            self._consecutive = 0

    def blocked(self) -> None:
        with self._lock:
            self._consecutive += 1
            if self._consecutive < self.threshold:
                return
            self._consecutive = 0
            self._trips += 1
            if self._trips <= self.max_trips:
                pause = self.cooldown * 2 ** (self._trips - 1)
                self._paused_until = time.monotonic() + pause
                tqdm.write(
                    f"[breaker] {self.threshold} consecutive blocks — pausing all workers {pause:.0f}s "
                    f"(trip {self._trips}/{self.max_trips})"
                )

    def gate(self) -> None:
        while True:
            with self._lock:
                if self._trips > self.max_trips:
                    raise RunAbort("blocked", "YouTube keeps blocking requests — stopping the run")
                wait = self._paused_until - time.monotonic()
            if wait <= 0:
                return
            time.sleep(min(wait, 5.0))


class ProxyMeter:
    """Tracks estimated proxy bytes for this run and current calendar month against a budget."""

    def __init__(self, budget_mb: float, state_dir: Path = Path("state"), *, flush_every: int = 1):
        self._lock = threading.Lock()
        self.state_dir = Path(state_dir)
        self.budget = int(budget_mb * 1024 * 1024)
        self.run_bytes = 0
        self.month = datetime.now().strftime("%Y-%m")
        self.month_bytes = 0
        self.flush_every = max(1, int(flush_every))
        self._updates_since_flush = 0
        try:
            data = json.loads((self.state_dir / "proxy_usage.json").read_text(encoding="utf-8"))
            self.month_bytes = int(data.get(self.month, 0))
        except Exception:
            pass

    def add(self, n: int) -> None:
        with self._lock:
            self.run_bytes += n
            self.month_bytes += n
            self._updates_since_flush += 1

    def check(self) -> None:
        if self.budget and self.month_bytes >= self.budget:
            raise BudgetExceeded(
                f"proxy budget reached ({self.month_bytes / 1048576:.0f} of "
                f"{self.budget / 1048576:.0f} MB estimated this month)"
            )

    def maybe_save(self) -> None:
        if self._updates_since_flush >= self.flush_every:
            self.save()

    def save(self) -> None:
        with self._lock:
            path = self.state_dir / "proxy_usage.json"
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                data = {}
            data[self.month] = self.month_bytes
            atomic_write(path, json.dumps(data, indent=2))
            self._updates_since_flush = 0
