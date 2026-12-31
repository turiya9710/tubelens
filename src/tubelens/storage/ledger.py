"""Append-only crash-tolerant JSONL ledger tracking per-video outcomes."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from tqdm import tqdm

from tubelens.storage.local import atomic_write


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Ledger:
    """Append-only JSONL record of every video's last outcome (done / deferred / failed).

    Makes runs resumable and idempotent: last line per video wins; a torn trailing
    line from a crash is safely ignored.
    """

    def __init__(self, state_dir: Path):
        self.path = Path(state_dir) / "ledger.jsonl"
        self._lock = threading.Lock()
        self.entries: dict[str, dict[str, Any]] = {}
        lines = bad = 0
        if self.path.exists():
            for line in self.path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                    self.entries[rec["video_id"]] = rec
                    lines += 1
                except (ValueError, KeyError):
                    bad += 1
        if bad:
            tqdm.write(f"[ledger] ignored {bad} unreadable line(s) in {self.path}")
        if lines > 2 * len(self.entries) + 100:
            self._rewrite()

    def _rewrite(self) -> None:
        text = "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in self.entries.values())
        atomic_write(self.path, text)

    def _append(self, rec: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def get(self, video_id: str) -> dict[str, Any] | None:
        return self.entries.get(video_id)

    def record(self, video_id: str, rec: dict[str, Any]) -> None:
        with self._lock:
            prev = self.entries.get(video_id) or {}
            rec = {**rec, "video_id": video_id, "updated_at": _now_iso()}
            rec["first_seen_run"] = prev.get("first_seen_run") or rec.get("run_id", "")
            if rec.get("status") == "failed":
                same_run = prev.get("status") == "failed" and prev.get("run_id") == rec.get("run_id")
                rec["fail_runs"] = int(prev.get("fail_runs", 0)) + (0 if same_run else 1)
            else:
                rec["fail_runs"] = 0
            # Track previous R2 keys across key renames so orphan GC can clean them up.
            prev_keys = list(prev.get("previous_r2_keys") or [])
            old_key = prev.get("key", "")
            new_key = rec.get("key", "")
            if old_key and new_key and old_key != new_key and old_key not in prev_keys:
                prev_keys.append(old_key)
            if prev_keys:
                rec["previous_r2_keys"] = prev_keys
            self.entries[video_id] = rec
            self._append(rec)

    def set_playlists(self, video_id: str, playlists: list[dict[str, Any]]) -> None:
        with self._lock:
            rec = self.entries.get(video_id)
            if rec is None:
                return
            rec["playlists"] = playlists
            rec["updated_at"] = _now_iso()
            self._append(rec)
