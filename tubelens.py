"""
tubelens — Stop Watching YouTube. Start Querying It.
====================================================
Three modes:
  - Channel mode: pulls every video + short from a channel, fetches transcripts,
    and uses Claude (map-reduce) to produce a channel-wide thematic synthesis.
  - Single-video mode: one video through the job pipeline below. No reduce step.
    Triggered automatically when the input is a video URL or 11-char video ID.
  - Batch mode: a comma-separated list, a text/CSV file, or a directory of playlist
    CSVs (Google Takeout "<name>-videos.csv"). Every video is de-duplicated across
    playlists and run through the same job pipeline, throttled, with retries.

Job pipeline (single-video + batch):
    1. metadata   YouTube Data API (YOUTUBE_API_KEY) in batches of 50; yt-dlp fallback
    2. transcript youtube-transcript-api, English only, via Webshare rotating proxy
    3. analyze    one Claude Haiku call -> structured summary + file name + category + language
    4. (optional) Claude Sonnet detailed summary (--detailed)
    5. store      local mirror of the R2 layout + <ID>_<Name>.meta.json sidecar, then R2 upload
    Permanent non-successes (no captions, non-English, private...) go to state/deferred.*;
    transient failures are retried with backoff, then reported in failed.csv.

Pipeline (channel mode):
    1. yt-dlp           -> list all video IDs in /videos and /shorts tabs
    2. youtube-transcript-api -> fetch transcripts (skips videos w/o captions)
    3. Claude Haiku     -> per-video summary (cheap "map" step)
    4. Claude Opus      -> cross-video synthesis ("reduce" step)

Setup:
    pip install -r requirements.txt
    cp .env.example .env     # ANTHROPIC_API_KEY, optional YOUTUBE_API_KEY, WEBSHARE_*, R2_*

Usage (channel):
    python tubelens.py "https://www.youtube.com/@channelname"

Usage (single video — any of these):
    python tubelens.py "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
    python tubelens.py "https://youtu.be/dQw4w9WgXcQ"
    python tubelens.py "https://www.youtube.com/shorts/abc123XYZ_-"
    python tubelens.py dQw4w9WgXcQ                  # bare 11-char ID

Usage (batch):
    python tubelens.py --input playlists/ --max-new 50          # Takeout playlist dir, 50 new videos today
    python tubelens.py --input playlists/Imp-videos.csv         # one playlist CSV
    python tubelens.py --input ids.txt                          # IDs/URLs, one per line or comma-separated
    python tubelens.py "id1,id2,id3"                            # inline list
    python tubelens.py --input playlists/ --dry-run             # show the plan, touch nothing
    python tubelens.py --retry-failed                           # re-run failures recorded in state/
    python tubelens.py --input state/deferred.csv --retry-deferred

Channel-mode defaults: --limit 20, --skip-shorts, --reduce-model sonnet, output = <handle>_result.md

Override:
    python tubelens.py "https://www.youtube.com/@channelname" --limit 0          # full channel
    python tubelens.py "https://www.youtube.com/@channelname" --include-shorts   # shorts on
    python tubelens.py "https://www.youtube.com/@channelname" --reduce-model opus
    python tubelens.py "https://www.youtube.com/@channelname" --output custom.md

Cloudflare R2 (optional, set in .env; if R2_BUCKET is unset, files stay local):
    R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET,
    R2_FOLDER (key prefix, e.g. tubelens), R2_ENDPOINT_URL (optional override)
    Each result is uploaded as <R2_FOLDER>/<Category>/<ChannelName>/<YouTubeID>_<PascalCaseName>.md
    where Category is picked from R2_CATEGORIES (below) by Claude, based on the content.
    The same relative path is always written locally under --out-root (default ./output).

Cost: ~$0.50-1.00 for a 200-video channel (with prompt caching, default models).
Batch/single video: one Haiku call per video (fractions of a cent); --detailed adds a Sonnet call.
Re-runs are free — transcripts and analyses are cached on disk, finished videos are skipped.
"""

import argparse
import csv
import hashlib
import json
import os
import random
import re
import shutil
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timezone
from pathlib import Path

import anthropic
import requests
import yt_dlp
from anthropic import Anthropic
from dotenv import load_dotenv
from tqdm import tqdm
from youtube_transcript_api import YouTubeTranscriptApi
from youtube_transcript_api._errors import (
    NoTranscriptFound,
    TranscriptsDisabled,
    VideoUnavailable,
)

# WebshareProxyConfig was added in youtube-transcript-api v1.0.0. If the user is
# on an older pin, we still want the rest of the script to load — proxy support
# just becomes a no-op until they upgrade.
try:
    from youtube_transcript_api.proxies import WebshareProxyConfig
except ImportError:  # pragma: no cover
    WebshareProxyConfig = None  # type: ignore[assignment,misc]

# ---------- Models ----------

MAP_MODEL = "claude-haiku-5-5"       # fastest, economical per-video summaries
REDUCE_MODEL = "claude-opus-5-5"    # highest-quality channel synthesis
REDUCE_MODEL_CHEAP = "claude-sonnet-5-5"  # best balance of quality and cost

def make_client() -> Anthropic:
    """Anthropic client. If ANTHROPIC_WORKSPACE_ID is set (needed for API keys
    that aren't scoped to a workspace), send it as the anthropic-workspace-id header."""
    # ws_id = os.environ.get("ANTHROPIC_WORKSPACE_ID")
    # if ws_id:
    #     return Anthropic(default_headers={"anthropic-workspace-id": ws_id})
    return Anthropic()


def response_text(resp) -> str:
    """Join the text blocks of a response. Claude 5.x models think by default, so
    content[0] can be a ThinkingBlock (no .text). Raises if there is no text, e.g.
    thinking used up max_tokens."""
    text = "".join(b.text for b in resp.content if getattr(b, "type", "") == "text").strip()
    if not text:
        raise ValueError(f"no text in response (stop_reason={resp.stop_reason})")
    return text


MIN_TRANSCRIPT_CHARS = 400  # skip videos with near-empty transcripts (noise)
TRANSCRIPT_TRUNCATE = 25_000  # most videos repeat themselves; first 25k captures thesis

# Overwritten in main() once the channel handle is known. Kept as a module global
# so the worker functions (fetch_transcript / summarize_one) can read it without
# threading an extra arg through the ThreadPoolExecutor plumbing.
CACHE_DIR = Path(".channel_cache")

# YouTube channel ID (UC...), captured from yt-dlp's channel listing. Used as the
# unique-ID part of the R2 filename in channel mode.
CHANNEL_ID = ""

# ---------- Job-pipeline settings & helpers (batch + single-video modes) ----------

SCHEMA_VERSION = 1            # version of the per-video <ID>_<Name>.meta.json sidecar
OUT_ROOT = Path("output")     # local mirror of the R2 key layout (--out-root)
STATE_DIR = Path("state")     # ledger, runs/, deferred.*, index.jsonl, proxy_usage.json (--state-dir)
PROXY_MODE = "always"         # always | fallback | never — transcript requests, batch/single mode
TLS_OVERHEAD_BYTES = 6_000    # assumed handshake cost per proxied request (estimate)
MAX_FAILED_RUNS = 3           # a video that failed in this many runs stops being retried automatically
MAX_FAIL_STREAK = 25          # abort the run after this many consecutive failed jobs (systemic problem)
RETRY_BASE_SLEEP = 2.0        # seconds, doubles per retry
BLOCK_RETRY_SLEEP = 5.0       # same, for IP-block / rate-limit errors


def log(msg: str) -> None:
    """print() that cooperates with tqdm progress bars."""
    tqdm.write(msg)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _atomic_write(path: Path, data: "str | bytes") -> None:
    """Write via a temp file + rename so a crash never leaves a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    if isinstance(data, bytes):
        tmp.write_bytes(data)
    else:
        tmp.write_text(data, encoding="utf-8")
    os.replace(tmp, path)


class JobError(Exception):
    """A per-video failure.
    kind="transient": retry (blocks, 429s, timeouts, API hiccups, bad model format...)
    kind="permanent": retrying won't help (no captions, private video, too short...) ->
                      the video is *deferred*: recorded in state/deferred.* for later.
    `block` marks YouTube IP-block / rate-limit errors (feeds the circuit breaker)."""

    def __init__(self, stage: str, kind: str, message: str, reason: str = "",
                 block: bool = False, detail: dict | None = None):
        super().__init__(message)
        self.stage, self.kind, self.reason = stage, kind, reason
        self.block = block
        self.detail = detail or {}


class RunAbort(Exception):
    """Stop the whole run (bad credentials, proxy budget, repeated blocks, Ctrl-C...)."""

    def __init__(self, reason: str, message: str = ""):
        super().__init__(message or reason)
        self.reason = reason


class BudgetExceeded(RunAbort):
    def __init__(self, message: str):
        super().__init__("proxy_budget", message)


class RateLimiter:
    """Global throttle for calls that touch YouTube: consecutive requests start at
    least `delay` seconds (+ random jitter) apart, across all worker threads."""

    def __init__(self, delay: float, jitter: float = 0.5):
        self.delay, self.jitter = max(delay, 0.0), max(jitter, 0.0)
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        with self._lock:  # reserve a slot under the lock, sleep outside it
            now = time.monotonic()
            start = max(now, self._next)
            self._next = start + self.delay + random.uniform(0, self.jitter)
        if start > now:
            time.sleep(start - now)


class CircuitBreaker:
    """Pauses every worker after `threshold` consecutive IP-block errors, with a
    doubling cool-down; aborts the run once it has tripped more than `max_trips` times."""

    def __init__(self, threshold: int = 5, cooldown: float = 60.0, max_trips: int = 3):
        self.threshold, self.cooldown, self.max_trips = threshold, cooldown, max_trips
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
                log(f"[breaker] {self.threshold} consecutive blocks — pausing all workers {pause:.0f}s "
                    f"(trip {self._trips}/{self.max_trips})")

    def gate(self) -> None:
        """Call before every YouTube request: waits out a pause, raises RunAbort when
        the breaker has tripped too often."""
        while True:
            with self._lock:
                if self._trips > self.max_trips:
                    raise RunAbort("blocked", "YouTube keeps blocking requests — stopping the run")
                wait = self._paused_until - time.monotonic()
            if wait <= 0:
                return
            time.sleep(min(wait, 5.0))


@dataclass
class Video:
    video_id: str
    title: str
    upload_date: str
    duration: int
    is_short: bool
    transcript: str = ""
    summary: str = ""
    error: str = ""
    channel: str = ""  # channel handle/name (used for the R2 folder); set in job-pipeline modes
    channel_id: str = ""
    channel_title: str = ""
    published_at: str = ""
    audio_language: str = ""        # YouTube's declared audio/default language, if any
    transcript_language: str = ""   # language code of the transcript that was fetched
    transcript_kind: str = ""       # "manual" | "auto"
    tracks: list = field(default_factory=list)  # all caption tracks YouTube lists for the video
    proxy_bytes: int = 0            # estimated proxy bandwidth used for this video


def video_url(video: Video) -> str:
    """Canonical YouTube link for a video. Shorts get the /shorts/ form so the
    link opens in the right player; regular videos use the standard watch URL."""
    if video.is_short:
        return f"https://www.youtube.com/shorts/{video.video_id}"
    return f"https://www.youtube.com/watch?v={video.video_id}"


# YouTube video IDs are exactly 11 characters from [A-Za-z0-9_-].
_VIDEO_ID_RE = re.compile(r"[A-Za-z0-9_-]{11}")
_VIDEO_URL_PATTERNS = [
    # youtu.be/<id>
    re.compile(r"youtu\.be/([A-Za-z0-9_-]{11})"),
    # youtube.com/watch?v=<id>  (also m.youtube.com, music.youtube.com)
    re.compile(r"youtube\.com/watch\?(?:[^ ]*&)?v=([A-Za-z0-9_-]{11})"),
    # youtube.com/shorts/<id>, /embed/<id>, /v/<id>, /live/<id>
    re.compile(r"youtube\.com/(?:shorts|embed|v|live)/([A-Za-z0-9_-]{11})"),
]


def extract_video_id(arg: str) -> tuple[str, bool] | None:
    """If `arg` is a YouTube video URL or a bare 11-char video ID, return
    (video_id, is_shorts_url). Otherwise return None — caller should treat the
    arg as a channel URL.

    The is_shorts hint is a soft signal from the URL only; for bare IDs we
    can't tell, and the caller will fall back to duration-based detection.
    """
    arg = arg.strip()

    # Bare 11-character ID (only — no slashes, no other length).
    # We require an exact match here, not search, to avoid false positives like
    # any 11-char substring of a channel handle.
    if "/" not in arg and "?" not in arg and len(arg) == 11 and _VIDEO_ID_RE.fullmatch(arg):
        return (arg, False)

    # Shorts URL is the only one that tells us it's a short for sure.
    is_short = "/shorts/" in arg
    for pat in _VIDEO_URL_PATTERNS:
        m = pat.search(arg)
        if m:
            return (m.group(1), is_short)
    return None


def _video_meta(video: Video) -> dict:
    """Metadata block embedded in transcript + summary cache files so the cache
    is browseable on its own (you can `cat` a file and know what video it is)."""
    return {
        "video_id": video.video_id,
        "title": video.title,
        "url": video_url(video),
        "upload_date": video.upload_date,
        "duration": video.duration,
        "is_short": video.is_short,
    }


# ---------- Step 1: list channel videos ----------

def list_channel_videos(channel_url: str, skip_shorts: bool = False) -> list[Video]:
    """Use yt-dlp's flat-playlist mode to list every video without downloading."""
    global CHANNEL_ID
    base = channel_url.rstrip("/").removesuffix("/videos").removesuffix("/shorts")
    tabs = [(f"{base}/videos", False)]
    if not skip_shorts:
        tabs.append((f"{base}/shorts", True))

    videos: list[Video] = []
    ydl_opts = {
        "quiet": True,
        "extract_flat": "in_playlist",  # walk into nested tabs but don't fetch each video
        "skip_download": True,
        "ignoreerrors": True,
    }

    def walk_entries(node, is_short_hint: bool):
        """Recursively yield video entries. yt-dlp wraps channel pages in nested
        playlist objects (Videos/Shorts/Live as sub-playlists) — we have to walk
        through them rather than assuming entries are videos directly."""
        if not node:
            return
        for entry in node.get("entries", []) or []:
            if not entry:
                continue
            entry_type = entry.get("_type") or ""
            # If this entry is itself a playlist/tab, recurse into it.
            if entry_type in ("playlist", "url") and "entries" in entry:
                # Hint: nested "Shorts" tab implies shorts
                tab_title = (entry.get("title") or "").lower()
                next_hint = is_short_hint or "short" in tab_title
                walk_entries(entry, next_hint)
                continue
            # Otherwise treat as a video entry. Need an id.
            vid = entry.get("id")
            if not vid:
                continue
            videos.append(Video(
                video_id=vid,
                title=entry.get("title", "") or "",
                upload_date=str(entry.get("upload_date", "") or ""),
                duration=int(entry.get("duration") or 0),
                is_short=is_short_hint,
            ))

    for tab_url, is_short in tabs:
        print(f"[list] scanning {tab_url}")
        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(tab_url, download=False)
        except yt_dlp.utils.DownloadError as e:
            # Common, harmless: channel may not have a /shorts tab
            msg = str(e)
            if "does not have a shorts tab" in msg or "does not have a videos tab" in msg:
                print(f"[list]   (no {'shorts' if is_short else 'videos'} tab on this channel)")
            else:
                print(f"[list]   skipped ({msg[:120]})")
            continue
        except Exception as e:
            print(f"[list]   skipped ({type(e).__name__}: {e})")
            continue

        if not CHANNEL_ID and info:
            CHANNEL_ID = info.get("channel_id") or ""
        before = len(videos)
        walk_entries(info, is_short)
        print(f"[list]   found {len(videos) - before} entries in this tab")

    # Dedupe — a video can occasionally appear in both tabs
    seen = set()
    deduped = []
    for v in videos:
        if v.video_id in seen:
            continue
        seen.add(v.video_id)
        deduped.append(v)
    print(f"[list] found {len(deduped)} videos total")
    return deduped


# ---------- Proxy bandwidth metering ----------
# Webshare's rotating-residential plan is metered by bandwidth (1 GB/month on the
# starter plan), so every proxied request is tallied. The numbers are ESTIMATES
# (compressed body + headers + an assumed TLS-handshake cost per request); compare
# them against the Webshare dashboard after a small test run.

PROXY_METER: "ProxyMeter | None" = None   # created in main()
_METER_TLS = threading.local()             # per-thread byte tally for the current video


class ProxyMeter:
    """Tracks estimated proxy bytes for this run and (persisted in
    state/proxy_usage.json) for the current calendar month, against a budget."""

    def __init__(self, budget_mb: float):
        self._lock = threading.Lock()
        self.budget = int(budget_mb * 1024 * 1024)
        self.run_bytes = 0
        self.month = datetime.now().strftime("%Y-%m")
        self.month_bytes = 0
        try:
            data = json.loads((STATE_DIR / "proxy_usage.json").read_text())
            self.month_bytes = int(data.get(self.month, 0))
        except Exception:
            pass

    def add(self, n: int) -> None:
        with self._lock:
            self.run_bytes += n
            self.month_bytes += n

    def check(self) -> None:
        """Raise BudgetExceeded when the monthly budget is used up."""
        if self.budget and self.month_bytes >= self.budget:
            raise BudgetExceeded(
                f"proxy budget reached ({self.month_bytes / 1048576:.0f} of "
                f"{self.budget / 1048576:.0f} MB estimated this month)"
            )

    def save(self) -> None:
        with self._lock:
            path = STATE_DIR / "proxy_usage.json"
            try:
                data = json.loads(path.read_text())
            except Exception:
                data = {}
            data[self.month] = self.month_bytes
            _atomic_write(path, json.dumps(data, indent=2))


class MeteredSession(requests.Session):
    """requests.Session that adds the approximate on-the-wire size of every
    request/response to PROXY_METER. Used only for proxied sessions."""

    def send(self, request, **kwargs):
        resp = super().send(request, **kwargs)
        try:
            body_in = resp.raw.tell() or len(resp.content)  # compressed size if known
        except Exception:
            body_in = len(resp.content or b"")
        body_out = len(request.body) if isinstance(request.body, (bytes, str)) else 0
        head_out = len(request.url or "") + sum(len(k) + len(v) + 4 for k, v in request.headers.items())
        head_in = sum(len(k) + len(v) + 4 for k, v in resp.headers.items())
        n = body_in + body_out + head_out + head_in + TLS_OVERHEAD_BYTES
        if PROXY_METER is not None:
            PROXY_METER.add(n)
        _METER_TLS.bytes = getattr(_METER_TLS, "bytes", 0) + n
        return resp


# ---------- Step 2: fetch transcripts ----------

# YouTubeTranscriptApi instances. The library documents that an instance (it owns a
# requests.Session) is NOT thread-safe, so each worker thread lazily builds its own,
# one "proxied" and one "direct" (used by --proxy-mode never/fallback).
_TRANSCRIPT_TLS = threading.local()
_NOTICES_SHOWN: set[str] = set()
_NOTICES_LOCK = threading.Lock()


def _notice_once(msg: str) -> None:
    with _NOTICES_LOCK:
        if msg in _NOTICES_SHOWN:
            return
        _NOTICES_SHOWN.add(msg)
    print(msg)


def _webshare_configured() -> bool:
    return bool(
        WebshareProxyConfig is not None
        and os.environ.get("WEBSHARE_PROXY_USERNAME")
        and os.environ.get("WEBSHARE_PROXY_PASSWORD")
    )


def _get_transcript_api(direct: bool = False) -> YouTubeTranscriptApi:
    """Return this thread's YouTubeTranscriptApi, configured with Webshare
    proxies when WEBSHARE_PROXY_USERNAME / WEBSHARE_PROXY_PASSWORD are set
    (unless direct=True, which always connects from your own IP).

    YouTube blocks transcript requests from cloud-provider IPs and aggressively
    rate-limits residential IPs that hit it too often. The library author
    recommends Webshare's rotating residential proxies for this; it's a few
    dollars a month and the only reliable workaround for IpBlocked errors.
    Sign up at https://www.webshare.io and copy the proxy username/password
    from the dashboard into your .env file.
    """
    attr = "direct" if direct else "proxied"
    api = getattr(_TRANSCRIPT_TLS, attr, None)
    if api is not None:
        return api

    ws_user = os.environ.get("WEBSHARE_PROXY_USERNAME")
    ws_pass = os.environ.get("WEBSHARE_PROXY_PASSWORD")

    if not direct and ws_user and ws_pass and WebshareProxyConfig is not None:
        _notice_once("[transcripts] using Webshare rotating residential proxies")
        api = YouTubeTranscriptApi(
            proxy_config=WebshareProxyConfig(
                proxy_username=ws_user,
                proxy_password=ws_pass,
            ),
            http_client=MeteredSession(),
        )
    else:
        if not direct and WebshareProxyConfig is None and (ws_user or ws_pass):
            _notice_once(
                "[transcripts] WARNING: youtube-transcript-api is too old for "
                "WebshareProxyConfig. Run: pip install -U youtube-transcript-api"
            )
        elif not direct and (ws_user or ws_pass):
            # User set one but not both — almost certainly a config mistake worth flagging
            _notice_once(
                "[transcripts] WARNING: WEBSHARE_PROXY_USERNAME/PASSWORD must both "
                "be set to enable proxy. Falling back to direct connection."
            )
        api = YouTubeTranscriptApi()
    setattr(_TRANSCRIPT_TLS, attr, api)
    return api


def fetch_transcript(video: Video) -> Video:
    """Fetch transcript with on-disk caching. Prefers manual captions over auto.

    Uses youtube-transcript-api v1.0+ instance API (list_transcripts was removed).
    """
    cache_file = CACHE_DIR / f"{video.video_id}.json"
    if cache_file.exists():
        data = json.loads(cache_file.read_text())
        video.transcript = data.get("transcript", "")
        video.error = data.get("error", "")
        return video

    try:
        ytt_api = _get_transcript_api()
        transcript_list = ytt_api.list(video.video_id)

        # Prefer English manual captions; fall back to auto-generated.
        try:
            tr = transcript_list.find_manually_created_transcript(["en", "en-US", "en-GB"])
        except NoTranscriptFound:
            tr = transcript_list.find_generated_transcript(["en", "en-US", "en-GB"])

        fetched = tr.fetch()
        # FetchedTranscript has a .snippets attribute (list of FetchedTranscriptSnippet
        # objects with .text). It's also iterable directly.
        snippets = fetched.snippets if hasattr(fetched, "snippets") else fetched
        video.transcript = " ".join(
            (s.text if hasattr(s, "text") else s["text"]).replace("\n", " ")
            for s in snippets
        ).strip()
    except (TranscriptsDisabled, NoTranscriptFound, VideoUnavailable) as e:
        video.error = type(e).__name__
    except Exception as e:
        video.error = f"unexpected: {type(e).__name__}: {e}"

    if not _is_transient_error(video.error):
        cache_file.write_text(json.dumps({
            **_video_meta(video),
            "transcript": video.transcript,
            "error": video.error,
        }, indent=2, ensure_ascii=False))
    return video


# Errors we deliberately do NOT cache — they signal "YouTube is rate-limiting or
# blocking right now," which is a temporary condition. Caching them would mean
# a user who fixes the underlying issue (slows down, switches IPs, sets up
# Webshare, waits out the cooldown) would still see SKIP for these videos
# until they manually wipe the cache.
#   - IpBlocked: YouTube has blacklisted the source IP outright
#   - RequestBlocked: rate-limited at the request level
#   - 429: HTTP rate limit (sometimes wraps the above; sometimes appears alone)
#   - RetryError: requests/urllib3's wrapper when retries get exhausted, often
#     because of cascading 429s — also transient
# Successful transcripts and *real* errors (TranscriptsDisabled, NoTranscriptFound,
# VideoUnavailable) are still cached because they won't change on retry.
_TRANSIENT_ERROR_MARKERS = ("IpBlocked", "RequestBlocked", "RetryError", "429")


def _is_transient_error(error: str) -> bool:
    return bool(error) and any(m in error for m in _TRANSIENT_ERROR_MARKERS)


def fetch_all_transcripts(videos: list[Video], workers: int = 8) -> list[Video]:
    """Parallel transcript fetch — network-bound, so threads are fine."""
    out: list[Video] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(fetch_transcript, v): v for v in videos}
        for fut in tqdm(as_completed(futures), total=len(futures), desc="transcripts"):
            out.append(fut.result())
    got = sum(1 for v in out if v.transcript)
    print(f"[transcripts] {got}/{len(out)} videos have transcripts")

    # If anything failed, summarize why — silent failures are the worst kind of bug
    failures = [v for v in out if not v.transcript and v.error]
    if failures:
        from collections import Counter
        reasons = Counter(v.error.split(":")[0] for v in failures)
        print(f"[transcripts] failure breakdown: {dict(reasons)}")
        # Show one example of each unique error verbatim, for debugging
        seen_keys = set()
        for v in failures:
            key = v.error.split(":")[0]
            if key in seen_keys:
                continue
            seen_keys.add(key)
            print(f"[transcripts]   example ({v.video_id}): {v.error}")

        # Actionable hint based on what kind of failure dominated. The proxy might
        # ALSO get blocked / rate-limited, but in that case the user already knows
        # what Webshare is — so we only pitch it to people who aren't using it yet.
        ip_blocked = any("IpBlocked" in v.error for v in failures)
        rate_limited = any(
            ("429" in v.error or "RetryError" in v.error or "RequestBlocked" in v.error)
            for v in failures
        )
        using_webshare = bool(
            os.environ.get("WEBSHARE_PROXY_USERNAME")
            and os.environ.get("WEBSHARE_PROXY_PASSWORD")
        )
        if not using_webshare:
            if ip_blocked:
                # Hard block — slowing down won't help; need a different IP.
                print(
                    "[transcripts] HINT: YouTube has blocked your IP outright. "
                    "The fix is rotating residential proxies — sign up at "
                    "https://webshare.io, get the 'Rotating Residential' plan "
                    "(~$3.50/mo for 1GB), then add to .env:\n"
                    "    WEBSHARE_PROXY_USERNAME=...\n"
                    "    WEBSHARE_PROXY_PASSWORD=...\n"
                    "    (find both at https://dashboard.webshare.io/proxy/settings)"
                )
            elif rate_limited:
                # Soft rate-limit — try to slow down before paying for proxies.
                # Re-runs are cheap because successes are cached and these
                # transient errors aren't, so each pass fills more of the gap.
                print(
                    "[transcripts] HINT: YouTube is rate-limiting (HTTP 429). "
                    "Try slowing down — re-run with --transcript-workers 1 and "
                    "wait a few minutes between runs. These errors aren't "
                    "cached, so each retry resumes where you left off. If that "
                    "doesn't clear it, set WEBSHARE_PROXY_USERNAME/PASSWORD in "
                    ".env (rotating residential, ~$3.50/mo)."
                )
    return out


# ---------- Step 3: per-video summary (map) ----------

# Static instructions — cached across all map calls (90% discount on this prefix).
MAP_INSTRUCTIONS = """Summarize this video for cross-channel synthesis. Format exactly:

THESIS: 1 sentence — what is the creator arguing or teaching?
CLAIMS:
- 3-5 bullets, each with specifics (numbers, names, evidence)
MODELS: frameworks, analogies, or recurring concepts
TOPICS: 3-5 short tags

Terse. No filler. Write SKIP if transcript is too short or off-topic."""


def _map_user_content(video: Video, transcript: str) -> list[dict]:
    """Build a 2-block message: cached static instructions + per-video data."""
    fmt = "Short" if video.is_short else "Video"
    return [
        {
            "type": "text",
            "text": MAP_INSTRUCTIONS,
            "cache_control": {"type": "ephemeral"},
        },
        {
            "type": "text",
            "text": f"{video.title} ({video.upload_date}, {fmt}):\n{transcript}",
        },
    ]


def summarize_one(client: Anthropic, video: Video) -> Video:
    cache_file = CACHE_DIR / f"{video.video_id}.summary.json"
    if cache_file.exists():
        data = json.loads(cache_file.read_text())
        video.summary = data.get("summary", "")
        return video
    if not video.transcript or len(video.transcript) < MIN_TRANSCRIPT_CHARS:
        return video

    transcript = video.transcript[:TRANSCRIPT_TRUNCATE]

    for attempt in range(3):
        try:
            resp = client.messages.create(
                model=MAP_MODEL,
                max_tokens=4000,  # thinking + reply share this budget
                messages=[{
                    "role": "user",
                    "content": _map_user_content(video, transcript),
                }],
            )
            video.summary = response_text(resp)
            cache_file.write_text(json.dumps({
                **_video_meta(video),
                "summary": video.summary,
            }, indent=2, ensure_ascii=False))
            return video
        except Exception as e:
            if attempt == 2:
                video.error = f"map failed: {e}"
                print(f"[summary] map summary failed: {e}")
                return video
            time.sleep(2 ** attempt)
    return video


def summarize_all(videos: list[Video], workers: int = 4) -> list[Video]:
    client = make_client()
    have_transcript = [v for v in videos if v.transcript]
    out_map = {v.video_id: v for v in videos}

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(summarize_one, client, v): v for v in have_transcript}
        for fut in tqdm(as_completed(futures), total=len(futures), desc="summaries"):
            v = fut.result()
            out_map[v.video_id] = v

    return list(out_map.values())


# ---------- Step 4: cross-channel synthesis (reduce) ----------

REDUCE_PROMPT = """You are synthesizing an entire YouTube channel's content into a thematic overview.

Below are per-video summaries from {n} videos/shorts on the channel, ordered roughly by upload date.

{summaries}

Produce a synthesis with these sections:

1. CHANNEL THESIS — In 2-3 sentences, what is this channel fundamentally about? What worldview or expertise does the creator offer?

2. TOP 8-12 RECURRING THEMES — Themes that appear across multiple videos. For each: name it, give 1-2 sentence description, and note ~how often it comes up.

3. CORE MENTAL MODELS / FRAMEWORKS — The creator's signature ways of thinking. Frameworks, analogies, or distinctions they return to repeatedly.

4. STRONGEST SPECIFIC CLAIMS — Concrete, falsifiable, or evidence-backed claims (not vague opinions). Pull the most substantive ones with attribution to the video title.

5. EVOLUTION OVER TIME — If you can detect it from the dates: how has the creator's focus, tone, or position shifted? Note any notable pivots.

6. CONTRADICTIONS OR TENSIONS — Places where the creator seems to argue different things in different videos, or where their stated framework doesn't match their advice.

7. WHAT'S MISSING — Topics you'd expect them to cover given their stated thesis but that don't show up.

8. WHO SHOULD WATCH — In one sentence, who is the ideal viewer.

Be specific. Reference video titles where relevant. Avoid generic observations that could apply to any channel."""


def _synthesis_fingerprint(video_ids: list[str], model: str) -> str:
    """Stable hash of the summarized-video set + model. If this matches the
    cached manifest, the synthesis output is still valid and can be reused."""
    import hashlib
    key = model + "|" + ",".join(sorted(video_ids))
    return hashlib.md5(key.encode()).hexdigest()


def synthesize(videos: list[Video], output_path: Path, model: str = REDUCE_MODEL) -> str:
    summarized = [v for v in videos if v.summary and v.summary != "SKIP"]
    summarized.sort(key=lambda v: v.upload_date)

    # Log visibility into what didn't make the cut — silently dropped videos
    # are the hardest bugs to notice.
    skipped_no_transcript = [v for v in videos if not v.transcript]
    skipped_no_summary = [
        v for v in videos
        if v.transcript and (not v.summary or v.summary == "SKIP")
    ]
    if skipped_no_transcript:
        print(
            f"[reduce] {len(skipped_no_transcript)} video(s) excluded — no transcript: "
            + ", ".join(v.video_id for v in skipped_no_transcript)
        )
    if skipped_no_summary:
        print(
            f"[reduce] {len(skipped_no_summary)} video(s) excluded — summary skipped "
            f"(transcript too short or model returned SKIP): "
            + ", ".join(v.video_id for v in skipped_no_summary)
        )

    if not summarized:
        msg = (
            "[reduce] no per-video summaries to synthesize — skipping the reduce step.\n"
            "         (this usually means transcripts couldn't be fetched; see "
            "the [transcripts] failure breakdown above)"
        )
        print(msg)
        output_path.write_text(
            "# tubelens — no synthesis produced\n\n"
            "No video transcripts were available, so there was nothing to summarize.\n\n"
            "Common causes:\n"
            "- The channel disables auto-captions on its videos\n"
            "- youtube-transcript-api is being rate-limited or IP-blocked\n"
            "- A library version mismatch (run: pip install -U youtube-transcript-api)\n"
        )
        return msg

    # Cache check — if the exact same set of videos (same IDs, same model) was
    # already synthesized and the output file still exists, skip the Claude call
    # entirely. The reduce step costs money and takes ~2 min; re-running it for
    # zero new summaries is pure waste.
    manifest_file = output_path.with_suffix(".manifest.json")
    fingerprint = _synthesis_fingerprint([v.video_id for v in summarized], model)
    if output_path.exists() and manifest_file.exists():
        try:
            manifest = json.loads(manifest_file.read_text())
            if manifest.get("fingerprint") == fingerprint:
                cached = output_path.read_text()
                print(
                    f"[reduce] {len(summarized)} summaries unchanged since last synthesis "
                    f"— returning cached result (delete {output_path.name} to force re-run)"
                )
                return cached
        except Exception:
            pass  # Corrupt manifest — just re-run

    blocks = []
    for v in summarized:
        fmt = "SHORT" if v.is_short else "VIDEO"
        blocks.append(
            f"--- [{v.upload_date}] [{fmt}] {v.title}\n{v.summary}"
        )
    joined = "\n\n".join(blocks)

    # Opus has a large context window, but if a channel is huge we still
    # want to chunk. Roughly: 1 token ~ 4 chars; cap input around 150k tokens.
    MAX_CHARS = 600_000
    if len(joined) <= MAX_CHARS:
        chunks = [joined]
    else:
        # Greedy chunking on summary boundaries
        chunks, current, size = [], [], 0
        for b in blocks:
            if size + len(b) > MAX_CHARS and current:
                chunks.append("\n\n".join(current))
                current, size = [], 0
            current.append(b)
            size += len(b)
        if current:
            chunks.append("\n\n".join(current))
        print(f"[reduce] channel too large for one pass — splitting into {len(chunks)} chunks")

    client = make_client()
    partials = []
    for i, chunk in enumerate(chunks, 1):
        print(f"[reduce] synthesizing chunk {i}/{len(chunks)} with {model}")
        resp = client.messages.create(
            model=model,
            max_tokens=16000,
            messages=[{
                "role": "user",
                "content": REDUCE_PROMPT.format(n=len(summarized), summaries=chunk),
            }],
        )
        partials.append(response_text(resp))

    if len(partials) == 1:
        final = partials[0]
    else:
        # Second-pass synthesis of chunk-level syntheses
        print("[reduce] merging chunk syntheses")
        merge_prompt = (
            "Below are partial syntheses of different time-slices of one YouTube channel. "
            "Merge them into a single synthesis using the same 8-section structure. "
            "Resolve duplicates, preserve specifics.\n\n"
            + "\n\n=====\n\n".join(partials)
        )
        resp = client.messages.create(
            model=model,
            max_tokens=16000,
            messages=[{"role": "user", "content": merge_prompt}],
        )
        final = response_text(resp)

    output_path.write_text(final)
    # Write manifest so the next run can detect an unchanged summary set and
    # skip the Claude call entirely.
    manifest_file.write_text(json.dumps({
        "fingerprint": fingerprint,
        "video_count": len(summarized),
        "model": model,
        "video_ids": sorted(v.video_id for v in summarized),
    }, indent=2))
    return final


# ---------- Publish results to Cloudflare R2 ----------

def _pascal(text: str) -> str:
    """'deep work & attention' -> 'DeepWorkAttention'. ASCII letters/digits only,
    no whitespace or punctuation; already-PascalCase input passes through."""
    return "".join(w[:1].upper() + w[1:] for w in re.findall(r"[A-Za-z0-9]+", text))[:60]


# Folder categories under R2_FOLDER. Claude picks exactly one per result from this
# list based on its content. Edit freely; keep names PascalCase (they become folder
# names). Results that fit none (or when the call fails) go to R2_DEFAULT_CATEGORY.
R2_CATEGORIES = {
    "Technology": "software, programming, AI, gadgets, internet",
    "Science": "physics, biology, space, nature, research",
    "Health": "medicine, nutrition, fitness, sleep, mental health",
    "Finance": "investing, markets, economics, crypto, personal finance",
    "Business": "startups, entrepreneurship, marketing, management, careers",
    "SelfImprovement": "productivity, habits, learning, mindset, motivation",
    "Spirituality": "meditation, yoga, spiritual teachers, prayer and chants, consciousness, manifestation",
    "Education": "tutorials, how-to, lectures, courses, explainers",
    "NewsAndPolitics": "current events, politics, policy, geopolitics, commentary",
    "HistoryAndCulture": "history, philosophy, religious studies, society, arts, books",
    "Entertainment": "comedy, gaming, film, music, sports, pop culture",
    "Lifestyle": "cooking, travel, home, DIY, fashion, relationships",
}
R2_DEFAULT_CATEGORY = "Uncategorized"


def _cat_norm(text: str) -> str:
    """Forgiving comparison: 'News & Politics' == 'NewsAndPolitics'."""
    return re.sub(r"[^a-z0-9]", "", text.lower()).replace("and", "")


def category_for(yt_id: str, title: str, context: str) -> str:
    """Pick the R2 folder category for this content. Cached per ID (like the
    friendly name) so re-runs land in the same folder; a cached value that is no
    longer in R2_CATEGORIES is re-evaluated. Failures are not cached."""
    cache_file = CACHE_DIR / f"{yt_id}.category.json"
    if cache_file.exists():
        try:
            cat = json.loads(cache_file.read_text()).get("category", "")
            if cat in R2_CATEGORIES or cat == R2_DEFAULT_CATEGORY:
                return cat
        except Exception:
            pass  # Corrupt cache - regenerate

    options = "\n".join(f"- {k}: {v}" for k, v in R2_CATEGORIES.items())
    prompt = (
        "Pick the single best category for this YouTube content, judged by its main subject.\n\n"
        f"Categories:\n{options}\n\n"
        "Reply with only the category name exactly as written. "
        f"If none fit, reply {R2_DEFAULT_CATEGORY}.\n\n"
        f"Title: {title}\n\n{context[:3000]}"
    )
    try:
        resp = make_client().messages.create(
            model=MAP_MODEL,
            max_tokens=2000,  # thinking + reply share this budget
            messages=[{"role": "user", "content": prompt}],
        )
        answer = _cat_norm(response_text(resp).splitlines()[0])
        for cat in (*R2_CATEGORIES, R2_DEFAULT_CATEGORY):
            if answer == _cat_norm(cat):
                cache_file.write_text(json.dumps({"category": cat}))
                return cat
        print(f"[r2] unrecognized category {answer!r}; using {R2_DEFAULT_CATEGORY}")
    except Exception as e:
        print(f"[r2] category lookup failed ({type(e).__name__}: {e}); using {R2_DEFAULT_CATEGORY}")
    return R2_DEFAULT_CATEGORY


def friendly_name(yt_id: str, kind: str, title: str, context: str) -> str:
    """Short PascalCase name describing what the content is about (not the raw
    title). Generated once with the map model and cached so the R2 key stays
    stable across re-runs; falls back to the PascalCased title if the call fails."""
    cache_file = CACHE_DIR / f"{yt_id}.name.json"
    if cache_file.exists():
        try:
            name = json.loads(cache_file.read_text()).get("name", "")
            if name:
                return name
        except Exception:
            pass  # Corrupt cache - regenerate

    prompt = (
        f"Give a short file name for this YouTube {kind}. Rules: 2-5 words, PascalCase, "
        "letters and digits only (no spaces, hyphens, underscores or punctuation), max 40 "
        "characters. Capture the core subject semantically - do NOT copy the title or channel "
        "name, and avoid filler words like Video, Summary, Channel. Reply with only the name.\n\n"
        f"Title: {title}\n\n{context[:3000]}"
    )
    try:
        resp = make_client().messages.create(
            model=MAP_MODEL,
            max_tokens=2000,  # thinking + reply share this budget
            messages=[{"role": "user", "content": prompt}],
        )
        name = _pascal(response_text(resp).splitlines()[0])
        if name:
            cache_file.write_text(json.dumps({"name": name}))
            return name
    except Exception as e:
        print(f"[r2] name generation failed ({type(e).__name__}: {e}); using title")
    return _pascal(title) or "Untitled"


def r2_settings() -> tuple[dict | None, list[str]]:
    """R2_* settings from the environment. Returns (None, []) when R2_BUCKET is unset
    (local-only mode), else (cfg, names of any missing required settings)."""
    cfg = {
        k: os.environ.get(f"R2_{k}", "").strip()
        for k in ("BUCKET", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "ACCOUNT_ID", "ENDPOINT_URL", "FOLDER")
    }
    if not cfg["BUCKET"]:
        return None, []
    missing = [k for k in ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY") if not cfg[k]]
    if not (cfg["ACCOUNT_ID"] or cfg["ENDPOINT_URL"]):
        missing.append("ACCOUNT_ID")
    return cfg, missing


def build_key(yt_id: str, name: str, category: str, channel: str) -> str:
    """<R2_FOLDER>/<Category>/<channel>/<yt_id>_<Name>.md — the object key in R2 AND the
    path under OUT_ROOT locally, so the two trees are identical."""
    channel_dir = re.sub(r"[^A-Za-z0-9_.-]", "_", channel or "")
    if not re.search(r"[A-Za-z0-9]", channel_dir):
        channel_dir = "UnknownChannel"
    folder = os.environ.get("R2_FOLDER", "").strip().strip("/")
    return "/".join(p for p in (folder, category, channel_dir, f"{yt_id}_{name}.md") if p)


def mirror_path(key: str) -> Path:
    return OUT_ROOT.joinpath(*key.split("/"))


_R2_CLIENT = None
_R2_LOCK = threading.Lock()
_R2_FATAL_CODES = {
    "AccessDenied",
    "InvalidAccessKeyId",
    "SignatureDoesNotMatch",
    "NoSuchBucket",
    "Unauthorized",
    "ExpiredToken",
    "InvalidToken",
    "AccountProblem",
}


def _r2_client(cfg: dict):
    global _R2_CLIENT
    with _R2_LOCK:
        if _R2_CLIENT is None:
            import boto3  # lazy: only needed when R2 is configured
            _R2_CLIENT = boto3.client(
                "s3",
                endpoint_url=cfg["ENDPOINT_URL"] or f"https://{cfg['ACCOUNT_ID']}.r2.cloudflarestorage.com",
                aws_access_key_id=cfg["ACCESS_KEY_ID"],
                aws_secret_access_key=cfg["SECRET_ACCESS_KEY"],
                region_name="auto",
            )
        return _R2_CLIENT


def r2_put(cfg: dict, key: str, body: bytes, content_type: str) -> None:
    """Upload one object and verify it. Credential/bucket errors abort the run
    (RunAbort); anything else is a transient JobError. R2 returns the MD5 as the ETag
    for single-part uploads, so a mismatch means the bytes didn't arrive intact."""
    try:
        resp = _r2_client(cfg).put_object(Bucket=cfg["BUCKET"], Key=key, Body=body, ContentType=content_type)
    except Exception as e:
        code = ((getattr(e, "response", None) or {}).get("Error") or {}).get("Code", "")
        if code in _R2_FATAL_CODES:
            raise RunAbort("r2_auth", f"R2 rejected the request ({code}) — check the R2_* settings, "
                                      f"bucket name and token permissions") from e
        raise JobError("upload", "transient", f"{type(e).__name__}: {str(e)[:150]}") from e
    etag = (resp.get("ETag") or "").strip('"')
    if re.fullmatch(r"[0-9a-f]{32}", etag) and etag != hashlib.md5(body).hexdigest():
        raise JobError("upload", "transient", f"R2 ETag mismatch for {key}")


def publish_to_r2(path: Path, yt_id: str, title: str, context: str, kind: str, channel: str = "") -> str:
    """Channel mode: copy `path` into the local mirror at <R2_FOLDER>/<Category>/<channel>/
    <yt_id>_<FriendlyName>.md (same layout as R2) and, when R2_BUCKET is configured,
    upload it there. Never raises: the result file is already written, so a mirror or
    upload problem is reported and the run still succeeds. Returns the R2 key if
    uploaded, else ""."""
    cfg, missing = r2_settings()
    try:
        name = friendly_name(yt_id, kind, title, context)
        category = category_for(yt_id, title, context)
        key = build_key(yt_id, name, category, channel)
        dest = mirror_path(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.resolve() != path.resolve():
            shutil.copyfile(path, dest)
        print(f"[mirror] wrote {dest}")
    except Exception as e:
        print(f"[mirror] failed ({type(e).__name__}: {e}); continuing")
        return ""
    if not cfg:
        return ""
    if missing:
        print("[r2] skipped - missing in .env: " + ", ".join(f"R2_{k}" for k in missing))
        return ""
    try:
        r2_put(cfg, key, path.read_bytes(), "text/markdown; charset=utf-8")
        print(f"[r2] uploaded {cfg['BUCKET']}/{key}")
        return key
    except Exception as e:
        print(f"[r2] upload failed ({type(e).__name__}: {e}); local file kept at {path}")
        return ""


# ---------- Single-video detailed summary ----------

DETAILED_SUMMARY_PROMPT = """You are an expert content summarizer and technical writer. Your task is to analyze the following YouTube video transcript and provide a clear, well-structured, and comprehensive summary.

Please structure your response using the following guidelines:

1. **Overview / Executive Summary:** A concise 2-3 sentence paragraph capturing the core thesis, main takeaway, or purpose of the video.
2. **Key Themes & Subtopics:** Organize the body of the summary using clear sub-headers (##) corresponding to the major topics or chronological sections discussed in the video. Under each sub-header, use bullet points to highlight:
   - Important concepts, arguments, or data points.
   - Actionable advice, steps, or recommendations (if applicable).
   - Notable quotes or examples mentioned.
3. **Key Takeaways / Conclusion:** A brief concluding section summarizing the ultimate message or call to action for the viewer.

Guidelines for formatting and tone:
- Maintain an objective, professional, and engaging tone.
- Ensure the sub-headers are descriptive and easy to scan at a glance.
- Do not include filler words or repetitive text.

Here is the transcript:
[PASTE TRANSCRIPT HERE]"""

DETAILED_TRANSCRIPT_MAX = 400_000  # chars (~100k tokens); safety cap for very long videos


def detailed_summary_one(client: Anthropic, video: Video, model: str) -> str:
    """Run DETAILED_SUMMARY_PROMPT over the full transcript. Cached on disk per
    video + model. Returns "" on failure (error is stored in video.error)."""
    cache_file = CACHE_DIR / f"{video.video_id}.detailed.json"
    if cache_file.exists():
        try:
            data = json.loads(cache_file.read_text())
            if data.get("model") == model and data.get("detailed_summary"):
                return data["detailed_summary"]
        except Exception:
            pass  # Corrupt cache — regenerate

    # str.replace, not .format — transcripts can contain braces.
    prompt = DETAILED_SUMMARY_PROMPT.replace(
        "[PASTE TRANSCRIPT HERE]", video.transcript[:DETAILED_TRANSCRIPT_MAX]
    )
    for attempt in range(3):
        try:
            resp = client.messages.create(
                model=model,
                max_tokens=16000,  # thinking + reply share this budget
                messages=[{"role": "user", "content": prompt}],
            )
            text = response_text(resp)
            cache_file.write_text(json.dumps({
                **_video_meta(video),
                "model": model,
                "detailed_summary": text,
            }, indent=2, ensure_ascii=False))
            return text
        except Exception as e:
            if attempt == 2:
                video.error = f"detailed summary failed: {e}"
                print(f"[summary] detailed summary failed: {e}")
                return ""
            time.sleep(2 ** attempt)
    return ""


# ---------- Job pipeline: metadata ----------

_ISO_DURATION = re.compile(r"^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$")


def _iso_duration(text: str) -> int:
    """'PT1H2M3S' -> 3723 seconds (0 if unparsable, e.g. live streams)."""
    m = _ISO_DURATION.match(text or "")
    if not m:
        return 0
    d, h, mi, s = (int(g or 0) for g in m.groups())
    return d * 86400 + h * 3600 + mi * 60 + s


def _api_get(url: str, timeout: int = 20) -> dict:
    """GET a YouTube Data API URL with small retries. Never puts the URL (which
    contains the API key) into an error message."""
    last = ""
    for attempt in range(3):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")[:200]
            except Exception:
                pass
            last = f"HTTP {e.code} {body}"
            if e.code < 500:
                break  # 4xx (bad key, quota exceeded) won't improve by retrying
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = f"{type(e).__name__}: {getattr(e, 'reason', e)}"
        time.sleep(2 ** attempt)
    raise RuntimeError(last)


def api_fetch_videos(ids: list[str], api_key: str) -> dict[str, dict]:
    """YouTube Data API v3 videos.list — 50 IDs per call, 1 quota unit per call
    (default free quota: 10,000 units/day). Videos that are private/deleted are
    simply absent from the result."""
    out: dict[str, dict] = {}
    for i in range(0, len(ids), 50):
        q = urllib.parse.urlencode({
            "part": "snippet,contentDetails", "id": ",".join(ids[i:i + 50]),
            "maxResults": 50, "key": api_key,
        })
        data = _api_get(f"https://www.googleapis.com/youtube/v3/videos?{q}")
        for item in data.get("items", []):
            out[item["id"]] = item
    return out


def api_channel_handles(channel_ids: list[str], api_key: str) -> dict[str, str]:
    """channelId -> handle (no '@'), cached in state/channels.json. The handle is
    what the R2 folder is named after (same as channel mode). '' = no handle."""
    cache_path = STATE_DIR / "channels.json"
    try:
        cache = json.loads(cache_path.read_text())
    except Exception:
        cache = {}
    missing = sorted({c for c in channel_ids if c and c not in cache})
    for i in range(0, len(missing), 50):
        chunk = missing[i:i + 50]
        q = urllib.parse.urlencode({"part": "snippet", "id": ",".join(chunk), "maxResults": 50, "key": api_key})
        data = _api_get(f"https://www.googleapis.com/youtube/v3/channels?{q}")
        seen = set()
        for item in data.get("items", []):
            cache[item["id"]] = (item.get("snippet", {}).get("customUrl") or "").lstrip("@")
            seen.add(item["id"])
        for c in chunk:
            cache.setdefault(c, "")  # remember misses so we don't re-ask
    if missing:
        _atomic_write(cache_path, json.dumps(cache, indent=2, ensure_ascii=False))
    return cache


def video_from_api_item(item: dict, handles: dict[str, str]) -> Video:
    sn, cd = item.get("snippet", {}), item.get("contentDetails", {})
    duration = _iso_duration(cd.get("duration", ""))
    published = sn.get("publishedAt", "") or ""
    channel_id = sn.get("channelId", "") or ""
    channel_title = sn.get("channelTitle", "") or ""
    return Video(
        video_id=item["id"],
        title=sn.get("title", "") or "",
        upload_date=published[:10].replace("-", ""),
        duration=duration,
        is_short=0 < duration <= 60,
        channel=handles.get(channel_id) or channel_title,
        channel_id=channel_id,
        channel_title=channel_title,
        published_at=published,
        audio_language=sn.get("defaultAudioLanguage") or sn.get("defaultLanguage") or "",
    )


def prefetch_metadata(video_ids: list[str], api_key: str) -> tuple[dict[str, Video], set[str]]:
    """Metadata for many videos in a handful of API calls, with no proxy and no
    scraping. Returns (videos, missing_ids). On any API failure (bad key, quota)
    it warns and returns ({}, set()) so jobs fall back to per-video yt-dlp."""
    try:
        items = api_fetch_videos(video_ids, api_key)
        handles = api_channel_handles([it.get("snippet", {}).get("channelId", "") for it in items.values()], api_key)
    except Exception as e:
        log(f"[meta] YouTube Data API failed ({e}); falling back to yt-dlp per video")
        return {}, set()
    videos = {vid: video_from_api_item(it, handles) for vid, it in items.items()}
    return videos, set(video_ids) - set(videos)


_YTDLP_PERMANENT = (
    "video unavailable", "private video", "has been removed", "account associated",
    "has been terminated", "no longer available", "members-only", "members only",
    "this video is not available", "copyright",
)


SHORT_MAX_DURATION = 180  # YouTube allows Shorts up to 3 minutes


def _ytdlp_metadata(video_id: str, proxy_url: str = "") -> Video:
    """Strict yt-dlp metadata fetch (fallback when no YOUTUBE_API_KEY): raises JobError
    instead of silently returning an empty Video, so a failure can be retried or deferred."""
    opts = {"quiet": True, "no_warnings": True, "skip_download": True}
    if proxy_url:
        opts["proxy"] = proxy_url
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
    except yt_dlp.utils.DownloadError as e:
        msg = str(e)
        low = msg.lower()
        if any(m in low for m in _YTDLP_PERMANENT):
            raise JobError("meta", "permanent", msg[:200], reason="unavailable")
        raise JobError("meta", "transient", msg[:200],
                       block=("sign in to confirm" in low or _has_429(msg)))
    except Exception as e:
        raise JobError("meta", "transient", f"{type(e).__name__}: {e}"[:200])
    if not info:
        raise JobError("meta", "transient", "yt-dlp returned no data")
    duration = int(info.get("duration") or 0)
    upload_date = str(info.get("upload_date", "") or "")
    ts = info.get("timestamp")
    if isinstance(ts, (int, float)) and not isinstance(ts, bool):
        published_at = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    elif re.fullmatch(r"\d{8}", upload_date):
        published_at = f"{upload_date[:4]}-{upload_date[4:6]}-{upload_date[6:8]}T00:00:00Z"
    else:
        published_at = ""
    return Video(
        video_id=video_id,
        title=info.get("title", "") or "",
        upload_date=upload_date,
        duration=duration,
        is_short=0 < duration <= SHORT_MAX_DURATION,
        channel=(info.get("uploader_id") or "").lstrip("@") or info.get("channel") or "",
        channel_id=info.get("channel_id") or "",
        channel_title=info.get("channel") or "",
        published_at=published_at,
        audio_language=info.get("language") or "",
    )


def _ytdlp_proxy_url() -> str:
    """Webshare rotating-proxy URL for yt-dlp (--ytdlp-proxy). Off by default: yt-dlp
    downloads whole watch pages, which eats the proxy's bandwidth quota quickly."""
    if not _webshare_configured():
        return ""
    cfg = WebshareProxyConfig(
        proxy_username=os.environ["WEBSHARE_PROXY_USERNAME"],
        proxy_password=os.environ["WEBSHARE_PROXY_PASSWORD"],
    )
    return cfg.to_requests_dict()["https"]


def _has_429(text: str) -> bool:
    """True for an HTTP 429 mention, but not a '429' inside a video ID."""
    return bool(re.search(r"(?<![A-Za-z0-9_-])429(?![A-Za-z0-9_-])", text or ""))


# ---------- Job pipeline: transcript ----------

EN_LANGS = ["en", "en-US", "en-GB"]

# Exception class names (version-proof: matched by name) that will never succeed on
# retry -> the video is deferred with this reason code.
_PERMANENT_TRANSCRIPT_ERRORS = {
    "TranscriptsDisabled": "no_captions",
    "VideoUnavailable": "unavailable",
    "VideoUnplayable": "unavailable",
    "InvalidVideoId": "unavailable",
    "AgeRestricted": "age_restricted",
    "PoTokenRequired": "po_token_required",
}
_BLOCK_NAMES = ("IpBlocked", "RequestBlocked", "RetryError")


def _use_proxy(attempt: int) -> bool:
    """Should this transcript attempt go through the Webshare proxy?
    always (default): yes whenever credentials exist; never: no; fallback: direct
    first, proxy only from the second attempt on (saves bandwidth, exposes your IP)."""
    if PROXY_MODE == "never" or not _webshare_configured():
        return False
    if PROXY_MODE == "fallback":
        return attempt >= 2
    return True


def _track_summary(transcript_list) -> list[dict]:
    return [
        {
            "language_code": t.language_code,
            "language": t.language,
            "is_generated": bool(t.is_generated),
            "is_translatable": bool(t.is_translatable),
        }
        for t in transcript_list
    ]


def _classify_transcript_error(e: Exception, tracks: list) -> JobError:
    return _classify_by_name(type(e).__name__, str(e), tracks)


def _classify_by_name(name: str, text: str, tracks: list) -> JobError:
    """Map a transcript failure (exception class name + message) to a JobError.
    Name-based so it works for live exceptions and for errors read back from cache."""
    if name == "NoTranscriptFound":
        # list() worked, so other-language tracks exist: English just isn't one of them.
        return JobError("transcript", "permanent", name,
                        reason="no_english_track" if tracks else "no_transcript_found",
                        detail={"tracks": tracks})
    if name in _PERMANENT_TRANSCRIPT_ERRORS:
        return JobError("transcript", "permanent", name,
                        reason=_PERMANENT_TRANSCRIPT_ERRORS[name], detail={"tracks": tracks})
    first = (text.strip().splitlines() or [""])[0][:200]
    block = name in _BLOCK_NAMES or _has_429(text) or "Too Many Requests" in text
    return JobError("transcript", "transient", f"{name}: {first}" if first else name,
                    block=block, detail={"tracks": tracks})


def _transcript_cache_write(video: Video, error: str = "") -> None:
    _atomic_write(CACHE_DIR / f"{video.video_id}.json", json.dumps({
        **_video_meta(video),
        "transcript": video.transcript,
        "error": error,
        "tracks": video.tracks,
        "transcript_language": video.transcript_language,
        "transcript_kind": video.transcript_kind,
    }, indent=2, ensure_ascii=False))


def fetch_transcript_job(video: Video, attempt: int, refresh_errors: bool, before_request) -> Video:
    """One transcript attempt for the job pipeline. Fills the video in place.
    Raises JobError (permanent -> deferred, transient -> retry). Uses the same
    .channel_cache/<id>.json cache as fetch_transcript(); cached *permanent* errors
    are honoured unless refresh_errors is set (--retry-deferred / --force)."""
    cache_file = CACHE_DIR / f"{video.video_id}.json"
    if cache_file.exists():
        try:
            data = json.loads(cache_file.read_text())
        except Exception:
            data = {}
        if data.get("transcript"):
            video.transcript = data["transcript"]
            video.tracks = data.get("tracks", [])
            video.transcript_language = data.get("transcript_language", "")
            video.transcript_kind = data.get("transcript_kind", "")
            return video
        err = data.get("error", "")
        if err and not _is_transient_error(err) and not refresh_errors:
            raise _classify_by_name(err.split(":")[0], err, data.get("tracks", []))

    before_request()          # circuit-breaker gate + global rate limit
    proxied = _use_proxy(attempt)
    if proxied and PROXY_METER is not None:
        PROXY_METER.check()
    _METER_TLS.bytes = 0
    tracks: list = []
    try:
        api = _get_transcript_api(direct=not proxied)
        transcript_list = api.list(video.video_id)
        tracks = _track_summary(transcript_list)
        # Prefer English manual captions; fall back to auto-generated.
        try:
            tr = transcript_list.find_manually_created_transcript(EN_LANGS)
        except NoTranscriptFound:
            tr = transcript_list.find_generated_transcript(EN_LANGS)
        fetched = tr.fetch()
        snippets = fetched.snippets if hasattr(fetched, "snippets") else fetched
        text = " ".join(
            (s.text if hasattr(s, "text") else s["text"]).replace("\n", " ") for s in snippets
        ).strip()
    except Exception as e:
        video.proxy_bytes += getattr(_METER_TLS, "bytes", 0)
        err = _classify_transcript_error(e, tracks)
        if err.kind == "permanent":
            video.tracks = tracks
            _transcript_cache_write(video, error=type(e).__name__)
        raise err from e
    video.proxy_bytes += getattr(_METER_TLS, "bytes", 0)
    video.transcript = text
    video.tracks = tracks
    video.transcript_language = tr.language_code
    video.transcript_kind = "auto" if tr.is_generated else "manual"
    _transcript_cache_write(video)
    return video

# ---------- Job pipeline: analysis (one Haiku call per video) ----------

def _analysis_instructions() -> str:
    """MAP_INSTRUCTIONS (summary format) + three trailer lines, so one call returns the
    summary AND the R2 file name, category and language (instead of three calls)."""
    cats = "\n".join(f"- {k}: {v}" for k, v in R2_CATEGORIES.items())
    return (
        MAP_INSTRUCTIONS
        + "\n\nIf you write SKIP, still add the three lines below."
        + "\n\nAfter the summary, end with exactly these three lines and nothing after them:\n"
        "NAME: <2-5 words, PascalCase, letters and digits only, max 40 characters; the core "
        "subject — do NOT copy the title or channel name; avoid filler like Video, Summary, Channel>\n"
        f"CATEGORY: <exactly one category name from the list below, or {R2_DEFAULT_CATEGORY} if none fit>\n"
        "LANGUAGE: <ISO 639-1 code of the transcript's main language, e.g. en>\n\n"
        f"Categories:\n{cats}"
    )


def _analysis_user_content(video: Video, transcript: str) -> list[dict]:
    fmt = "Short" if video.is_short else "Video"
    channel = video.channel_title or video.channel
    return [
        {"type": "text", "text": _analysis_instructions(), "cache_control": {"type": "ephemeral"}},
        {"type": "text",
         "text": f"{video.title} ({video.upload_date}, {fmt}, channel: {channel}):\n{transcript}"},
    ]


_TRAILER_RE = re.compile(
    r"^[ \t>*_#-]*(NAME|CATEGORY|LANGUAGE)[ \t*_]*:[ \t*_]*(.*?)[ \t*_`]*$", re.M | re.I
)


def _valid_category(cat) -> bool:
    return cat in R2_CATEGORIES or cat == R2_DEFAULT_CATEGORY


def parse_analysis(text: str) -> dict | None:
    """Split the model reply into summary + NAME/CATEGORY/LANGUAGE trailer. Returns
    None when the trailer is missing or invalid (the caller retries the call)."""
    last: dict[str, tuple[int, str]] = {}
    for m in _TRAILER_RE.finditer(text):
        last[m.group(1).upper()] = (m.start(), m.group(2).strip())
    if not all(k in last for k in ("NAME", "CATEGORY", "LANGUAGE")):
        return None
    summary = text[: min(pos for pos, _ in last.values())].strip()
    name = _pascal(last["NAME"][1])[:40]
    wanted = _cat_norm(last["CATEGORY"][1])
    category = next((c for c in (*R2_CATEGORIES, R2_DEFAULT_CATEGORY) if _cat_norm(c) == wanted), None)
    language = re.sub(r"[^a-z-]", "", last["LANGUAGE"][1].lower())[:8]
    if not (summary and name and category):
        return None
    return {
        "summary": summary,
        "name": name,
        "category": category,
        "language": language,
        "skip": summary.strip().upper().startswith("SKIP"),
    }


def _extract_field(summary: str, label: str) -> str:
    m = re.search(rf"^[ \t*_-]*{label}[ \t*_]*:[ \t*_]*(.+?)[ \t*_]*$", summary, re.M | re.I)
    return m.group(1).strip() if m else ""


def _extract_topics(summary: str) -> list[str]:
    raw = _extract_field(summary, "TOPICS").strip(" #*_`")
    if raw:
        return [t.strip(" #*_`") for t in re.split(r"[,;|]", raw) if t.strip(" #*_`")]
    m = re.search(
        r"^[ \t*_-]*TOPICS[ \t*_]*:[ \t*_]*\r?\n((?:[ \t]*(?:[-*•]|\d+\.)[ \t]+.+\r?\n?)+)",
        summary,
        re.M | re.I,
    )
    if not m:
        return []
    return [
        item
        for line in m.group(1).splitlines()
        if (item := re.sub(r"^[ \t]*(?:[-*•]|\d+\.)[ \t]+", "", line).strip(" #*_`"))
    ]


_FATAL_LLM_ERRORS = {
    "AuthenticationError", "PermissionDeniedError", "EnforcedSpendLimitReachedError",
    "OrganizationOnHoldError", "CredentialsError",
}


def _classify_llm_error(e: Exception, stage: str) -> JobError:
    """Anthropic API failure -> JobError; credential / billing problems abort the whole
    run (every later call would fail too and burn retries)."""
    name = type(e).__name__
    low = str(e).lower()
    if name in _FATAL_LLM_ERRORS:
        raise RunAbort("llm_auth", f"Anthropic API rejected the request ({name}) — check ANTHROPIC_API_KEY / billing")
    if isinstance(e, anthropic.BadRequestError) and "credit balance" in low:
        raise RunAbort("llm_credits", "Anthropic credit balance too low")
    return JobError(stage, "transient", f"{name}: {str(e)[:200]}")


def _analyze_once(ctx: "RunCtx", video: Video) -> dict:
    transcript = video.transcript[:TRANSCRIPT_TRUNCATE]
    try:
        resp = ctx.client.messages.create(
            model=MAP_MODEL,
            max_tokens=4000,  # thinking + reply share this budget
            messages=[{"role": "user", "content": _analysis_user_content(video, transcript)}],
        )
        text = response_text(resp)
    except Exception as e:
        raise _classify_llm_error(e, "analyze") from e
    parsed = parse_analysis(text)
    if parsed is None:
        raise JobError("analyze", "transient", "model reply is missing a valid NAME/CATEGORY/LANGUAGE trailer",
                       detail={"reply_tail": text[-200:]})
    return parsed


def _legacy_overrides(video_id: str, result: dict) -> None:
    """Older versions cached the R2 name/category per ID (<id>.name.json / .category.json).
    Keep honouring them so a re-processed video lands on the SAME R2 key (no duplicates)."""
    for fname, field_, ok in (("name", "name", bool), ("category", "category", _valid_category)):
        try:
            val = json.loads((CACHE_DIR / f"{video_id}.{fname}.json").read_text()).get(field_, "")
        except Exception:
            continue
        if val and ok(val):
            result[field_] = val


def stage_analyze(ctx: "RunCtx", res: "JobResult", video: Video) -> dict:
    cache_file = CACHE_DIR / f"{video.video_id}.analysis.json"
    try:
        cached = json.loads(cache_file.read_text())
        if (cached.get("model") == MAP_MODEL and cached.get("name") and cached.get("summary")
                and _valid_category(cached.get("category"))
                and not (cached.get("skip") and ctx.refresh_errors)):  # --retry-deferred re-asks the model
            return cached
    except Exception:
        pass  # missing / corrupt / stale cache -> regenerate
    result = run_stage(ctx, res, "analyze", lambda attempt: _analyze_once(ctx, video))
    _legacy_overrides(video.video_id, result)
    _atomic_write(cache_file, json.dumps(
        {**_video_meta(video), "model": MAP_MODEL, **result}, indent=2, ensure_ascii=False))
    return result


# ---------- Job pipeline: output files ----------

def build_markdown(video: Video, summary: str, detailed: str, analysis: dict) -> str:
    """Self-contained report: YAML front matter, metadata, summary, full transcript.
    Playlists are deliberately NOT in the front matter — they change over time and live
    in the .meta.json sidecar (updated in place when a video joins another playlist)."""
    duration_str = f"{video.duration // 60}m {video.duration % 60}s" if video.duration else "unknown"
    fmt = "Short" if video.is_short else "Video"
    front = {
        "video_id": video.video_id,
        "title": video.title,
        "channel": video.channel,
        "url": video_url(video),
        "category": analysis["category"],
        "language": analysis["language"],
        "upload_date": video.upload_date,
        "duration_seconds": video.duration,
        "generated": date.today().isoformat(),
    }
    parts = ["---"] + [f"{k}: {json.dumps(v, ensure_ascii=False)}" for k, v in front.items()] + ["---", ""]
    parts += [
        f"# {video.title or video.video_id}",
        "",
        f"**URL:** {video_url(video)}  ",
        f"**Type:** {fmt}  ",
        f"**Duration:** {duration_str}  ",
        f"**Uploaded:** {video.upload_date or 'unknown'}  ",
        f"**GeneratedDate:** {date.today().isoformat()}",
        "",
        "## Summary",
        "",
        f"{summary}\n\n{detailed}" if detailed else summary,
        "",
        "## Transcript",
        "",
        video.transcript,
        "",
    ]
    return "\n".join(parts)


def build_sidecar(ctx: "RunCtx", video: Video, analysis: dict, key: str, playlists: list, detailed: bool) -> dict:
    """The per-video metadata record (<ID>_<Name>.meta.json, next to the .md and in R2).
    This is the contract for the future UI / search index — bump SCHEMA_VERSION on changes."""
    summary = analysis["summary"]
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": "video",
        "video_id": video.video_id,
        "url": video_url(video),
        "title": video.title,
        "channel": video.channel,
        "channel_id": video.channel_id,
        "channel_title": video.channel_title,
        "upload_date": video.upload_date,
        "published_at": video.published_at,
        "duration_seconds": video.duration,
        "is_short": video.is_short,
        "language": analysis["language"],
        "audio_language": video.audio_language,
        "transcript_language": video.transcript_language,
        "transcript_kind": video.transcript_kind,
        "transcript_chars": len(video.transcript),
        "category": analysis["category"],
        "friendly_name": analysis["name"],
        "thesis": _extract_field(summary, "THESIS"),
        "topics": _extract_topics(summary),
        "playlists": playlists,
        "r2_key": key,
        "r2_meta_key": key[:-3] + ".meta.json",
        "models": {"summary": MAP_MODEL, "detailed": ctx.detailed_model if detailed else ""},
        "generated_at": _now_iso(),
    }

# ---------- Job pipeline: ledger (state/ledger.jsonl) ----------

def merge_playlists(old: list, new: list) -> list:
    """Union of two playlist-membership lists keyed by playlist name; non-empty fields
    from `new` win (the CSV being read is the current truth)."""
    by_name: dict[str, dict] = {}
    for p in list(old or []) + list(new or []):
        cur = by_name.setdefault(p["name"], {"name": p["name"], "id": "", "visibility": "", "added_at": ""})
        cur.update({k: v for k, v in p.items() if v})
    return list(by_name.values())


class Ledger:
    """Append-only JSONL record of every video's last outcome (done / deferred / failed).
    It makes runs resumable and idempotent: re-run the same command and finished videos
    are skipped. Last line per video wins; a torn last line (crash) is ignored."""

    def __init__(self, state_dir: Path):
        self.path = state_dir / "ledger.jsonl"
        self._lock = threading.Lock()
        self.entries: dict[str, dict] = {}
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
            log(f"[ledger] ignored {bad} unreadable line(s) in {self.path}")
        if lines > 2 * len(self.entries) + 100:
            self._rewrite()

    def _rewrite(self) -> None:
        text = "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in self.entries.values())
        _atomic_write(self.path, text)

    def _append(self, rec: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def get(self, video_id: str) -> dict | None:
        return self.entries.get(video_id)

    def record(self, video_id: str, rec: dict) -> None:
        with self._lock:
            prev = self.entries.get(video_id) or {}
            rec = {**rec, "video_id": video_id, "updated_at": _now_iso()}
            rec["first_seen_run"] = prev.get("first_seen_run") or rec.get("run_id", "")
            if rec.get("status") == "failed":
                same_run = prev.get("status") == "failed" and prev.get("run_id") == rec.get("run_id")
                rec["fail_runs"] = int(prev.get("fail_runs", 0)) + (0 if same_run else 1)
            else:
                rec["fail_runs"] = 0
            self.entries[video_id] = rec
            self._append(rec)

    def set_playlists(self, video_id: str, playlists: list) -> None:
        with self._lock:
            rec = self.entries.get(video_id)
            if rec is None:
                return
            rec["playlists"] = playlists
            rec["updated_at"] = _now_iso()
            self._append(rec)


# ---------- Job pipeline: inputs ----------

@dataclass
class Job:
    video_id: str
    is_short_hint: bool = False
    playlists: list = field(default_factory=list)  # [{name, id, visibility, added_at}]


def _norm_name(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def load_playlist_catalog(path: Path) -> dict[str, dict]:
    """Google Takeout playlists.csv -> {normalized title: {id, title, visibility, ...}}.
    Column names are matched tolerantly; a missing/odd file just means filename-only names."""
    catalog: dict[str, dict] = {}
    try:
        with path.open(newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                title = (row.get("Playlist Title (Original)") or row.get("Playlist Title") or "").strip()
                if not title:
                    continue
                catalog[_norm_name(title)] = {
                    "id": (row.get("Playlist ID") or "").strip(),
                    "title": title,
                    "visibility": (row.get("Playlist Visibility") or "").strip(),
                    "created": (row.get("Playlist Create Timestamp") or "").strip(),
                    "updated": (row.get("Playlist Update Timestamp") or "").strip(),
                }
    except OSError as e:
        log(f"[input] could not read {path} ({e}); using filenames as playlist names")
    return catalog


def _playlist_entry(name: str, catalog: dict, added_at: str = "") -> dict:
    info = catalog.get(_norm_name(name), {})
    return {"name": info.get("title") or name, "id": info.get("id", ""),
            "visibility": info.get("visibility", ""), "added_at": added_at}


def _add_job(jobs: dict[str, Job], video_id: str, short_hint: bool, playlists: list) -> None:
    job = jobs.get(video_id)
    if job is None:
        jobs[video_id] = Job(video_id, short_hint, merge_playlists([], playlists))
    else:  # same video in several playlists -> one job, many memberships
        job.is_short_hint = job.is_short_hint or short_hint
        job.playlists = merge_playlists(job.playlists, playlists)


def _read_text_tokens(text: str, jobs: dict, bad: list, playlists: list) -> None:
    for line in text.splitlines():
        line = re.sub(r"(^|\s)#.*$", "", line).strip()  # '#' starts a comment
        for tok in re.split(r"[,\s;]+", line):
            if not tok:
                continue
            m = extract_video_id(tok)
            if m:
                _add_job(jobs, m[0], m[1], playlists)
            else:
                bad.append(tok)


def _read_csv_input(path: Path, catalog: dict, jobs: dict, bad: list, default_playlist: str) -> None:
    """A '<playlist>-videos.csv' (Takeout: 'Video ID', 'Playlist Video Creation Timestamp')
    or any CSV with a 'Video ID' column (e.g. state/failed.csv, which may add 'Playlists')."""
    pname = re.sub(r"-videos$", "", path.stem, flags=re.I) if path.stem.lower().endswith("-videos") else default_playlist
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        cols = {(c or "").strip().lower(): c for c in (reader.fieldnames or [])}
        id_col = next((cols[k] for k in ("video id", "video_id", "videoid", "id") if k in cols), None)
        if id_col is None:  # no recognisable header: treat as a plain list
            f.seek(0)
            _read_text_tokens(f.read(), jobs, bad, [_playlist_entry(pname, catalog)] if pname else [])
            return
        ts_col = next((cols[k] for k in cols if "timestamp" in k), None)
        pl_col = cols.get("playlists")
        for row in reader:
            tok = (row.get(id_col) or "").strip()
            if len(tok) > 1 and tok[0] == "'" and tok[1] in _CSV_FORMULA_PREFIXES:
                tok = tok[1:]
            if not tok:
                continue
            m = extract_video_id(tok)
            if not m:
                bad.append(tok)
                continue
            pls = [_playlist_entry(pname, catalog, (row.get(ts_col) or "").strip() if ts_col else "")] if pname else []
            if pl_col:
                pls += [_playlist_entry(n.strip(), catalog) for n in (row.get(pl_col) or "").split("|") if n.strip()]
            _add_job(jobs, m[0], m[1], pls)


def read_inputs(source: str, *, catalog_path: str = "", only: str = "", default_playlist: str = "") -> tuple[dict, list]:
    """Turn a directory of playlist CSVs, a CSV, a text file or an inline comma list
    into {video_id: Job}, de-duplicated across playlists. Returns (jobs, unrecognised tokens)."""
    jobs: dict[str, Job] = {}
    bad: list[str] = []
    p = Path(source)
    wanted = {_norm_name(x) for x in only.split(",") if x.strip()}

    if p.is_dir() or (p.is_file() and p.suffix.lower() == ".csv"):
        base = p if p.is_dir() else p.parent
        cat_file = Path(catalog_path) if catalog_path else base / "playlists.csv"
        catalog = load_playlist_catalog(cat_file) if cat_file.exists() else {}
        files = sorted(p.glob("*-videos.csv"), key=lambda x: x.name.lower()) if p.is_dir() else [p]
        if not files:
            sys.exit(f"No '*-videos.csv' files found in {p}")
        matched: set[str] = set()
        for fp in files:
            pname = re.sub(r"-videos$", "", fp.stem, flags=re.I)
            if wanted and fp.stem.lower().endswith("-videos"):
                n = _norm_name(_playlist_entry(pname, catalog)["name"])
                if n not in wanted and _norm_name(pname) not in wanted:
                    continue
                matched |= {n, _norm_name(pname)} & wanted
            _read_csv_input(fp, catalog, jobs, bad, default_playlist)
        if wanted - matched:
            log(f"[input] --only-playlists: no playlist file matched: {', '.join(sorted(wanted - matched))}")
        return jobs, bad

    pls = [{"name": default_playlist, "id": "", "visibility": "", "added_at": ""}] if default_playlist else []
    if p.is_file():
        _read_text_tokens(p.read_text(encoding="utf-8-sig"), jobs, bad, pls)
    else:  # inline list: "id1,id2,https://youtu.be/id3"
        _read_text_tokens(source, jobs, bad, pls)
    return jobs, bad


def looks_like_batch(arg: str) -> bool:
    """Positional argument that should run in batch mode: an existing file/directory,
    or a comma-separated list of video IDs/URLs."""
    if not arg:
        return False
    if Path(arg).exists():
        return True
    parts = [t for t in re.split(r"[,\s]+", arg.strip()) if t]
    # >1 entries and at least one is a video ref (a typo'd entry is reported, not mistaken for a channel URL)
    return len(parts) > 1 and any(extract_video_id(t) for t in parts)

# ---------- Job pipeline: one video, end to end ----------

@dataclass
class JobResult:
    video_id: str
    status: str = "pending"   # done | deferred | failed | not_run
    stage: str = ""           # stage that failed / deferred the job
    reason: str = ""          # deferred reason code (no_captions, no_english_track, ...) or abort reason
    error: str = ""
    error_kind: str = ""      # transient | permanent | bug
    retries: int = 0
    key: str = ""
    uploaded: bool = False
    title: str = ""
    channel: str = ""
    url: str = ""
    duration: int = 0
    playlists: list = field(default_factory=list)
    detail: dict = field(default_factory=dict)
    proxy_kb: float = 0.0


class RunCtx:
    """Everything the worker threads share for one run."""

    def __init__(self, *, run_id, client, limiter, breaker, ledger, max_attempts, detailed,
                 detailed_model, meta, api_missing, ytdlp_proxy, refresh_errors, r2):
        self.run_id, self.client, self.limiter, self.breaker = run_id, client, limiter, breaker
        self.ledger, self.max_attempts = ledger, max_attempts
        self.detailed, self.detailed_model = detailed, detailed_model
        self.meta, self.api_missing, self.ytdlp_proxy = meta, api_missing, ytdlp_proxy
        self.refresh_errors, self.r2 = refresh_errors, r2
        self.abort = threading.Event()
        self.abort_reason = ""
        self._lock = threading.Lock()

    def stop(self, reason: str, message: str = "") -> None:
        with self._lock:
            if self.abort.is_set():
                return
            self.abort_reason = reason
            self.abort.set()
        log(f"[stop] {message or reason}")

    def check_abort(self) -> None:
        if self.abort.is_set():
            raise RunAbort(self.abort_reason or "aborted")


def run_stage(ctx: RunCtx, res: JobResult, stage: str, fn, max_attempts: int | None = None):
    """Run fn(attempt) with retries for transient JobErrors (exponential backoff + jitter).
    Permanent errors, and transient ones after the last attempt, propagate."""
    max_attempts = max_attempts or ctx.max_attempts
    for attempt in range(1, max_attempts + 1):
        ctx.check_abort()
        try:
            return fn(attempt)
        except JobError as e:
            if e.block:
                ctx.breaker.blocked()
            if e.kind != "transient" or attempt == max_attempts:
                raise
            res.retries += 1
            delay = min((BLOCK_RETRY_SLEEP if e.block else RETRY_BASE_SLEEP) * 2 ** (attempt - 1), 60.0)
            delay += random.uniform(0, 1)
            log(f"[retry] {res.video_id} {stage} attempt {attempt}/{max_attempts} failed ({e}); retrying in {delay:.0f}s")
            if ctx.abort.wait(delay):
                ctx.check_abort()
    raise AssertionError("unreachable")


def stage_meta(ctx: RunCtx, job: Job, res: JobResult) -> Video:
    cached = ctx.meta.get(job.video_id)
    if cached is not None:
        video = replace(cached)
    elif job.video_id in ctx.api_missing:
        raise JobError("meta", "permanent",
                       "not returned by the YouTube Data API (private, deleted or invalid ID)",
                       reason="unavailable")
    else:
        def once(attempt):
            ctx.breaker.gate()
            ctx.limiter.wait()
            v = _ytdlp_metadata(job.video_id, ctx.ytdlp_proxy)
            ctx.breaker.success()
            return v
        video = run_stage(ctx, res, "meta", once)
    video.is_short = video.is_short or job.is_short_hint
    return video


def stage_transcript(ctx: RunCtx, res: JobResult, video: Video) -> None:
    touched: list[int] = []  # set when a real YouTube request happened (not a cache hit)

    def before() -> None:
        ctx.breaker.gate()
        ctx.limiter.wait()
        touched.append(1)

    def once(attempt):
        touched.clear()
        fetch_transcript_job(video, attempt, ctx.refresh_errors, before)
        if touched:
            ctx.breaker.success()

    try:
        run_stage(ctx, res, "transcript", once)
    finally:
        res.proxy_kb = round(video.proxy_bytes / 1024, 1)


def stage_detailed(ctx: RunCtx, res: JobResult, video: Video) -> str:
    def once(attempt):
        video.error = ""
        out = detailed_summary_one(ctx.client, video, ctx.detailed_model)  # retries internally
        if not out:
            raise JobError("detailed", "transient", video.error or "detailed summary failed")
        return out
    return run_stage(ctx, res, "detailed", once, max_attempts=1)


def stage_store(ctx: RunCtx, res: JobResult, video: Video, analysis: dict, detailed: str) -> None:
    """Write the local mirror (md + sidecar) first, then upload the same bytes to R2."""
    key = build_key(video.video_id, analysis["name"], analysis["category"], video.channel or video.channel_title)
    sidecar = build_sidecar(ctx, video, analysis, key, res.playlists, bool(detailed))
    meta_key = sidecar["r2_meta_key"]
    md = build_markdown(video, analysis["summary"], detailed, analysis)
    meta_text = json.dumps(sidecar, indent=2, ensure_ascii=False)
    prev_key = (ctx.ledger.get(video.video_id) or {}).get("key", "")
    if prev_key and prev_key != key:
        log(f"[warn] {video.video_id}: key changed ({prev_key} -> {key}); the old object is not removed from R2")
    try:
        _atomic_write(mirror_path(key), md)
        _atomic_write(mirror_path(meta_key), meta_text)
    except OSError as e:
        raise JobError("write", "transient", f"{type(e).__name__}: {e}"[:200])
    res.key = key
    if ctx.r2:
        def upload(attempt):
            r2_put(ctx.r2, key, md.encode("utf-8"), "text/markdown; charset=utf-8")
            r2_put(ctx.r2, meta_key, meta_text.encode("utf-8"), "application/json; charset=utf-8")
        run_stage(ctx, res, "upload", upload)
        res.uploaded = True


def process_job(ctx: RunCtx, job: Job, res: JobResult) -> None:
    video = stage_meta(ctx, job, res)
    res.title, res.channel, res.url, res.duration = video.title, video.channel, video_url(video), video.duration
    stage_transcript(ctx, res, video)
    if len(video.transcript) < MIN_TRANSCRIPT_CHARS:
        raise JobError("transcript", "permanent", f"transcript too short ({len(video.transcript)} chars)",
                       reason="too_short", detail={"tracks": video.tracks})
    analysis = stage_analyze(ctx, res, video)
    if analysis["skip"]:
        raise JobError("analyze", "permanent", "model judged the transcript too short or off-topic (SKIP)",
                       reason="model_skip", detail={"tracks": video.tracks})
    detailed = stage_detailed(ctx, res, video) if ctx.detailed else ""
    stage_store(ctx, res, video, analysis, detailed)


def _ledger_rec(res: JobResult, run_id: str) -> dict:
    return {
        "status": res.status, "stage": res.stage, "reason": res.reason, "error_kind": res.error_kind,
        "error": res.error, "retries": res.retries, "key": res.key, "uploaded": res.uploaded,
        "title": res.title, "channel": res.channel, "url": res.url, "duration": res.duration,
        "playlists": res.playlists, "detail": res.detail, "run_id": run_id,
    }


def process_job_safe(ctx: RunCtx, job: Job) -> JobResult:
    """Run one job and turn every outcome into a JobResult + ledger entry. Never raises."""
    res = JobResult(video_id=job.video_id)
    prev = ctx.ledger.get(job.video_id) or {}
    res.playlists = merge_playlists(prev.get("playlists", []), job.playlists)
    try:
        ctx.check_abort()
        process_job(ctx, job, res)
        res.status = "done"
    except JobError as e:
        res.stage, res.reason, res.error, res.error_kind = e.stage, e.reason, str(e), e.kind
        res.detail.update(e.detail)
        res.status = "deferred" if e.kind == "permanent" else "failed"
    except RunAbort as e:  # not recorded in the ledger: the video simply stays pending
        ctx.stop(e.reason, str(e))
        res.status, res.reason, res.error = "not_run", e.reason, str(e)
    except Exception as e:  # a bug, not a YouTube/API problem — keep the run going, record it
        res.status, res.error_kind = "failed", "bug"
        res.stage = res.stage or "unexpected"
        res.error = f"{type(e).__name__}: {e}"[:300]
        log(f"[bug] {job.video_id}: {traceback.format_exc().strip().splitlines()[-3:]}")
    finally:
        if PROXY_METER is not None:
            PROXY_METER.save()
    if res.status in ("done", "deferred", "failed"):
        ctx.ledger.record(job.video_id, _ledger_rec(res, ctx.run_id))
    if res.status in ("deferred", "failed"):
        log(f"[{res.status}] {job.video_id} {res.reason or res.stage}: {res.error[:120]}"
            + (f" — {res.title[:50]}" if res.title else ""))
    return res


def run_jobs(ctx: RunCtx, todo: list[Job], workers: int, retry_rounds: int, retry_cooldown: float) -> dict[str, JobResult]:
    """Process jobs on a thread pool. YouTube requests are serialised by the global rate
    limiter; Claude calls and uploads run in parallel. After the main pass, transient
    failures get `retry_rounds` more passes after a cool-down."""
    results: dict[str, JobResult] = {}

    def execute(batch: list[Job]) -> None:
        streak = 0
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futs = {pool.submit(process_job_safe, ctx, j): j for j in batch}
            bar = tqdm(total=len(futs), desc="videos")
            try:
                for fut in as_completed(futs):
                    res = fut.result()
                    results[res.video_id] = res
                    bar.update(1)
                    if res.status == "failed":
                        streak += 1
                        if streak >= MAX_FAIL_STREAK:
                            ctx.stop("too_many_failures",
                                     f"{streak} jobs failed in a row — something systemic is wrong; stopping")
                    elif res.status in ("done", "deferred"):
                        streak = 0
            except KeyboardInterrupt:
                ctx.stop("interrupted", "Ctrl-C — finishing in-flight videos, then stopping")
                for f in futs:
                    f.cancel()
            finally:
                bar.close()
        for j in batch:
            results.setdefault(j.video_id, JobResult(video_id=j.video_id, status="not_run", reason=ctx.abort_reason))

    execute(todo)
    for rnd in range(1, retry_rounds + 1):
        if ctx.abort.is_set():
            break
        redo = [j for j in todo if results[j.video_id].status == "failed"
                and results[j.video_id].error_kind == "transient"]
        if not redo:
            break
        log(f"[retry-round {rnd}/{retry_rounds}] {len(redo)} failed job(s); cooling down {retry_cooldown:.0f}s")
        if ctx.abort.wait(retry_cooldown):
            break
        execute(redo)
    return results

# ---------- Job pipeline: run artifacts (summary, failed, deferred, index) ----------

def _langs(tracks: list) -> str:
    return ", ".join(f"{t.get('language_code', '?')}({'auto' if t.get('is_generated') else 'manual'})"
                     for t in tracks or [])


def _pl_names(playlists: list) -> str:
    return "|".join(p["name"] for p in playlists or [])


_CSV_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")


def _csv_safe(value):
    """Prefix spreadsheet-formula-triggering text cells with a single quote."""
    if isinstance(value, str) and value.startswith(_CSV_FORMULA_PREFIXES):
        return "'" + value
    return value


def _csv_row(values) -> list:
    return [_csv_safe(v) for v in values]


def write_deferred_files(ledger: Ledger) -> int:
    """state/deferred.jsonl + deferred.csv — every video whose latest outcome is a
    permanent non-success, rebuilt from the ledger. The CSV has a 'Video ID' column, so
    it can be fed straight back: --input state/deferred.csv --retry-deferred."""
    rows = sorted((e for e in ledger.entries.values() if e.get("status") == "deferred"),
                  key=lambda e: (e.get("reason", ""), e["video_id"]))
    _atomic_write(STATE_DIR / "deferred.jsonl",
                  "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in rows))
    with (STATE_DIR / "deferred.csv.tmp").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Video ID", "Reason", "Title", "Channel", "Duration (s)", "Available Captions",
                    "Playlists", "Error", "First Seen Run", "URL"])
        for e in rows:
            w.writerow(_csv_row([e["video_id"], e.get("reason", ""), e.get("title", ""), e.get("channel", ""),
                                 e.get("duration", 0), _langs(e.get("detail", {}).get("tracks")),
                                 _pl_names(e.get("playlists")), e.get("error", ""), e.get("first_seen_run", ""),
                                 e.get("url", "")]))
    os.replace(STATE_DIR / "deferred.csv.tmp", STATE_DIR / "deferred.csv")
    return len(rows)


def write_index() -> int:
    """state/index.jsonl — every sidecar under the mirror, one JSON object per line.
    Rebuilt from the .meta.json files (the source of truth) on every run."""
    rows = []
    for p in sorted(OUT_ROOT.rglob("*.meta.json")):
        try:
            rows.append(json.loads(p.read_text(encoding="utf-8")))
        except Exception:
            log(f"[index] skipping unreadable {p}")
    _atomic_write(STATE_DIR / "index.jsonl", "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows))
    return len(rows)


def write_run_artifacts(run_dir: Path, summary: dict, results: list[JobResult]) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    _atomic_write(run_dir / "summary.json", json.dumps(summary, indent=2, ensure_ascii=False))
    with (run_dir / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["video_id", "status", "stage", "reason", "retries", "uploaded", "r2_key", "title",
                    "channel", "duration_s", "playlists", "proxy_kb_est", "error", "url"])
        for r in results:
            w.writerow(_csv_row([r.video_id, r.status, r.stage, r.reason, r.retries, r.uploaded, r.key, r.title,
                                 r.channel, r.duration, _pl_names(r.playlists), r.proxy_kb, r.error, r.url]))
    with (run_dir / "failed.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Video ID", "Playlists", "Stage", "Error"])
        for r in results:
            if r.status == "failed":
                w.writerow(_csv_row([r.video_id, _pl_names(r.playlists), r.stage, r.error]))


def _refresh_done_playlists(entry: dict, playlists: list, r2_cfg) -> bool:
    """A finished video was found in another playlist: update its sidecar (local + R2)."""
    key = entry.get("key", "")
    if not key.endswith(".md"):
        return False
    meta_key = key[:-3] + ".meta.json"
    path = mirror_path(meta_key)
    try:
        meta = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False
    meta["playlists"] = playlists
    text = json.dumps(meta, indent=2, ensure_ascii=False)
    _atomic_write(path, text)
    if r2_cfg and entry.get("uploaded"):
        try:
            r2_put(r2_cfg, meta_key, text.encode("utf-8"), "application/json; charset=utf-8")
        except (JobError, RunAbort) as e:
            log(f"[playlists] sidecar for {entry['video_id']} updated locally, R2 upload failed ({e})")
    return True


def _print_hints(results: list[JobResult]) -> None:
    blocked = [r for r in results if r.status == "failed" and ("IpBlocked" in r.error or "RequestBlocked" in r.error
                                                                or _has_429(r.error) or "RetryError" in r.error)]
    if not blocked:
        return
    if not _webshare_configured():
        print("[hint] YouTube blocked/rate-limited your IP. Set WEBSHARE_PROXY_USERNAME/PASSWORD in .env "
              "(rotating residential) or slow down with --delay 3 --workers 2.")
    elif PROXY_MODE != "always":
        print("[hint] blocks seen while --proxy-mode is not 'always'; use --proxy-mode always.")
    else:
        print("[hint] blocks even through the proxy: raise --delay, lower --workers, and re-run "
              "(`--retry-failed`); nothing already finished is repeated.")


def run_batch(args, jobs: dict[str, Job], *, single: bool = False) -> int:
    """Plan, throttle, process and report a set of videos. Returns a process exit code:
    0 ok, 1 some videos failed, 2 the run was aborted."""
    started = datetime.now(timezone.utc)
    run_id = started.strftime("%Y%m%dT%H%M%S") + "-" + os.urandom(2).hex()  # sortable, unique even within a second
    ledger = Ledger(STATE_DIR)

    if not jobs:  # --retry-failed / --retry-deferred without an input: work from the ledger
        wanted = {s for s, on in (("failed", args.retry_failed), ("deferred", args.retry_deferred)) if on}
        jobs = {vid: Job(vid, False, e.get("playlists", []))
                for vid, e in ledger.entries.items() if e.get("status") in wanted}
        if not jobs:
            print(f"[plan] nothing in the ledger with status {'/'.join(sorted(wanted))}")
            return 0

    # --- plan: what needs doing, given what earlier runs already finished
    force = args.force or single
    todo, skip_done, skip_deferred, stuck = [], [], [], []
    for j in jobs.values():
        e = ledger.get(j.video_id) or {}
        st = e.get("status")
        if not force:
            if st == "done":
                skip_done.append(j)
                continue
            if st == "deferred" and not args.retry_deferred:
                skip_deferred.append(j)
                continue
            if st == "failed" and int(e.get("fail_runs", 0)) >= MAX_FAILED_RUNS and not args.retry_failed:
                stuck.append(j)
                continue
        todo.append(j)
    todo.sort(key=lambda j: 0 if (ledger.get(j.video_id) or {}).get("status") == "failed" else 1)
    left_for_later = 0
    if args.max_new and len(todo) > args.max_new:
        left_for_later = len(todo) - args.max_new
        todo = todo[: args.max_new]
    print(f"[plan] {len(jobs):,} unique video(s) · skipping {len(skip_done):,} done, "
          f"{len(skip_deferred):,} deferred, {len(stuck):,} failed {MAX_FAILED_RUNS}+ runs · "
          f"processing {len(todo):,}" + (f" ({left_for_later:,} left for later runs)" if left_for_later else ""))
    if stuck:
        print(f"[plan] {len(stuck)} video(s) failed in {MAX_FAILED_RUNS}+ runs and are parked; "
              f"look at state/ledger.jsonl, then --retry-failed to try them again")
    if args.dry_run:
        for j in todo[:10]:
            print(f"        {j.video_id}  {_pl_names(j.playlists)}")
        if len(todo) > 10:
            print(f"        ... and {len(todo) - 10:,} more")
        print("[dry-run] nothing was fetched, written or uploaded")
        return 0
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    OUT_ROOT.mkdir(parents=True, exist_ok=True)

    r2_cfg, r2_missing = r2_settings()
    if r2_cfg and r2_missing:
        print("[r2] upload skipped - missing in .env: " + ", ".join(f"R2_{k}" for k in r2_missing))
        r2_cfg = None

    # --- bring finished/deferred videos' playlist memberships up to date (no re-processing)
    changed = 0
    for j in skip_done + skip_deferred + stuck:
        e = ledger.get(j.video_id) or {}
        merged = merge_playlists(e.get("playlists", []), j.playlists)
        if merged != merge_playlists([], e.get("playlists", [])):
            if e.get("status") == "done":
                _refresh_done_playlists(e, merged, r2_cfg)
            ledger.set_playlists(j.video_id, merged)
            changed += 1
    if changed:
        print(f"[playlists] updated playlist membership of {changed} already-processed video(s)")

    # --- preflight: say what this run will use
    api_key = os.environ.get("YOUTUBE_API_KEY", "").strip()
    meta_desc = "YouTube Data API" if api_key else "yt-dlp direct (set YOUTUBE_API_KEY for faster, safer metadata)"
    if not _webshare_configured():
        tr_desc = "DIRECT from your IP (no WEBSHARE_* credentials)"
    elif PROXY_MODE == "never":
        tr_desc = "direct (--proxy-mode never)"
    else:
        tr_desc = f"Webshare proxy, mode {PROXY_MODE}"
    print(f"[run] {run_id} · metadata: {meta_desc} · transcripts: {tr_desc}"
          f" · R2: {'upload to ' + r2_cfg['BUCKET'] if r2_cfg else 'local only'}"
          f" · analysis: {'Haiku + Sonnet detailed' if args.detailed else 'Haiku only'}")
    if not todo:
        write_deferred_files(ledger)
        write_index()
        print("[done] nothing to process")
        return 0

    meta, api_missing = ({}, set())
    if api_key:
        meta, api_missing = prefetch_metadata([j.video_id for j in todo], api_key)

    ctx = RunCtx(
        run_id=run_id, client=make_client(),
        limiter=RateLimiter(args.delay, args.jitter), breaker=CircuitBreaker(),
        ledger=ledger, max_attempts=max(1, args.max_attempts), detailed=args.detailed,
        detailed_model=REDUCE_MODEL if args.reduce_model == "opus" else REDUCE_MODEL_CHEAP,
        meta=meta, api_missing=api_missing,
        ytdlp_proxy=_ytdlp_proxy_url() if args.ytdlp_proxy else "",
        refresh_errors=bool(args.retry_deferred or force), r2=r2_cfg,
    )
    results = run_jobs(ctx, todo, args.workers, args.retry_rounds, args.retry_cooldown)

    # --- report
    ordered = [results[j.video_id] for j in todo]
    counts = {s: sum(1 for r in ordered if r.status == s) for s in ("done", "deferred", "failed", "not_run")}
    deferred_total = write_deferred_files(ledger)
    indexed = write_index()
    if PROXY_METER is not None:
        PROXY_METER.save()
    run_dir = STATE_DIR / "runs" / run_id
    summary = {
        "run_id": run_id,
        "started_at": started.isoformat(timespec="seconds"),
        "finished_at": _now_iso(),
        "stopped_reason": ctx.abort_reason,
        "settings": {
            "delay": args.delay, "jitter": args.jitter, "workers": args.workers,
            "max_attempts": args.max_attempts, "retry_rounds": args.retry_rounds,
            "proxy_mode": PROXY_MODE, "detailed": bool(args.detailed), "max_new": args.max_new,
            "metadata_source": "youtube_data_api" if api_key else "yt-dlp",
            "r2_upload": bool(r2_cfg), "out_root": str(OUT_ROOT),
        },
        "counts": counts,
        "skipped": {"done": len(skip_done), "deferred": len(skip_deferred),
                    "parked_failed": len(stuck), "left_for_later": left_for_later},
        "proxy_estimate": {
            "run_bytes": PROXY_METER.run_bytes if PROXY_METER else 0,
            "month_bytes": PROXY_METER.month_bytes if PROXY_METER else 0,
            "budget_bytes": PROXY_METER.budget if PROXY_METER else 0,
        },
        "uploaded_keys": [r.key for r in ordered if r.uploaded],
        "items": [asdict(r) for r in ordered],
    }
    write_run_artifacts(run_dir, summary, ordered)

    print(f"\n[run] done {counts['done']} · deferred {counts['deferred']} · failed {counts['failed']} · "
          f"not run {counts['not_run']}"
          + (f" · stopped: {ctx.abort_reason}" if ctx.abort_reason else ""))
    deferred_now = Counter(r.reason for r in ordered if r.status == "deferred")
    if deferred_now:
        print(f"[run] deferred this run: {dict(deferred_now)}  (all {deferred_total} in {STATE_DIR}/deferred.csv)")
    if PROXY_METER is not None and PROXY_METER.run_bytes:
        print(f"[proxy] est. {PROXY_METER.run_bytes / 1048576:.1f} MB this run · "
              f"{PROXY_METER.month_bytes / 1048576:.1f} MB this month"
              + (f" of {PROXY_METER.budget / 1048576:.0f} MB budget" if PROXY_METER.budget else "")
              + " (estimate — compare with the Webshare dashboard)")
    print(f"[run] files: {OUT_ROOT}/ · summary: {run_dir}/summary.csv · index: {indexed} sidecar(s) in {STATE_DIR}/index.jsonl")
    if counts["failed"]:
        print(f"[run] failures: {run_dir}/failed.csv  (retry with: python tubelens.py --retry-failed)")
    _print_hints(ordered)

    if single:
        r = ordered[0]
        if r.status == "done":
            if args.output:
                shutil.copyfile(mirror_path(r.key), args.output)
                print(f"\n[done] wrote {mirror_path(r.key)} (copy: {args.output})")
            else:
                print(f"\n[done] wrote {mirror_path(r.key)}")
        else:
            print(f"\n[{r.status}] {r.reason or r.stage}: {r.error}")
    if ctx.abort_reason:
        return 2
    return 1 if counts["failed"] else 0


def _channel_handle(channel_url: str) -> str:
    """Extract a filesystem-safe handle from a channel URL.

    e.g. https://www.youtube.com/@hubermanlab/videos -> 'hubermanlab'
         https://www.youtube.com/c/SomeChannel       -> 'SomeChannel'
    Falls back to 'channel' if nothing sensible can be parsed.
    """
    cleaned = re.sub(r"[?#].*$", "", channel_url.rstrip("/"))
    cleaned = cleaned.removesuffix("/videos").removesuffix("/shorts")
    handle = cleaned.rsplit("/", 1)[-1] or "channel"
    handle = handle.lstrip("@") or "channel"
    return re.sub(r"[^A-Za-z0-9_.-]", "_", handle)


def _derive_output_path(
    channel_url: str,
    explicit: str | None,
    processed_count: int,
    limit_arg: int,
) -> Path:
    """Default output filename: <handle>_top<N>_result.md (or _all_ if --limit 0).

    Uses the actual processed count for accuracy. Uses 'all' only when the user
    explicitly opted into the full channel with --limit 0, so users can tell
    "I asked for everything" runs apart from "the channel happens to be small."

    Examples:
        @chamath (4 vids, default limit=20)  -> chamath_top4_result.md
        @hubermanlab --limit 50              -> hubermanlab_top50_result.md
        @hubermanlab --limit 0  (300 videos) -> hubermanlab_all_result.md
        @chamath --limit 0      (4 videos)   -> chamath_all_result.md
    """
    if explicit:
        return Path(explicit)

    handle = _channel_handle(channel_url)

    # 'all' only when the user explicitly asked for the full channel (--limit 0).
    # Otherwise reflect what was actually processed.
    scope = "all" if limit_arg == 0 else f"top{processed_count}"
    return Path(f"{handle}_{scope}_result.md")


# ---------- main ----------

def main():
    ap = argparse.ArgumentParser(
        description="tubelens — Stop watching YouTube. Start querying it.",
    )
    ap.add_argument(
        "channel_url",
        metavar="URL_OR_ID",
        nargs="?",
        default=None,
        help="Channel URL (e.g. https://www.youtube.com/@channelname) for full-channel "
             "synthesis, OR a video URL / 11-char video ID to summarize a single video, "
             "OR a comma-separated list / file / directory of video IDs (batch mode; same as --input).",
    )
    ap.add_argument(
        "--limit",
        type=int,
        default=20,
        help="cap number of videos to process (default: 20). Use --limit 0 for the full channel.",
    )
    # Shorts off by default. Users opt in with --include-shorts.
    shorts_group = ap.add_mutually_exclusive_group()
    shorts_group.add_argument(
        "--skip-shorts",
        dest="skip_shorts",
        action="store_true",
        default=True,
        help="ignore the /shorts tab (default)",
    )
    shorts_group.add_argument(
        "--include-shorts",
        dest="skip_shorts",
        action="store_false",
        help="include /shorts in the synthesis",
    )
    ap.add_argument(
        "--output",
        default=None,
        help="channel mode: output filename (default: <channelhandle>_top<N>_result.md). "
             "Single video: also copy the report here (it is always written under --out-root).",
    )
    ap.add_argument(
        "--reduce-model",
        choices=["opus", "sonnet"],
        default="sonnet",
        help="sonnet = ~5x cheaper (default, good quality), opus = best quality for final runs",
    )
    ap.add_argument(
        "--transcript-workers",
        type=int,
        default=8,
        help="parallel transcript fetches (default: 8). Lower to 1-2 if YouTube is "
             "rate-limiting / IP-blocking your connection — slower but less likely to trip flags.",
    )

    g = ap.add_argument_group("batch / single-video job options")
    g.add_argument("--input", default=None, metavar="PATH",
                   help="batch input: a directory of '<playlist>-videos.csv' (Google Takeout), one such CSV, "
                        "a text file of IDs/URLs (one per line or comma-separated), or a CSV with a 'Video ID' column")
    g.add_argument("--playlists-csv", default="", metavar="PATH",
                   help="Takeout playlists.csv for playlist IDs/visibility (default: playlists.csv next to the input)")
    g.add_argument("--only-playlists", default="", metavar="A,B",
                   help="only read these playlists (names as in the filenames/playlists.csv)")
    g.add_argument("--playlist-name", default="", metavar="NAME",
                   help="tag every video of a plain list/file with this playlist name")
    g.add_argument("--max-new", type=int, default=0, metavar="N",
                   help="process at most N not-yet-finished videos this run (0 = no cap); run again tomorrow "
                        "to continue — finished videos are skipped")
    g.add_argument("--delay", type=float, default=1.0,
                   help="minimum seconds between YouTube requests, across all workers (default: 1.0)")
    g.add_argument("--jitter", type=float, default=0.5, help="extra random 0..N seconds added to --delay (default: 0.5)")
    g.add_argument("--workers", type=int, default=4,
                   help="parallel jobs (default: 4). YouTube requests are still serialised by --delay; "
                        "Claude calls and uploads overlap")
    g.add_argument("--max-attempts", type=int, default=3, help="tries per stage for transient errors (default: 3)")
    g.add_argument("--retry-rounds", type=int, default=1,
                   help="extra passes over transiently-failed videos at the end of a run (default: 1)")
    g.add_argument("--retry-cooldown", type=float, default=60.0,
                   help="seconds to wait before each retry round (default: 60)")
    g.add_argument("--proxy-mode", choices=["always", "fallback", "never"], default="always",
                   help="transcript requests: always via Webshare (default), direct first and proxy only on "
                        "retry (saves bandwidth, exposes your IP), or never")
    g.add_argument("--proxy-budget-mb", type=float, default=900.0,
                   help="stop cleanly when estimated proxy usage this month reaches N MB (default: 900; 0 = no limit)")
    g.add_argument("--ytdlp-proxy", action="store_true",
                   help="also send yt-dlp metadata fallback requests through the proxy (heavy on bandwidth)")
    g.add_argument("--detailed", action=argparse.BooleanOptionalAction, default=None,
                   help="add the Sonnet/Opus detailed summary (default: on for a single video, off for batch)")
    g.add_argument("--out-root", default="output", metavar="DIR",
                   help="local mirror of the R2 layout (default: ./output)")
    g.add_argument("--state-dir", default="state", metavar="DIR",
                   help="ledger, run summaries, deferred.*, index.jsonl, proxy usage (default: ./state)")
    g.add_argument("--retry-failed", action="store_true",
                   help="re-run videos whose last outcome was a failure (also those parked after repeated failures)")
    g.add_argument("--retry-deferred", action="store_true",
                   help="re-run deferred videos (no captions / non-English / ...); also bypasses cached permanent errors")
    g.add_argument("--force", action="store_true",
                   help="re-process even finished videos (cheap: transcripts and analyses are cached)")
    g.add_argument("--dry-run", action="store_true", help="show the plan (what would run) and exit")
    args = ap.parse_args()

    # Load ANTHROPIC_API_KEY from .env if present. Existing env vars take precedence
    # (so CI/secret managers override the .env file without surprise).
    load_dotenv()

    retry_only = bool(args.retry_failed or args.retry_deferred) and not args.input and not args.channel_url
    if not (args.channel_url or args.input or retry_only):
        ap.error("give a channel URL, a video URL/ID, a list/file/directory of video IDs (--input), "
                 "or --retry-failed / --retry-deferred")

    if not args.dry_run and not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit(
            "ANTHROPIC_API_KEY not found.\n"
            "Copy .env.example to .env and add your key, "
            "or set ANTHROPIC_API_KEY in your environment."
        )

    reduce_model = REDUCE_MODEL if args.reduce_model == "opus" else REDUCE_MODEL_CHEAP

    # CACHE_DIR is set differently for single-video vs channel mode below;
    # declared here once so both branches can assign without re-stating `global`.
    global CACHE_DIR, OUT_ROOT, STATE_DIR, PROXY_MODE, PROXY_METER
    OUT_ROOT, STATE_DIR, PROXY_MODE = Path(args.out_root), Path(args.state_dir), args.proxy_mode
    PROXY_METER = ProxyMeter(args.proxy_budget_mb)

    # Job pipeline (single video + batch). A video URL/ID runs as a batch of one (always
    # re-processed: you asked for that video). Lists, files and directories run as a batch.
    # Cache lives under .channel_cache/_videos/ since there's no channel handle (the
    # leading underscore can't appear in a YouTube handle, so it can't collide with a
    # real channel folder).
    video_match = extract_video_id(args.channel_url) if (args.channel_url and not args.input) else None
    if video_match is not None:
        video_id, is_short_hint = video_match
        CACHE_DIR = Path(".channel_cache") / "_videos"
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        print(f"[cache] using {CACHE_DIR}/")
        if args.detailed is None:
            args.detailed = True  # legacy single-video behaviour: Haiku + detailed summary
        sys.exit(run_batch(args, {video_id: Job(video_id, is_short_hint, [])}, single=True))

    if args.input or retry_only or looks_like_batch(args.channel_url):
        CACHE_DIR = Path(".channel_cache") / "_videos"
        if not args.dry_run:
            CACHE_DIR.mkdir(parents=True, exist_ok=True)
        if args.detailed is None:
            args.detailed = False  # batch default: Haiku only; opt in with --detailed
        jobs: dict[str, Job] = {}
        if args.input and not Path(args.input).exists() and not looks_like_batch(args.input):
            sys.exit(f"--input {args.input!r} is not an existing file or directory, nor a list of video IDs.")
        if not retry_only:
            jobs, bad = read_inputs(args.input or args.channel_url, catalog_path=args.playlists_csv,
                                    only=args.only_playlists, default_playlist=args.playlist_name)
            if bad:
                print(f"[input] ignored {len(bad)} unrecognised entr{'y' if len(bad) == 1 else 'ies'}: "
                      + ", ".join(bad[:5]) + (" ..." if len(bad) > 5 else ""))
            if not jobs:
                sys.exit("No video IDs found in the input.")
        sys.exit(run_batch(args, jobs))

    # Per-channel cache dir, e.g. ".channel_cache/hubermanlab/" — keeps cached
    # transcripts and summaries from different channels from mingling, while
    # grouping every channel's cache under one hidden top-level folder.
    # Must be set before any worker reads it.
    CACHE_DIR = Path(".channel_cache") / _channel_handle(args.channel_url)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[cache] using {CACHE_DIR}/")

    videos = list_channel_videos(args.channel_url, skip_shorts=args.skip_shorts)
    total_found = len(videos)
    if args.limit and total_found > args.limit:
        videos = videos[: args.limit]
        print(
            f"[limit] processing first {args.limit} of {total_found} videos. "
            f"Use --limit 0 to process the whole channel."
        )
    if not videos:
        sys.exit("No videos found.")

    videos = fetch_all_transcripts(videos, workers=args.transcript_workers)
    PROXY_METER.save()
    videos = summarize_all(videos)

    out_path = _derive_output_path(args.channel_url, args.output, len(videos), args.limit)
    final = synthesize(videos, out_path, model=reduce_model)
    if any(v.summary and v.summary != "SKIP" for v in videos):  # skip the "no synthesis" stub
        handle = _channel_handle(args.channel_url)
        publish_to_r2(out_path, CHANNEL_ID or handle, handle, final, "channel", handle)
    print(f"\n[done] wrote {out_path}")
    if len(final) > 4000:
        print(f"\n{'=' * 60} preview (full output in {out_path}) {'=' * 60}")
        print(final[:4000])
        print(f"\n... ({len(final):,} chars total — open {out_path} for the complete synthesis)")
    else:
        print("\n" + "=" * 60)
        print(final)


if __name__ == "__main__":
    main()