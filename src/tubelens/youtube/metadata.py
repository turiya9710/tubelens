"""YouTube metadata helpers: URL/ID parsing, Data API v3, and yt-dlp fallback."""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import yt_dlp
from tqdm import tqdm

from tubelens.config import SHORT_MAX_DURATION
from tubelens.errors import YTDLP_PERMANENT_MARKERS, JobError, has_429
from tubelens.models import Video
from tubelens.storage.local import atomic_write

try:
    from youtube_transcript_api.proxies import WebshareProxyConfig
except ImportError:  # pragma: no cover
    WebshareProxyConfig = None  # type: ignore[assignment,misc]

_VIDEO_ID_RE = re.compile(r"[A-Za-z0-9_-]{11}")
_VIDEO_URL_PATTERNS = [
    re.compile(r"youtu\.be/([A-Za-z0-9_-]{11})"),
    re.compile(r"youtube\.com/watch\?(?:[^ ]*&)?v=([A-Za-z0-9_-]{11})"),
    re.compile(r"youtube\.com/(?:shorts|embed|v|live)/([A-Za-z0-9_-]{11})"),
]
_ISO_DURATION_RE = re.compile(r"^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$")


def video_url(video: Video) -> str:
    """Canonical YouTube link for a video (Shorts use /shorts/ URL)."""
    if video.is_short:
        return f"https://www.youtube.com/shorts/{video.video_id}"
    return f"https://www.youtube.com/watch?v={video.video_id}"


def video_meta(video: Video) -> dict:
    """Metadata block embedded in transcript + summary cache files."""
    return {
        "video_id": video.video_id,
        "title": video.title,
        "url": video_url(video),
        "upload_date": video.upload_date,
        "duration": video.duration,
        "is_short": video.is_short,
    }


def extract_video_id(arg: str) -> tuple[str, bool] | None:
    """If `arg` is a YouTube video URL or bare 11-char ID, return (video_id, is_short_hint)."""
    arg = arg.strip()
    if "/" not in arg and "?" not in arg and len(arg) == 11 and _VIDEO_ID_RE.fullmatch(arg):
        return (arg, False)
    is_short = "/shorts/" in arg
    for pat in _VIDEO_URL_PATTERNS:
        m = pat.search(arg)
        if m:
            return (m.group(1), is_short)
    return None


def channel_handle(channel_url: str) -> str:
    """Extract a filesystem-safe handle from a channel URL."""
    cleaned = re.sub(r"[?#].*$", "", channel_url.rstrip("/"))
    cleaned = cleaned.removesuffix("/videos").removesuffix("/shorts")
    handle = cleaned.rsplit("/", 1)[-1] or "channel"
    handle = handle.lstrip("@") or "channel"
    return re.sub(r"[^A-Za-z0-9_.-]", "_", handle)


def iso_duration(text: str) -> int:
    """'PT1H2M3S' -> 3723 seconds (0 if unparsable)."""
    m = _ISO_DURATION_RE.match(text or "")
    if not m:
        return 0
    d, h, mi, s = (int(g or 0) for g in m.groups())
    return d * 86400 + h * 3600 + mi * 60 + s


def list_channel_videos(channel_url: str, skip_shorts: bool = False) -> tuple[list[Video], str]:
    """List every video on a channel via yt-dlp flat-playlist mode.

    Returns (deduped_videos, channel_id).
    """
    channel_id = ""
    base = channel_url.rstrip("/").removesuffix("/videos").removesuffix("/shorts")
    tabs = [(f"{base}/videos", False)]
    if not skip_shorts:
        tabs.append((f"{base}/shorts", True))

    videos: list[Video] = []
    ydl_opts = {
        "quiet": True,
        "extract_flat": "in_playlist",
        "skip_download": True,
        "ignoreerrors": True,
    }

    def walk_entries(node, is_short_hint: bool):
        if not node:
            return
        for entry in node.get("entries", []) or []:
            if not entry:
                continue
            entry_type = entry.get("_type") or ""
            if entry_type in ("playlist", "url") and "entries" in entry:
                tab_title = (entry.get("title") or "").lower()
                next_hint = is_short_hint or "short" in tab_title
                walk_entries(entry, next_hint)
                continue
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
            msg = str(e)
            if "does not have a shorts tab" in msg or "does not have a videos tab" in msg:
                print(f"[list]   (no {'shorts' if is_short else 'videos'} tab on this channel)")
            else:
                print(f"[list]   skipped ({msg[:120]})")
            continue
        except Exception as e:
            print(f"[list]   skipped ({type(e).__name__}: {e})")
            continue

        if not channel_id and info:
            channel_id = info.get("channel_id") or ""
        before = len(videos)
        walk_entries(info, is_short)
        print(f"[list]   found {len(videos) - before} entries in this tab")

    seen: set[str] = set()
    deduped: list[Video] = []
    for v in videos:
        if v.video_id in seen:
            continue
        seen.add(v.video_id)
        deduped.append(v)
    print(f"[list] found {len(deduped)} videos total")
    return deduped, channel_id


def api_get(url: str, timeout: int = 20, *, urlopen=None) -> dict:
    """GET a YouTube Data API URL with small retries. Never leaks the API key."""
    opener = urlopen or urllib.request.urlopen
    last = ""
    for attempt in range(3):
        try:
            with opener(url, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")[:200]
            except Exception:
                pass
            last = f"HTTP {e.code} {body}"
            if e.code < 500:
                break
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = f"{type(e).__name__}: {getattr(e, 'reason', e)}"
        time.sleep(2 ** attempt)
    raise RuntimeError(last)


def api_fetch_videos(ids: list[str], api_key: str, *, get_fn: Callable = api_get) -> dict[str, dict]:
    """YouTube Data API v3 videos.list — 50 IDs per call (1 quota unit/call)."""
    out: dict[str, dict] = {}
    for i in range(0, len(ids), 50):
        q = urllib.parse.urlencode({
            "part": "snippet,contentDetails",
            "id": ",".join(ids[i : i + 50]),
            "maxResults": 50,
            "key": api_key,
        })
        data = get_fn(f"https://www.googleapis.com/youtube/v3/videos?{q}")
        for item in data.get("items", []):
            out[item["id"]] = item
    return out


def api_channel_handles(
    channel_ids: list[str],
    api_key: str,
    *,
    state_dir: Path,
    get_fn: Callable = api_get,
) -> dict[str, str]:
    """channelId -> handle (no '@'), cached in <state_dir>/channels.json."""
    cache_path = Path(state_dir) / "channels.json"
    try:
        cache = json.loads(cache_path.read_text(encoding="utf-8"))
    except Exception:
        cache = {}
    missing = sorted({c for c in channel_ids if c and c not in cache})
    for i in range(0, len(missing), 50):
        chunk = missing[i : i + 50]
        q = urllib.parse.urlencode({
            "part": "snippet",
            "id": ",".join(chunk),
            "maxResults": 50,
            "key": api_key,
        })
        data = get_fn(f"https://www.googleapis.com/youtube/v3/channels?{q}")
        for item in data.get("items", []):
            cache[item["id"]] = (item.get("snippet", {}).get("customUrl") or "").lstrip("@")
        for c in chunk:
            cache.setdefault(c, "")
    if missing:
        atomic_write(cache_path, json.dumps(cache, indent=2, ensure_ascii=False))
    return cache


def video_from_api_item(item: dict, handles: dict[str, str]) -> Video:
    sn, cd = item.get("snippet", {}), item.get("contentDetails", {})
    duration = iso_duration(cd.get("duration", ""))
    published = sn.get("publishedAt", "") or ""
    channel_id = sn.get("channelId", "") or ""
    channel_title = sn.get("channelTitle", "") or ""
    return Video(
        video_id=item["id"],
        title=sn.get("title", "") or "",
        upload_date=published[:10].replace("-", ""),
        duration=duration,
        is_short=0 < duration <= SHORT_MAX_DURATION,
        channel=handles.get(channel_id) or channel_title,
        channel_id=channel_id,
        channel_title=channel_title,
        published_at=published,
        audio_language=sn.get("defaultAudioLanguage") or sn.get("defaultLanguage") or "",
    )


def prefetch_metadata(
    video_ids: list[str],
    api_key: str,
    *,
    state_dir: Path,
    fetch_videos_fn=None,
    channel_handles_fn=None,
) -> tuple[dict[str, Video], set[str]]:
    """Batch-fetch metadata via YouTube Data API; falls back cleanly to ({}, set()) on error."""
    try:
        fv = fetch_videos_fn or api_fetch_videos
        ch = channel_handles_fn or (lambda ids, key: api_channel_handles(ids, key, state_dir=state_dir))
        items = fv(video_ids, api_key)
        handles = ch([it.get("snippet", {}).get("channelId", "") for it in items.values()], api_key)
    except Exception as e:
        tqdm.write(f"[meta] YouTube Data API failed ({e}); falling back to yt-dlp per video")
        return {}, set()
    videos = {vid: video_from_api_item(it, handles) for vid, it in items.items()}
    return videos, set(video_ids) - set(videos)


def ytdlp_metadata(video_id: str, proxy_url: str = "") -> Video:
    """Strict yt-dlp metadata fetch (fallback when no YOUTUBE_API_KEY)."""
    opts = {"quiet": True, "no_warnings": True, "skip_download": True}
    if proxy_url:
        opts["proxy"] = proxy_url
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
    except yt_dlp.utils.DownloadError as e:
        msg = str(e)
        low = msg.lower()
        if any(m in low for m in YTDLP_PERMANENT_MARKERS):
            raise JobError("meta", "permanent", msg[:200], reason="unavailable")
        raise JobError(
            "meta",
            "transient",
            msg[:200],
            block=("sign in to confirm" in low or has_429(msg)),
        )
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


def ytdlp_proxy_url(username: str = "", password: str = "") -> str:
    """Webshare rotating-proxy URL for yt-dlp (--ytdlp-proxy)."""
    user = username or os.environ.get("WEBSHARE_PROXY_USERNAME", "")
    pwd = password or os.environ.get("WEBSHARE_PROXY_PASSWORD", "")
    if not (WebshareProxyConfig is not None and user and pwd):
        return ""
    cfg = WebshareProxyConfig(proxy_username=user, proxy_password=pwd)
    return cfg.to_requests_dict()["https"]
