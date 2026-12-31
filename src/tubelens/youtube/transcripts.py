"""Transcript fetching, per-thread API pooling, metering, and non-English pre-flight."""

from __future__ import annotations

import json
import os
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Callable

import requests
from tqdm import tqdm
from youtube_transcript_api import YouTubeTranscriptApi
from youtube_transcript_api._errors import (
    NoTranscriptFound,
    TranscriptsDisabled,
    VideoUnavailable,
)

from tubelens.config import EN_LANGS, TLS_OVERHEAD_BYTES
from tubelens.errors import classify_transcript_by_name, classify_transcript_error, is_transient_error
from tubelens.models import Video
from tubelens.storage.local import atomic_write
from tubelens.youtube.metadata import video_meta

try:
    from youtube_transcript_api.proxies import WebshareProxyConfig
except ImportError:  # pragma: no cover
    WebshareProxyConfig = None  # type: ignore[assignment,misc]

_TRANSCRIPT_TLS = threading.local()
_METER_TLS = threading.local()
_NOTICES_SHOWN: set[str] = set()
_NOTICES_LOCK = threading.Lock()


def clear_notices() -> None:
    with _NOTICES_LOCK:
        _NOTICES_SHOWN.clear()


def _notice_once(msg: str) -> None:
    with _NOTICES_LOCK:
        if msg in _NOTICES_SHOWN:
            return
        _NOTICES_SHOWN.add(msg)
    print(msg)


def reset_thread_bytes() -> None:
    _METER_TLS.bytes = 0


def get_thread_bytes() -> int:
    return int(getattr(_METER_TLS, "bytes", 0))


def webshare_configured(username: str | None = None, password: str | None = None) -> bool:
    u = os.environ.get("WEBSHARE_PROXY_USERNAME", "") if username is None else username
    p = os.environ.get("WEBSHARE_PROXY_PASSWORD", "") if password is None else password
    return bool(WebshareProxyConfig is not None and u and p)


def is_non_english_audio(audio_language: str) -> bool:
    """Return True when YouTube explicitly reports a non-English audio language."""
    lang = (audio_language or "").strip().lower()
    if not lang:
        return False
    return not (lang == "en" or lang.startswith("en-") or lang.startswith("en_"))


class MeteredSession(requests.Session):
    """requests.Session that estimates on-the-wire bytes per proxied request."""

    def __init__(self, proxy_meter=None):
        super().__init__()
        self._proxy_meter = proxy_meter

    def send(self, request, **kwargs):
        resp = super().send(request, **kwargs)
        try:
            body_in = resp.raw.tell() or len(resp.content)
        except Exception:
            body_in = len(resp.content or b"")
        body_out = len(request.body) if isinstance(request.body, (bytes, str)) else 0
        head_out = len(request.url or "") + sum(len(k) + len(v) + 4 for k, v in request.headers.items())
        head_in = sum(len(k) + len(v) + 4 for k, v in resp.headers.items())
        n = body_in + body_out + head_out + head_in + TLS_OVERHEAD_BYTES
        if self._proxy_meter is not None:
            self._proxy_meter.add(n)
        _METER_TLS.bytes = getattr(_METER_TLS, "bytes", 0) + n
        return resp


def get_transcript_api(
    direct: bool = False,
    *,
    proxy_meter=None,
    username: str | None = None,
    password: str | None = None,
    session_factory: Callable | None = None,
) -> YouTubeTranscriptApi:
    """Return this thread's YouTubeTranscriptApi (library is not thread-safe)."""
    attr = "direct" if direct else "proxied"
    api = getattr(_TRANSCRIPT_TLS, attr, None)
    if api is not None:
        if not direct and proxy_meter is not None:
            http_client = getattr(getattr(api, "_fetcher", None), "_http_client", None)
            if isinstance(http_client, MeteredSession):
                http_client._proxy_meter = proxy_meter
        return api

    ws_user = os.environ.get("WEBSHARE_PROXY_USERNAME") if username is None else username
    ws_pass = os.environ.get("WEBSHARE_PROXY_PASSWORD") if password is None else password

    if not direct and ws_user and ws_pass and WebshareProxyConfig is not None:
        _notice_once("[transcripts] using Webshare rotating residential proxies")
        http_client = session_factory() if session_factory is not None else MeteredSession(proxy_meter=proxy_meter)
        api = YouTubeTranscriptApi(
            proxy_config=WebshareProxyConfig(
                proxy_username=ws_user,
                proxy_password=ws_pass,
            ),
            http_client=http_client,
        )
    else:
        if not direct and WebshareProxyConfig is None and (ws_user or ws_pass):
            _notice_once(
                "[transcripts] WARNING: youtube-transcript-api is too old for "
                "WebshareProxyConfig. Run: pip install -U youtube-transcript-api"
            )
        elif not direct and (ws_user or ws_pass):
            _notice_once(
                "[transcripts] WARNING: WEBSHARE_PROXY_USERNAME/PASSWORD must both "
                "be set to enable proxy. Falling back to direct connection."
            )
        api = YouTubeTranscriptApi()
    setattr(_TRANSCRIPT_TLS, attr, api)
    return api


def track_summary(transcript_list) -> list[dict]:
    return [
        {
            "language_code": t.language_code,
            "language": t.language,
            "is_generated": bool(t.is_generated),
            "is_translatable": bool(t.is_translatable),
        }
        for t in transcript_list
    ]


def _should_use_proxy(attempt: int, proxy_mode: str, ws_ok: bool) -> bool:
    if proxy_mode == "never" or not ws_ok:
        return False
    if proxy_mode == "fallback":
        return attempt >= 2
    return True


def _write_transcript_cache(cache_dir: Path, video: Video, error: str = "") -> None:
    atomic_write(
        cache_dir / f"{video.video_id}.json",
        json.dumps(
            {
                **video_meta(video),
                "transcript": video.transcript,
                "error": error,
                "tracks": video.tracks,
                "transcript_language": video.transcript_language,
                "transcript_kind": video.transcript_kind,
            },
            indent=2,
            ensure_ascii=False,
        ),
    )


def _find_transcript_cache(video_id: str, cache_dir: Path, legacy_cache_dirs: tuple[Path, ...] = ()) -> Path | None:
    for cand in (cache_dir, *legacy_cache_dirs):
        p = cand / f"{video_id}.json"
        if p.exists():
            return p
    return None


def fetch_transcript(
    video: Video,
    cache_dir: Path,
    *,
    legacy_cache_dirs: tuple[Path, ...] = (),
    api_getter: Callable | None = None,
    proxy_meter=None,
) -> Video:
    """Fetch transcript with unified on-disk caching (channel mode)."""
    cache_file = _find_transcript_cache(video.video_id, cache_dir, legacy_cache_dirs)
    if cache_file is not None:
        data = json.loads(cache_file.read_text(encoding="utf-8"))
        video.transcript = data.get("transcript", "")
        video.error = data.get("error", "")
        video.transcript_language = data.get("transcript_language", "")
        video.transcript_kind = data.get("transcript_kind", "")
        video.tracks = data.get("tracks", [])
        return video

    getter = api_getter or (lambda direct=False: get_transcript_api(direct=direct, proxy_meter=proxy_meter))
    try:
        ytt_api = getter(direct=False)
        transcript_list = ytt_api.list(video.video_id)
        video.tracks = track_summary(transcript_list)
        try:
            tr = transcript_list.find_manually_created_transcript(list(EN_LANGS))
        except NoTranscriptFound:
            tr = transcript_list.find_generated_transcript(list(EN_LANGS))
        fetched = tr.fetch()
        snippets = fetched.snippets if hasattr(fetched, "snippets") else fetched
        video.transcript = " ".join(
            (s.text if hasattr(s, "text") else s["text"]).replace("\n", " ") for s in snippets
        ).strip()
        video.transcript_language = tr.language_code
        video.transcript_kind = "auto" if tr.is_generated else "manual"
    except (TranscriptsDisabled, NoTranscriptFound, VideoUnavailable) as e:
        video.error = type(e).__name__
    except Exception as e:
        video.error = f"unexpected: {type(e).__name__}: {e}"

    if not is_transient_error(video.error):
        _write_transcript_cache(cache_dir, video, error=video.error)
    return video


def fetch_transcript_job(
    video: Video,
    attempt: int,
    refresh_errors: bool,
    before_request: Callable[[], None],
    *,
    cache_dir: Path,
    legacy_cache_dirs: tuple[Path, ...] = (),
    proxy_mode: str = "always",
    proxy_meter=None,
    api_getter: Callable | None = None,
    ws_configured: bool | None = None,
) -> Video:
    """One transcript attempt for the job pipeline (single + batch modes)."""
    cache_file = _find_transcript_cache(video.video_id, cache_dir, legacy_cache_dirs)
    if cache_file is not None:
        try:
            data = json.loads(cache_file.read_text(encoding="utf-8"))
        except Exception:
            data = {}
        if data.get("transcript"):
            video.transcript = data["transcript"]
            video.tracks = data.get("tracks", [])
            video.transcript_language = data.get("transcript_language", "")
            video.transcript_kind = data.get("transcript_kind", "")
            return video
        err = data.get("error", "")
        if err and not is_transient_error(err) and not refresh_errors:
            raise classify_transcript_by_name(err.split(":")[0], err, data.get("tracks", []))

    before_request()
    ws_ok = webshare_configured() if ws_configured is None else ws_configured
    proxied = _should_use_proxy(attempt, proxy_mode, ws_ok)
    if proxied and proxy_meter is not None:
        proxy_meter.check()
    reset_thread_bytes()
    tracks: list = []
    getter = api_getter or (lambda direct=False: get_transcript_api(direct=direct, proxy_meter=proxy_meter))
    try:
        api = getter(direct=not proxied)
        transcript_list = api.list(video.video_id)
        tracks = track_summary(transcript_list)
        try:
            tr = transcript_list.find_manually_created_transcript(list(EN_LANGS))
        except NoTranscriptFound:
            tr = transcript_list.find_generated_transcript(list(EN_LANGS))
        fetched = tr.fetch()
        snippets = fetched.snippets if hasattr(fetched, "snippets") else fetched
        text = " ".join(
            (s.text if hasattr(s, "text") else s["text"]).replace("\n", " ") for s in snippets
        ).strip()
    except Exception as e:
        video.proxy_bytes += get_thread_bytes()
        err = classify_transcript_error(e, tracks)
        if err.kind == "permanent":
            video.tracks = tracks
            _write_transcript_cache(cache_dir, video, error=type(e).__name__)
        raise err from e
    video.proxy_bytes += get_thread_bytes()
    video.transcript = text
    video.tracks = tracks
    video.transcript_language = tr.language_code
    video.transcript_kind = "auto" if tr.is_generated else "manual"
    _write_transcript_cache(cache_dir, video)
    return video


def fetch_all_transcripts(
    videos: list[Video],
    cache_dir: Path,
    *,
    workers: int = 8,
    legacy_cache_dirs: tuple[Path, ...] = (),
    api_getter: Callable | None = None,
    proxy_meter=None,
) -> list[Video]:
    """Parallel transcript fetch for channel mode."""
    out: list[Video] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(
                fetch_transcript,
                v,
                cache_dir,
                legacy_cache_dirs=legacy_cache_dirs,
                api_getter=api_getter,
                proxy_meter=proxy_meter,
            ): v
            for v in videos
        }
        for fut in tqdm(as_completed(futures), total=len(futures), desc="transcripts"):
            out.append(fut.result())
    got = sum(1 for v in out if v.transcript)
    print(f"[transcripts] {got}/{len(out)} videos have transcripts")

    failures = [v for v in out if not v.transcript and v.error]
    if failures:
        reasons = Counter(v.error.split(":")[0] for v in failures)
        print(f"[transcripts] failure breakdown: {dict(reasons)}")
        seen_keys: set[str] = set()
        for v in failures:
            key = v.error.split(":")[0]
            if key in seen_keys:
                continue
            seen_keys.add(key)
            print(f"[transcripts]   example ({v.video_id}): {v.error}")
    return out
