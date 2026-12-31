"""Backward-compatible thin entrypoint wrapper for `python tubelens.py` and `import tubelens`.

All implementation lives in the `src/tubelens/` package.
"""

from __future__ import annotations

import sys
import urllib.request
from pathlib import Path

import yt_dlp
from dotenv import load_dotenv

_SRC = Path(__file__).resolve().parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

# When `tubelens.py` is imported as top-level `tubelens` (e.g. `tests/conftest.py`),
# expose `src/tubelens` as its package __path__ so `from tubelens.xxx import ...`
# resolves into the refactored package instead of colliding with this shim file.
__path__ = [str(_SRC / "tubelens")]

from tubelens import cli as _cli  # noqa: E402

__version__ = "2.0.0"
from tubelens.config import (  # noqa: E402
    BLOCK_RETRY_SLEEP,
    DEFAULT_TRANSCRIPT_TRUNCATE,
    EN_LANGS,
    MAP_MODEL,
    MAX_FAILED_RUNS,
    MAX_FAIL_STREAK,
    MIN_TRANSCRIPT_CHARS,
    R2_CATEGORIES,
    R2_DEFAULT_CATEGORY,
    REDUCE_MODEL,
    REDUCE_MODEL_CHEAP,
    RETRY_BASE_SLEEP,
    SCHEMA_VERSION,
    SHORT_MAX_DURATION,
    TLS_OVERHEAD_BYTES,
    Settings,
)
from tubelens.errors import (  # noqa: E402
    R2_FATAL_CODES as _R2_FATAL_CODES,
    BudgetExceeded,
    JobError,
    RunAbort,
    has_429 as _has_429,
)
from tubelens.llm import (  # noqa: E402
    detailed_summary_one as _detailed_summary_one,
    extract_field as _extract_field,
    extract_topics as _extract_topics,
    make_client,
    parse_analysis,
    parse_structured_analysis,
    response_text,
)
from tubelens.models import Job, JobResult, UsageStats, Video, normalize_sidecar  # noqa: E402
from tubelens.pipeline import channel as _channel  # noqa: E402
from tubelens.pipeline import runner as _runner  # noqa: E402
from tubelens.pipeline import throttle as _throttle  # noqa: E402
from tubelens.pipeline.channel import derive_output_path as _derive_output_path  # noqa: E402
from tubelens.pipeline.runner import (  # noqa: E402
    RunCtx,
    build_markdown,
    build_sidecar,
    stage_meta,
    write_deferred_files as _write_deferred_files,
    write_index as _write_index,
    write_run_artifacts,
)
from tubelens.pipeline.throttle import CircuitBreaker, RateLimiter  # noqa: E402
from tubelens.storage import ledger as _ledger_mod  # noqa: E402
from tubelens.storage import r2 as _r2_mod  # noqa: E402
from tubelens.storage.ledger import Ledger  # noqa: E402
from tubelens.storage.local import atomic_write as _atomic_write  # noqa: E402
from tubelens.storage.r2 import build_key, r2_settings  # noqa: E402
from tubelens.youtube import metadata as _meta_mod  # noqa: E402
from tubelens.youtube import transcripts as _tr_mod  # noqa: E402
from tubelens.youtube.metadata import (  # noqa: E402
    channel_handle as _channel_handle,
    extract_video_id,
    iso_duration as _iso_duration,
    list_channel_videos as _list_channel_videos,
    video_from_api_item,
    video_url,
    ytdlp_metadata as _ytdlp_metadata,
    ytdlp_proxy_url as _ytdlp_proxy_url,
)
from tubelens.youtube.playlists import (  # noqa: E402
    csv_safe as _csv_safe,
    looks_like_batch,
    merge_playlists,
    read_inputs,
)
from tubelens.youtube.transcripts import (  # noqa: E402
    _METER_TLS,
    _NOTICES_SHOWN,
    track_summary as _track_summary,
)

# Legacy compatibility attributes (read/monkeypatched only by older callers & tests).
STATE_DIR = Path("state")
OUT_ROOT = Path("output")
CACHE_DIR = Path(".channel_cache")
CHANNEL_ID = ""
PROXY_MODE = "always"
PROXY_METER = None
TRANSCRIPT_TRUNCATE = DEFAULT_TRANSCRIPT_TRUNCATE


class MeteredSession(_tr_mod.MeteredSession):
    """Compatibility subclass forwarding byte counts to the shim's PROXY_METER."""

    def __init__(self, proxy_meter=None):
        super().__init__(PROXY_METER if proxy_meter is None else proxy_meter)


def _get_transcript_api(direct: bool = False):
    return _tr_mod.get_transcript_api(
        direct=direct,
        proxy_meter=PROXY_METER,
        session_factory=lambda: MeteredSession(proxy_meter=PROXY_METER),
    )


def _api_get(url: str, timeout: int = 20) -> dict:
    return _meta_mod.api_get(url, timeout=timeout, urlopen=urllib.request.urlopen)


def api_fetch_videos(ids: list[str], api_key: str) -> dict[str, dict]:
    return _meta_mod.api_fetch_videos(ids, api_key, get_fn=_api_get)


def api_channel_handles(channel_ids: list[str], api_key: str) -> dict[str, str]:
    return _meta_mod.api_channel_handles(channel_ids, api_key, state_dir=STATE_DIR, get_fn=_api_get)


def prefetch_metadata(video_ids: list[str], api_key: str) -> tuple[dict[str, Video], set[str]]:
    return _meta_mod.prefetch_metadata(
        video_ids,
        api_key,
        state_dir=STATE_DIR,
        fetch_videos_fn=api_fetch_videos,
        channel_handles_fn=api_channel_handles,
    )


def _r2_client(cfg: dict):
    return _r2_mod.get_r2_client(cfg)


def r2_put(cfg: dict, key: str, body: bytes, content_type: str) -> None:
    _r2_mod.r2_put(cfg, key, body, content_type, client=_r2_client(cfg))


def list_channel_videos(channel_url: str, skip_shorts: bool = False) -> list[Video]:
    res = _list_channel_videos(channel_url, skip_shorts=skip_shorts)
    if isinstance(res, tuple):
        videos, cid = res
        if cid:
            globals()["CHANNEL_ID"] = cid
        return videos
    return res


def write_deferred_files(ledger: Ledger) -> int:
    return _write_deferred_files(ledger, STATE_DIR)


def write_index() -> int:
    return _write_index(OUT_ROOT, STATE_DIR)


class ProxyMeter(_throttle.ProxyMeter):
    """Compatibility subclass defaulting state_dir to the shim's STATE_DIR."""

    def __init__(self, budget_mb: float, state_dir: Path | None = None, *, flush_every: int = 1):
        super().__init__(budget_mb, STATE_DIR if state_dir is None else state_dir, flush_every=flush_every)


def main() -> int:
    # Ensure runtime monkeypatches made to this shim flow into src/tubelens/.
    def _compat_breaker():
        return CircuitBreaker()

    orig_breaker = _runner.CircuitBreaker
    _runner.CircuitBreaker = _compat_breaker
    orig_proxy_meter_cls = _cli.ProxyMeter

    def _compat_meter(budget_mb: float, state_dir: Path):
        m = ProxyMeter(budget_mb, state_dir)
        globals()["PROXY_METER"] = m
        return m

    _cli.ProxyMeter = _compat_meter
    orig_settings_from_args = _cli.settings_from_args
    try:
        def _patched_settings(args):
            s = orig_settings_from_args(args)
            return Settings(
                **{
                    **s.__dict__,
                    "retry_base_sleep": RETRY_BASE_SLEEP,
                    "block_retry_sleep": BLOCK_RETRY_SLEEP,
                }
            )

        _cli.settings_from_args = _patched_settings
        batch_kwargs = {
            "client_factory": make_client,
            "api_fetch_videos_fn": api_fetch_videos,
            "api_channel_handles_fn": api_channel_handles,
            "transcript_api_getter": _get_transcript_api,
            "ytdlp_metadata_fn": _ytdlp_metadata,
            "r2_put_fn": r2_put,
        }
        channel_kwargs = {
            "list_videos_fn": list_channel_videos,
            "channel_id_override": CHANNEL_ID,
            "client_factory": make_client,
            "api_getter": _get_transcript_api,
            "r2_put_fn": r2_put,
        }
        return _cli.main(
            load_dotenv_fn=load_dotenv,
            batch_kwargs=batch_kwargs,
            channel_kwargs=channel_kwargs,
        )
    finally:
        _runner.CircuitBreaker = orig_breaker
        _cli.ProxyMeter = orig_proxy_meter_cls
        _cli.settings_from_args = orig_settings_from_args


if __name__ == "__main__":
    main()
