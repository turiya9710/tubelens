"""Command-line interface for tubelens."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

from tubelens.config import (
    DEFAULT_TRANSCRIPT_TRUNCATE,
    REDUCE_MODEL,
    REDUCE_MODEL_CHEAP,
    VALID_PROXY_MODES,
    VALID_THINKING_MODES,
    VALID_VISIBILITY_MODES,
    Settings,
)
from tubelens.llm.client import batch_api_design_note
from tubelens.models import Job
from tubelens.pipeline.channel import run_channel
from tubelens.pipeline.runner import run_batch
from tubelens.pipeline.throttle import ProxyMeter
from tubelens.youtube.metadata import extract_video_id
from tubelens.youtube.playlists import looks_like_batch, read_inputs


def build_parser() -> argparse.ArgumentParser:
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
             "rate-limiting / IP-blocking your connection.",
    )

    g = ap.add_argument_group("batch / single-video job options")
    g.add_argument(
        "--input",
        default=None,
        metavar="PATH",
        help="batch input: a directory of '<playlist>-videos.csv' (Google Takeout), one such CSV, "
             "a text file of IDs/URLs (one per line or comma-separated), or a CSV with a 'Video ID' column",
    )
    g.add_argument(
        "--playlists-csv",
        default="",
        metavar="PATH",
        help="Takeout playlists.csv for playlist IDs/visibility (default: playlists.csv next to the input)",
    )
    g.add_argument(
        "--only-playlists",
        default="",
        metavar="A,B",
        help="only read these playlists (names as in the filenames/playlists.csv)",
    )
    g.add_argument(
        "--playlist-name",
        default="",
        metavar="NAME",
        help="tag every video of a plain list/file with this playlist name",
    )
    g.add_argument(
        "--max-new",
        type=int,
        default=0,
        metavar="N",
        help="process at most N not-yet-finished videos this run (0 = no cap)",
    )
    g.add_argument("--delay", type=float, default=1.0, help="minimum seconds between YouTube requests (default: 1.0)")
    g.add_argument("--jitter", type=float, default=0.5, help="extra random 0..N seconds added to --delay (default: 0.5)")
    g.add_argument("--workers", type=int, default=4, help="parallel jobs (default: 4)")
    g.add_argument("--max-attempts", type=int, default=3, help="tries per stage for transient errors (default: 3)")
    g.add_argument("--retry-rounds", type=int, default=1, help="extra passes over transiently-failed videos (default: 1)")
    g.add_argument("--retry-cooldown", type=float, default=60.0, help="seconds to wait before each retry round (default: 60)")
    g.add_argument(
        "--proxy-mode",
        choices=list(VALID_PROXY_MODES),
        default="always",
        help="transcript requests: always via Webshare (default), fallback (direct first), or never",
    )
    g.add_argument(
        "--proxy-budget-mb",
        type=float,
        default=900.0,
        help="stop cleanly when estimated proxy usage this month reaches N MB (default: 900; 0 = no limit)",
    )
    g.add_argument(
        "--ytdlp-proxy",
        action="store_true",
        help="also send yt-dlp metadata fallback requests through the proxy (heavy on bandwidth)",
    )
    g.add_argument(
        "--thinking",
        choices=list(VALID_THINKING_MODES),
        default="off",
        help="Anthropic thinking mode for map/analysis calls (default: off to control cost/latency)",
    )
    g.add_argument(
        "--transcript-truncate",
        type=int,
        default=DEFAULT_TRANSCRIPT_TRUNCATE,
        metavar="CHARS",
        help=f"maximum transcript chars sent to the map/analysis model (default: {DEFAULT_TRANSCRIPT_TRUNCATE:,})",
    )
    g.add_argument(
        "--skip-non-english",
        action="store_true",
        help="pre-flight skip videos whose YouTube defaultAudioLanguage is non-English before fetching transcripts",
    )
    g.add_argument(
        "--batch-api",
        action="store_true",
        help="stub: print Anthropic Message Batches API (50%% off, 24h async) design note and exit",
    )
    g.add_argument(
        "--visibility",
        choices=list(VALID_VISIBILITY_MODES),
        default="private",
        help="Sidecar v2 visibility marker (default: private)",
    )
    g.add_argument(
        "--no-structured-outputs",
        dest="structured_outputs",
        action="store_false",
        default=True,
        help="use legacy freeform text prompt + regex parser instead of tool_use structured outputs",
    )
    g.add_argument(
        "--detailed",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="add the Sonnet/Opus detailed summary (default: on for a single video, off for batch)",
    )
    g.add_argument("--out-root", default="output", metavar="DIR", help="local mirror of the R2 layout (default: ./output)")
    g.add_argument("--state-dir", default="state", metavar="DIR", help="ledger, runs, deferred.*, index.jsonl (default: ./state)")
    g.add_argument("--cache-dir", default=".channel_cache", metavar="DIR", help="root cache directory (default: ./.channel_cache)")
    g.add_argument("--retry-failed", action="store_true", help="re-run videos whose last outcome was a failure")
    g.add_argument("--retry-deferred", action="store_true", help="re-run deferred videos and bypass cached permanent errors")
    g.add_argument("--force", action="store_true", help="re-process even finished videos")
    g.add_argument("--dry-run", action="store_true", help="show the plan (what would run) and exit")
    return ap


def settings_from_args(args: argparse.Namespace) -> Settings:
    reduce_model = REDUCE_MODEL if args.reduce_model == "opus" else REDUCE_MODEL_CHEAP
    return Settings.from_env(
        out_root=Path(args.out_root),
        state_dir=Path(args.state_dir),
        cache_root=Path(args.cache_dir),
        reduce_model=reduce_model,
        thinking=args.thinking,
        batch_api=bool(args.batch_api),
        structured_outputs=bool(args.structured_outputs),
        transcript_truncate=int(args.transcript_truncate),
        skip_non_english=bool(args.skip_non_english),
        visibility=args.visibility,
        proxy_mode=args.proxy_mode,
        proxy_budget_mb=float(args.proxy_budget_mb),
        ytdlp_proxy=bool(args.ytdlp_proxy),
        delay=float(args.delay),
        jitter=float(args.jitter),
        workers=int(args.workers),
        transcript_workers=int(args.transcript_workers),
        max_attempts=int(args.max_attempts),
        retry_rounds=int(args.retry_rounds),
        retry_cooldown=float(args.retry_cooldown),
    )


def main(
    argv: list[str] | None = None,
    *,
    load_dotenv_fn=load_dotenv,
    batch_kwargs: dict | None = None,
    channel_kwargs: dict | None = None,
) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    load_dotenv_fn()

    if args.batch_api:
        print(batch_api_design_note())
        return 0

    retry_only = bool(args.retry_failed or args.retry_deferred) and not args.input and not args.channel_url
    if not (args.channel_url or args.input or retry_only):
        ap.error(
            "give a channel URL, a video URL/ID, a list/file/directory of video IDs (--input), "
            "or --retry-failed / --retry-deferred"
        )

    if not args.dry_run and not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit(
            "ANTHROPIC_API_KEY not found.\n"
            "Copy .env.example to .env and add your key, "
            "or set ANTHROPIC_API_KEY in your environment."
        )

    settings = settings_from_args(args)
    meter = ProxyMeter(settings.proxy_budget_mb, settings.state_dir)

    video_match = extract_video_id(args.channel_url) if (args.channel_url and not args.input) else None
    if video_match is not None:
        video_id, is_short_hint = video_match
        settings.video_cache_dir.mkdir(parents=True, exist_ok=True)
        print(f"[cache] using {settings.video_cache_dir}/")
        if args.detailed is None:
            args.detailed = True
        code = run_batch(
            args,
            {video_id: Job(video_id, is_short_hint, [])},
            settings,
            single=True,
            proxy_meter=meter,
            **(batch_kwargs or {}),
        )
        raise SystemExit(code)

    if args.input or retry_only or looks_like_batch(args.channel_url):
        if not args.dry_run:
            settings.video_cache_dir.mkdir(parents=True, exist_ok=True)
        if args.detailed is None:
            args.detailed = False
        jobs: dict[str, Job] = {}
        if args.input and not Path(args.input).exists() and not looks_like_batch(args.input):
            sys.exit(f"--input {args.input!r} is not an existing file or directory, nor a list of video IDs.")
        if not retry_only:
            jobs, bad = read_inputs(
                args.input or args.channel_url,
                catalog_path=args.playlists_csv,
                only=args.only_playlists,
                default_playlist=args.playlist_name,
            )
            if bad:
                print(
                    f"[input] ignored {len(bad)} unrecognised entr{'y' if len(bad) == 1 else 'ies'}: "
                    + ", ".join(bad[:5])
                    + (" ..." if len(bad) > 5 else "")
                )
            if not jobs:
                sys.exit("No video IDs found in the input.")
        code = run_batch(
            args,
            jobs,
            settings,
            proxy_meter=meter,
            **(batch_kwargs or {}),
        )
        raise SystemExit(code)

    code = run_channel(args, settings, proxy_meter=meter, **(channel_kwargs or {}))
    if code:
        raise SystemExit(code)
    return 0


if __name__ == "__main__":
    main()
