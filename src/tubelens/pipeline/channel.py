"""Channel-mode map-reduce synthesis using the unified per-video cache."""

from __future__ import annotations

import hashlib
import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable

from tqdm import tqdm

from tubelens.config import (
    DEFAULT_TRANSCRIPT_TRUNCATE,
    MAP_MODEL,
    MIN_TRANSCRIPT_CHARS,
    REDUCE_MODEL,
    Settings,
)
from tubelens.llm.client import extract_usage, make_client, response_text, summarize_one
from tubelens.llm.prompts import PROMPT_VERSION, REDUCE_PROMPT
from tubelens.models import Video
from tubelens.pipeline.throttle import ProxyMeter
from tubelens.storage.local import atomic_write
from tubelens.storage.r2 import publish_to_r2
from tubelens.youtube.metadata import channel_handle, list_channel_videos
from tubelens.youtube.transcripts import fetch_all_transcripts


def derive_output_path(
    channel_url: str,
    explicit: str | None,
    processed_count: int,
    limit_arg: int,
) -> Path:
    if explicit:
        return Path(explicit)
    handle = channel_handle(channel_url)
    scope = "all" if limit_arg == 0 else f"top{processed_count}"
    return Path(f"{handle}_{scope}_result.md")


def synthesis_fingerprint(video_ids: list[str], model: str, prompt_version: str = PROMPT_VERSION) -> str:
    """Stable SHA-256 fingerprint of summarized video IDs, model, and prompt version."""
    key = f"{model}|{prompt_version}|" + ",".join(sorted(video_ids))
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def summarize_all(
    videos: list[Video],
    cache_dir: Path,
    *,
    workers: int = 4,
    client_factory: Callable = make_client,
    model: str = MAP_MODEL,
    min_transcript_chars: int = MIN_TRANSCRIPT_CHARS,
    transcript_truncate: int = DEFAULT_TRANSCRIPT_TRUNCATE,
    thinking: str = "off",
    legacy_cache_dirs: tuple[Path, ...] = (),
) -> list[Video]:
    client = client_factory()
    have_transcript = [v for v in videos if v.transcript]
    out_map = {v.video_id: v for v in videos}

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(
                summarize_one,
                client,
                v,
                cache_dir,
                model=model,
                min_transcript_chars=min_transcript_chars,
                transcript_truncate=transcript_truncate,
                thinking=thinking,
                legacy_cache_dirs=legacy_cache_dirs,
            ): v
            for v in have_transcript
        }
        for fut in tqdm(as_completed(futures), total=len(futures), desc="summaries"):
            v = fut.result()
            out_map[v.video_id] = v

    return list(out_map.values())


def synthesize(
    videos: list[Video],
    output_path: Path,
    model: str = REDUCE_MODEL,
    *,
    client_factory: Callable = make_client,
) -> str:
    summarized = [v for v in videos if v.summary and v.summary != "SKIP"]
    summarized.sort(key=lambda v: v.upload_date)

    skipped_no_transcript = [v for v in videos if not v.transcript]
    skipped_no_summary = [
        v for v in videos if v.transcript and (not v.summary or v.summary == "SKIP")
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
            "- A library version mismatch (run: pip install -U youtube-transcript-api)\n",
            encoding="utf-8",
        )
        return msg

    manifest_file = output_path.with_suffix(".manifest.json")
    fingerprint = synthesis_fingerprint([v.video_id for v in summarized], model)
    if output_path.exists() and manifest_file.exists():
        try:
            manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
            if manifest.get("fingerprint") == fingerprint:
                cached = output_path.read_text(encoding="utf-8")
                print(
                    f"[reduce] {len(summarized)} summaries unchanged since last synthesis "
                    f"— returning cached result (delete {output_path.name} to force re-run)"
                )
                return cached
        except Exception:
            pass

    blocks = []
    for v in summarized:
        fmt = "SHORT" if v.is_short else "VIDEO"
        blocks.append(f"--- [{v.upload_date}] [{fmt}] {v.title}\n{v.summary}")
    joined = "\n\n".join(blocks)

    max_chars = 600_000
    if len(joined) <= max_chars:
        chunks = [joined]
    else:
        chunks, current, size = [], [], 0
        for b in blocks:
            if size + len(b) > max_chars and current:
                chunks.append("\n\n".join(current))
                current, size = [], 0
            current.append(b)
            size += len(b)
        if current:
            chunks.append("\n\n".join(current))
        print(f"[reduce] channel too large for one pass — splitting into {len(chunks)} chunks")

    client = client_factory()
    partials = []
    for i, chunk in enumerate(chunks, 1):
        print(f"[reduce] synthesizing chunk {i}/{len(chunks)} with {model}")
        resp = client.messages.create(
            model=model,
            max_tokens=16000,
            messages=[{"role": "user", "content": REDUCE_PROMPT.format(n=len(summarized), summaries=chunk)}],
        )
        extract_usage(resp, model)
        partials.append(response_text(resp))

    if len(partials) == 1:
        final = partials[0]
    else:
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

    output_path.write_text(final, encoding="utf-8")
    atomic_write(
        manifest_file,
        json.dumps(
            {
                "fingerprint": fingerprint,
                "prompt_version": PROMPT_VERSION,
                "video_count": len(summarized),
                "model": model,
                "video_ids": sorted(v.video_id for v in summarized),
            },
            indent=2,
        ),
    )
    return final


def run_channel(
    args,
    settings: Settings,
    *,
    proxy_meter: ProxyMeter | None = None,
    list_videos_fn=list_channel_videos,
    channel_id_override: str = "",
    client_factory: Callable = make_client,
    api_getter: Callable | None = None,
    r2_put_fn: Callable | None = None,
) -> int:
    """Execute full channel map-reduce synthesis using the unified videos/ cache."""
    handle = channel_handle(args.channel_url)
    cache_dir = settings.video_cache_dir
    cache_dir.mkdir(parents=True, exist_ok=True)
    legacy_dirs = (settings.cache_root / handle, settings.legacy_video_cache_dir)
    print(f"[cache] using {cache_dir}/")

    listed = list_videos_fn(args.channel_url, skip_shorts=args.skip_shorts)
    if isinstance(listed, tuple):
        videos, channel_id = listed
    else:
        videos, channel_id = listed, ""
    if channel_id_override:
        channel_id = channel_id_override

    total_found = len(videos)
    if args.limit and total_found > args.limit:
        videos = videos[: args.limit]
        print(
            f"[limit] processing first {args.limit} of {total_found} videos. "
            f"Use --limit 0 to process the whole channel."
        )
    if not videos:
        sys.exit("No videos found.")

    meter = proxy_meter if proxy_meter is not None else ProxyMeter(settings.proxy_budget_mb, settings.state_dir)
    videos = fetch_all_transcripts(
        videos,
        cache_dir,
        workers=settings.transcript_workers,
        legacy_cache_dirs=legacy_dirs,
        api_getter=api_getter,
        proxy_meter=meter,
    )
    meter.save()
    videos = summarize_all(
        videos,
        cache_dir,
        workers=settings.workers,
        client_factory=client_factory,
        model=settings.map_model,
        min_transcript_chars=settings.min_transcript_chars,
        transcript_truncate=settings.transcript_truncate,
        thinking=settings.thinking,
        legacy_cache_dirs=legacy_dirs,
    )

    out_path = derive_output_path(args.channel_url, args.output, len(videos), args.limit)
    final = synthesize(videos, out_path, model=settings.reduce_model, client_factory=client_factory)
    if any(v.summary and v.summary != "SKIP" for v in videos):
        publish_to_r2(
            out_path,
            channel_id or handle,
            handle,
            final,
            "channel",
            out_root=settings.out_root,
            cache_dir=cache_dir,
            channel=handle,
            client=client_factory(),
            put_fn=r2_put_fn,
        )
    print(f"\n[done] wrote {out_path}")
    if len(final) > 4000:
        print(f"\n{'=' * 60} preview (full output in {out_path}) {'=' * 60}")
        print(final[:4000])
        print(f"\n... ({len(final):,} chars total — open {out_path} for the complete synthesis)")
    else:
        print("\n" + "=" * 60)
        print(final)
    return 0
