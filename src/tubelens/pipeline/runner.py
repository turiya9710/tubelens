"""Job pipeline runner: meta -> non-English pre-flight -> transcript -> analyze -> detailed -> store."""

from __future__ import annotations

import csv
import json
import os
import random
import shutil
import threading
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

from tqdm import tqdm

from tubelens.config import (
    MAP_MODEL,
    REDUCE_MODEL,
    REDUCE_MODEL_CHEAP,
    SCHEMA_VERSION,
    Settings,
)
from tubelens.errors import JobError, RunAbort, has_429
from tubelens.llm.client import (
    analyze_once,
    batch_api_design_note,
    detailed_summary_one,
    make_client,
)
from tubelens.llm.prompts import PROMPT_VERSION
from tubelens.llm.schemas import (
    extract_field,
    extract_topics,
    valid_category,
)
from tubelens.models import Job, JobResult, RunSummary, SidecarV2, UsageStats, Video
from tubelens.pipeline.throttle import CircuitBreaker, ProxyMeter, RateLimiter
from tubelens.storage.ledger import Ledger
from tubelens.storage.local import atomic_write, safe_mirror_path
from tubelens.storage.r2 import build_key, r2_put, r2_settings
from tubelens.youtube.metadata import (
    prefetch_metadata,
    video_meta,
    video_url,
    ytdlp_metadata,
    ytdlp_proxy_url,
)
from tubelens.youtube.playlists import csv_row, merge_playlists
from tubelens.youtube.transcripts import (
    fetch_transcript_job,
    get_transcript_api,
    is_non_english_audio,
    webshare_configured,
)


def log(msg: str) -> None:
    tqdm.write(msg)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _langs(tracks: list) -> str:
    return ", ".join(
        f"{t.get('language_code', '?')}({'auto' if t.get('is_generated') else 'manual'})"
        for t in tracks or []
    )


def _pl_names(playlists: list) -> str:
    return "|".join(p["name"] for p in playlists or [])


class RunCtx:
    """Shared execution context passed explicitly to worker stages (no module globals)."""

    def __init__(
        self,
        *,
        run_id: str,
        client: Any,
        limiter: RateLimiter,
        breaker: CircuitBreaker,
        ledger: Ledger | None,
        max_attempts: int,
        detailed: bool,
        detailed_model: str,
        meta: dict[str, Video],
        api_missing: set[str],
        ytdlp_proxy: str,
        refresh_errors: bool,
        r2: dict[str, str] | None,
        settings: Settings | None = None,
        proxy_meter: ProxyMeter | None = None,
        ytdlp_metadata_fn: Callable[[str, str], Video] | None = None,
        transcript_api_getter: Callable | None = None,
        r2_put_fn: Callable | None = None,
    ):
        self.run_id = run_id
        self.client = client
        self.limiter = limiter
        self.breaker = breaker
        self.ledger = ledger
        self.max_attempts = max_attempts
        self.detailed = detailed
        self.detailed_model = detailed_model
        self.meta = meta
        self.api_missing = api_missing
        self.ytdlp_proxy = ytdlp_proxy
        self.refresh_errors = refresh_errors
        self.r2 = r2
        self.settings = settings or Settings()
        self.proxy_meter = proxy_meter
        self.ytdlp_metadata_fn = ytdlp_metadata_fn or ytdlp_metadata
        self.transcript_api_getter = transcript_api_getter
        self.r2_put_fn = r2_put_fn or r2_put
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


def run_stage(ctx: RunCtx, res: JobResult, stage: str, fn: Callable[[int], Any], max_attempts: int | None = None):
    """Run fn(attempt) with retries for transient JobErrors (exponential backoff + jitter)."""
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
            base = ctx.settings.block_retry_sleep if e.block else ctx.settings.retry_base_sleep
            delay = min(base * 2 ** (attempt - 1), 60.0) + random.uniform(0, 1)
            log(f"[retry] {res.video_id} {stage} attempt {attempt}/{max_attempts} failed ({e}); retrying in {delay:.0f}s")
            if ctx.abort.wait(delay):
                ctx.check_abort()
    raise AssertionError("unreachable")


def stage_meta(ctx: RunCtx, job: Job, res: JobResult) -> Video:
    cached = ctx.meta.get(job.video_id)
    if cached is not None:
        video = replace(cached)
    elif job.video_id in ctx.api_missing:
        raise JobError(
            "meta",
            "permanent",
            "not returned by the YouTube Data API (private, deleted or invalid ID)",
            reason="unavailable",
        )
    else:
        def once(attempt):
            ctx.breaker.gate()
            ctx.limiter.wait()
            v = ctx.ytdlp_metadata_fn(job.video_id, ctx.ytdlp_proxy)
            ctx.breaker.success()
            return v

        video = run_stage(ctx, res, "meta", once)
    video.is_short = video.is_short or job.is_short_hint
    return video


def stage_transcript(ctx: RunCtx, res: JobResult, video: Video) -> None:
    touched: list[int] = []

    def before() -> None:
        ctx.breaker.gate()
        ctx.limiter.wait()
        touched.append(1)

    def once(attempt):
        touched.clear()
        fetch_transcript_job(
            video,
            attempt,
            ctx.refresh_errors,
            before,
            cache_dir=ctx.settings.video_cache_dir,
            legacy_cache_dirs=(ctx.settings.legacy_video_cache_dir,),
            proxy_mode=ctx.settings.proxy_mode,
            proxy_meter=ctx.proxy_meter,
            api_getter=ctx.transcript_api_getter,
            ws_configured=ctx.settings.webshare_configured,
        )
        if touched:
            ctx.breaker.success()

    try:
        run_stage(ctx, res, "transcript", once)
    finally:
        res.proxy_kb = round(video.proxy_bytes / 1024, 1)


def _legacy_overrides(video_id: str, result: dict[str, Any], cache_dirs: tuple[Path, ...]) -> None:
    """Honour legacy per-ID .name.json / .category.json overrides so R2 keys stay stable."""
    for fname, field_, ok in (("name", "name", bool), ("category", "category", valid_category)):
        for cdir in cache_dirs:
            try:
                val = json.loads((cdir / f"{video_id}.{fname}.json").read_text(encoding="utf-8")).get(field_, "")
            except Exception:
                continue
            if val and ok(val):
                result[field_] = val
                break


def stage_analyze(ctx: RunCtx, res: JobResult, video: Video) -> dict[str, Any]:
    cache_dir = ctx.settings.video_cache_dir
    cache_dirs = ctx.settings.candidate_cache_dirs()
    cache_file = cache_dir / f"{video.video_id}.analysis.json"

    for cdir in cache_dirs:
        cand = cdir / f"{video.video_id}.analysis.json"
        if not cand.exists():
            continue
        try:
            cached = json.loads(cand.read_text(encoding="utf-8"))
            if (
                cached.get("model") == ctx.settings.map_model
                and cached.get("name")
                and cached.get("summary")
                and valid_category(cached.get("category"))
                and not (cached.get("skip") and ctx.refresh_errors)
            ):
                orig_chars = int(cached.get("transcript_original_chars", len(video.transcript)) or len(video.transcript))
                cached.setdefault("transcript_original_chars", orig_chars)
                cached.setdefault("transcript_truncated", orig_chars > ctx.settings.transcript_truncate)
                cached.setdefault("prompt_version", "")
                cached.setdefault("entities", [])
                cached.setdefault("frameworks", [])
                cached.setdefault("claims", [])
                cached.setdefault("usage", UsageStats().to_dict())
                res.transcript_original_chars = int(cached["transcript_original_chars"])
                res.transcript_truncated = bool(cached["transcript_truncated"])
                return cached
        except Exception:
            continue

    result = run_stage(
        ctx,
        res,
        "analyze",
        lambda attempt: analyze_once(
            ctx.client,
            video,
            model=ctx.settings.map_model,
            transcript_truncate=ctx.settings.transcript_truncate,
            thinking=ctx.settings.thinking,
            structured_outputs=ctx.settings.structured_outputs,
        ),
    )
    _legacy_overrides(video.video_id, result, cache_dirs)
    video.usage.add(result.get("usage"))
    res.usage = video.usage.to_dict()
    res.transcript_original_chars = int(result.get("transcript_original_chars", len(video.transcript)))
    res.transcript_truncated = bool(result.get("transcript_truncated", False))
    atomic_write(
        cache_file,
        json.dumps(
            {**video_meta(video), "model": ctx.settings.map_model, **result},
            indent=2,
            ensure_ascii=False,
        ),
    )
    return result


def stage_detailed(ctx: RunCtx, res: JobResult, video: Video) -> str:
    def once(attempt):
        video.error = ""
        out, usage = detailed_summary_one(
            ctx.client,
            video,
            ctx.detailed_model,
            ctx.settings.video_cache_dir,
            detailed_transcript_max=ctx.settings.detailed_transcript_max,
            legacy_cache_dirs=(ctx.settings.legacy_video_cache_dir,),
        )
        if not out:
            raise JobError("detailed", "transient", video.error or "detailed summary failed")
        video.usage.add(usage)
        res.usage = video.usage.to_dict()
        return out

    return run_stage(ctx, res, "detailed", once, max_attempts=1)


def build_markdown(video: Video, summary: str, detailed: str, analysis: dict[str, Any]) -> str:
    """Self-contained Markdown report with immutable YAML front matter."""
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


def build_sidecar(
    ctx: RunCtx,
    video: Video,
    analysis: dict[str, Any],
    key: str,
    playlists: list[dict[str, Any]],
    detailed: bool,
    *,
    previous_r2_keys: list[str] | None = None,
) -> dict[str, Any]:
    """Build the Sidecar v2 JSON metadata contract."""
    summary = analysis["summary"]
    thesis = str(analysis.get("thesis") or "").strip() or extract_field(summary, "THESIS")
    topics = analysis.get("topics")
    if not isinstance(topics, list) or not topics:
        topics = extract_topics(summary)
    entities = analysis.get("entities") if isinstance(analysis.get("entities"), list) else []
    frameworks = analysis.get("frameworks") if isinstance(analysis.get("frameworks"), list) else []
    claims = analysis.get("claims") if isinstance(analysis.get("claims"), list) else []
    orig_chars = int(analysis.get("transcript_original_chars", len(video.transcript)) or len(video.transcript))
    truncated = bool(analysis.get("transcript_truncated", False))
    usage_dict = video.usage.to_dict() if (video.usage.input_tokens or video.usage.output_tokens or video.usage.est_cost_usd) else UsageStats.from_dict(analysis.get("usage")).to_dict()

    sidecar = SidecarV2(
        schema_version=SCHEMA_VERSION,
        kind="video",
        video_id=video.video_id,
        url=video_url(video),
        title=video.title,
        channel=video.channel,
        channel_id=video.channel_id,
        channel_title=video.channel_title,
        upload_date=video.upload_date,
        published_at=video.published_at,
        duration_seconds=video.duration,
        is_short=video.is_short,
        language=analysis["language"],
        audio_language=video.audio_language,
        transcript_language=video.transcript_language,
        transcript_kind=video.transcript_kind,
        transcript_chars=len(video.transcript),
        transcript_original_chars=orig_chars,
        transcript_truncated=truncated,
        category=analysis["category"],
        friendly_name=analysis["name"],
        thesis=thesis,
        topics=topics,
        entities=entities,
        frameworks=frameworks,
        claims=claims,
        playlists=playlists,
        r2_key=key,
        r2_meta_key=key[:-3] + ".meta.json",
        previous_r2_keys=list(previous_r2_keys or []),
        models={"summary": ctx.settings.map_model, "detailed": ctx.detailed_model if detailed else ""},
        prompt_version=str(analysis.get("prompt_version") or PROMPT_VERSION),
        visibility=ctx.settings.visibility,
        usage=usage_dict,
        generated_at=_now_iso(),
    )
    return sidecar.to_dict()


def stage_store(ctx: RunCtx, res: JobResult, video: Video, analysis: dict[str, Any], detailed: str) -> None:
    """Write the local mirror (md + sidecar v2) first, then upload the same bytes to R2."""
    folder = ctx.r2.get("FOLDER") if ctx.r2 else ctx.settings.r2.folder
    key = build_key(
        video.video_id,
        analysis["name"],
        analysis["category"],
        video.channel or video.channel_title,
        folder=folder,
    )
    prev_entry = (ctx.ledger.get(video.video_id) if ctx.ledger else None) or {}
    prev_keys = list(prev_entry.get("previous_r2_keys") or [])
    prev_key = prev_entry.get("key", "")
    if prev_key and prev_key != key:
        if prev_key not in prev_keys:
            prev_keys.append(prev_key)
        log(f"[warn] {video.video_id}: key changed ({prev_key} -> {key}); the old object is not removed from R2")

    sidecar = build_sidecar(ctx, video, analysis, key, res.playlists, bool(detailed), previous_r2_keys=prev_keys)
    meta_key = sidecar["r2_meta_key"]
    md = build_markdown(video, analysis["summary"], detailed, analysis)
    meta_text = json.dumps(sidecar, indent=2, ensure_ascii=False)
    try:
        atomic_write(safe_mirror_path(ctx.settings.out_root, key), md)
        atomic_write(safe_mirror_path(ctx.settings.out_root, meta_key), meta_text)
    except (OSError, ValueError) as e:
        raise JobError("write", "transient", f"{type(e).__name__}: {e}"[:200])
    res.key = key
    if ctx.r2:
        def upload(attempt):
            ctx.r2_put_fn(ctx.r2, key, md.encode("utf-8"), "text/markdown; charset=utf-8")
            ctx.r2_put_fn(ctx.r2, meta_key, meta_text.encode("utf-8"), "application/json; charset=utf-8")

        run_stage(ctx, res, "upload", upload)
        res.uploaded = True


def process_job(ctx: RunCtx, job: Job, res: JobResult) -> None:
    video = stage_meta(ctx, job, res)
    res.title = video.title
    res.channel = video.channel
    res.url = video_url(video)
    res.duration = video.duration

    # Pre-flight defaultAudioLanguage check BEFORE spending proxy bandwidth on transcripts.
    if ctx.settings.skip_non_english and is_non_english_audio(video.audio_language):
        raise JobError(
            "meta",
            "permanent",
            f"defaultAudioLanguage is {video.audio_language!r} (skipped before transcript fetch)",
            reason="non_english_audio",
            detail={"audio_language": video.audio_language},
        )

    stage_transcript(ctx, res, video)
    res.transcript_original_chars = len(video.transcript)
    if len(video.transcript) < ctx.settings.min_transcript_chars:
        raise JobError(
            "transcript",
            "permanent",
            f"transcript too short ({len(video.transcript)} chars)",
            reason="too_short",
            detail={"tracks": video.tracks},
        )
    analysis = stage_analyze(ctx, res, video)
    if analysis["skip"]:
        raise JobError(
            "analyze",
            "permanent",
            "model judged the transcript too short or off-topic (SKIP)",
            reason="model_skip",
            detail={"tracks": video.tracks},
        )
    detailed = stage_detailed(ctx, res, video) if ctx.detailed else ""
    stage_store(ctx, res, video, analysis, detailed)


def _ledger_rec(res: JobResult, run_id: str) -> dict[str, Any]:
    return {
        "status": res.status,
        "stage": res.stage,
        "reason": res.reason,
        "error_kind": res.error_kind,
        "error": res.error,
        "retries": res.retries,
        "key": res.key,
        "uploaded": res.uploaded,
        "title": res.title,
        "channel": res.channel,
        "url": res.url,
        "duration": res.duration,
        "playlists": res.playlists,
        "detail": res.detail,
        "usage": res.usage,
        "transcript_truncated": res.transcript_truncated,
        "transcript_original_chars": res.transcript_original_chars,
        "run_id": run_id,
    }


def process_job_safe(ctx: RunCtx, job: Job) -> JobResult:
    res = JobResult(video_id=job.video_id)
    prev = (ctx.ledger.get(job.video_id) if ctx.ledger else None) or {}
    res.playlists = merge_playlists(prev.get("playlists", []), job.playlists)
    try:
        ctx.check_abort()
        process_job(ctx, job, res)
        res.status = "done"
    except JobError as e:
        res.stage, res.reason, res.error, res.error_kind = e.stage, e.reason, str(e), e.kind
        res.detail.update(e.detail)
        res.status = "deferred" if e.kind == "permanent" else "failed"
    except RunAbort as e:
        ctx.stop(e.reason, str(e))
        res.status, res.reason, res.error = "not_run", e.reason, str(e)
    except Exception as e:
        res.status, res.error_kind = "failed", "bug"
        res.stage = res.stage or "unexpected"
        res.error = f"{type(e).__name__}: {e}"[:300]
        log(f"[bug] {job.video_id}: {traceback.format_exc().strip().splitlines()[-3:]}")
    finally:
        if ctx.proxy_meter is not None:
            ctx.proxy_meter.maybe_save()
    if ctx.ledger is not None and res.status in ("done", "deferred", "failed"):
        ctx.ledger.record(job.video_id, _ledger_rec(res, ctx.run_id))
    if res.status in ("deferred", "failed"):
        log(
            f"[{res.status}] {job.video_id} {res.reason or res.stage}: {res.error[:120]}"
            + (f" — {res.title[:50]}" if res.title else "")
        )
    return res


def run_jobs(
    ctx: RunCtx,
    todo: list[Job],
    workers: int,
    retry_rounds: int,
    retry_cooldown: float,
) -> dict[str, JobResult]:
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
                        if streak >= ctx.settings.max_fail_streak:
                            ctx.stop(
                                "too_many_failures",
                                f"{streak} jobs failed in a row — something systemic is wrong; stopping",
                            )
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
        redo = [
            j
            for j in todo
            if results[j.video_id].status == "failed" and results[j.video_id].error_kind == "transient"
        ]
        if not redo:
            break
        log(f"[retry-round {rnd}/{retry_rounds}] {len(redo)} failed job(s); cooling down {retry_cooldown:.0f}s")
        if ctx.abort.wait(retry_cooldown):
            break
        execute(redo)
    return results


# ---------- Run artifacts ----------

def write_deferred_files(ledger: Ledger, state_dir: Path) -> int:
    rows = sorted(
        (e for e in ledger.entries.values() if e.get("status") == "deferred"),
        key=lambda e: (e.get("reason", ""), e["video_id"]),
    )
    atomic_write(
        Path(state_dir) / "deferred.jsonl",
        "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in rows),
    )
    tmp = Path(state_dir) / "deferred.csv.tmp"
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "Video ID", "Reason", "Title", "Channel", "Duration (s)", "Available Captions",
            "Playlists", "Error", "First Seen Run", "URL",
        ])
        for e in rows:
            w.writerow(csv_row([
                e["video_id"], e.get("reason", ""), e.get("title", ""), e.get("channel", ""),
                e.get("duration", 0), _langs(e.get("detail", {}).get("tracks")),
                _pl_names(e.get("playlists")), e.get("error", ""), e.get("first_seen_run", ""),
                e.get("url", ""),
            ]))
    os.replace(tmp, Path(state_dir) / "deferred.csv")
    return len(rows)


def write_index(out_root: Path, state_dir: Path) -> int:
    rows = []
    for p in sorted(Path(out_root).rglob("*.meta.json")):
        try:
            rows.append(json.loads(p.read_text(encoding="utf-8")))
        except Exception:
            log(f"[index] skipping unreadable {p}")
    atomic_write(
        Path(state_dir) / "index.jsonl",
        "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows),
    )
    return len(rows)


def write_run_artifacts(run_dir: Path, summary: dict[str, Any], results: list[JobResult]) -> None:
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    atomic_write(run_dir / "summary.json", json.dumps(summary, indent=2, ensure_ascii=False))
    with (run_dir / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "video_id", "status", "stage", "reason", "retries", "uploaded", "r2_key", "title",
            "channel", "duration_s", "playlists", "proxy_kb_est", "input_tokens", "output_tokens",
            "est_cost_usd", "error", "url",
        ])
        for r in results:
            u = r.usage or {}
            w.writerow(csv_row([
                r.video_id, r.status, r.stage, r.reason, r.retries, r.uploaded, r.key, r.title,
                r.channel, r.duration, _pl_names(r.playlists), r.proxy_kb,
                u.get("input_tokens", 0), u.get("output_tokens", 0), u.get("est_cost_usd", 0.0),
                r.error, r.url,
            ]))
    with (run_dir / "failed.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Video ID", "Playlists", "Stage", "Error"])
        for r in results:
            if r.status == "failed":
                w.writerow(csv_row([r.video_id, _pl_names(r.playlists), r.stage, r.error]))


def _refresh_done_playlists(
    entry: dict[str, Any],
    playlists: list[dict[str, Any]],
    r2_cfg: dict[str, str] | None,
    out_root: Path,
    *,
    r2_put_fn=r2_put,
) -> bool:
    key = entry.get("key", "")
    if not key.endswith(".md"):
        return False
    meta_key = key[:-3] + ".meta.json"
    path = safe_mirror_path(out_root, meta_key)
    try:
        meta = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False
    meta["playlists"] = playlists
    text = json.dumps(meta, indent=2, ensure_ascii=False)
    atomic_write(path, text)
    if r2_cfg and entry.get("uploaded"):
        try:
            r2_put_fn(r2_cfg, meta_key, text.encode("utf-8"), "application/json; charset=utf-8")
        except (JobError, RunAbort) as e:
            log(f"[playlists] sidecar for {entry['video_id']} updated locally, R2 upload failed ({e})")
    return True


def _print_hints(results: list[JobResult], settings: Settings) -> None:
    blocked = [
        r
        for r in results
        if r.status == "failed"
        and ("IpBlocked" in r.error or "RequestBlocked" in r.error or has_429(r.error) or "RetryError" in r.error)
    ]
    if not blocked:
        return
    if not settings.webshare_configured:
        print(
            "[hint] YouTube blocked/rate-limited your IP. Set WEBSHARE_PROXY_USERNAME/PASSWORD in .env "
            "(rotating residential) or slow down with --delay 3 --workers 2."
        )
    elif settings.proxy_mode != "always":
        print("[hint] blocks seen while --proxy-mode is not 'always'; use --proxy-mode always.")
    else:
        print(
            "[hint] blocks even through the proxy: raise --delay, lower --workers, and re-run "
            "(`--retry-failed`); nothing already finished is repeated."
        )


def _aggregate_usage(results: list[JobResult]) -> UsageStats:
    total = UsageStats()
    for r in results:
        total.add(r.usage)
    return total


def run_batch(
    args,
    jobs: dict[str, Job],
    settings: Settings,
    *,
    single: bool = False,
    proxy_meter: ProxyMeter | None = None,
    client_factory: Callable = make_client,
    api_fetch_videos_fn=None,
    api_channel_handles_fn=None,
    transcript_api_getter: Callable | None = None,
    ytdlp_metadata_fn: Callable[[str, str], Video] | None = None,
    r2_put_fn: Callable | None = None,
) -> int:
    """Plan, throttle, process, and report a set of videos. Exit codes: 0 ok, 1 failed, 2 aborted."""
    if getattr(args, "batch_api", False):
        print(batch_api_design_note())
        return 0

    started = datetime.now(timezone.utc)
    run_id = started.strftime("%Y%m%dT%H%M%S") + "-" + os.urandom(2).hex()
    ledger = Ledger(settings.state_dir)
    meter = proxy_meter if proxy_meter is not None else ProxyMeter(settings.proxy_budget_mb, settings.state_dir)

    if not jobs:
        wanted = {s for s, on in (("failed", args.retry_failed), ("deferred", args.retry_deferred)) if on}
        jobs = {
            vid: Job(vid, False, e.get("playlists", []))
            for vid, e in ledger.entries.items()
            if e.get("status") in wanted
        }
        if not jobs:
            print(f"[plan] nothing in the ledger with status {'/'.join(sorted(wanted))}")
            return 0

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
            if st == "failed" and int(e.get("fail_runs", 0)) >= settings.max_failed_runs and not args.retry_failed:
                stuck.append(j)
                continue
        todo.append(j)
    todo.sort(key=lambda j: 0 if (ledger.get(j.video_id) or {}).get("status") == "failed" else 1)
    left_for_later = 0
    if args.max_new and len(todo) > args.max_new:
        left_for_later = len(todo) - args.max_new
        todo = todo[: args.max_new]

    print(
        f"[plan] {len(jobs):,} unique video(s) · skipping {len(skip_done):,} done, "
        f"{len(skip_deferred):,} deferred, {len(stuck):,} failed {settings.max_failed_runs}+ runs · "
        f"processing {len(todo):,}"
        + (f" ({left_for_later:,} left for later runs)" if left_for_later else "")
    )
    if stuck:
        print(
            f"[plan] {len(stuck)} video(s) failed in {settings.max_failed_runs}+ runs and are parked; "
            f"look at state/ledger.jsonl, then --retry-failed to try them again"
        )
    if args.dry_run:
        for j in todo[:10]:
            print(f"        {j.video_id}  {_pl_names(j.playlists)}")
        if len(todo) > 10:
            print(f"        ... and {len(todo) - 10:,} more")
        print("[dry-run] nothing was fetched, written or uploaded")
        return 0

    settings.state_dir.mkdir(parents=True, exist_ok=True)
    settings.out_root.mkdir(parents=True, exist_ok=True)
    settings.video_cache_dir.mkdir(parents=True, exist_ok=True)

    r2_cfg, r2_missing = r2_settings()
    if r2_cfg and r2_missing:
        print("[r2] upload skipped - missing in .env: " + ", ".join(f"R2_{k}" for k in r2_missing))
        r2_cfg = None

    put_fn = r2_put_fn or r2_put
    changed = 0
    for j in skip_done + skip_deferred + stuck:
        e = ledger.get(j.video_id) or {}
        merged = merge_playlists(e.get("playlists", []), j.playlists)
        if merged != merge_playlists([], e.get("playlists", [])):
            if e.get("status") == "done":
                _refresh_done_playlists(e, merged, r2_cfg, settings.out_root, r2_put_fn=put_fn)
            ledger.set_playlists(j.video_id, merged)
            changed += 1
    if changed:
        print(f"[playlists] updated playlist membership of {changed} already-processed video(s)")

    api_key = settings.youtube_api_key
    meta_desc = "YouTube Data API" if api_key else "yt-dlp direct (set YOUTUBE_API_KEY for faster, safer metadata)"
    ws_ok = settings.webshare_configured or webshare_configured()
    if not ws_ok:
        tr_desc = "DIRECT from your IP (no WEBSHARE_* credentials)"
    elif settings.proxy_mode == "never":
        tr_desc = "direct (--proxy-mode never)"
    else:
        tr_desc = f"Webshare proxy, mode {settings.proxy_mode}"
    print(
        f"[run] {run_id} · metadata: {meta_desc} · transcripts: {tr_desc}"
        f" · R2: {'upload to ' + r2_cfg['BUCKET'] if r2_cfg else 'local only'}"
        f" · analysis: {'Haiku + Sonnet detailed' if args.detailed else 'Haiku only'}"
        f" · thinking: {settings.thinking}"
        + (" · skip-non-english: on" if settings.skip_non_english else "")
    )
    if not todo:
        write_deferred_files(ledger, settings.state_dir)
        write_index(settings.out_root, settings.state_dir)
        print("[done] nothing to process")
        return 0

    meta: dict[str, Video] = {}
    api_missing: set[str] = set()
    if api_key:
        meta, api_missing = prefetch_metadata(
            [j.video_id for j in todo],
            api_key,
            state_dir=settings.state_dir,
            fetch_videos_fn=api_fetch_videos_fn,
            channel_handles_fn=api_channel_handles_fn,
        )

    detailed_model = REDUCE_MODEL if args.reduce_model == "opus" else REDUCE_MODEL_CHEAP
    getter = transcript_api_getter or (
        lambda direct=False: get_transcript_api(
            direct=direct,
            proxy_meter=meter,
            username=settings.webshare_username or None,
            password=settings.webshare_password or None,
        )
    )

    ctx = RunCtx(
        run_id=run_id,
        client=client_factory(),
        limiter=RateLimiter(settings.delay, settings.jitter),
        breaker=CircuitBreaker(),
        ledger=ledger,
        max_attempts=max(1, settings.max_attempts),
        detailed=bool(args.detailed),
        detailed_model=detailed_model,
        meta=meta,
        api_missing=api_missing,
        ytdlp_proxy=ytdlp_proxy_url(settings.webshare_username, settings.webshare_password) if settings.ytdlp_proxy else "",
        refresh_errors=bool(args.retry_deferred or force),
        r2=r2_cfg,
        settings=settings,
        proxy_meter=meter,
        ytdlp_metadata_fn=ytdlp_metadata_fn,
        transcript_api_getter=getter,
        r2_put_fn=put_fn,
    )
    results = run_jobs(ctx, todo, settings.workers, settings.retry_rounds, settings.retry_cooldown)

    ordered = [results[j.video_id] for j in todo]
    counts = {s: sum(1 for r in ordered if r.status == s) for s in ("done", "deferred", "failed", "not_run")}
    deferred_total = write_deferred_files(ledger, settings.state_dir)
    indexed = write_index(settings.out_root, settings.state_dir)
    meter.save()
    usage_total = _aggregate_usage(ordered)

    run_dir = settings.state_dir / "runs" / run_id
    summary = RunSummary(
        run_id=run_id,
        started_at=started.isoformat(timespec="seconds"),
        finished_at=_now_iso(),
        stopped_reason=ctx.abort_reason,
        settings={
            "delay": settings.delay,
            "jitter": settings.jitter,
            "workers": settings.workers,
            "max_attempts": settings.max_attempts,
            "retry_rounds": settings.retry_rounds,
            "proxy_mode": settings.proxy_mode,
            "detailed": bool(args.detailed),
            "max_new": args.max_new,
            "thinking": settings.thinking,
            "transcript_truncate": settings.transcript_truncate,
            "skip_non_english": settings.skip_non_english,
            "structured_outputs": settings.structured_outputs,
            "prompt_version": PROMPT_VERSION,
            "schema_version": SCHEMA_VERSION,
            "metadata_source": "youtube_data_api" if api_key else "yt-dlp",
            "r2_upload": bool(r2_cfg),
            "out_root": str(settings.out_root),
            "cache_dir": str(settings.video_cache_dir),
            "map_model": MAP_MODEL,
        },
        counts=counts,
        skipped={
            "done": len(skip_done),
            "deferred": len(skip_deferred),
            "parked_failed": len(stuck),
            "left_for_later": left_for_later,
        },
        proxy_estimate={
            "run_bytes": meter.run_bytes,
            "month_bytes": meter.month_bytes,
            "budget_bytes": meter.budget,
        },
        usage_total=usage_total.to_dict(),
        uploaded_keys=[r.key for r in ordered if r.uploaded],
        items=[asdict(r) for r in ordered],
    ).to_dict()
    write_run_artifacts(run_dir, summary, ordered)

    print(
        f"\n[run] done {counts['done']} · deferred {counts['deferred']} · failed {counts['failed']} · "
        f"not run {counts['not_run']}"
        + (f" · stopped: {ctx.abort_reason}" if ctx.abort_reason else "")
    )
    deferred_now = Counter(r.reason for r in ordered if r.status == "deferred")
    if deferred_now:
        print(f"[run] deferred this run: {dict(deferred_now)}  (all {deferred_total} in {settings.state_dir}/deferred.csv)")
    if meter.run_bytes:
        print(
            f"[proxy] est. {meter.run_bytes / 1048576:.1f} MB this run · "
            f"{meter.month_bytes / 1048576:.1f} MB this month"
            + (f" of {meter.budget / 1048576:.0f} MB budget" if meter.budget else "")
            + " (estimate — compare with the Webshare dashboard)"
        )
    if usage_total.input_tokens or usage_total.output_tokens:
        print(
            f"[usage] in={usage_total.input_tokens:,} out={usage_total.output_tokens:,} "
            f"cache_read={usage_total.cache_read_tokens:,} cache_write={usage_total.cache_creation_input_tokens:,} "
            f"est_cost=${usage_total.est_cost_usd:.5f}"
        )
    print(
        f"[run] files: {settings.out_root}/ · summary: {run_dir}/summary.csv · "
        f"index: {indexed} sidecar(s) in {settings.state_dir}/index.jsonl"
    )
    if counts["failed"]:
        print(f"[run] failures: {run_dir}/failed.csv  (retry with: python tubelens.py --retry-failed)")
    _print_hints(ordered, settings)

    if single:
        r = ordered[0]
        if r.status == "done":
            dest = safe_mirror_path(settings.out_root, r.key)
            if args.output:
                shutil.copyfile(dest, args.output)
                print(f"\n[done] wrote {dest} (copy: {args.output})")
            else:
                print(f"\n[done] wrote {dest}")
        else:
            print(f"\n[{r.status}] {r.reason or r.stage}: {r.error}")
    if ctx.abort_reason:
        return 2
    return 1 if counts["failed"] else 0
