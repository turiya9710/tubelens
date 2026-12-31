"""Anthropic LLM client, thinking configuration, usage telemetry, and high-level calls."""

from __future__ import annotations

import json
import time
from typing import Any

import anthropic
from anthropic import Anthropic

from tubelens.config import (
    DEFAULT_TRANSCRIPT_TRUNCATE,
    DETAILED_TRANSCRIPT_MAX,
    MAP_MODEL,
    MIN_TRANSCRIPT_CHARS,
    R2_CATEGORIES,
    R2_DEFAULT_CATEGORY,
)
from tubelens.errors import FATAL_LLM_ERRORS, JobError, RunAbort
from tubelens.llm.prompts import (
    DETAILED_SUMMARY_PROMPT,
    PROMPT_VERSION,
    analysis_user_content,
    map_user_content,
)
from tubelens.llm.providers import (
    LLMRequest,
    LLMResponse,
    estimate_cost_usd,
    register_provider,
)
from tubelens.llm.schemas import (
    ANALYSIS_TOOL_NAME,
    analysis_tool_definition,
    cat_norm,
    parse_analysis,
    parse_structured_analysis,
    pascal,
)
from tubelens.models import UsageStats, Video

_THINKING_BUDGETS: dict[str, int] = {
    "minimal": 1024,
    "low": 2048,
    "medium": 4096,
    "high": 8192,
}


def make_client() -> Anthropic:
    """Create the default Anthropic SDK client."""
    return Anthropic()


def build_thinking_param(mode: str) -> dict[str, Any] | None:
    """Translate --thinking mode into Anthropic API `thinking` parameter.

    - 'off': explicitly disables thinking (`{"type": "disabled"}`)
    - 'minimal' / 'low' / 'medium' / 'high': enables thinking with a bounded budget
    - 'default': returns None (omit param, let Anthropic model default apply)
    """
    norm = (mode or "off").strip().lower()
    if norm == "default":
        return None
    if norm in ("off", "none", "disabled"):
        return {"type": "disabled"}
    budget = _THINKING_BUDGETS.get(norm)
    if budget is None:
        raise ValueError(f"Unsupported thinking mode {mode!r}")
    return {"type": "enabled", "budget_tokens": budget}


def response_text(resp: Any) -> str:
    """Join text blocks of an Anthropic response (skipping ThinkingBlock/ToolUseBlock)."""
    text = "".join(b.text for b in getattr(resp, "content", []) if getattr(b, "type", "") == "text").strip()
    if not text:
        raise ValueError(f"no text in response (stop_reason={getattr(resp, 'stop_reason', None)})")
    return text


def _extract_tool_input(resp: Any, tool_name: str) -> dict[str, Any] | None:
    for block in getattr(resp, "content", []):
        if getattr(block, "type", "") == "tool_use" and getattr(block, "name", "") == tool_name:
            inp = getattr(block, "input", None)
            if isinstance(inp, dict):
                return inp
    return None


def extract_usage(resp: Any, model: str, *, batch_api: bool = False) -> UsageStats:
    """Extract token telemetry from an Anthropic response object and estimate cost."""
    u = getattr(resp, "usage", None)
    if u is None:
        return UsageStats()
    if isinstance(u, dict):
        inp = int(u.get("input_tokens") or 0)
        out = int(u.get("output_tokens") or 0)
        cache_read = int(u.get("cache_read_input_tokens", u.get("cache_read_tokens", 0)) or 0)
        cache_write = int(u.get("cache_creation_input_tokens") or 0)
    else:
        inp = int(getattr(u, "input_tokens", 0) or 0)
        out = int(getattr(u, "output_tokens", 0) or 0)
        cache_read = int(getattr(u, "cache_read_input_tokens", 0) or 0)
        cache_write = int(getattr(u, "cache_creation_input_tokens", 0) or 0)
    cost = estimate_cost_usd(
        model,
        inp,
        out,
        cache_read,
        cache_write,
        batch_api=batch_api,
    )
    return UsageStats(
        input_tokens=inp,
        output_tokens=out,
        cache_read_tokens=cache_read,
        cache_creation_input_tokens=cache_write,
        est_cost_usd=cost,
    )


def classify_llm_error(exc: Exception, stage: str) -> JobError:
    """Map Anthropic API failure to JobError; fatal auth/billing errors raise RunAbort."""
    name = type(exc).__name__
    low = str(exc).lower()
    if name in FATAL_LLM_ERRORS:
        raise RunAbort(
            "llm_auth",
            f"Anthropic API rejected the request ({name}) — check ANTHROPIC_API_KEY / billing",
        )
    if isinstance(exc, anthropic.BadRequestError) and "credit balance" in low:
        raise RunAbort("llm_credits", "Anthropic credit balance too low")
    return JobError(stage, "transient", f"{name}: {str(exc)[:200]}")


def _create_message(client: Any, kwargs: dict[str, Any]) -> Any:
    """Invoke client.messages.create while remaining tolerant of minimal test doubles."""
    try:
        return client.messages.create(**kwargs)
    except TypeError:
        # Backward compatibility for simple fake clients accepting only (model, max_tokens, messages).
        minimal = {k: kwargs[k] for k in ("model", "max_tokens", "messages") if k in kwargs}
        return client.messages.create(**minimal)


class AnthropicProvider:
    """LLMProvider implementation backed by the Anthropic Messages API."""

    name = "anthropic"

    def __init__(self, client: Any | None = None):
        self._client = client if client is not None else make_client()

    def supports_structured_output(self) -> bool:
        return True

    def estimate_cost(self, model: str, usage: UsageStats, *, batch_api: bool = False) -> float:
        return estimate_cost_usd(
            model,
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.cache_creation_input_tokens,
            batch_api=batch_api,
        )

    def complete(self, request: LLMRequest) -> LLMResponse:
        max_tokens = request.max_tokens
        kwargs: dict[str, Any] = {
            "model": request.model,
            "max_tokens": max_tokens,
            "messages": request.messages,
        }
        if request.system:
            kwargs["system"] = request.system
        thinking_param = build_thinking_param(request.thinking)
        if thinking_param is not None:
            kwargs["thinking"] = thinking_param
            if thinking_param.get("type") == "enabled":
                kwargs["max_tokens"] = max(max_tokens, int(thinking_param["budget_tokens"]) + 1024)
        if request.tools:
            kwargs["tools"] = request.tools
            if request.tool_choice is not None:
                kwargs["tool_choice"] = request.tool_choice

        resp = _create_message(self._client, kwargs)
        usage = extract_usage(resp, request.model)
        structured = None
        if request.tools:
            tool_name = request.tools[0].get("name", "")
            structured = _extract_tool_input(resp, tool_name)
        text = ""
        try:
            text = response_text(resp)
        except ValueError:
            if structured is None:
                raise
        return LLMResponse(
            text=text,
            structured=structured,
            usage=usage,
            stop_reason=str(getattr(resp, "stop_reason", "") or ""),
            model=request.model,
            raw=resp,
        )


register_provider("anthropic", AnthropicProvider)


def batch_api_design_note() -> str:
    """Design note printed when --batch-api is requested (not yet submitted live)."""
    return (
        "[batch-api] Anthropic Message Batches API mode is stubbed in v2.0.\n"
        "Design:\n"
        "  1. Build JSONL requests with custom_id=<video_id>, params matching the\n"
        "     single-call `submit_video_analysis` tool_use payload.\n"
        "  2. Submit via `client.messages.batches.create(requests=...)` for 50% off\n"
        "     input/output token pricing (24h async turnaround).\n"
        "  3. Persist batch_id in state/batches/<run_id>.json and poll/resume with\n"
        "     `client.messages.batches.results(batch_id)` to write caches, sidecars, and R2.\n"
        "  Cost multiplier is already supported via `estimate_cost_usd(..., batch_api=True)`."
    )


def analyze_once(
    client: Any,
    video: Video,
    *,
    model: str = MAP_MODEL,
    transcript_truncate: int = DEFAULT_TRANSCRIPT_TRUNCATE,
    thinking: str = "off",
    structured_outputs: bool = True,
) -> dict[str, Any]:
    """Run one single-call analysis against a video transcript.

    Uses Anthropic structured outputs (`tool_use`: `submit_video_analysis`) when
    enabled and supported; transparently falls back to text + regex `parse_analysis()`
    when a response contains freeform text (e.g., fallback or legacy test doubles).
    """
    original_chars = len(video.transcript)
    truncated = original_chars > transcript_truncate
    transcript = video.transcript[:transcript_truncate]

    thinking_param = build_thinking_param(thinking)
    thinking_enabled = bool(thinking_param and thinking_param.get("type") == "enabled")

    kwargs: dict[str, Any] = {
        "model": model,
        "max_tokens": 4000,
        "messages": [{"role": "user", "content": analysis_user_content(video, transcript, structured=structured_outputs)}],
    }
    if thinking_param is not None:
        kwargs["thinking"] = thinking_param
        if thinking_enabled:
            kwargs["max_tokens"] = max(4000, int(thinking_param["budget_tokens"]) + 1024)

    used_structured_kw = False
    if structured_outputs:
        kwargs["tools"] = [analysis_tool_definition()]
        # Forced tool_choice cannot be combined with extended thinking on Anthropic API.
        kwargs["tool_choice"] = (
            {"type": "auto"}
            if (thinking_enabled or thinking == "default")
            else {"type": "tool", "name": ANALYSIS_TOOL_NAME}
        )
        used_structured_kw = True

    try:
        try:
            resp = client.messages.create(**kwargs)
        except TypeError:
            # Simple fake/legacy client without thinking/tools parameters: fall back to text prompt.
            used_structured_kw = False
            fallback_kwargs = {
                "model": model,
                "max_tokens": 4000,
                "messages": [{"role": "user", "content": analysis_user_content(video, transcript, structured=False)}],
            }
            resp = client.messages.create(**fallback_kwargs)
    except Exception as e:
        raise classify_llm_error(e, "analyze") from e

    usage = extract_usage(resp, model)
    parsed: dict[str, Any] | None = None
    tail = ""

    if used_structured_kw:
        tool_input = _extract_tool_input(resp, ANALYSIS_TOOL_NAME)
        if tool_input is not None:
            parsed = parse_structured_analysis(tool_input)
            if parsed is None:
                tail = json.dumps(tool_input, ensure_ascii=False)[-200:]
                raise JobError(
                    "analyze",
                    "transient",
                    "structured analysis payload is missing required valid fields",
                    detail={"reply_tail": tail},
                )

    if parsed is None:
        try:
            text = response_text(resp)
        except Exception as e:
            raise classify_llm_error(e, "analyze") from e
        tail = text[-200:]
        # Try JSON payload first in case a model echoed JSON in text, then regex trailer fallback.
        if text.lstrip().startswith("{"):
            try:
                parsed = parse_structured_analysis(json.loads(text))
            except ValueError:
                parsed = None
        if parsed is None:
            parsed = parse_analysis(text)

    if parsed is None:
        raise JobError(
            "analyze",
            "transient",
            "model reply is missing a valid NAME/CATEGORY/LANGUAGE trailer",
            detail={"reply_tail": tail},
        )

    parsed["prompt_version"] = PROMPT_VERSION
    parsed["transcript_truncated"] = truncated
    parsed["transcript_original_chars"] = original_chars
    parsed["usage"] = usage.to_dict()
    return parsed


def summarize_one(
    client: Any,
    video: Video,
    cache_dir,
    *,
    model: str = MAP_MODEL,
    min_transcript_chars: int = MIN_TRANSCRIPT_CHARS,
    transcript_truncate: int = DEFAULT_TRANSCRIPT_TRUNCATE,
    thinking: str = "off",
    legacy_cache_dirs: tuple = (),
) -> Video:
    """Channel-mode per-video map summary with unified cache lookup."""
    cache_file = cache_dir / f"{video.video_id}.summary.json"
    for cand in (cache_dir, *legacy_cache_dirs):
        f = cand / f"{video.video_id}.summary.json"
        if f.exists():
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
                video.summary = data.get("summary", "")
                if data.get("usage"):
                    video.usage.add(data["usage"])
                return video
            except Exception:
                continue
    if not video.transcript or len(video.transcript) < min_transcript_chars:
        return video

    transcript = video.transcript[:transcript_truncate]
    thinking_param = build_thinking_param(thinking)
    kwargs: dict[str, Any] = {
        "model": model,
        "max_tokens": 4000,
        "messages": [{"role": "user", "content": map_user_content(video, transcript)}],
    }
    if thinking_param is not None:
        kwargs["thinking"] = thinking_param
        if thinking_param.get("type") == "enabled":
            kwargs["max_tokens"] = max(4000, int(thinking_param["budget_tokens"]) + 1024)

    for attempt in range(3):
        try:
            resp = _create_message(client, kwargs)
            video.summary = response_text(resp)
            usage = extract_usage(resp, model)
            video.usage.add(usage)
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(
                json.dumps(
                    {
                        "video_id": video.video_id,
                        "title": video.title,
                        "upload_date": video.upload_date,
                        "duration": video.duration,
                        "is_short": video.is_short,
                        "summary": video.summary,
                        "prompt_version": PROMPT_VERSION,
                        "usage": usage.to_dict(),
                    },
                    indent=2,
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            return video
        except Exception as e:
            if attempt == 2:
                video.error = f"map failed: {e}"
                print(f"[summary] map summary failed: {e}")
                return video
            time.sleep(2 ** attempt)
    return video


def detailed_summary_one(
    client: Any,
    video: Video,
    model: str,
    cache_dir,
    *,
    detailed_transcript_max: int = DETAILED_TRANSCRIPT_MAX,
    thinking: str = "default",
    legacy_cache_dirs: tuple = (),
) -> tuple[str, UsageStats]:
    """Run DETAILED_SUMMARY_PROMPT over the full transcript. Cached per video + model."""
    cache_file = cache_dir / f"{video.video_id}.detailed.json"
    for cand in (cache_dir, *legacy_cache_dirs):
        f = cand / f"{video.video_id}.detailed.json"
        if f.exists():
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
                if data.get("model") == model and data.get("detailed_summary"):
                    return data["detailed_summary"], UsageStats.from_dict(data.get("usage"))
            except Exception:
                continue

    prompt = DETAILED_SUMMARY_PROMPT.replace(
        "[PASTE TRANSCRIPT HERE]", video.transcript[:detailed_transcript_max]
    )
    thinking_param = build_thinking_param(thinking)
    kwargs: dict[str, Any] = {
        "model": model,
        "max_tokens": 16000,
        "messages": [{"role": "user", "content": prompt}],
    }
    if thinking_param is not None:
        kwargs["thinking"] = thinking_param
        if thinking_param.get("type") == "enabled":
            kwargs["max_tokens"] = max(16000, int(thinking_param["budget_tokens"]) + 1024)

    for attempt in range(3):
        try:
            resp = _create_message(client, kwargs)
            text = response_text(resp)
            usage = extract_usage(resp, model)
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(
                json.dumps(
                    {
                        "video_id": video.video_id,
                        "title": video.title,
                        "upload_date": video.upload_date,
                        "duration": video.duration,
                        "is_short": video.is_short,
                        "model": model,
                        "detailed_summary": text,
                        "usage": usage.to_dict(),
                    },
                    indent=2,
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            return text, usage
        except Exception as e:
            if attempt == 2:
                video.error = f"detailed summary failed: {e}"
                print(f"[summary] detailed summary failed: {e}")
                return "", UsageStats()
            time.sleep(2 ** attempt)
    return "", UsageStats()


def category_for(
    yt_id: str,
    title: str,
    context: str,
    cache_dir,
    *,
    client: Any | None = None,
    model: str = MAP_MODEL,
) -> str:
    """Pick the R2 folder category for channel-level synthesis. Cached per ID."""
    cache_file = cache_dir / f"{yt_id}.category.json"
    if cache_file.exists():
        try:
            cat = json.loads(cache_file.read_text(encoding="utf-8")).get("category", "")
            if cat in R2_CATEGORIES or cat == R2_DEFAULT_CATEGORY:
                return cat
        except Exception:
            pass

    options = "\n".join(f"- {k}: {v}" for k, v in R2_CATEGORIES.items())
    prompt = (
        "Pick the single best category for this YouTube content, judged by its main subject.\n\n"
        f"Categories:\n{options}\n\n"
        "Reply with only the category name exactly as written. "
        f"If none fit, reply {R2_DEFAULT_CATEGORY}.\n\n"
        f"Title: {title}\n\n{context[:3000]}"
    )
    try:
        llm = client if client is not None else make_client()
        resp = _create_message(llm, {
            "model": model,
            "max_tokens": 2000,
            "messages": [{"role": "user", "content": prompt}],
        })
        answer = cat_norm(response_text(resp).splitlines()[0])
        for cat in (*R2_CATEGORIES, R2_DEFAULT_CATEGORY):
            if answer == cat_norm(cat):
                cache_file.parent.mkdir(parents=True, exist_ok=True)
                cache_file.write_text(json.dumps({"category": cat}), encoding="utf-8")
                return cat
        print(f"[r2] unrecognized category {answer!r}; using {R2_DEFAULT_CATEGORY}")
    except Exception as e:
        print(f"[r2] category lookup failed ({type(e).__name__}: {e}); using {R2_DEFAULT_CATEGORY}")
    return R2_DEFAULT_CATEGORY


def friendly_name(
    yt_id: str,
    kind: str,
    title: str,
    context: str,
    cache_dir,
    *,
    client: Any | None = None,
    model: str = MAP_MODEL,
) -> str:
    """Short PascalCase name describing what channel content is about. Cached per ID."""
    cache_file = cache_dir / f"{yt_id}.name.json"
    if cache_file.exists():
        try:
            name = json.loads(cache_file.read_text(encoding="utf-8")).get("name", "")
            if name:
                return name
        except Exception:
            pass

    prompt = (
        f"Give a short file name for this YouTube {kind}. Rules: 2-5 words, PascalCase, "
        "letters and digits only (no spaces, hyphens, underscores or punctuation), max 40 "
        "characters. Capture the core subject semantically - do NOT copy the title or channel "
        "name, and avoid filler words like Video, Summary, Channel. Reply with only the name.\n\n"
        f"Title: {title}\n\n{context[:3000]}"
    )
    try:
        llm = client if client is not None else make_client()
        resp = _create_message(llm, {
            "model": model,
            "max_tokens": 2000,
            "messages": [{"role": "user", "content": prompt}],
        })
        name = pascal(response_text(resp).splitlines()[0])
        if name:
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(json.dumps({"name": name}), encoding="utf-8")
            return name
    except Exception as e:
        print(f"[r2] name generation failed ({type(e).__name__}: {e}); using title")
    return pascal(title) or "Untitled"
