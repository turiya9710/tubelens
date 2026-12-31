"""Structured output JSON schemas and parsing/validation helpers for LLM replies."""

from __future__ import annotations

import re
from typing import Any

from tubelens.config import R2_CATEGORIES, R2_DEFAULT_CATEGORY

ANALYSIS_TOOL_NAME = "submit_video_analysis"

ENTITY_TYPES: tuple[str, ...] = (
    "person",
    "book",
    "paper",
    "company",
    "tool",
    "concept",
    "protocol",
    "org",
)

ALL_CATEGORIES: tuple[str, ...] = (*R2_CATEGORIES.keys(), R2_DEFAULT_CATEGORY)

_TRAILER_RE = re.compile(
    r"^[ \t>*_#-]*(NAME|CATEGORY|LANGUAGE)[ \t*_]*:[ \t*_]*(.*?)[ \t*_`]*$",
    re.M | re.I,
)


def pascal(text: str) -> str:
    """'deep work & attention' -> 'DeepWorkAttention'. ASCII letters/digits only."""
    return "".join(w[:1].upper() + w[1:] for w in re.findall(r"[A-Za-z0-9]+", text or ""))[:60]


def cat_norm(text: str) -> str:
    """Forgiving comparison: 'News & Politics' == 'NewsAndPolitics'."""
    return re.sub(r"[^a-z0-9]", "", (text or "").lower()).replace("and", "")


def valid_category(cat: Any) -> bool:
    return cat in R2_CATEGORIES or cat == R2_DEFAULT_CATEGORY


def match_category(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    wanted = cat_norm(raw)
    if not wanted:
        return None
    return next((c for c in ALL_CATEGORIES if cat_norm(c) == wanted), None)


def analysis_input_schema() -> dict[str, Any]:
    """JSON Schema (Draft-friendly) for the single-call structured video analysis."""
    return {
        "type": "object",
        "additionalProperties": False,
        "required": [
            "thesis",
            "claims",
            "frameworks",
            "topics",
            "entities",
            "name",
            "category",
            "language",
            "skip",
        ],
        "properties": {
            "thesis": {
                "type": "string",
                "description": "1 sentence summarizing what the creator argues or teaches.",
            },
            "claims": {
                "type": "array",
                "description": "3-5 specific, substantive claims made in the video.",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["text", "verifiable"],
                    "properties": {
                        "text": {"type": "string"},
                        "verifiable": {"type": "boolean"},
                        "timestamp_hint": {"type": "string"},
                    },
                },
            },
            "frameworks": {
                "type": "array",
                "description": "Mental models, frameworks, analogies, or recurring concepts.",
                "items": {"type": "string"},
            },
            "topics": {
                "type": "array",
                "description": "3-5 short canonical topic tags (no leading #).",
                "items": {"type": "string"},
            },
            "entities": {
                "type": "array",
                "description": "Notable people, books, papers, companies, tools, protocols, concepts, or orgs.",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["name", "type"],
                    "properties": {
                        "name": {"type": "string"},
                        "type": {"type": "string", "enum": list(ENTITY_TYPES)},
                    },
                },
            },
            "name": {
                "type": "string",
                "description": "2-5 word PascalCase identifier, ASCII letters/digits only, max 40 chars.",
            },
            "category": {
                "type": "string",
                "enum": list(ALL_CATEGORIES),
                "description": "Best matching category folder.",
            },
            "language": {
                "type": "string",
                "description": "ISO 639-1 code of the transcript's main language (e.g. en).",
            },
            "skip": {
                "type": "boolean",
                "description": "True only if transcript is too short, noise, or off-topic.",
            },
        },
    }


def analysis_tool_definition() -> dict[str, Any]:
    """Anthropic tool_use definition for structured video analysis."""
    return {
        "name": ANALYSIS_TOOL_NAME,
        "description": "Record the complete structured analysis, classification, and GraphRAG metadata for a video.",
        "input_schema": analysis_input_schema(),
    }


def _clean_str_list(items: Any) -> list[str]:
    if not isinstance(items, list):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        s = str(item).strip(" #*_`")
        if not s:
            continue
        key = s.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(s)
    return out


def _normalize_claims(items: Any) -> list[dict[str, Any]]:
    if not isinstance(items, list):
        return []
    out: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, str):
            text = item.strip()
            if text:
                out.append({"text": text, "verifiable": True})
        elif isinstance(item, dict):
            text = str(item.get("text") or "").strip()
            if not text:
                continue
            entry: dict[str, Any] = {
                "text": text,
                "verifiable": bool(item.get("verifiable", True)),
            }
            ts = str(item.get("timestamp_hint") or "").strip()
            if ts:
                entry["timestamp_hint"] = ts
            out.append(entry)
    return out


def _normalize_entities(items: Any) -> list[dict[str, str]]:
    if not isinstance(items, list):
        return []
    out: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for item in items:
        if isinstance(item, str):
            name, etype = item.strip(), "concept"
        elif isinstance(item, dict):
            name = str(item.get("name") or "").strip()
            raw_type = str(item.get("type") or "concept").strip().lower()
            etype = raw_type if raw_type in ENTITY_TYPES else "concept"
        else:
            continue
        if not name:
            continue
        key = (name.lower(), etype)
        if key in seen:
            continue
        seen.add(key)
        out.append({"name": name, "type": etype})
    return out


def format_summary_from_structured(data: dict[str, Any]) -> str:
    """Render the human-readable THESIS/CLAIMS/MODELS/TOPICS Markdown summary from structured fields."""
    if data.get("skip"):
        return "SKIP"
    lines: list[str] = []
    thesis = str(data.get("thesis") or "").strip()
    if thesis:
        lines.append(f"THESIS: {thesis}")
    claims = data.get("claims") or []
    if claims:
        lines.append("CLAIMS:")
        for c in claims:
            text = c["text"] if isinstance(c, dict) else str(c)
            lines.append(f"- {text}")
    frameworks = data.get("frameworks") or []
    if frameworks:
        lines.append("MODELS: " + "; ".join(str(f) for f in frameworks))
    topics = data.get("topics") or []
    if topics:
        lines.append("TOPICS: " + ", ".join(str(t) for t in topics))
    return "\n".join(lines).strip()


def parse_structured_analysis(payload: Any) -> dict[str, Any] | None:
    """Validate and normalize a structured analysis dict (from tool_use or json_schema)."""
    if not isinstance(payload, dict):
        return None
    raw_name = payload.get("name")
    name = pascal(str(raw_name))[:40] if raw_name else ""
    category = match_category(payload.get("category"))
    language = re.sub(r"[^a-z-]", "", str(payload.get("language") or "").lower())[:8]
    skip = bool(payload.get("skip", False))
    thesis = str(payload.get("thesis") or "").strip()
    claims = _normalize_claims(payload.get("claims"))
    frameworks = _clean_str_list(payload.get("frameworks"))
    topics = _clean_str_list(payload.get("topics"))
    entities = _normalize_entities(payload.get("entities"))

    if not (name and category):
        return None
    if not skip and not thesis:
        return None

    normalized = {
        "thesis": thesis,
        "claims": claims,
        "frameworks": frameworks,
        "topics": topics,
        "entities": entities,
        "name": name,
        "category": category,
        "language": language or "en",
        "skip": skip,
    }
    normalized["summary"] = format_summary_from_structured(normalized)
    return normalized


# ---------- Regex fallback parsers (kept for backward compatibility & fallback mode) ----------

def extract_field(summary: str, label: str) -> str:
    m = re.search(rf"^[ \t*_-]*{label}[ \t*_]*:[ \t*_]*(.+?)[ \t*_]*$", summary, re.M | re.I)
    return m.group(1).strip() if m else ""


def extract_topics(summary: str) -> list[str]:
    raw = extract_field(summary, "TOPICS").strip(" #*_`")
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


def _extract_claims_from_text(summary: str) -> list[dict[str, Any]]:
    m = re.search(
        r"^[ \t*_-]*CLAIMS[ \t*_]*:[ \t*_]*\r?\n((?:[ \t]*(?:[-*•]|\d+\.)[ \t]+.+\r?\n?)+)",
        summary,
        re.M | re.I,
    )
    if not m:
        return []
    out: list[dict[str, Any]] = []
    for line in m.group(1).splitlines():
        item = re.sub(r"^[ \t]*(?:[-*•]|\d+\.)[ \t]+", "", line).strip()
        if item:
            out.append({"text": item, "verifiable": True})
    return out


def _extract_frameworks_from_text(summary: str) -> list[str]:
    raw = extract_field(summary, "MODELS").strip(" #*_`")
    if not raw:
        return []
    return [f.strip(" #*_`") for f in re.split(r"[,;|]", raw) if f.strip(" #*_`")]


def parse_analysis(text: str) -> dict[str, Any] | None:
    """Split a freeform model reply into summary + NAME/CATEGORY/LANGUAGE trailer.

    Returns None when the trailer is missing or invalid (the caller retries).
    """
    last: dict[str, tuple[int, str]] = {}
    for m in _TRAILER_RE.finditer(text or ""):
        last[m.group(1).upper()] = (m.start(), m.group(2).strip())
    if not all(k in last for k in ("NAME", "CATEGORY", "LANGUAGE")):
        return None
    summary = text[: min(pos for pos, _ in last.values())].strip()
    name = pascal(last["NAME"][1])[:40]
    category = match_category(last["CATEGORY"][1])
    language = re.sub(r"[^a-z-]", "", last["LANGUAGE"][1].lower())[:8]
    if not (summary and name and category):
        return None
    skip = summary.strip().upper().startswith("SKIP")
    return {
        "summary": summary,
        "name": name,
        "category": category,
        "language": language,
        "skip": skip,
        "thesis": "" if skip else extract_field(summary, "THESIS"),
        "topics": [] if skip else extract_topics(summary),
        "claims": [] if skip else _extract_claims_from_text(summary),
        "frameworks": [] if skip else _extract_frameworks_from_text(summary),
        "entities": [],
    }
