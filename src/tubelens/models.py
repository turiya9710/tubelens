"""Data models for tubelens pipeline, usage telemetry, and Sidecar v2."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from tubelens.config import SCHEMA_VERSION


@dataclass
class UsageStats:
    """Token and estimated-cost telemetry accumulated across LLM calls."""

    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_creation_input_tokens: int = 0
    est_cost_usd: float = 0.0

    def add(self, other: "UsageStats | dict[str, Any] | None") -> "UsageStats":
        if other is None:
            return self
        if isinstance(other, dict):
            self.input_tokens += int(other.get("input_tokens") or 0)
            self.output_tokens += int(other.get("output_tokens") or 0)
            self.cache_read_tokens += int(
                other.get("cache_read_tokens", other.get("cache_read_input_tokens", 0)) or 0
            )
            self.cache_creation_input_tokens += int(other.get("cache_creation_input_tokens") or 0)
            self.est_cost_usd = round(self.est_cost_usd + float(other.get("est_cost_usd") or 0.0), 8)
            return self
        self.input_tokens += int(other.input_tokens)
        self.output_tokens += int(other.output_tokens)
        self.cache_read_tokens += int(other.cache_read_tokens)
        self.cache_creation_input_tokens += int(other.cache_creation_input_tokens)
        self.est_cost_usd = round(self.est_cost_usd + float(other.est_cost_usd), 8)
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_creation_input_tokens": self.cache_creation_input_tokens,
            "est_cost_usd": round(self.est_cost_usd, 8),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "UsageStats":
        if not data:
            return cls()
        return cls(
            input_tokens=int(data.get("input_tokens") or 0),
            output_tokens=int(data.get("output_tokens") or 0),
            cache_read_tokens=int(
                data.get("cache_read_tokens", data.get("cache_read_input_tokens", 0)) or 0
            ),
            cache_creation_input_tokens=int(data.get("cache_creation_input_tokens") or 0),
            est_cost_usd=round(float(data.get("est_cost_usd") or 0.0), 8),
        )


@dataclass
class Entity:
    """Normalized entity extracted from a video for GraphRAG."""

    name: str
    type: str = "concept"  # person | book | paper | company | tool | concept | protocol | org

    def to_dict(self) -> dict[str, str]:
        return {"name": self.name, "type": self.type}


@dataclass
class Claim:
    """Structured claim extracted from a video."""

    text: str
    verifiable: bool = True
    timestamp_hint: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"text": self.text, "verifiable": self.verifiable}
        if self.timestamp_hint:
            out["timestamp_hint"] = self.timestamp_hint
        return out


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
    channel: str = ""
    channel_id: str = ""
    channel_title: str = ""
    published_at: str = ""
    audio_language: str = ""
    transcript_language: str = ""
    transcript_kind: str = ""
    tracks: list = field(default_factory=list)
    proxy_bytes: int = 0
    usage: UsageStats = field(default_factory=UsageStats)


@dataclass
class Job:
    video_id: str
    is_short_hint: bool = False
    playlists: list = field(default_factory=list)


@dataclass
class JobResult:
    video_id: str
    status: str = "pending"   # done | deferred | failed | not_run
    stage: str = ""
    reason: str = ""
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
    usage: dict = field(default_factory=lambda: UsageStats().to_dict())
    transcript_truncated: bool = False
    transcript_original_chars: int = 0


@dataclass
class SidecarV2:
    """Typed representation of the v2 per-video sidecar JSON contract."""

    video_id: str
    url: str
    title: str
    channel: str
    channel_id: str
    channel_title: str
    upload_date: str
    published_at: str
    duration_seconds: int
    is_short: bool
    language: str
    audio_language: str
    transcript_language: str
    transcript_kind: str
    transcript_chars: int
    transcript_original_chars: int
    transcript_truncated: bool
    category: str
    friendly_name: str
    thesis: str
    topics: list[str]
    entities: list[dict[str, Any]]
    frameworks: list[str]
    claims: list[dict[str, Any]]
    playlists: list[dict[str, Any]]
    r2_key: str
    r2_meta_key: str
    previous_r2_keys: list[str]
    models: dict[str, str]
    prompt_version: str
    visibility: str
    usage: dict[str, Any]
    generated_at: str
    kind: str = "video"
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RunSummary:
    """Aggregated summary persisted to state/runs/<run_id>/summary.json."""

    run_id: str
    started_at: str
    finished_at: str
    stopped_reason: str
    settings: dict[str, Any]
    counts: dict[str, int]
    skipped: dict[str, int]
    proxy_estimate: dict[str, int]
    usage_total: dict[str, Any]
    uploaded_keys: list[str]
    items: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def normalize_sidecar(data: dict[str, Any]) -> dict[str, Any]:
    """Read a v1 or v2 sidecar dict and return a normalized v2-compatible copy."""
    out = dict(data)
    ver = int(out.get("schema_version") or 1)
    if ver < 2:
        out.setdefault("prompt_version", "")
        out.setdefault("entities", [])
        out.setdefault("frameworks", [])
        out.setdefault("claims", [])
        t_chars = int(out.get("transcript_chars") or 0)
        out.setdefault("transcript_original_chars", t_chars)
        out.setdefault("transcript_truncated", False)
        out.setdefault("visibility", "private")
        out.setdefault("previous_r2_keys", [])
        out.setdefault("usage", UsageStats().to_dict())
        out["source_schema_version"] = ver
        out["schema_version"] = SCHEMA_VERSION
    else:
        out["usage"] = UsageStats.from_dict(out.get("usage")).to_dict()
        out.setdefault("entities", [])
        out.setdefault("frameworks", [])
        out.setdefault("claims", [])
        out.setdefault("previous_r2_keys", [])
        out.setdefault("visibility", "private")
        out.setdefault("prompt_version", "")
        out.setdefault("transcript_truncated", False)
        out.setdefault("transcript_original_chars", int(out.get("transcript_chars") or 0))
    return out
