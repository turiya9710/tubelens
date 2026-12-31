"""Pluggable LLMProvider protocol, request/response types, and token pricing.

This contract lets downstream multi-provider work (P1-E: OpenAI, xAI, Gemini,
DeepSeek, Qwen, Ollama, vLLM/llama.cpp) drop in new backends without touching
pipeline or storage modules.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Protocol, runtime_checkable

from tubelens.models import UsageStats

# Verified 2026 Anthropic rates in USD per 1M tokens.
# Tuple order: (input, output, cache_read, cache_creation).
ANTHROPIC_PRICING_PER_MTOK: dict[str, tuple[float, float, float, float]] = {
    "claude-haiku-5-5": (0.10, 0.50, 0.01, 0.125),
    "claude-sonnet-5-5": (2.00, 10.00, 0.10, 2.50),
    "claude-opus-5-5": (4.00, 20.00, 0.20, 5.00),
}


def estimate_cost_usd(
    model: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int = 0,
    cache_creation_input_tokens: int = 0,
    *,
    batch_api: bool = False,
    pricing_table: dict[str, tuple[float, float, float, float]] | None = None,
) -> float:
    """Estimate USD cost for one LLM call using per-MTok rates.

    Returns 0.0 for unknown/local models so callers never crash on custom model IDs.
    """
    table = ANTHROPIC_PRICING_PER_MTOK if pricing_table is None else pricing_table
    rates = table.get(model)
    if rates is None:
        # Prefix match for dated snapshots (e.g. claude-haiku-5-5-20261001)
        for prefix, candidate in table.items():
            if model.startswith(prefix):
                rates = candidate
                break
    if rates is None:
        return 0.0
    in_rate, out_rate, cache_read_rate, cache_write_rate = rates
    cost = (
        input_tokens * in_rate
        + output_tokens * out_rate
        + cache_read_tokens * cache_read_rate
        + cache_creation_input_tokens * cache_write_rate
    ) / 1_000_000.0
    if batch_api:
        cost *= 0.5
    return round(cost, 8)


@dataclass(frozen=True)
class LLMRequest:
    """Normalized request passed to any LLMProvider implementation."""

    model: str
    messages: list[dict[str, Any]]
    max_tokens: int = 4000
    system: str = ""
    thinking: str = "off"  # off | minimal | low | medium | high | default
    tools: list[dict[str, Any]] = field(default_factory=list)
    tool_choice: dict[str, Any] | None = None
    json_schema: dict[str, Any] | None = None
    temperature: float | None = None


@dataclass
class LLMResponse:
    """Normalized response returned by any LLMProvider implementation."""

    text: str = ""
    structured: dict[str, Any] | None = None
    usage: UsageStats = field(default_factory=UsageStats)
    stop_reason: str = ""
    model: str = ""
    raw: Any = None


@runtime_checkable
class LLMProvider(Protocol):
    """Minimal protocol every LLM backend implements."""

    name: str

    def complete(self, request: LLMRequest) -> LLMResponse:
        """Execute a single completion request and return normalized text/structured output + usage."""
        ...

    def supports_structured_output(self) -> bool:
        """Return True if the backend supports native tool_use / json_schema structured output."""
        ...

    def estimate_cost(self, model: str, usage: UsageStats, *, batch_api: bool = False) -> float:
        """Estimate USD cost for a call's token usage."""
        ...


ProviderFactory = Callable[..., LLMProvider]
_PROVIDER_REGISTRY: dict[str, ProviderFactory] = {}


def register_provider(name: str, factory: ProviderFactory) -> None:
    """Register a provider factory under a normalized lowercase name."""
    _PROVIDER_REGISTRY[name.strip().lower()] = factory


def list_registered_providers() -> list[str]:
    return sorted(_PROVIDER_REGISTRY)


def resolve_provider(name: str, **kwargs: Any) -> LLMProvider:
    """Instantiate a registered provider by name."""
    key = name.strip().lower()
    if key not in _PROVIDER_REGISTRY:
        available = ", ".join(list_registered_providers()) or "(none)"
        raise ValueError(f"Unknown LLM provider {name!r}. Registered providers: {available}")
    return _PROVIDER_REGISTRY[key](**kwargs)
