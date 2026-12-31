"""Typed error taxonomy and classification helpers for tubelens."""

from __future__ import annotations

import re

# Exception class names (version-proof: matched by name) that will never succeed on retry.
PERMANENT_TRANSCRIPT_ERRORS: dict[str, str] = {
    "TranscriptsDisabled": "no_captions",
    "VideoUnavailable": "unavailable",
    "VideoUnplayable": "unavailable",
    "InvalidVideoId": "unavailable",
    "AgeRestricted": "age_restricted",
    "PoTokenRequired": "po_token_required",
}

BLOCK_ERROR_NAMES: tuple[str, ...] = ("IpBlocked", "RequestBlocked", "RetryError")

TRANSIENT_ERROR_MARKERS: tuple[str, ...] = ("IpBlocked", "RequestBlocked", "RetryError", "429")

R2_FATAL_CODES: frozenset[str] = frozenset({
    "AccessDenied",
    "InvalidAccessKeyId",
    "SignatureDoesNotMatch",
    "NoSuchBucket",
    "Unauthorized",
    "ExpiredToken",
    "InvalidToken",
    "AccountProblem",
})

FATAL_LLM_ERRORS: frozenset[str] = frozenset({
    "AuthenticationError",
    "PermissionDeniedError",
    "EnforcedSpendLimitReachedError",
    "OrganizationOnHoldError",
    "CredentialsError",
})

YTDLP_PERMANENT_MARKERS: tuple[str, ...] = (
    "video unavailable",
    "private video",
    "has been removed",
    "account associated",
    "has been terminated",
    "no longer available",
    "members-only",
    "members only",
    "this video is not available",
    "copyright",
)


class JobError(Exception):
    """A per-video failure.

    kind="transient": retry (blocks, 429s, timeouts, API hiccups, bad model format...)
    kind="permanent": retrying won't help -> the video is deferred in state/deferred.*
    `block` marks YouTube IP-block / rate-limit errors (feeds the circuit breaker).
    """

    def __init__(
        self,
        stage: str,
        kind: str,
        message: str,
        reason: str = "",
        block: bool = False,
        detail: dict | None = None,
    ):
        super().__init__(message)
        self.stage = stage
        self.kind = kind
        self.reason = reason
        self.block = block
        self.detail = detail or {}


class RunAbort(Exception):
    """Stop the whole run (bad credentials, proxy budget, repeated blocks, Ctrl-C...)."""

    def __init__(self, reason: str, message: str = ""):
        super().__init__(message or reason)
        self.reason = reason


class BudgetExceeded(RunAbort):
    """Raised when the estimated monthly proxy budget is exhausted."""

    def __init__(self, message: str):
        super().__init__("proxy_budget", message)


def has_429(text: str) -> bool:
    """True for an HTTP 429 mention, excluding '429' embedded inside a video ID."""
    return bool(re.search(r"(?<![A-Za-z0-9_-])429(?![A-Za-z0-9_-])", text or ""))


def is_transient_error(error: str) -> bool:
    return bool(error) and any(m in error for m in TRANSIENT_ERROR_MARKERS)


def classify_transcript_by_name(name: str, text: str, tracks: list) -> JobError:
    """Map a transcript failure (exception class name + message) to a JobError."""
    if name == "NoTranscriptFound":
        return JobError(
            "transcript",
            "permanent",
            name,
            reason="no_english_track" if tracks else "no_transcript_found",
            detail={"tracks": tracks},
        )
    if name in PERMANENT_TRANSCRIPT_ERRORS:
        return JobError(
            "transcript",
            "permanent",
            name,
            reason=PERMANENT_TRANSCRIPT_ERRORS[name],
            detail={"tracks": tracks},
        )
    first = (text.strip().splitlines() or [""])[0][:200]
    block = name in BLOCK_ERROR_NAMES or has_429(text) or "Too Many Requests" in text
    return JobError(
        "transcript",
        "transient",
        f"{name}: {first}" if first else name,
        block=block,
        detail={"tracks": tracks},
    )


def classify_transcript_error(exc: Exception, tracks: list) -> JobError:
    return classify_transcript_by_name(type(exc).__name__, str(exc), tracks)
