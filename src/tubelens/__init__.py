"""tubelens — Stop Watching YouTube. Start Querying It."""

__version__ = "2.0.0"

from tubelens.config import (
    DEFAULT_TRANSCRIPT_TRUNCATE,
    MAP_MODEL,
    MIN_TRANSCRIPT_CHARS,
    R2_CATEGORIES,
    R2_DEFAULT_CATEGORY,
    REDUCE_MODEL,
    REDUCE_MODEL_CHEAP,
    SCHEMA_VERSION,
    SHORT_MAX_DURATION,
    Settings,
)
from tubelens.errors import BudgetExceeded, JobError, RunAbort
from tubelens.models import (
    Claim,
    Entity,
    Job,
    JobResult,
    RunSummary,
    SidecarV2,
    UsageStats,
    Video,
)

__all__ = [
    "__version__",
    "DEFAULT_TRANSCRIPT_TRUNCATE",
    "MAP_MODEL",
    "MIN_TRANSCRIPT_CHARS",
    "R2_CATEGORIES",
    "R2_DEFAULT_CATEGORY",
    "REDUCE_MODEL",
    "REDUCE_MODEL_CHEAP",
    "SCHEMA_VERSION",
    "SHORT_MAX_DURATION",
    "Settings",
    "BudgetExceeded",
    "JobError",
    "RunAbort",
    "Claim",
    "Entity",
    "Job",
    "JobResult",
    "RunSummary",
    "SidecarV2",
    "UsageStats",
    "Video",
]
