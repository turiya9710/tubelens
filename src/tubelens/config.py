"""Immutable runtime configuration for tubelens (no mutable module globals)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# ---------- Static constants ----------

MAP_MODEL = "claude-haiku-5-5"            # fastest, economical per-video summaries
REDUCE_MODEL = "claude-opus-5-5"          # highest-quality channel synthesis
REDUCE_MODEL_CHEAP = "claude-sonnet-5-5"  # best balance of quality and cost

SCHEMA_VERSION = 2
MIN_TRANSCRIPT_CHARS = 400
DEFAULT_TRANSCRIPT_TRUNCATE = 120_000     # chars (~30k tokens); well under 100k cheap tier
DETAILED_TRANSCRIPT_MAX = 400_000         # chars (~100k tokens); safety cap for detailed summary
SHORT_MAX_DURATION = 180                  # YouTube allows Shorts up to 3 minutes
EN_LANGS: tuple[str, ...] = ("en", "en-US", "en-GB")

TLS_OVERHEAD_BYTES = 6_000
MAX_FAILED_RUNS = 3
MAX_FAIL_STREAK = 25
RETRY_BASE_SLEEP = 2.0
BLOCK_RETRY_SLEEP = 5.0

VALID_THINKING_MODES: tuple[str, ...] = ("off", "minimal", "low", "medium", "high", "default")
VALID_PROXY_MODES: tuple[str, ...] = ("always", "fallback", "never")
VALID_VISIBILITY_MODES: tuple[str, ...] = ("private", "public_summary")

R2_CATEGORIES: dict[str, str] = {
    "Technology": "software, programming, AI, gadgets, internet",
    "Science": "physics, biology, space, nature, research",
    "Health": "medicine, nutrition, fitness, sleep, mental health",
    "Finance": "investing, markets, economics, crypto, personal finance",
    "Business": "startups, entrepreneurship, marketing, management, careers",
    "SelfImprovement": "productivity, habits, learning, mindset, motivation",
    "Spirituality": "meditation, yoga, spiritual teachers, prayer and chants, consciousness, manifestation",
    "Education": "tutorials, how-to, lectures, courses, explainers",
    "NewsAndPolitics": "current events, politics, policy, geopolitics, commentary",
    "HistoryAndCulture": "history, philosophy, religious studies, society, arts, books",
    "Entertainment": "comedy, gaming, film, music, sports, pop culture",
    "Lifestyle": "cooking, travel, home, DIY, fashion, relationships",
}
R2_DEFAULT_CATEGORY = "Uncategorized"

UNIFIED_VIDEO_CACHE_SUBDIR = "videos"
LEGACY_VIDEO_CACHE_SUBDIR = "_videos"


@dataclass(frozen=True)
class R2Config:
    """Immutable Cloudflare R2 configuration loaded from environment variables."""

    bucket: str = ""
    access_key_id: str = ""
    secret_access_key: str = ""
    account_id: str = ""
    endpoint_url: str = ""
    folder: str = ""

    @property
    def enabled(self) -> bool:
        return bool(self.bucket)

    @property
    def missing_required(self) -> list[str]:
        if not self.bucket:
            return []
        missing = [
            name
            for name, val in (
                ("ACCESS_KEY_ID", self.access_key_id),
                ("SECRET_ACCESS_KEY", self.secret_access_key),
            )
            if not val
        ]
        if not (self.account_id or self.endpoint_url):
            missing.append("ACCOUNT_ID")
        return missing

    @property
    def is_complete(self) -> bool:
        return self.enabled and not self.missing_required

    @property
    def resolved_endpoint(self) -> str:
        return self.endpoint_url or f"https://{self.account_id}.r2.cloudflarestorage.com"

    def to_dict(self) -> dict[str, str]:
        return {
            "BUCKET": self.bucket,
            "ACCESS_KEY_ID": self.access_key_id,
            "SECRET_ACCESS_KEY": self.secret_access_key,
            "ACCOUNT_ID": self.account_id,
            "ENDPOINT_URL": self.endpoint_url,
            "FOLDER": self.folder,
        }

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "R2Config":
        src = os.environ if env is None else env
        return cls(
            bucket=src.get("R2_BUCKET", "").strip(),
            access_key_id=src.get("R2_ACCESS_KEY_ID", "").strip(),
            secret_access_key=src.get("R2_SECRET_ACCESS_KEY", "").strip(),
            account_id=src.get("R2_ACCOUNT_ID", "").strip(),
            endpoint_url=src.get("R2_ENDPOINT_URL", "").strip(),
            folder=src.get("R2_FOLDER", "").strip().strip("/"),
        )

    @classmethod
    def from_dict(cls, cfg: dict[str, str]) -> "R2Config":
        return cls(
            bucket=str(cfg.get("BUCKET", "")).strip(),
            access_key_id=str(cfg.get("ACCESS_KEY_ID", "")).strip(),
            secret_access_key=str(cfg.get("SECRET_ACCESS_KEY", "")).strip(),
            account_id=str(cfg.get("ACCOUNT_ID", "")).strip(),
            endpoint_url=str(cfg.get("ENDPOINT_URL", "")).strip(),
            folder=str(cfg.get("FOLDER", "")).strip().strip("/"),
        )


@dataclass(frozen=True)
class Settings:
    """Immutable run settings threaded explicitly through pipeline stages."""

    out_root: Path = Path("output")
    state_dir: Path = Path("state")
    cache_root: Path = Path(".channel_cache")

    map_model: str = MAP_MODEL
    reduce_model: str = REDUCE_MODEL_CHEAP
    thinking: str = "off"
    batch_api: bool = False
    structured_outputs: bool = True

    min_transcript_chars: int = MIN_TRANSCRIPT_CHARS
    transcript_truncate: int = DEFAULT_TRANSCRIPT_TRUNCATE
    detailed_transcript_max: int = DETAILED_TRANSCRIPT_MAX
    skip_non_english: bool = False
    visibility: str = "private"

    proxy_mode: str = "always"
    proxy_budget_mb: float = 900.0
    ytdlp_proxy: bool = False

    delay: float = 1.0
    jitter: float = 0.5
    workers: int = 4
    transcript_workers: int = 8
    max_attempts: int = 3
    retry_rounds: int = 1
    retry_cooldown: float = 60.0
    retry_base_sleep: float = RETRY_BASE_SLEEP
    block_retry_sleep: float = BLOCK_RETRY_SLEEP
    max_failed_runs: int = MAX_FAILED_RUNS
    max_fail_streak: int = MAX_FAIL_STREAK

    youtube_api_key: str = ""
    webshare_username: str = ""
    webshare_password: str = ""
    r2: R2Config = field(default_factory=R2Config)

    @property
    def video_cache_dir(self) -> Path:
        """Unified per-video cache directory shared across channel, single, and batch modes."""
        return self.cache_root / UNIFIED_VIDEO_CACHE_SUBDIR

    @property
    def legacy_video_cache_dir(self) -> Path:
        """Legacy batch/single cache directory (read-only fallback for backward compatibility)."""
        return self.cache_root / LEGACY_VIDEO_CACHE_SUBDIR

    @property
    def webshare_configured(self) -> bool:
        return bool(self.webshare_username and self.webshare_password)

    def candidate_cache_dirs(self, extra_legacy: Path | None = None) -> tuple[Path, ...]:
        dirs: list[Path] = [self.video_cache_dir]
        if extra_legacy and extra_legacy != self.video_cache_dir:
            dirs.append(extra_legacy)
        if self.legacy_video_cache_dir not in dirs:
            dirs.append(self.legacy_video_cache_dir)
        return tuple(dirs)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None, **overrides) -> "Settings":
        src = os.environ if env is None else env
        trunc_env = src.get("TRANSCRIPT_TRUNCATE", "").strip()
        transcript_truncate = int(trunc_env) if trunc_env.isdigit() else DEFAULT_TRANSCRIPT_TRUNCATE
        base = {
            "youtube_api_key": src.get("YOUTUBE_API_KEY", "").strip(),
            "webshare_username": src.get("WEBSHARE_PROXY_USERNAME", "").strip(),
            "webshare_password": src.get("WEBSHARE_PROXY_PASSWORD", "").strip(),
            "r2": R2Config.from_env(src),
            "transcript_truncate": transcript_truncate,
        }
        base.update(overrides)
        return cls(**base)
