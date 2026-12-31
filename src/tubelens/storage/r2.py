"""Cloudflare R2 (S3-compatible) storage adapter with ETag verification."""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import threading
from pathlib import Path
from typing import Any

from tubelens.config import R2Config
from tubelens.errors import R2_FATAL_CODES, JobError, RunAbort
from tubelens.storage.local import safe_mirror_path

_CLIENT_LOCK = threading.Lock()
_CACHED_CLIENTS: dict[tuple[str, str, str], Any] = {}


def r2_settings(env: dict[str, str] | None = None) -> tuple[dict[str, str] | None, list[str]]:
    """R2_* settings from the environment.

    Returns (None, []) when R2_BUCKET is unset (local-only mode),
    else (cfg_dict, names of any missing required settings).
    """
    cfg = R2Config.from_env(env)
    if not cfg.enabled:
        return None, []
    return cfg.to_dict(), cfg.missing_required


def build_key(yt_id: str, name: str, category: str, channel: str, folder: str | None = None) -> str:
    """<R2_FOLDER>/<Category>/<channel>/<yt_id>_<Name>.md — identical locally and in R2."""
    channel_dir = re.sub(r"[^A-Za-z0-9_.-]", "_", channel or "")
    if not re.search(r"[A-Za-z0-9]", channel_dir):
        channel_dir = "UnknownChannel"
    raw_folder = os.environ.get("R2_FOLDER", "") if folder is None else folder
    clean_folder = raw_folder.strip().strip("/")
    return "/".join(p for p in (clean_folder, category, channel_dir, f"{yt_id}_{name}.md") if p)


def get_r2_client(cfg: dict[str, str] | R2Config):
    """Lazily construct and cache a boto3 S3 client keyed by endpoint + credentials."""
    rc = cfg if isinstance(cfg, R2Config) else R2Config.from_dict(cfg)
    cache_key = (rc.resolved_endpoint, rc.access_key_id, rc.bucket)
    with _CLIENT_LOCK:
        client = _CACHED_CLIENTS.get(cache_key)
        if client is None:
            import boto3  # lazy: only needed when R2 is configured

            client = boto3.client(
                "s3",
                endpoint_url=rc.resolved_endpoint,
                aws_access_key_id=rc.access_key_id,
                aws_secret_access_key=rc.secret_access_key,
                region_name="auto",
            )
            _CACHED_CLIENTS[cache_key] = client
        return client


def _handle_r2_error(exc: Exception) -> None:
    code = ((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code", "")
    if code in R2_FATAL_CODES:
        raise RunAbort(
            "r2_auth",
            f"R2 rejected the request ({code}) — check the R2_* settings, bucket name and token permissions",
        ) from exc
    raise JobError("upload", "transient", f"{type(exc).__name__}: {str(exc)[:150]}") from exc


def r2_put(cfg: dict[str, str] | R2Config, key: str, body: bytes, content_type: str, *, client: Any = None) -> None:
    """Upload one object and verify ETag MD5 when returned."""
    bucket = cfg.bucket if isinstance(cfg, R2Config) else cfg["BUCKET"]
    s3 = client if client is not None else get_r2_client(cfg)
    try:
        resp = s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)
    except Exception as e:
        _handle_r2_error(e)
    etag = (resp.get("ETag") or "").strip('"')
    if re.fullmatch(r"[0-9a-f]{32}", etag) and etag != hashlib.md5(body).hexdigest():
        raise JobError("upload", "transient", f"R2 ETag mismatch for {key}")


class R2Storage:
    """StorageBackend adapter for Cloudflare R2."""

    def __init__(self, cfg: R2Config | dict[str, str], *, client: Any = None):
        self.cfg = cfg if isinstance(cfg, R2Config) else R2Config.from_dict(cfg)
        self._client = client

    def _s3(self):
        return self._client if self._client is not None else get_r2_client(self.cfg)

    def put(self, key: str, body: bytes, content_type: str = "application/octet-stream") -> None:
        r2_put(self.cfg, key, body, content_type, client=self._s3())

    def get(self, key: str) -> bytes:
        try:
            resp = self._s3().get_object(Bucket=self.cfg.bucket, Key=key)
            return resp["Body"].read()
        except Exception as e:
            _handle_r2_error(e)
            raise AssertionError("unreachable")

    def exists(self, key: str) -> bool:
        try:
            self._s3().head_object(Bucket=self.cfg.bucket, Key=key)
            return True
        except Exception:
            return False

    def delete(self, key: str) -> None:
        try:
            self._s3().delete_object(Bucket=self.cfg.bucket, Key=key)
        except Exception as e:
            _handle_r2_error(e)

    def list_keys(self, prefix: str = "") -> list[str]:
        keys: list[str] = []
        kwargs: dict[str, Any] = {"Bucket": self.cfg.bucket}
        if prefix:
            kwargs["Prefix"] = prefix
        s3 = self._s3()
        while True:
            resp = s3.list_objects_v2(**kwargs)
            for item in resp.get("Contents", []) or []:
                keys.append(item["Key"])
            if not resp.get("IsTruncated"):
                break
            kwargs["ContinuationToken"] = resp["NextContinuationToken"]
        return keys


def publish_to_r2(
    path: Path,
    yt_id: str,
    title: str,
    context: str,
    kind: str,
    *,
    out_root: Path,
    cache_dir: Path,
    channel: str = "",
    name: str | None = None,
    category: str | None = None,
    r2_cfg: dict[str, str] | R2Config | None = None,
    client: Any = None,
    put_fn=None,
) -> str:
    """Copy a channel-mode result into the local mirror and upload to R2 if configured."""
    from tubelens.llm.client import category_for, friendly_name

    cfg, missing = (None, [])
    if r2_cfg is not None:
        cfg = r2_cfg.to_dict() if isinstance(r2_cfg, R2Config) else r2_cfg
    else:
        cfg, missing = r2_settings()

    try:
        resolved_name = name or friendly_name(yt_id, kind, title, context, cache_dir, client=client)
        resolved_category = category or category_for(yt_id, title, context, cache_dir, client=client)
        folder = cfg.get("FOLDER") if cfg else None
        key = build_key(yt_id, resolved_name, resolved_category, channel, folder=folder)
        dest = safe_mirror_path(out_root, key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.resolve() != path.resolve():
            shutil.copyfile(path, dest)
        print(f"[mirror] wrote {dest}")
    except Exception as e:
        print(f"[mirror] failed ({type(e).__name__}: {e}); continuing")
        return ""
    if not cfg:
        return ""
    if missing:
        print("[r2] skipped - missing in .env: " + ", ".join(f"R2_{k}" for k in missing))
        return ""
    try:
        sender = put_fn or r2_put
        sender(cfg, key, path.read_bytes(), "text/markdown; charset=utf-8")
        print(f"[r2] uploaded {cfg['BUCKET']}/{key}")
        return key
    except Exception as e:
        print(f"[r2] upload failed ({type(e).__name__}: {e}); local file kept at {path}")
        return ""
