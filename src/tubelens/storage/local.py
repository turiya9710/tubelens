"""Local filesystem storage with atomic writes and path-traversal validation."""

from __future__ import annotations

import os
import threading
from pathlib import Path


def atomic_write(path: Path, data: str | bytes) -> None:
    """Write via a temp file + rename so a crash never leaves a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    if isinstance(data, bytes):
        tmp.write_bytes(data)
    else:
        tmp.write_text(data, encoding="utf-8")
    os.replace(tmp, path)


def safe_mirror_path(out_root: Path, key: str) -> Path:
    """Resolve an object key inside `out_root`, rejecting path traversal attempts."""
    parts = [p for p in key.split("/") if p]
    if any(p in (".", "..") or "\\" in p for p in parts):
        raise ValueError(f"Unsafe mirror key: {key!r}")
    root_resolved = out_root.resolve()
    dest = out_root.joinpath(*parts)
    if not dest.resolve().is_relative_to(root_resolved):
        raise ValueError(f"Mirror key escapes out_root: {key!r}")
    return dest


class LocalStorage:
    """StorageBackend backed by a local directory mirror."""

    def __init__(self, root: Path):
        self.root = Path(root)

    def _path(self, key: str) -> Path:
        return safe_mirror_path(self.root, key)

    def put(self, key: str, body: bytes, content_type: str = "application/octet-stream") -> None:
        atomic_write(self._path(key), body)

    def get(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return self._path(key).exists()

    def delete(self, key: str) -> None:
        path = self._path(key)
        if path.exists():
            path.unlink()

    def list_keys(self, prefix: str = "") -> list[str]:
        if not self.root.exists():
            return []
        keys = [
            p.relative_to(self.root).as_posix()
            for p in sorted(self.root.rglob("*"))
            if p.is_file()
        ]
        if prefix:
            norm = prefix.lstrip("/")
            keys = [k for k in keys if k.startswith(norm)]
        return keys
