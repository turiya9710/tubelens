"""Storage backend protocol so local, R2, S3, GCS, or Azure Blob share one interface."""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class StorageBackend(Protocol):
    """Abstract object storage interface."""

    def put(self, key: str, body: bytes, content_type: str = "application/octet-stream") -> None:
        """Write bytes atomically at `key`."""
        ...

    def get(self, key: str) -> bytes:
        """Read bytes stored at `key`."""
        ...

    def exists(self, key: str) -> bool:
        """Return True if an object exists at `key`."""
        ...

    def delete(self, key: str) -> None:
        """Delete an object at `key` if supported."""
        ...

    def list_keys(self, prefix: str = "") -> list[str]:
        """List object keys under `prefix`."""
        ...
