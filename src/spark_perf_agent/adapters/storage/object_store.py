
from __future__ import annotations


class ObjectStore:
    """Read raw bytes from local disk, S3 or GCS."""

    def read_bytes(self, uri: str) -> bytes:
        raise NotImplementedError("ObjectStore is not implemented yet")