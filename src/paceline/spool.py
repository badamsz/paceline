"""A local, append-only copy of fetched pages that can be read back any
number of times, for re-staging after a lost database connection without
asking the API again.

Pages are JSON, compressed one by one (zlib, fastest level) and framed with
a 4-byte length, in an anonymous temporary file: nothing is left behind if
the process dies, and the file can be read back while it's still growing.
"""
import json
import struct
import tempfile
import zlib
from collections.abc import Iterator
from typing import Any


class Spool:
    """add(page) appends; iterating yields every page so far, in order.
    Raises OSError on construction when the directory isn't writable, so a
    caller can run without one. Use as a context manager, or close()."""

    def __init__(self, directory: str | None = None, prefix: str = "paceline-spool-", level: int = 1):
        self.file = tempfile.TemporaryFile(dir=directory or None, prefix=prefix)
        self.level = level
        self.pages = 0

    def add(self, page: Any) -> None:
        blob = zlib.compress(json.dumps(page, separators=(",", ":")).encode(), self.level)
        self.file.write(struct.pack(">I", len(blob)))
        self.file.write(blob)
        self.pages += 1

    def __iter__(self) -> Iterator[Any]:
        self.file.flush()
        end = self.file.tell()
        self.file.seek(0)
        try:
            while self.file.tell() < end:
                (size,) = struct.unpack(">I", self.file.read(4))
                yield json.loads(zlib.decompress(self.file.read(size)))
        finally:
            self.file.seek(end)

    def __len__(self) -> int:
        return self.pages

    @property
    def size(self) -> int:
        """Bytes on disk."""
        return self.file.seek(0, 2)

    def close(self) -> None:
        self.file.close()

    def __enter__(self) -> "Spool":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
