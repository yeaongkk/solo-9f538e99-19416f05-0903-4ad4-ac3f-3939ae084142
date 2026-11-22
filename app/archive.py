"""Read-only access to a WAL archive directory.

The archive is treated as strictly read-only: this class never creates,
modifies or deletes anything inside it.  Every segment handed out is checked
against the cluster's fixed segment size — a missing file, a length mismatch
or an I/O failure is reported as a distinct :class:`ArchiveError` subclass so
callers can react (and release any quota they reserved) accordingly.
"""

from __future__ import annotations

import os
import time

CHUNK_SIZE = 1024 * 1024


class ArchiveError(Exception):
    """Base class for archive access failures; ``reason`` is API-facing."""

    reason = "archive_error"


class ArchiveMissingError(ArchiveError):
    """The segment file does not exist in the archive."""

    reason = "archive_missing"


class SizeMismatchError(ArchiveError):
    """The archived file's length differs from the cluster segment size."""

    reason = "size_mismatch"

    def __init__(self, name: str, expected: int, actual: int):
        super().__init__(
            f"segment {name}: expected {expected} bytes, archive has {actual}"
        )
        self.expected = expected
        self.actual = actual


class ArchiveReadError(ArchiveError):
    """The segment could not be read (permissions, I/O error, ...)."""

    reason = "read_error"


class Archive:
    """A read-only view over a directory of PostgreSQL WAL segment files."""

    def __init__(
        self,
        directory: str,
        segment_size: int,
        read_delay_seconds: float = 0.0,
    ):
        self.directory = directory
        self.segment_size = segment_size
        # Artificial per-read delay, only to make prefetch sharing observable
        # in demos and tests (WAL_ARCHIVE_READ_DELAY_MS).  Zero in production.
        self.read_delay_seconds = read_delay_seconds

    def path_for(self, name: str) -> str:
        # Callers validate the 24-hex shape before any filesystem access, so
        # the name cannot escape the archive directory.
        return os.path.join(self.directory, name)

    def stat(self, name: str) -> int:
        """Return the segment size, raising on missing/invalid archive files."""
        try:
            st = os.stat(self.path_for(name))
        except FileNotFoundError:
            raise ArchiveMissingError(f"segment {name} not found in archive") from None
        except OSError as exc:
            raise ArchiveReadError(f"segment {name}: stat failed: {exc}") from exc
        if st.st_size != self.segment_size:
            raise SizeMismatchError(name, self.segment_size, st.st_size)
        return st.st_size

    def copy_to(self, name: str, dst_path: str) -> int:
        """Copy one archive segment to ``dst_path``, verifying its length.

        Raises ArchiveMissingError / SizeMismatchError / ArchiveReadError;
        the caller owns ``dst_path`` (including cleanup after a failure).
        """
        if self.read_delay_seconds:
            time.sleep(self.read_delay_seconds)
        self.stat(name)  # existence + length check before reading
        written = 0
        try:
            with open(self.path_for(name), "rb") as src, open(dst_path, "wb") as dst:
                while True:
                    chunk = src.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    dst.write(chunk)
                    written += len(chunk)
        except OSError as exc:
            raise ArchiveReadError(f"segment {name}: read failed: {exc}") from exc
        if written != self.segment_size:
            # The file changed under us mid-read: treat as a length failure.
            raise SizeMismatchError(name, self.segment_size, written)
        return written

    def open_stream(self, name: str):
        """Open the archived segment for direct (uncached) streaming.

        Length is validated first so a corrupt archive file is rejected before
        a single byte is sent to the client.
        """
        self.stat(name)
        try:
            return open(self.path_for(name), "rb")
        except OSError as exc:
            raise ArchiveReadError(f"segment {name}: open failed: {exc}") from exc
