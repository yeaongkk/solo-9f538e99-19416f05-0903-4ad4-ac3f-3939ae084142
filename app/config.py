"""Runtime configuration, resolved from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass

from .lsn import DEFAULT_SEGMENT_SIZE, validate_segment_size


@dataclass(frozen=True)
class Settings:
    archive_dir: str = "/archive"
    cache_dir: str = "/data/cache"
    segment_size: int = DEFAULT_SEGMENT_SIZE
    cache_segments: int = 8
    archive_read_delay_ms: int = 0
    download_throttle_ms: int = 0

    @classmethod
    def from_env(cls) -> "Settings":
        segment_size = int(os.environ.get("WAL_SEGMENT_SIZE", DEFAULT_SEGMENT_SIZE))
        validate_segment_size(segment_size)
        cache_segments = int(os.environ.get("WAL_CACHE_SEGMENTS", "8"))
        if cache_segments < 1:
            raise ValueError("WAL_CACHE_SEGMENTS must be >= 1")
        delay_ms = int(os.environ.get("WAL_ARCHIVE_READ_DELAY_MS", "0"))
        if delay_ms < 0:
            raise ValueError("WAL_ARCHIVE_READ_DELAY_MS must be >= 0")
        throttle_ms = int(os.environ.get("WAL_DOWNLOAD_THROTTLE_MS", "0"))
        if throttle_ms < 0:
            raise ValueError("WAL_DOWNLOAD_THROTTLE_MS must be >= 0")
        return cls(
            archive_dir=os.environ.get("WAL_ARCHIVE_DIR", "/archive"),
            cache_dir=os.environ.get("WAL_CACHE_DIR", "/data/cache"),
            segment_size=segment_size,
            cache_segments=cache_segments,
            archive_read_delay_ms=delay_ms,
            download_throttle_ms=throttle_ms,
        )
