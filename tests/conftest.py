"""Shared fixtures: a sample archive and settings built in tmp directories."""

from __future__ import annotations

import os

from app.config import Settings
from app.sample_archive import segment_content
from app.segments import segment_names

SEG_SIZE = 1 * 1024 * 1024  # 1 MiB: smallest PostgreSQL segment size
ARCHIVE_SEGMENTS = 8  # segnos 0..7 on timeline 1 exist in the sample archive


def make_settings(tmp_path, capacity=4, read_delay_ms=0, download_throttle_ms=0) -> Settings:
    return Settings(
        archive_dir=str(tmp_path / "archive"),
        cache_dir=str(tmp_path / "cache"),
        segment_size=SEG_SIZE,
        cache_segments=capacity,
        archive_read_delay_ms=read_delay_ms,
        download_throttle_ms=download_throttle_ms,
    )


def populate_archive(directory: str, count=ARCHIVE_SEGMENTS, seg_size=SEG_SIZE) -> list[str]:
    os.makedirs(directory, exist_ok=True)
    names = segment_names(1, 0, count, seg_size)
    for name in names:
        with open(os.path.join(directory, name), "wb") as fh:
            fh.write(segment_content(name, seg_size))
    return names
