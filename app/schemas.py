"""Pydantic request/response models for the WAL archive prefetch API."""

from __future__ import annotations

from typing import Annotated, Literal, Optional

from pydantic import BaseModel, Field, field_validator

from .lsn import parse_lsn
from .segments import MAX_TIMELINE

# An LSN may arrive as a uint64 integer or as PostgreSQL's 'X/Y' hex string.
LsnInput = Annotated[
    int | str, Field(description="LSN as uint64 integer or 'X/Y' hex string")
]

MAX_PREFETCH_SEGMENTS = 1024


def parse_timeline(value: int | str) -> int:
    """Timeline id as a decimal integer or a hex string (as in file names)."""
    if isinstance(value, bool):
        raise ValueError("timeline must be an integer or hex string")
    if isinstance(value, int):
        timeline = value
    elif isinstance(value, str):
        text = value.strip()
        try:
            timeline = int(text, 16) if any(c in text for c in "abcdefABCDEF") \
                else int(text, 10)
        except ValueError:
            raise ValueError(
                f"invalid timeline {value!r}: expected integer or hex string"
            ) from None
    else:
        raise ValueError("timeline must be an integer or hex string")
    if timeline < 1 or timeline > MAX_TIMELINE:
        raise ValueError(f"timeline must be in 1..{MAX_TIMELINE:#x}")
    return timeline


class PrefetchRequest(BaseModel):
    """Standby's notice that it is about to replay archived WAL from a point."""

    timeline: int | str = Field(description="WAL timeline id (decimal or hex)")
    start_lsn: LsnInput = Field(
        description="Replay start position; the segment containing it is prefetched first"
    )
    segment_count: int = Field(
        ge=1,
        le=MAX_PREFETCH_SEGMENTS,
        description="How many consecutive segments to prefetch",
    )

    @field_validator("timeline")
    @classmethod
    def _parse_timeline(cls, v: int | str) -> int:
        return parse_timeline(v)

    @field_validator("start_lsn")
    @classmethod
    def _parse_lsn(cls, v: int | str) -> int:
        return parse_lsn(v)


class SegmentResult(BaseModel):
    segment: str
    status: Literal["hit", "loaded", "skipped", "failed"] = Field(
        description=(
            "hit = already cached (or shared an in-flight load); "
            "loaded = read from the archive by this request; "
            "skipped = no cache slot available; failed = archive error"
        )
    )
    reason: Optional[str] = Field(
        default=None,
        description="cache_full | archive_missing | size_mismatch | read_error | cache_write_error",
    )
    detail: Optional[str] = None


class PrefetchResponse(BaseModel):
    timeline: int
    start_lsn: int
    start_lsn_text: str
    start_segment: str
    segment_size: int
    requested: int
    loaded: int
    hit: int
    skipped: int
    failed: int
    results: list[SegmentResult]


class CacheEntryModel(BaseModel):
    segment: str
    state: str
    size_bytes: int
    downloads: int
    idle_seconds: float


class CacheStatusResponse(BaseModel):
    capacity: int
    used: int
    free: int
    entries: list[CacheEntryModel]
    counters: dict[str, int]


class CacheClearResponse(BaseModel):
    cleared: int
    kept: int
    used: int
    capacity: int


class ConfigResponse(BaseModel):
    archive_dir: str
    cache_dir: str
    segment_size: int
    cache_segments: int
    archive_read_delay_ms: int
    download_throttle_ms: int
