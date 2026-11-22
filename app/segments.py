"""PostgreSQL WAL segment file naming.

A WAL segment file name is 24 hexadecimal characters:
``TTTTTTTTLLLLLLLLSSSSSSSS`` — timeline id (8), log id (8) and segment id
within the log (8).  One "log" spans 4 GiB of LSN space, so a segment size of
``S`` bytes (power of two, 1 MiB..1 GiB) yields ``0x100000000 // S`` segments
per log (256 for the default 16 MiB).
"""

from __future__ import annotations

import re

from .lsn import validate_segment_size

SEGMENT_NAME_RE = re.compile(r"^[0-9A-Fa-f]{24}$")
LOG_SPACE = 1 << 32  # LSN bytes covered by one "log" (middle 8 hex digits)
MAX_TIMELINE = 0xFFFFFFFF


def segments_per_log(segment_size: int) -> int:
    validate_segment_size(segment_size)
    return LOG_SPACE // segment_size


def check_timeline(timeline: int) -> int:
    if not isinstance(timeline, int) or isinstance(timeline, bool):
        raise ValueError("timeline must be an integer")
    if timeline < 1 or timeline > MAX_TIMELINE:
        raise ValueError(f"timeline must be in 1..{MAX_TIMELINE:#x}")
    return timeline


def segment_name(timeline: int, lsn: int, segment_size: int) -> str:
    """Name of the segment that contains ``lsn`` on ``timeline``."""
    check_timeline(timeline)
    if lsn < 0:
        raise ValueError("lsn must be >= 0")
    spl = segments_per_log(segment_size)
    segno = lsn // segment_size
    log, seg = divmod(segno, spl)
    if log > 0xFFFFFFFF:
        raise ValueError("lsn too large for segment naming")
    return f"{timeline:08X}{log:08X}{seg:08X}"


def parse_segment_name(name: str) -> tuple[int, int, int]:
    """Split a 24-hex segment file name into ``(timeline, log, seg)``.

    Only the file-name shape is validated; whether the segment exists is an
    archive lookup concern.  Because the alphabet is fixed-width hex, a valid
    name can never contain path separators or traverse directories.
    """
    if not isinstance(name, str) or not SEGMENT_NAME_RE.match(name):
        raise ValueError(f"invalid WAL segment file name {name!r}")
    return int(name[0:8], 16), int(name[8:16], 16), int(name[16:24], 16)


def segment_names(
    timeline: int, start_lsn: int, count: int, segment_size: int
) -> list[str]:
    """``count`` consecutive segment names from the segment holding ``start_lsn``."""
    check_timeline(timeline)
    if count < 1:
        raise ValueError("count must be >= 1")
    spl = segments_per_log(segment_size)
    first = start_lsn // segment_size
    names = []
    for i in range(count):
        log, seg = divmod(first + i, spl)
        if log > 0xFFFFFFFF:
            raise ValueError("segment range overflows the LSN name space")
        names.append(f"{timeline:08X}{log:08X}{seg:08X}")
    return names
