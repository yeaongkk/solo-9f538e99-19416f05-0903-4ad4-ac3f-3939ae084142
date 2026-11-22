"""Deterministic sample WAL archive generator.

Every generated segment is exactly the cluster segment size and its content
is a pure function of ``(segment name, segment size)``: a short text header
followed by the SHA-256 digest of the segment name repeated to fill the
segment.  Clients can therefore verify downloaded bytes without any further
state — see :func:`segment_sha256`.

Usage:
    python -m app.sample_archive --dir /archive --segments 12
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os

from .lsn import DEFAULT_SEGMENT_SIZE, parse_lsn, validate_segment_size
from .segments import segment_names

MAGIC = b"WALSAMPLE1"


def segment_content(name: str, segment_size: int) -> bytes:
    """The deterministic content of one sample segment."""
    validate_segment_size(segment_size)
    digest = hashlib.sha256(name.encode("ascii")).digest()
    header = MAGIC + b" " + name.encode("ascii") + b"\n"
    body_len = segment_size - len(header)
    body = (digest * (body_len // len(digest) + 1))[:body_len]
    return header + body


def segment_sha256(name: str, segment_size: int) -> str:
    """Expected SHA-256 of a sample segment — what a download should yield."""
    return hashlib.sha256(segment_content(name, segment_size)).hexdigest()


def generate(
    directory: str,
    timeline: int = 1,
    segments: int = 14,
    segment_size: int = DEFAULT_SEGMENT_SIZE,
    start_lsn: int = 0,
    force: bool = False,
) -> dict:
    """Create ``segments`` consecutive sample segment files in ``directory``.

    Existing files are left untouched unless ``force`` is given, so re-running
    the seed is idempotent.
    """
    validate_segment_size(segment_size)
    os.makedirs(directory, exist_ok=True)
    names = segment_names(timeline, start_lsn, segments, segment_size)
    written, skipped = [], []
    for name in names:
        path = os.path.join(directory, name)
        if os.path.exists(path) and not force:
            skipped.append(name)
            continue
        tmp = path + ".tmp"
        with open(tmp, "wb") as fh:
            fh.write(segment_content(name, segment_size))
        os.replace(tmp, path)
        written.append(name)
    return {
        "directory": directory,
        "timeline": timeline,
        "segment_size": segment_size,
        "requested": segments,
        "written": len(written),
        "skipped_existing": len(skipped),
        "first_segment": names[0],
        "last_segment": names[-1],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a sample WAL archive")
    parser.add_argument("--dir", default="/archive", help="archive directory")
    parser.add_argument("--timeline", type=int, default=1)
    parser.add_argument("--segments", type=int, default=14)
    parser.add_argument("--segment-size", type=int, default=DEFAULT_SEGMENT_SIZE)
    parser.add_argument(
        "--start-lsn",
        default="0",
        help="first LSN to cover (uint64 or 'X/Y' hex, default 0)",
    )
    parser.add_argument("--force", action="store_true", help="overwrite existing")
    args = parser.parse_args(argv)
    try:
        start_lsn = int(args.start_lsn, 0)
    except ValueError:
        start_lsn = parse_lsn(args.start_lsn)
    summary = generate(
        directory=args.dir,
        timeline=args.timeline,
        segments=args.segments,
        segment_size=args.segment_size,
        start_lsn=start_lsn,
        force=args.force,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
