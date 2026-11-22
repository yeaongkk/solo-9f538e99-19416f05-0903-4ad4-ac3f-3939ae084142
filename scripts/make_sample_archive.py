#!/usr/bin/env python3
"""Generate a local sample WAL archive (wrapper for ``python -m app.sample_archive``).

Example:
    python scripts/make_sample_archive.py --dir ./sample_archive --segments 12 \
        --segment-size 1048576
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.sample_archive import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
