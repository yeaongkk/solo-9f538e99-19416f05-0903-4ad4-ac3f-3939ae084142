"""PostgreSQL WAL segment naming and LSN handling."""

from __future__ import annotations

import pytest

from app.lsn import format_lsn, parse_lsn
from app.segments import (
    parse_segment_name,
    segment_name,
    segment_names,
    segments_per_log,
)

S16 = 16 * 1024 * 1024  # 16 MiB, PostgreSQL default
S1 = 1 * 1024 * 1024


class TestSegmentName:
    def test_first_segment(self):
        assert segment_name(1, 0, S16) == "000000010000000000000000"

    def test_lsn_inside_segment_maps_to_segment_start(self):
        assert segment_name(1, S16 - 1, S16) == "000000010000000000000000"

    def test_second_segment(self):
        assert segment_name(1, S16, S16) == "000000010000000000000001"

    def test_last_segment_of_log_zero(self):
        # 256 segments of 16 MiB per 4 GiB log: seg id 0xFF is the last.
        assert segment_name(1, 255 * S16, S16) == "0000000100000000000000FF"

    def test_log_rollover(self):
        assert segment_name(1, 256 * S16, S16) == "000000010000000100000000"

    def test_timeline_is_hex_encoded(self):
        assert segment_name(10, 0, S16) == "0000000A0000000000000000"

    def test_small_segment_size_changes_segments_per_log(self):
        assert segments_per_log(S1) == 4096
        assert segment_name(1, 4096 * S1, S1) == "000000010000000100000000"

    def test_invalid_timeline_rejected(self):
        for bad in (0, -1, 0x1_0000_0000):
            with pytest.raises(ValueError):
                segment_name(bad, 0, S16)


class TestSegmentNames:
    def test_consecutive_range(self):
        names = segment_names(1, 0, 3, S16)
        assert names == [
            "000000010000000000000000",
            "000000010000000000000001",
            "000000010000000000000002",
        ]

    def test_range_wraps_across_log_boundary(self):
        names = segment_names(1, 255 * S16, 2, S16)
        assert names == [
            "0000000100000000000000FF",
            "000000010000000100000000",
        ]

    def test_start_lsn_need_not_be_aligned(self):
        names = segment_names(1, S16 + 12345, 2, S16)
        assert names[0] == "000000010000000000000001"


class TestParseSegmentName:
    def test_roundtrip(self):
        name = segment_name(7, 3 * S16, S16)
        assert parse_segment_name(name) == (7, 0, 3)

    def test_lowercase_accepted(self):
        assert parse_segment_name("0000000a00000000000000ff") == (10, 0, 255)

    @pytest.mark.parametrize(
        "bad",
        [
            "",
            "00000001000000000000000",      # 23 chars
            "0000000100000000000000000",    # 25 chars
            "00000001000000000000000G",     # not hex
            "../0000010000000000000000",    # traversal attempt
            "000000010000000000000000.partial",
        ],
    )
    def test_invalid_names_rejected(self, bad):
        with pytest.raises(ValueError):
            parse_segment_name(bad)


class TestLsn:
    def test_parse_integer(self):
        assert parse_lsn(50331648) == 50331648

    def test_parse_hex_text(self):
        assert parse_lsn("0/3000000") == 50331648

    def test_parse_rejects_garbage(self):
        with pytest.raises(ValueError):
            parse_lsn("not-an-lsn")
        with pytest.raises(ValueError):
            parse_lsn(-1)

    def test_format_roundtrip(self):
        assert parse_lsn(format_lsn(0x1_0000_00FF)) == 0x1_0000_00FF
        assert format_lsn(0x3000000) == "0/03000000"
