"""Unit tests for the quota-limited segment cache (real threads, no HTTP)."""

from __future__ import annotations

import threading
import time

from app.archive import Archive
from app.cache import SegmentCache, SegmentUnavailableError
from app.sample_archive import segment_content
from app.segments import segment_names

from .conftest import SEG_SIZE, make_settings, populate_archive


def make_cache(tmp_path, capacity=4, read_delay_ms=0, archive_segments=8):
    settings = make_settings(tmp_path, capacity=capacity, read_delay_ms=read_delay_ms)
    names = populate_archive(settings.archive_dir, count=archive_segments)
    archive = Archive(
        settings.archive_dir, settings.segment_size,
        read_delay_seconds=read_delay_ms / 1000.0,
    )
    cache = SegmentCache(archive, settings.cache_dir, capacity=capacity)
    return cache, names


class TestPrefetchBasics:
    def test_loads_then_hits(self, tmp_path):
        cache, names = make_cache(tmp_path)
        results = cache.prefetch(names[:2])
        assert [r.status for r in results] == ["loaded", "loaded"]
        results = cache.prefetch(names[:2])
        assert [r.status for r in results] == ["hit", "hit"]
        assert cache.stats()["counters"]["archive_reads"] == 2

    def test_cached_bytes_match_archive(self, tmp_path):
        cache, names = make_cache(tmp_path)
        cache.prefetch(names[:1])
        with open(cache._entries[names[0]].path, "rb") as fh:
            assert fh.read() == segment_content(names[0], SEG_SIZE)

    def test_capacity_is_respected_and_idle_lru_evicted(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=2)
        cache.prefetch(names[:2])
        # Both slots busy but idle: prefetching a third segment evicts the LRU.
        results = cache.prefetch(names[2:3])
        assert results[0].status == "loaded"
        stats = cache.stats()
        assert stats["used"] == 2
        cached = {e["segment"] for e in stats["entries"]}
        assert cached == {names[1], names[2]}  # names[0] was LRU
        assert stats["counters"]["evictions"] == 1


class TestFailureReleasesQuota:
    def test_missing_segment_fails_and_releases_slot(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=1)
        missing = segment_names(1, 100 * SEG_SIZE, 1, SEG_SIZE)[0]
        results = cache.prefetch([missing])
        assert results[0].status == "failed"
        assert results[0].reason == "archive_missing"
        # Slot was released: a valid prefetch fits without eviction trouble.
        results = cache.prefetch(names[:1])
        assert results[0].status == "loaded"
        assert cache.stats()["used"] == 1

    def test_size_mismatch_fails_and_releases_slot(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=1)
        # Corrupt the archive: truncate one segment.
        import os

        victim = names[0]
        path = os.path.join(cache._archive.directory, victim)
        with open(path, "r+b") as fh:
            fh.truncate(SEG_SIZE // 2)
        results = cache.prefetch([victim])
        assert results[0].status == "failed"
        assert results[0].reason == "size_mismatch"
        assert cache.stats()["used"] == 0  # quota released
        # And the next prefetch proceeds normally.
        assert cache.prefetch(names[1:2])[0].status == "loaded"

    def test_failed_segment_can_be_retried(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=1)
        missing = segment_names(1, 100 * SEG_SIZE, 1, SEG_SIZE)[0]
        assert cache.prefetch([missing])[0].status == "failed"
        # "Repair" the archive, then the same name loads fine.
        import os

        with open(os.path.join(cache._archive.directory, missing), "wb") as fh:
            fh.write(segment_content(missing, SEG_SIZE))
        assert cache.prefetch([missing])[0].status == "loaded"


class TestPinningAndEviction:
    def test_pinned_segment_cannot_be_evicted(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=2)
        cache.prefetch(names[:2])
        handle = cache.begin_download(names[0])
        assert handle is not None
        # names[0] pinned: prefetching a third segment must evict names[1].
        assert cache.prefetch(names[2:3])[0].status == "loaded"
        cached = {e["segment"] for e in cache.stats()["entries"]}
        assert cached == {names[0], names[2]}
        handle.close()

    def test_cache_full_when_everything_pinned(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=2)
        cache.prefetch(names[:2])
        handles = [cache.begin_download(n) for n in names[:2]]
        results = cache.prefetch(names[2:4])
        assert all(r.status == "skipped" and r.reason == "cache_full" for r in results)
        assert cache.stats()["used"] == 2
        for h in handles:
            h.close()
        # After unpinning, prefetch can evict again.
        assert cache.prefetch(names[2:3])[0].status == "loaded"

    def test_download_of_uncached_segment_returns_none(self, tmp_path):
        cache, names = make_cache(tmp_path)
        assert cache.begin_download(names[5]) is None  # caller reads archive directly

    def test_clear_evicts_idle_keeps_pinned(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=3)
        cache.prefetch(names[:3])
        handle = cache.begin_download(names[0])
        result = cache.clear()
        assert result["cleared"] == 2 and result["kept"] == 1
        handle.close()
        assert cache.clear()["cleared"] == 1


class TestConcurrency:
    def test_concurrent_prefetch_reads_archive_once(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=4, read_delay_ms=300)
        target = names[0]
        results: list = [None] * 8

        def worker(i):
            results[i] = cache.prefetch([target])[0]

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        statuses = [r.status for r in results]
        assert statuses.count("loaded") == 1
        assert statuses.count("hit") == 7
        assert cache.stats()["counters"]["archive_reads"] == 1

    def test_download_shares_in_flight_prefetch(self, tmp_path):
        cache, names = make_cache(tmp_path, capacity=4, read_delay_ms=400)
        target = names[0]
        prefetch_result: list = []

        def do_prefetch():
            prefetch_result.append(cache.prefetch([target])[0])

        t = threading.Thread(target=do_prefetch)
        t.start()
        time.sleep(0.1)  # prefetch is now in flight, holding its slot
        assert cache.stats()["entries"][0]["state"] == "loading"

        handle = cache.begin_download(target)  # waits for the shared load
        t.join()
        assert handle is not None and handle.shared is True
        with open(handle.path, "rb") as fh:
            assert fh.read() == segment_content(target, SEG_SIZE)
        handle.close()
        assert prefetch_result[0].status == "loaded"
        assert cache.stats()["counters"]["archive_reads"] == 1

    def test_download_shares_in_flight_prefetch_failure(self, tmp_path):
        cache, _ = make_cache(tmp_path, capacity=4, read_delay_ms=300)
        missing = segment_names(1, 100 * SEG_SIZE, 1, SEG_SIZE)[0]

        t = threading.Thread(target=lambda: cache.prefetch([missing]))
        t.start()
        time.sleep(0.1)
        try:
            cache.begin_download(missing)
            raised = None
        except SegmentUnavailableError as exc:
            raised = exc
        t.join()
        assert raised is not None and raised.reason == "archive_missing"
        assert cache.stats()["used"] == 0  # failed load released its slot
