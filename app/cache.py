"""In-memory, quota-limited WAL segment cache in front of the read-only archive.

Quota semantics
---------------
* Capacity is a fixed number of segment slots (``capacity``).
* A slot is held from the moment a prefetch starts loading a segment until
  the cached copy is evicted — a segment *being prefetched* already occupies
  its slot.
* A cached segment that is being downloaded is *pinned*: it keeps its slot
  and cannot be evicted until every transfer finishes or disconnects.
* Only idle READY segments (no active downloads) may be evicted, least
  recently used first.  If no slot can be freed, a new prefetch skips the
  segment with reason ``cache_full``.
* Downloads of uncached segments bypass the cache entirely and read the
  archive directly, consuming no slots.
* When the archive cannot deliver a segment (missing, wrong length, read
  failure) the failed load releases its slot immediately, so quota is never
  leaked by archive errors.

Sharing
-------
Concurrent prefetches of the same segment read the archive exactly once: the
first caller becomes the loader, later callers wait on the in-flight entry
and share its result.  Downloads that arrive while a segment is loading wait
for the same outcome and are served from the cached copy.
"""

from __future__ import annotations

import os
import tempfile
import threading
import time
from dataclasses import dataclass, field
from enum import Enum

from .archive import Archive, ArchiveError


class EntryState(str, Enum):
    LOADING = "loading"
    READY = "ready"
    FAILED = "failed"


@dataclass
class CacheEntry:
    name: str
    state: EntryState
    path: str
    size: int = 0
    downloads: int = 0
    last_used: float = field(default_factory=time.monotonic)
    done: threading.Event = field(default_factory=threading.Event)
    reason: str | None = None
    error: str | None = None


@dataclass
class PrefetchResult:
    segment: str
    status: str  # "hit" | "loaded" | "skipped" | "failed"
    reason: str | None = None
    detail: str | None = None


class SegmentUnavailableError(Exception):
    """A download waited on an in-flight prefetch that ultimately failed."""

    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason


class DownloadHandle:
    """Pins a cached segment for the duration of one download transfer."""

    def __init__(self, cache: "SegmentCache", entry: CacheEntry, shared: bool):
        self._cache = cache
        self._entry = entry
        self.shared = shared
        self.path = entry.path
        self.size = entry.size
        self._closed = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with self._cache._lock:
            self._entry.downloads -= 1
            self._cache._counters["downloads_completed"] += 1

    def __enter__(self) -> "DownloadHandle":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


class SegmentCache:
    def __init__(self, archive: Archive, cache_dir: str, capacity: int):
        if capacity < 1:
            raise ValueError("cache capacity must be >= 1 segment")
        self._archive = archive
        self._cache_dir = cache_dir
        self.capacity = capacity
        self._lock = threading.Lock()
        self._entries: dict[str, CacheEntry] = {}
        self._counters: dict[str, int] = {
            "archive_reads": 0,
            "prefetch_loaded": 0,
            "prefetch_hits": 0,
            "prefetch_shared": 0,
            "prefetch_failed": 0,
            "prefetch_skipped": 0,
            "evictions": 0,
            "downloads_served": 0,
            "downloads_shared": 0,
            "downloads_completed": 0,
            "direct_reads": 0,
        }
        os.makedirs(cache_dir, exist_ok=True)
        self._purge_stale_files()

    def _purge_stale_files(self) -> None:
        """Start empty: cached bytes are rebuildable, quota state is in-memory."""
        for fname in os.listdir(self._cache_dir):
            try:
                os.unlink(os.path.join(self._cache_dir, fname))
            except OSError:
                pass

    # ------------------------------------------------------------------ quota

    def _evict_idle_locked(self) -> bool:
        """Evict the least recently used *idle* READY segment, if any."""
        idle = [
            e
            for e in self._entries.values()
            if e.state is EntryState.READY and e.downloads == 0
        ]
        if not idle:
            return False
        victim = min(idle, key=lambda e: e.last_used)
        del self._entries[victim.name]
        self._counters["evictions"] += 1
        try:
            os.unlink(victim.path)
        except OSError:
            pass
        return True

    # --------------------------------------------------------------- prefetch

    def prefetch(self, names: list[str]) -> list[PrefetchResult]:
        """Ensure each segment in ``names`` is cached; per-segment outcome."""
        return [self._prefetch_one(name) for name in names]

    def _prefetch_one(self, name: str) -> PrefetchResult:
        for _attempt in range(2):
            with self._lock:
                entry = self._entries.get(name)
                if entry is not None and entry.state is EntryState.READY:
                    entry.last_used = time.monotonic()
                    self._counters["prefetch_hits"] += 1
                    return PrefetchResult(name, "hit")
                if entry is None:
                    # Reserve a slot, evicting idle segments if necessary.
                    while len(self._entries) >= self.capacity:
                        if not self._evict_idle_locked():
                            break
                    if len(self._entries) >= self.capacity:
                        self._counters["prefetch_skipped"] += 1
                        return PrefetchResult(
                            name,
                            "skipped",
                            "cache_full",
                            "no idle segment could be evicted to free a slot",
                        )
                    entry = CacheEntry(
                        name=name,
                        state=EntryState.LOADING,
                        path=os.path.join(self._cache_dir, name),
                    )
                    self._entries[name] = entry
                    loader = True
                else:
                    loader = False  # in-flight (or just-failed) load: share it
            if loader:
                return self._load(entry)
            # Another request is loading this segment: wait and share.
            entry.done.wait()
            with self._lock:
                if (
                    entry.state is EntryState.READY
                    and self._entries.get(name) is entry
                ):
                    entry.last_used = time.monotonic()
                    self._counters["prefetch_shared"] += 1
                    return PrefetchResult(name, "hit")
                if entry.state is EntryState.FAILED:
                    self._counters["prefetch_failed"] += 1
                    return PrefetchResult(name, "failed", entry.reason, entry.error)
                # READY but evicted before we could observe it: retry once.
        return PrefetchResult(  # practically unreachable
            name, "skipped", "eviction_race", "segment was evicted while waiting"
        )

    def _load(self, entry: CacheEntry) -> PrefetchResult:
        name = entry.name
        with self._lock:
            self._counters["archive_reads"] += 1
        fd, tmp_path = tempfile.mkstemp(dir=self._cache_dir, prefix=".loading-")
        os.close(fd)
        try:
            size = self._archive.copy_to(name, tmp_path)
            os.replace(tmp_path, entry.path)
        except ArchiveError as exc:
            reason, detail = exc.reason, str(exc)
        except OSError as exc:  # cache-dir write/rename failure
            reason, detail = "cache_write_error", f"segment {name}: {exc}"
        else:
            with self._lock:
                entry.state = EntryState.READY
                entry.size = size
                entry.last_used = time.monotonic()
                entry.done.set()
                self._counters["prefetch_loaded"] += 1
            return PrefetchResult(name, "loaded")
        # Failure path: release the slot so quota is never leaked.
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        with self._lock:
            entry.state = EntryState.FAILED
            entry.reason = reason
            entry.error = detail
            entry.done.set()
            self._entries.pop(name, None)
            self._counters["prefetch_failed"] += 1
        return PrefetchResult(name, "failed", reason, detail)

    # -------------------------------------------------------------- downloads

    def begin_download(self, name: str) -> DownloadHandle | None:
        """Pin a cached segment for download.

        Returns ``None`` when the segment is not cached — the caller should
        fall back to a direct archive read.  Waits for an in-flight prefetch
        and shares its result; raises :class:`SegmentUnavailableError` when
        that shared load failed.
        """
        with self._lock:
            entry = self._entries.get(name)
            if entry is None:
                return None
            if entry.state is EntryState.READY:
                entry.downloads += 1
                entry.last_used = time.monotonic()
                self._counters["downloads_served"] += 1
                return DownloadHandle(self, entry, shared=False)
        # LOADING (or not-yet-cleaned FAILED): share the in-flight outcome.
        entry.done.wait()
        with self._lock:
            if entry.state is EntryState.READY and self._entries.get(name) is entry:
                entry.downloads += 1
                entry.last_used = time.monotonic()
                self._counters["downloads_shared"] += 1
                return DownloadHandle(self, entry, shared=True)
            if entry.state is EntryState.FAILED:
                raise SegmentUnavailableError(entry.reason or "archive_error",
                                              entry.error or "load failed")
            return None  # loaded but evicted before we could pin: direct read

    def note_direct_read(self) -> None:
        with self._lock:
            self._counters["direct_reads"] += 1

    # -------------------------------------------------------------- inspection

    def stats(self) -> dict:
        with self._lock:
            now = time.monotonic()
            entries = [
                {
                    "segment": e.name,
                    "state": e.state.value,
                    "size_bytes": e.size,
                    "downloads": e.downloads,
                    "idle_seconds": round(now - e.last_used, 3),
                }
                for e in sorted(self._entries.values(), key=lambda e: e.name)
            ]
            used = len(self._entries)
            return {
                "capacity": self.capacity,
                "used": used,
                "free": self.capacity - used,
                "entries": entries,
                "counters": dict(self._counters),
            }

    def clear(self) -> dict:
        """Evict every idle segment; pinned/loading entries are left alone."""
        with self._lock:
            victims = [
                e
                for e in self._entries.values()
                if e.state is EntryState.READY and e.downloads == 0
            ]
            for e in victims:
                del self._entries[e.name]
                self._counters["evictions"] += 1
                try:
                    os.unlink(e.path)
                except OSError:
                    pass
            remaining = len(self._entries)
            return {
                "cleared": len(victims),
                "kept": remaining,
                "used": remaining,
                "capacity": self.capacity,
            }
