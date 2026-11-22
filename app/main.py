"""FastAPI application: WAL archive prefetch & download service.

A standby about to replay archived WAL announces its timeline, start LSN and
how many segments it will need (``POST /prefetch`` — also submittable via the
interactive ``/docs`` UI).  The service reads the corresponding PostgreSQL
segment files from a read-only archive directory into a small quota-limited
cache; the recovery side then downloads segments by file name
(``GET /segments/{segment_name}``).
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager
from typing import Iterator

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import RedirectResponse, StreamingResponse
from starlette.types import Receive, Scope, Send

from .archive import (
    Archive,
    ArchiveError,
    ArchiveMissingError,
    CHUNK_SIZE,
)
from .cache import (
    SegmentCache,
    SegmentUnavailableError,
)
from .config import Settings
from .lsn import format_lsn
from .schemas import (
    CacheClearResponse,
    CacheStatusResponse,
    ConfigResponse,
    PrefetchRequest,
    PrefetchResponse,
    SegmentResult,
)
from .segments import parse_segment_name, segment_names

logger = logging.getLogger("wal_archive")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        archive = Archive(
            settings.archive_dir,
            settings.segment_size,
            read_delay_seconds=settings.archive_read_delay_ms / 1000.0,
        )
        app.state.settings = settings
        app.state.archive = archive
        app.state.cache = SegmentCache(
            archive, settings.cache_dir, capacity=settings.cache_segments
        )
        logger.info(
            "WAL archive prefetch service: archive=%s cache_dir=%s "
            "segment_size=%d cache_segments=%d",
            settings.archive_dir,
            settings.cache_dir,
            settings.segment_size,
            settings.cache_segments,
        )
        yield

    app = FastAPI(
        title="PostgreSQL WAL Archive Prefetch & Download API",
        version="1.0.0",
        description=(
            "Prefetch consecutive WAL segments from a read-only archive into a "
            "quota-limited cache, then let the recovery side download them by "
            "PostgreSQL segment file name."
        ),
        lifespan=lifespan,
    )

    def get_cache(request: Request) -> SegmentCache:
        return request.app.state.cache

    def get_archive(request: Request) -> Archive:
        return request.app.state.archive

    @app.get("/", include_in_schema=False)
    def index() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/config", response_model=ConfigResponse)
    def config() -> ConfigResponse:
        return ConfigResponse(
            archive_dir=settings.archive_dir,
            cache_dir=settings.cache_dir,
            segment_size=settings.segment_size,
            cache_segments=settings.cache_segments,
            archive_read_delay_ms=settings.archive_read_delay_ms,
            download_throttle_ms=settings.download_throttle_ms,
        )

    @app.post("/prefetch", response_model=PrefetchResponse)
    def prefetch(req: PrefetchRequest, request: Request) -> PrefetchResponse:
        """Prefetch ``segment_count`` consecutive segments from ``start_lsn``.

        Per segment the response reports ``hit`` (already cached or shared an
        in-flight load), ``loaded`` (read from the archive now), ``skipped``
        (no cache slot could be freed) or ``failed`` (archive missing, length
        mismatch or read error — the failed load's slot is released).
        """
        try:
            names = segment_names(
                req.timeline, req.start_lsn, req.segment_count, settings.segment_size
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        results = get_cache(request).prefetch(names)
        counts = {"loaded": 0, "hit": 0, "skipped": 0, "failed": 0}
        for r in results:
            counts[r.status] += 1
        return PrefetchResponse(
            timeline=req.timeline,
            start_lsn=req.start_lsn,
            start_lsn_text=format_lsn(req.start_lsn),
            start_segment=names[0],
            segment_size=settings.segment_size,
            requested=len(names),
            loaded=counts["loaded"],
            hit=counts["hit"],
            skipped=counts["skipped"],
            failed=counts["failed"],
            results=[
                SegmentResult(
                    segment=r.segment, status=r.status, reason=r.reason, detail=r.detail
                )
                for r in results
            ],
        )

    def _throttle() -> None:
        # Optional per-chunk delay (WAL_DOWNLOAD_THROTTLE_MS) to make long
        # transfers observable in demos/tests.  Zero in production.
        if settings.download_throttle_ms:
            time.sleep(settings.download_throttle_ms / 1000.0)

    def _stream_file(fh) -> Iterator[bytes]:
        try:
            while True:
                _throttle()
                chunk = fh.read(CHUNK_SIZE)
                if not chunk:
                    break
                yield chunk
        finally:
            fh.close()

    class CleanupStreamResponse(StreamingResponse):
        """StreamingResponse that runs ``on_finish`` exactly once when the
        response ends — on completion, on client disconnect and on error.

        A generator's own ``finally`` is *not* reliable here: when the
        framework cancels streaming after a disconnect, a suspended generator
        may never be finalized, which would leak the download pin (and with
        it the cache slot).  Releasing at the ASGI response boundary is
        deterministic.
        """

        def __init__(self, *args, on_finish, **kwargs):
            super().__init__(*args, **kwargs)
            self._on_finish = on_finish

        async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
            try:
                await super().__call__(scope, receive, send)
            finally:
                self._on_finish()

    @app.get("/segments/{segment_name}")
    def download_segment(segment_name: str, request: Request) -> StreamingResponse:
        """Download one WAL segment by its PostgreSQL file name.

        Served from the cache when present (``X-Cache: HIT``), shared with an
        in-flight prefetch when one is loading it (``X-Cache: SHARED``), or
        streamed directly from the archive without consuming cache quota when
        not cached (``X-Cache: MISS``).
        """
        try:
            parse_segment_name(segment_name)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        name = segment_name.upper()

        cache = get_cache(request)
        try:
            handle = cache.begin_download(name)
        except SegmentUnavailableError as exc:
            # The in-flight prefetch we waited on failed in the archive.
            status = 404 if exc.reason == "archive_missing" else 502
            raise HTTPException(
                status_code=status,
                detail={"error": exc.reason, "detail": str(exc)},
            ) from exc
        if handle is not None:
            try:
                fh = open(handle.path, "rb")
            except OSError as exc:
                handle.close()
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            def finish_cached(fh=fh, handle=handle) -> None:
                fh.close()  # idempotent; also closed by _stream_file
                handle.close()  # idempotent; releases the download pin

            return CleanupStreamResponse(
                _stream_file(fh),
                on_finish=finish_cached,
                media_type="application/octet-stream",
                headers={
                    "X-Cache": "SHARED" if handle.shared else "HIT",
                    "Content-Length": str(handle.size),
                },
            )

        # Not cached: direct archive read, no cache slot consumed.
        archive = get_archive(request)
        try:
            size = archive.stat(name)
            fh = archive.open_stream(name)
        except ArchiveMissingError as exc:
            raise HTTPException(
                status_code=404,
                detail={"error": exc.reason, "detail": str(exc)},
            ) from exc
        except ArchiveError as exc:
            raise HTTPException(
                status_code=502,
                detail={"error": exc.reason, "detail": str(exc)},
            ) from exc
        cache.note_direct_read()
        return CleanupStreamResponse(
            _stream_file(fh),
            on_finish=fh.close,
            media_type="application/octet-stream",
            headers={"X-Cache": "MISS", "Content-Length": str(size)},
        )

    @app.get("/cache", response_model=CacheStatusResponse)
    def cache_status(request: Request) -> dict:
        """Cache occupancy, per-entry state and cumulative counters."""
        return get_cache(request).stats()

    @app.delete("/cache", response_model=CacheClearResponse)
    def cache_clear(request: Request) -> dict:
        """Evict all idle segments (pinned/loading entries are kept)."""
        return get_cache(request).clear()

    return app


app = create_app()
