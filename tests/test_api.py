"""API tests: FastAPI TestClient for request/response behaviour, plus a real
uvicorn server (in a thread) for streaming and HTTP-level concurrency."""

from __future__ import annotations

import hashlib
import threading
import time

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from app.main import create_app
from app.sample_archive import segment_sha256
from app.segments import segment_names

from .conftest import SEG_SIZE, make_settings, populate_archive


@pytest.fixture
def client(tmp_path):
    settings = make_settings(tmp_path, capacity=4)
    populate_archive(settings.archive_dir)
    with TestClient(create_app(settings)) as c:
        yield c


def prefetch(client, timeline=1, start_lsn=0, count=3):
    return client.post(
        "/prefetch",
        json={"timeline": timeline, "start_lsn": start_lsn, "segment_count": count},
    )


class TestBasics:
    def test_health_and_config(self, client):
        assert client.get("/health").json() == {"status": "ok"}
        cfg = client.get("/config").json()
        assert cfg["segment_size"] == SEG_SIZE
        assert cfg["cache_segments"] == 4

    def test_root_redirects_to_docs(self, client):
        resp = client.get("/", follow_redirects=False)
        assert resp.status_code == 307 and resp.headers["location"] == "/docs"

    def test_prefetch_response_shape(self, client):
        resp = prefetch(client, count=3)
        assert resp.status_code == 200
        body = resp.json()
        assert body["requested"] == 3 and body["loaded"] == 3
        assert body["start_segment"] == "000000010000000000000000"
        assert body["start_lsn_text"] == "0/00000000"
        assert [r["status"] for r in body["results"]] == ["loaded"] * 3
        # Second identical request: everything is a cache hit.
        body = prefetch(client, count=3).json()
        assert body["hit"] == 3 and body["loaded"] == 0

    def test_prefetch_accepts_hex_lsn_and_hex_timeline(self, client):
        resp = client.post(
            "/prefetch",
            # 0/00100000 = 1 MiB = start of segment 1 with 1 MiB segments.
            json={"timeline": "00000001", "start_lsn": "0/00100000", "segment_count": 1},
        )
        assert resp.status_code == 200
        assert resp.json()["start_segment"] == "000000010000000000000001"

    @pytest.mark.parametrize(
        "payload",
        [
            {"timeline": 0, "start_lsn": 0, "segment_count": 1},
            {"timeline": 1, "start_lsn": 0, "segment_count": 0},
            {"timeline": 1, "start_lsn": "bogus", "segment_count": 1},
            {"timeline": 1, "start_lsn": -1, "segment_count": 1},
        ],
    )
    def test_prefetch_validation_errors(self, client, payload):
        assert client.post("/prefetch", json=payload).status_code == 422


class TestDownload:
    def test_download_cached_segment(self, client):
        prefetch(client, count=1)
        name = segment_names(1, 0, 1, SEG_SIZE)[0]
        resp = client.get(f"/segments/{name}")
        assert resp.status_code == 200
        assert resp.headers["X-Cache"] == "HIT"
        assert int(resp.headers["Content-Length"]) == SEG_SIZE
        assert hashlib.sha256(resp.content).hexdigest() == segment_sha256(name, SEG_SIZE)

    def test_download_uncached_segment_direct_read(self, client):
        name = segment_names(1, 3 * SEG_SIZE, 1, SEG_SIZE)[0]
        resp = client.get(f"/segments/{name}")
        assert resp.status_code == 200
        assert resp.headers["X-Cache"] == "MISS"  # direct archive read, no slot
        assert hashlib.sha256(resp.content).hexdigest() == segment_sha256(name, SEG_SIZE)
        assert client.get("/cache").json()["used"] == 0

    def test_download_missing_segment_404(self, client):
        name = segment_names(1, 100 * SEG_SIZE, 1, SEG_SIZE)[0]
        resp = client.get(f"/segments/{name}")
        assert resp.status_code == 404
        assert resp.json()["detail"]["error"] == "archive_missing"

    def test_download_invalid_name_400(self, client):
        assert client.get("/segments/not-a-segment").status_code == 400

    def test_download_size_mismatch_502(self, client, tmp_path):
        settings_dir = tmp_path / "archive"
        name = segment_names(1, 0, 1, SEG_SIZE)[0]
        with open(settings_dir / name, "r+b") as fh:
            fh.truncate(100)
        resp = client.get(f"/segments/{name}")
        assert resp.status_code == 502
        assert resp.json()["detail"]["error"] == "size_mismatch"

    def test_lowercase_name_accepted(self, client):
        prefetch(client, count=1)
        resp = client.get("/segments/000000010000000000000000")
        assert resp.status_code == 200 and resp.headers["X-Cache"] == "HIT"


class TestQuotaThroughApi:
    def test_failed_prefetch_releases_quota(self, tmp_path):
        settings = make_settings(tmp_path, capacity=1)
        populate_archive(settings.archive_dir)
        with TestClient(create_app(settings)) as c:
            missing = segment_names(1, 100 * SEG_SIZE, 1, SEG_SIZE)[0]
            body = c.post(
                "/prefetch",
                json={"timeline": 1, "start_lsn": 100 * SEG_SIZE, "segment_count": 1},
            ).json()
            assert body["results"][0]["status"] == "failed"
            assert body["results"][0]["reason"] == "archive_missing"
            assert c.get("/cache").json()["used"] == 0
            # Quota was released: the next prefetch loads normally.
            body = prefetch(c, count=1).json()
            assert body["results"][0]["status"] == "loaded"

    def test_cache_status_and_clear(self, client):
        prefetch(client, count=2)
        status = client.get("/cache").json()
        assert status["used"] == 2 and status["capacity"] == 4
        assert len(status["entries"]) == 2
        cleared = client.delete("/cache").json()
        assert cleared["cleared"] == 2
        assert client.get("/cache").json()["used"] == 0


# --------------------------------------------------------------- live server


def _free_port() -> int:
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def live_server(tmp_path):
    """A real uvicorn server in a thread: true streaming and concurrency."""
    settings = make_settings(
        tmp_path, capacity=2, read_delay_ms=300, download_throttle_ms=500
    )
    populate_archive(settings.archive_dir)
    port = _free_port()
    config = uvicorn.Config(
        create_app(settings), host="127.0.0.1", port=port, log_level="error"
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(200):
        if server.started:
            break
        time.sleep(0.05)
    else:  # pragma: no cover
        raise RuntimeError("server did not start")
    yield f"http://127.0.0.1:{port}", settings
    server.should_exit = True
    thread.join(timeout=10)


class TestLiveServer:
    def test_concurrent_prefetch_same_segment_reads_archive_once(self, live_server):
        base, _ = live_server
        names = segment_names(1, 0, 1, SEG_SIZE)
        bodies: list = [None] * 6

        def worker(i):
            resp = httpx.post(
                f"{base}/prefetch",
                json={"timeline": 1, "start_lsn": 0, "segment_count": 1},
                timeout=30,
            )
            bodies[i] = resp.json()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        statuses = [b["results"][0]["status"] for b in bodies]
        assert statuses.count("loaded") == 1
        assert statuses.count("hit") == 5
        counters = httpx.get(f"{base}/cache").json()["counters"]
        assert counters["archive_reads"] == 1
        assert counters["prefetch_shared"] == 5

    def test_download_shares_in_flight_prefetch(self, live_server):
        base, _ = live_server
        name = segment_names(1, 0, 1, SEG_SIZE)[0]
        errors: list = []

        def do_prefetch():
            try:
                httpx.post(
                    f"{base}/prefetch",
                    json={"timeline": 1, "start_lsn": 0, "segment_count": 1},
                    timeout=30,
                )
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t = threading.Thread(target=do_prefetch)
        t.start()
        time.sleep(0.1)  # prefetch is in flight (archive read takes ~300ms)
        resp = httpx.get(f"{base}/segments/{name}", timeout=30)
        t.join()
        assert not errors
        assert resp.status_code == 200
        assert resp.headers["X-Cache"] == "SHARED"
        assert hashlib.sha256(resp.content).hexdigest() == segment_sha256(name, SEG_SIZE)
        assert httpx.get(f"{base}/cache").json()["counters"]["archive_reads"] == 1

    def test_open_download_pins_segment_and_blocks_eviction(self, live_server):
        base, _ = live_server
        names = segment_names(1, 0, 4, SEG_SIZE)
        httpx.post(
            f"{base}/prefetch",
            json={"timeline": 1, "start_lsn": 0, "segment_count": 2},
            timeout=30,
        )
        # Hold both cached segments open in downloads; capacity is 2.
        with httpx.Client(base_url=base, timeout=30) as http:
            with http.stream("GET", f"/segments/{names[0]}") as s1, http.stream(
                "GET", f"/segments/{names[1]}"
            ) as s2:
                assert s1.status_code == s2.status_code == 200
                # Every slot pinned: prefetching anything else must skip.
                body = httpx.post(
                    f"{base}/prefetch",
                    json={
                        "timeline": 1,
                        "start_lsn": 2 * SEG_SIZE,
                        "segment_count": 2,
                    },
                    timeout=30,
                ).json()
                assert [r["status"] for r in body["results"]] == ["skipped", "skipped"]
                assert all(r["reason"] == "cache_full" for r in body["results"])
                # Drain the streams so the transfers can complete.
                for stream in (s1, s2):
                    stream.read()
        # Pins are released when the server-side transfer actually ends.
        deadline = time.time() + 10
        while time.time() < deadline:
            entries = httpx.get(f"{base}/cache").json()["entries"]
            if all(e["downloads"] == 0 for e in entries):
                break
            time.sleep(0.1)
        else:  # pragma: no cover
            raise AssertionError("download pins were not released")
        # Pins released: the same prefetch now loads.
        body = httpx.post(
            f"{base}/prefetch",
            json={"timeline": 1, "start_lsn": 2 * SEG_SIZE, "segment_count": 2},
            timeout=30,
        ).json()
        assert [r["status"] for r in body["results"]] == ["loaded", "loaded"]

    def test_pin_released_when_client_disconnects_mid_download(self, live_server):
        """Regression: a client that closes early must not leak the pin.

        The framework cancels streaming on disconnect; a suspended generator
        may never be finalized, so the pin is released at the ASGI response
        boundary instead of relying on generator finalization.
        """
        import socket
        from urllib.parse import urlparse

        base, _ = live_server
        names = segment_names(1, 0, 2, SEG_SIZE)
        httpx.post(
            f"{base}/prefetch",
            json={"timeline": 1, "start_lsn": 0, "segment_count": 2},
            timeout=30,
        )
        host, port = urlparse(base).hostname, urlparse(base).port
        sock = socket.create_connection((host, port))
        sock.sendall(
            f"GET /segments/{names[0]} HTTP/1.1\r\nHost: {host}\r\n"
            f"Connection: close\r\n\r\n".encode()
        )
        time.sleep(0.3)  # headers out, transfer throttled mid-flight
        sock.shutdown(socket.SHUT_RDWR)
        sock.close()
        deadline = time.time() + 10
        while time.time() < deadline:
            entries = httpx.get(f"{base}/cache").json()["entries"]
            pinned = {e["segment"]: e["downloads"] for e in entries}
            if pinned.get(names[0], 0) == 0:
                break
            time.sleep(0.1)
        else:
            raise AssertionError(f"pin leaked after disconnect: {pinned}")
