#!/usr/bin/env python3
"""End-to-end smoke test against a running WAL archive prefetch server.

Usage:
    python scripts/smoke_test.py [base_url]

Default base URL: http://127.0.0.1:8000

Covers: prefetch, download (hit/miss), concurrent same-segment prefetch and
download, in-flight sharing (when the server runs with
WAL_ARCHIVE_READ_DELAY_MS>0), cache-full eviction and download pinning (when
WAL_DOWNLOAD_THROTTLE_MS>0), failure quota release and direct archive reads.

Uses only the standard library plus the repo's own app modules (for segment
naming and sample-content checksums).  Exits non-zero on failure.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.sample_archive import segment_sha256  # noqa: E402
from app.segments import segment_names  # noqa: E402

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

_failures: list[str] = []
_skips: list[str] = []


def call(method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def download(path: str) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(BASE + path, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, headers, resp.read()
    except urllib.error.HTTPError as exc:
        headers = {k.lower(): v for k, v in exc.headers.items()}
        return exc.code, headers, exc.read()


def check(name: str, condition: bool, detail: str = "") -> None:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {name}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        _failures.append(name)


def skip(name: str, why: str) -> None:
    print(f"[SKIP] {name} -- {why}")
    _skips.append(name)


def prefetch(start_lsn: int, count: int, timeline: int = 1) -> dict:
    code, body = call(
        "POST", "/prefetch",
        {"timeline": timeline, "start_lsn": start_lsn, "segment_count": count},
    )
    assert code == 200, f"prefetch failed: {code} {body}"
    return body


def main() -> int:
    print(f"Smoke-testing {BASE}\n")

    code, health = call("GET", "/health")
    check("health endpoint", code == 200 and health["status"] == "ok")

    code, cfg = call("GET", "/config")
    seg_size = cfg["segment_size"]
    capacity = cfg["cache_segments"]
    read_delay = cfg["archive_read_delay_ms"]
    throttle = cfg["download_throttle_ms"]
    print(f"config: segment_size={seg_size} cache_segments={capacity} "
          f"read_delay={read_delay}ms throttle={throttle}ms\n")
    check("config endpoint", code == 200 and seg_size > 0 and capacity > 0)

    def names(first_segno: int, count: int) -> list[str]:
        return segment_names(1, first_segno * seg_size, count, seg_size)

    def sha(name: str) -> str:
        return segment_sha256(name, seg_size)

    # -- 1. prefetch the first `capacity` segments --------------------------
    body = prefetch(0, capacity)
    statuses = [r["status"] for r in body["results"]]
    check(
        "prefetch fills cache (loaded or hit)",
        all(s in ("loaded", "hit") for s in statuses) and body["failed"] == 0,
        str(body),
    )

    # -- 2. download every cached segment, verify bytes ----------------------
    ok = True
    for name in names(0, capacity):
        code, headers, data = download(f"/segments/{name}")
        ok = ok and code == 200 and hashlib.sha256(data).hexdigest() == sha(name)
    check("cached downloads verify against sample checksums", ok)

    # -- 3. concurrent downloads of the same cached segment ------------------
    target = names(0, 1)[0]
    results: list[tuple[int, str]] = [None] * 8  # type: ignore

    def dl_worker(i: int) -> None:
        code, _, data = download(f"/segments/{target}")
        results[i] = (code, hashlib.sha256(data).hexdigest())

    threads = [threading.Thread(target=dl_worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check(
        "8 concurrent downloads of one cached segment all verify",
        all(r == (200, sha(target)) for r in results),
        str(results),
    )

    # -- 4. concurrent prefetch of one fresh segment: archive read once ------
    fresh_segno = capacity  # not yet cached
    code, before = call("GET", "/cache")
    reads_before = before["counters"]["archive_reads"]
    bodies: list[dict] = [None] * 6  # type: ignore

    def pf_worker(i: int) -> None:
        bodies[i] = prefetch(fresh_segno * seg_size, 1)

    threads = [threading.Thread(target=pf_worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    code, after = call("GET", "/cache")
    reads_delta = after["counters"]["archive_reads"] - reads_before
    loaded = sum(1 for b in bodies if b["results"][0]["status"] == "loaded")
    hits = sum(1 for b in bodies if b["results"][0]["status"] == "hit")
    check(
        "6 concurrent prefetches of one segment: exactly 1 archive read",
        reads_delta == 1 and loaded == 1 and hits == 5,
        f"reads_delta={reads_delta} loaded={loaded} hits={hits}",
    )

    # -- 5. download shares an in-flight prefetch (needs server read delay) --
    if read_delay > 0:
        share_segno = capacity + 1
        share_name = names(share_segno, 1)[0]
        t = threading.Thread(target=lambda: prefetch(share_segno * seg_size, 1))
        t.start()
        time.sleep(min(read_delay, 500) / 1000.0 / 2)  # let the load begin
        code, headers, data = download(f"/segments/{share_name}")
        t.join()
        check(
            "download during prefetch shares the in-flight load (X-Cache: SHARED)",
            code == 200
            and headers.get("x-cache") == "SHARED"
            and hashlib.sha256(data).hexdigest() == sha(share_name),
            f"code={code} x-cache={headers.get('x-cache')}",
        )
    else:
        skip("in-flight sharing", "server runs with WAL_ARCHIVE_READ_DELAY_MS=0")

    # -- 6. cache full: only idle segments are evicted -----------------------
    code, status = call("GET", "/cache")
    check("cache is full after prefetches", status["used"] == capacity, str(status["used"]))
    evictions_before = status["counters"]["evictions"]
    body = prefetch((capacity + 2) * seg_size, 2)  # two more fresh segments
    code, status = call("GET", "/cache")
    check(
        "idle segments evicted (LRU) to make room",
        body["failed"] == 0
        and status["used"] == capacity
        and status["counters"]["evictions"] >= evictions_before + 2,
        str(status),
    )

    # -- 7. pinned downloads block eviction (needs download throttle) --------
    if throttle > 0:
        code, status = call("GET", "/cache")
        pinned_names = [e["segment"] for e in status["entries"]]
        held = [urllib.request.urlopen(f"{BASE}/segments/{n}", timeout=60)
                for n in pinned_names]
        try:
            # Wait until every download shows up as a pin.
            deadline = time.time() + 15
            while time.time() < deadline:
                _, st = call("GET", "/cache")
                if all(e["downloads"] >= 1 for e in st["entries"]):
                    break
                time.sleep(0.1)
            body = prefetch((capacity + 4) * seg_size, 2)
            check(
                "all slots pinned: new prefetch skipped with cache_full",
                all(r["status"] == "skipped" and r["reason"] == "cache_full"
                    for r in body["results"]),
                str(body["results"]),
            )
        finally:
            for resp in held:
                resp.close()
        # Pins release after transfers end; prefetch then succeeds.
        deadline = time.time() + 30
        while time.time() < deadline:
            _, st = call("GET", "/cache")
            if all(e["downloads"] == 0 for e in st["entries"]):
                break
            time.sleep(0.2)
        body = prefetch((capacity + 4) * seg_size, 2)
        check(
            "pins released after transfer end: prefetch loads again",
            all(r["status"] in ("loaded", "hit") for r in body["results"]),
            str(body["results"]),
        )
    else:
        skip("download pinning", "server runs with WAL_DOWNLOAD_THROTTLE_MS=0")

    # -- 8. archive failures release the prefetch quota ----------------------
    code, before = call("GET", "/cache")
    used_before = before["used"]
    body = prefetch(10_000 * seg_size, 3)  # beyond the sample archive
    reasons = [r["reason"] for r in body["results"]]
    code, after = call("GET", "/cache")
    failed_names = {r["segment"] for r in body["results"]}
    still_cached = {e["segment"] for e in after["entries"]}
    check(
        "missing segments fail with archive_missing and hold no slot",
        all(r["status"] == "failed" for r in body["results"])
        and all(r == "archive_missing" for r in reasons)
        and after["used"] <= used_before  # failures never grow occupancy
        and not (failed_names & still_cached),
        f"reasons={reasons} used {used_before}->{after['used']}",
    )
    # Quota is genuinely usable afterwards: fresh valid segments load.
    body = prefetch((capacity + 8) * seg_size, 2)
    check(
        "prefetch succeeds after failures (no leaked quota)",
        all(r["status"] in ("loaded", "hit") for r in body["results"]),
        str(body["results"]),
    )

    # -- 9. uncached segment downloads read the archive directly -------------
    direct_name = names(capacity + 6, 1)[0]
    code, headers, data = download(f"/segments/{direct_name}")
    check(
        "uncached segment served directly from archive (X-Cache: MISS)",
        code == 200
        and headers.get("x-cache") == "MISS"
        and hashlib.sha256(data).hexdigest() == sha(direct_name),
        f"code={code} x-cache={headers.get('x-cache')}",
    )
    code, _, _ = download(f"/segments/{names(20_000, 1)[0]}")
    check("missing segment download returns 404", code == 404)

    print()
    if _failures:
        print(f"{len(_failures)} check(s) FAILED: {', '.join(_failures)}")
        return 1
    print(f"All smoke checks passed. ({len(_skips)} skipped: {', '.join(_skips) or 'none'})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
