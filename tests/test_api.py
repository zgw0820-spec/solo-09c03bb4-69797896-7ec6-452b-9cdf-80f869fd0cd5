"""End-to-end tests against a real app instance (TestClient) with a real
DuckDB and a generated parquet dataset.

Run:  python -m pytest tests/test_api.py -v

Coverage:
* two-phase success ordering (latency DESC, ts DESC, file path ASC, row order),
  including exact ties across files and duplicate request_ids;
* date filtering, API validation and the unchanged quota/limit rules;
* spill quota enforcement still classifies DuckDB overflow and withholds rows;
* parallel queueing, cancellation (queued and running), 404, empty range;
* Parquet version pinning: an atomic same-name replacement is detected by the
  version gate and the job fails through the API with no result rows.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.executor import (
    ParquetFileReplacedError,
    parquet_files_for_range,
    pin_sources,
    verify_source_versions,
)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from gen_data import generate_day  # noqa: E402
import duckdb  # noqa: E402

ROWS_PER_DAY = 200_000  # 3 days x 200k rows
DAYS = 3

LOG_TYPES = {
    "ts": "TIMESTAMP",
    "request_id": "VARCHAR",
    "gateway": "VARCHAR",
    "method": "VARCHAR",
    "path": "VARCHAR",
    "status": "INTEGER",
    "latency_ms": "INTEGER",
    "upstream_ms": "INTEGER",
    "client_ip": "VARCHAR",
    "user_agent": "VARCHAR",
    "bytes_sent": "INTEGER",
    "trace_id": "VARCHAR",
    "payload": "VARCHAR",
}
LOG_COLUMNS = list(LOG_TYPES)


# --------------------------------------------------------------------- fixtures

@pytest.fixture(scope="session")
def dataset(tmp_path_factory) -> tuple[Path, dt.date, dt.date]:
    data_dir = tmp_path_factory.mktemp("data")
    con = duckdb.connect()
    start = dt.date(2026, 12, 1)
    for i in range(DAYS):
        generate_day(con, data_dir, start + dt.timedelta(days=i), ROWS_PER_DAY)
    con.close()
    return data_dir, start, start + dt.timedelta(days=DAYS - 1)


@contextmanager
def app_client(data_dir: Path, spill_dir: Path, *, memory_limit: str = "128MB",
               total_bytes: int = 200 * 1024**2, threads: int = 2):
    settings = Settings(
        data_dir=data_dir,
        spill_dir=spill_dir,
        total_spill_bytes=total_bytes,
        memory_limit=memory_limit,
        duckdb_threads=threads,
        max_result_rows=10_000,
        job_ttl_seconds=0,
    )
    with TestClient(create_app(settings)) as c:
        yield c


@pytest.fixture()
def client(dataset, tmp_path):
    data_dir, _, _ = dataset
    with app_client(data_dir, tmp_path / "spill") as c:
        yield c


# --------------------------------------------------------------------- helpers

def wait_status(client: TestClient, job_id: str, want: set[str],
                timeout: float = 180, interval: float = 0.2) -> dict:
    deadline = time.monotonic() + timeout
    body: dict = {}
    while time.monotonic() < deadline:
        body = client.get(f"/jobs/{job_id}").json()
        if body["status"] in want:
            return body
        time.sleep(interval)
    raise AssertionError(f"job {job_id} did not reach {want}; last={body}")


def wait_running(client: TestClient, job_id: str, timeout: float = 60) -> bool:
    try:
        wait_status(client, job_id, {"running"}, timeout=timeout, interval=0.02)
        return True
    except AssertionError:
        return False


def submit(client: TestClient, date_from, date_to, max_spill, limit=50) -> str:
    r = client.post(
        "/jobs",
        json={
            "date_from": str(date_from),
            "date_to": str(date_to),
            "max_spill": max_spill,
            "limit": limit,
        },
    )
    assert r.status_code == 202, r.text
    return r.json()["job_id"]


def write_log_parquet(path: Path, rows: list[tuple]) -> Path:
    """Write explicit rows (LOG_COLUMNS order) to a parquet file in order."""
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        decl = ", ".join(f"{c} {LOG_TYPES[c]}" for c in LOG_COLUMNS)
        con.execute(f"CREATE TABLE logs ({decl})")
        placeholders = ", ".join("?" for _ in LOG_COLUMNS)
        con.executemany(
            f"INSERT INTO logs VALUES ({placeholders})", rows
        )
        con.execute(
            "COPY logs TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(path)]
        )
    finally:
        con.close()
    return path


def log_row(ts, request_id, path, latency=1000, **overrides) -> tuple:
    row = {
        "ts": ts,
        "request_id": request_id,
        "gateway": "gw-test",
        "method": "GET",
        "path": path,
        "status": 200,
        "latency_ms": latency,
        "upstream_ms": latency - 10,
        "client_ip": "10.0.0.1",
        "user_agent": "pytest",
        "bytes_sent": 1234,
        "trace_id": f"trace-{request_id}",
        "payload": "x" * 64,
    }
    row.update(overrides)
    return tuple(row[c] for c in LOG_COLUMNS)


# --------------------------------------------------------------------- tests

def test_success_rows_sorted_by_latency_desc(client, dataset):
    _, start, end = dataset
    job_id = submit(client, start, end, "128MB", limit=50)
    final = wait_status(client, job_id, {"succeeded", "failed"})
    assert final["status"] == "succeeded", final.get("error")
    assert final["row_count"] == 50

    r = client.get(f"/jobs/{job_id}/result")
    assert r.status_code == 200
    rows = r.json()["rows"]
    assert len(rows) == 50
    lat = [row["latency_ms"] for row in rows]
    assert lat == sorted(lat, reverse=True), "rows must be latency DESC"
    # every row is inside the requested range
    for row in rows:
        day = row["ts"][:10]
        assert str(start) <= day <= str(end)


def test_date_filter_excludes_outside_rows(client, dataset):
    _, start, _ = dataset
    job_id = submit(client, start, start, "128MB", limit=100)
    final = wait_status(client, job_id, {"succeeded", "failed"})
    assert final["status"] == "succeeded", final.get("error")
    rows = client.get(f"/jobs/{job_id}/result").json()["rows"]
    assert rows, "expected some rows for a single day"
    assert all(row["ts"][:10] == str(start) for row in rows)


def test_reject_spill_above_total_quota(client, dataset):
    _, start, end = dataset
    r = client.post(
        "/jobs",
        json={"date_from": str(start), "date_to": str(end), "max_spill": "1GB"},
    )
    assert r.status_code == 422
    assert "total spill quota" in r.json()["detail"]


def test_invalid_date_range_rejected(client, dataset):
    _, start, end = dataset
    r = client.post(
        "/jobs",
        json={"date_from": str(end), "date_to": str(start), "max_spill": "10MB"},
    )
    assert r.status_code == 422


def test_spill_limit_exceeded_fails_without_details(dataset, tmp_path):
    # The refactored sort is narrow, so force spilling with a small per-
    # connection memory limit and a single sort thread (parallel sort buffers
    # can otherwise hit the memory allocator wall before the temp cap). The
    # 8MB temp cap must still be enforced and classified as a spill failure.
    data_dir, start, end = dataset
    with app_client(
        data_dir, tmp_path / "spill-tiny",
        memory_limit="12MB", threads=1,
    ) as client:
        job_id = submit(client, start, end, "8MB", limit=10)
        final = wait_status(client, job_id, {"succeeded", "failed"}, timeout=240)
        assert final["status"] == "failed", final
        assert "spill limit exceeded" in (final["error"] or ""), final["error"]

        r = client.get(f"/jobs/{job_id}/result")
        assert r.status_code == 409, "failed jobs must not return detail rows"

        q = client.get("/quota").json()
        assert q["available_bytes"] == q["total_bytes"]
        assert q["leases"] == []


def test_parallel_jobs_never_exceed_total_quota(client, dataset):
    _, start, end = dataset
    # pool is 200MB; two 128MB jobs cannot run at once -> second waits.
    j1 = submit(client, start, end, "128MB", limit=10)
    j2 = submit(client, start, end, "128MB", limit=10)

    assert wait_running(client, j1)
    # j1 holds 128MB of a 200MB pool; j2 must still be queued.
    b2 = client.get(f"/jobs/{j2}").json()
    assert b2["status"] == "queued", b2

    q = client.get("/quota").json()
    assert q["leased_bytes"] <= q["total_bytes"]

    f1 = wait_status(client, j1, {"succeeded", "failed"})
    assert f1["status"] == "succeeded", f1.get("error")
    f2 = wait_status(client, j2, {"succeeded", "failed"})
    assert f2["status"] == "succeeded", f2.get("error")

    q = client.get("/quota").json()
    assert q["available_bytes"] == q["total_bytes"]


def test_cancel_queued_job(client, dataset):
    _, start, end = dataset
    j1 = submit(client, start, end, "128MB", limit=10)  # takes the pool
    j2 = submit(client, start, end, "128MB", limit=10)  # waits
    assert wait_running(client, j1)
    assert client.get(f"/jobs/{j2}").json()["status"] == "queued"

    r = client.post(f"/jobs/{j2}/cancel")
    assert r.status_code == 200
    assert r.json()["status"] == "cancelled"

    r = client.get(f"/jobs/{j2}/result")
    assert r.status_code == 409, "cancelled jobs must not return detail rows"

    f1 = wait_status(client, j1, {"succeeded", "failed"})
    assert f1["status"] == "succeeded", f1.get("error")
    q = client.get("/quota").json()
    assert q["available_bytes"] == q["total_bytes"]


def test_cancel_running_job(client, dataset):
    _, start, end = dataset
    job_id = submit(client, start, end, "128MB", limit=10)
    wait_running(client, job_id)  # may already have finished on a fast machine
    r = client.post(f"/jobs/{job_id}/cancel")
    assert r.status_code == 200
    assert r.json()["status"] in {"cancelled", "succeeded"}  # race: may finish first
    if r.json()["status"] == "cancelled":
        assert client.get(f"/jobs/{job_id}/result").status_code == 409
    wait_status(client, job_id, {"succeeded", "failed", "cancelled"})
    q = client.get("/quota").json()
    assert q["available_bytes"] == q["total_bytes"]


def test_unknown_job_404(client):
    assert client.get("/jobs/nope").status_code == 404
    assert client.get("/jobs/nope/result").status_code == 404
    assert client.post("/jobs/nope/cancel").status_code == 404


def test_empty_range_succeeds_with_zero_rows(client, dataset):
    job_id = submit(client, dt.date(2020, 1, 1), dt.date(2020, 1, 2), "16MB")
    final = wait_status(client, job_id, {"succeeded", "failed"})
    assert final["status"] == "succeeded", final.get("error")
    r = client.get(f"/jobs/{job_id}/result")
    assert r.status_code == 200
    assert r.json()["row_count"] == 0


# ------------------------------------------------- tie-break / duplicate rows

def _build_tie_dataset(root: Path) -> Path:
    """Two files with crafted exact ties; returns the data dir."""
    data_dir = root / "tie-data"
    ts_tie = dt.datetime(2026, 12, 1, 12, 0, 0)
    ts_later = dt.datetime(2026, 12, 2, 12, 0, 0)

    # File dt=2026-12-01 sorts BEFORE dt=2026-12-02 by path. Physical row
    # order inside it is the insertion order below.
    file_a = data_dir / "dt=2026-12-01" / "logs.parquet"
    rows_a = [
        log_row(ts_tie, "DUP-TIE", "/marker/A-row0-DUP"),          # pos 0
        log_row(ts_tie, "A1", "/marker/A-row1"),                    # pos 1
        log_row(ts_tie, "DUP-TIE", "/marker/A-row2-DUP"),          # pos 2
    ]
    rows_a += [
        log_row(dt.datetime(2026, 12, 1, 13, i), f"fill-a-{i}",
                f"/marker/filler-a-{i}", latency=1 + i)
        for i in range(20)
    ]
    write_log_parquet(file_a, rows_a)

    file_b = data_dir / "dt=2026-12-02" / "logs.parquet"
    rows_b = [
        log_row(ts_later, "LATER-TS", "/marker/later-ts", latency=1000),
        log_row(ts_tie, "B0", "/marker/B-row0"),                     # pos 1
        log_row(ts_tie, "DUP-TIE", "/marker/B-row1-DUP"),          # pos 2
    ]
    rows_b += [
        log_row(dt.datetime(2026, 12, 2, 13, i), f"fill-b-{i}",
                f"/marker/filler-b-{i}", latency=1 + i)
        for i in range(20)
    ]
    write_log_parquet(file_b, rows_b)
    return data_dir


def test_tie_break_file_path_then_row_order_and_duplicate_ids(tmp_path):
    data_dir = _build_tie_dataset(tmp_path)
    with app_client(data_dir, tmp_path / "tie-spill") as c:
        job_id = submit(
            c, dt.date(2026, 12, 1), dt.date(2026, 12, 2),
            "128MB", limit=10,
        )
        final = wait_status(c, job_id, {"succeeded", "failed"})
        assert final["status"] == "succeeded", final.get("error")
        rows = c.get(f"/jobs/{job_id}/result").json()["rows"]

    # Exact expected order of the six latency=1000 rows:
    #   1. LATER-TS  (same latency, later timestamp wins)
    #   then the (ts_tie) group: file dt=01 by path asc, physical row asc:
    #   A-pos0 DUP-TIE -> A-pos1 A1 -> A-pos2 DUP-TIE
    #   then file dt=02: B-pos0 B0 -> B-pos1 DUP-TIE
    expected_request_ids = [
        "LATER-TS", "DUP-TIE", "A1", "DUP-TIE", "B0", "DUP-TIE",
    ]
    assert [r["request_id"] for r in rows[:6]] == expected_request_ids, rows[:6]

    expected_paths = [
        "/marker/later-ts",
        "/marker/A-row0-DUP",
        "/marker/A-row1",
        "/marker/A-row2-DUP",
        "/marker/B-row0",
        "/marker/B-row1-DUP",
    ]
    assert [r["path"] for r in rows[:6]] == expected_paths, [
        r["path"] for r in rows[:6]
    ]

    # Every duplicate request_id occurrence returned its OWN row details.
    dup_rows = [r for r in rows if r["request_id"] == "DUP-TIE"]
    assert len(dup_rows) == 3
    assert {r["path"] for r in dup_rows} == {
        "/marker/A-row0-DUP", "/marker/A-row2-DUP", "/marker/B-row1-DUP"
    }
    # Detail fields are fully populated (long-ish path round-trip included).
    assert all(r["gateway"] == "gw-test" and r["trace_id"].startswith("trace-")
               for r in rows)


# ------------------------------------------------- Parquet version swapping

def test_version_gate_detects_atomic_same_name_replace(tmp_path):
    data_dir = _build_tie_dataset(tmp_path / "gate")
    files = parquet_files_for_range(
        data_dir, dt.date(2026, 12, 1), dt.date(2026, 12, 2)
    )
    assert len(files) == 2
    pins = pin_sources(files, tmp_path / "gate-snap")
    verify_source_versions(pins, stage="baseline")  # unchanged -> OK

    target = data_dir / "dt=2026-12-01" / "logs.parquet"
    replacement = data_dir / "dt=2026-12-01" / ".replacement.parquet"
    write_log_parquet(
        replacement,
        [log_row(dt.datetime(2026, 12, 1, 9, 0), "SWAPPED",
                 "/marker/after-swap", latency=5000)],
    )
    before_inode = target.stat().st_ino
    os.replace(replacement, target)  # atomic same-name replacement
    assert target.stat().st_ino != before_inode

    with pytest.raises(ParquetFileReplacedError, match=r"replaced|替换"):
        verify_source_versions(pins, stage="after atomic replace")


def test_swapped_file_fails_job_and_result_endpoint_withholds(
    client, dataset, monkeypatch
):
    # Deterministic API-wiring check: the executor's version gate raises the
    # swap error; jobs.py must mark the job failed and the result endpoint 409.
    import app.executor as executor_mod

    def fake_verify(pins, stage):
        raise executor_mod.ParquetFileReplacedError(
            "source Parquet file was atomically replaced while the job was "
            "running (同名 Parquet 文件已被原子替换，原版读不到)"
        )

    monkeypatch.setattr(executor_mod, "verify_source_versions", fake_verify)

    _, start, end = dataset
    job_id = submit(client, start, end, "128MB", limit=10)
    final = wait_status(client, job_id, {"succeeded", "failed"})
    assert final["status"] == "failed"
    assert "parquet version mismatch" in (final["error"] or "")
    assert "replaced" in (final["error"] or "").lower()

    r = client.get(f"/jobs/{job_id}/result")
    assert r.status_code == 409
    q = client.get("/quota").json()
    assert q["available_bytes"] == q["total_bytes"]
    assert q["leases"] == []
