"""End-to-end tests against a real app instance (TestClient) with a real
DuckDB and a generated parquet dataset small enough for CI but big enough to
spill past a 32MB memory limit.

Run:  python -m pytest tests/test_api.py -v
"""
from __future__ import annotations

import datetime as dt
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from gen_data import generate_day  # noqa: E402
import duckdb  # noqa: E402

ROWS_PER_DAY = 200_000  # ~3 days x 200k rows spills ~70MB past a 128MB memory limit
DAYS = 3


@pytest.fixture(scope="session")
def dataset(tmp_path_factory) -> tuple[Path, dt.date, dt.date]:
    data_dir = tmp_path_factory.mktemp("data")
    con = duckdb.connect()
    start = dt.date(2026, 12, 1)
    for i in range(DAYS):
        generate_day(con, data_dir, start + dt.timedelta(days=i), ROWS_PER_DAY)
    return data_dir, start, start + dt.timedelta(days=DAYS - 1)


@pytest.fixture()
def client(dataset, tmp_path):
    data_dir, _, _ = dataset
    settings = Settings(
        data_dir=data_dir,
        spill_dir=tmp_path / "spill",
        total_spill_bytes=200 * 1024**2,   # 200MB pool
        memory_limit="128MB",
        duckdb_threads=2,
        max_result_rows=10_000,
        job_ttl_seconds=0,
    )
    with TestClient(create_app(settings)) as c:
        yield c


def wait_status(client: TestClient, job_id: str, want: set[str], timeout: float = 120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        body = client.get(f"/jobs/{job_id}").json()
        if body["status"] in want:
            return body
        time.sleep(0.3)
    raise AssertionError(f"job {job_id} did not reach {want}, last={body}")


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


def test_spill_limit_exceeded_fails_without_details(client, dataset):
    _, start, end = dataset
    # 8MB of temp space can never hold the ~70MB sort spill of 600k rows.
    job_id = submit(client, start, end, "8MB", limit=10)
    final = wait_status(client, job_id, {"succeeded", "failed"})
    assert final["status"] == "failed"
    assert "spill limit exceeded" in (final["error"] or "")

    r = client.get(f"/jobs/{job_id}/result")
    assert r.status_code == 409, "failed jobs must not return detail rows"

    # quota fully returned after the failure
    q = client.get("/quota").json()
    assert q["available_bytes"] == q["total_bytes"]
    assert q["leases"] == []


def test_parallel_jobs_never_exceed_total_quota(client, dataset):
    _, start, end = dataset
    # pool is 200MB; two 128MB jobs cannot run at once -> second waits.
    j1 = submit(client, start, end, "128MB", limit=10)
    j2 = submit(client, start, end, "128MB", limit=10)

    s1 = wait_status(client, j1, {"running", "succeeded"})
    assert s1["status"] in {"running", "succeeded"}
    # while j1 holds 128MB of a 200MB pool, j2 must still be queued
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
    wait_status(client, j1, {"running", "succeeded"})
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
    wait_status(client, job_id, {"running"})
    r = client.post(f"/jobs/{job_id}/cancel")
    assert r.json()["status"] in {"cancelled", "succeeded"}  # race: may finish first
    if r.json()["status"] == "cancelled":
        assert client.get(f"/jobs/{job_id}/result").status_code == 409
    q = client.get("/quota").json()
    assert q["available_bytes"] == q["total_bytes"]


def test_unknown_job_404(client):
    assert client.get("/jobs/nope").status_code == 404
    assert client.get("/jobs/nope/result").status_code == 404
    assert client.post("/jobs/nope/cancel").status_code == 404


def test_empty_range_succeeds_with_zero_rows(client, dataset):
    job_id = submit(client, dt.date(2020, 1, 1), dt.date(2020, 1, 2), "16MB")
    final = wait_status(client, job_id, {"succeeded", "failed"})
    assert final["status"] == "succeeded"
    r = client.get(f"/jobs/{job_id}/result")
    assert r.status_code == 200
    assert r.json()["row_count"] == 0
