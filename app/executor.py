"""DuckDB execution for one job. Runs inside a worker thread.

Each job gets its own in-memory DuckDB connection whose temp_directory is a
dedicated per-job directory under the shared spill disk. DuckDB enforces the
per-job spill cap via max_temp_directory_size; the quota manager guarantees
the sum of those caps never exceeds the shared disk budget.
"""
from __future__ import annotations

import datetime as dt
import glob
import shutil
import threading
from pathlib import Path
from typing import Optional

import duckdb

from .config import Settings


class JobCancelledError(Exception):
    """Raised inside the worker when the job's cancel event is set."""


class SpillLimitExceededError(Exception):
    """DuckDB ran out of temp-directory space for this job."""


class JobExecutionContext:
    """Mutable state shared between the API task and the worker thread."""

    def __init__(self) -> None:
        self.cancel_event = threading.Event()
        self.connection: Optional[duckdb.DuckDBPyConnection] = None
        self._lock = threading.Lock()

    def attach_connection(self, con: duckdb.DuckDBPyConnection) -> None:
        with self._lock:
            self.connection = con

    def detach_connection(self) -> None:
        with self._lock:
            self.connection = None

    def request_cancel(self) -> None:
        """Thread-safe cancel: flag + interrupt any in-flight DuckDB query."""
        self.cancel_event.set()
        with self._lock:
            con = self.connection
        if con is not None:
            try:
                con.interrupt()
            except Exception:
                pass


def parquet_files_for_range(
    data_dir: Path, date_from: dt.date, date_to: dt.date
) -> list[str]:
    """Collect parquet files for dt=YYYY-MM-DD partitions in [from, to]."""
    files: list[str] = []
    day = date_from
    one = dt.timedelta(days=1)
    while day <= date_to:
        partition = data_dir / f"dt={day.isoformat()}"
        if partition.is_dir():
            files.extend(sorted(glob.glob(str(partition / "*.parquet"))))
        day += one
    return files


def _is_spill_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "max_temp_directory_size" in msg or (
        "out of memory" in msg and "temp" in msg
    )


def run_query(
    ctx: JobExecutionContext,
    settings: Settings,
    job_spill_dir: Path,
    files: list[str],
    date_from: dt.date,
    date_to: dt.date,
    spill_bytes: int,
    row_limit: int,
) -> list[dict]:
    """Execute the slow-request query; returns rows sorted by latency desc."""
    job_spill_dir.mkdir(parents=True, exist_ok=True)

    if ctx.cancel_event.is_set():
        raise JobCancelledError()

    if not files:
        return []

    con = duckdb.connect(database=":memory:")
    ctx.attach_connection(con)
    try:
        con.execute(f"SET temp_directory='{job_spill_dir}'")
        con.execute(f"SET max_temp_directory_size='{spill_bytes}B'")
        con.execute(f"SET memory_limit='{settings.memory_limit}'")
        con.execute(f"SET threads={settings.duckdb_threads}")

        if ctx.cancel_event.is_set():
            raise JobCancelledError()

        # Half-open interval [date_from, date_to + 1 day) on the timestamp.
        end_exclusive = date_to + dt.timedelta(days=1)
        # NOTE: no SQL LIMIT on purpose. ORDER BY + LIMIT would be planned as
        # a streaming top-N heap that never spills, making the spill quota
        # meaningless. A full external ORDER BY spills to temp_directory when
        # the data exceeds memory_limit; we then read only the first
        # `row_limit` rows off the sorted stream.
        query = """
            SELECT
                ts, request_id, gateway, method, path, status,
                latency_ms, upstream_ms, client_ip, user_agent,
                bytes_sent, trace_id
            FROM read_parquet(?)
            WHERE ts >= ?::TIMESTAMP AND ts < ?::TIMESTAMP
            ORDER BY latency_ms DESC, ts DESC
        """
        cur = con.execute(
            query,
            [
                files,
                dt.datetime.combine(date_from, dt.time.min),
                dt.datetime.combine(end_exclusive, dt.time.min),
            ],
        )
        columns = [d[0] for d in cur.description]
        rows = [dict(zip(columns, r)) for r in cur.fetchmany(row_limit)]

        if ctx.cancel_event.is_set():
            raise JobCancelledError()
        return rows
    except duckdb.InterruptException as exc:
        raise JobCancelledError() from exc
    except duckdb.OutOfMemoryException as exc:
        if _is_spill_error(exc):
            raise SpillLimitExceededError(str(exc)) from exc
        raise
    finally:
        ctx.detach_connection()
        try:
            con.close()
        except Exception:
            pass


def cleanup_spill_dir(job_spill_dir: Path) -> None:
    """Remove a job's spill directory; quota is released only after this."""
    shutil.rmtree(job_spill_dir, ignore_errors=True)
