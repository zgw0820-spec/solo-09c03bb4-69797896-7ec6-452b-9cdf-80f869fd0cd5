"""DuckDB execution for one job. Runs inside a worker thread.

Each job gets its own in-memory DuckDB connection whose temp_directory is a
dedicated per-job ``tmp/`` directory under the shared spill disk. DuckDB
enforces the per-job spill cap via ``max_temp_directory_size``; the quota
manager guarantees the sum of those caps never exceeds the shared budget.

Two-phase query (the slow-export optimization):

1. **Narrow full sort.** Only the ordering keys (``latency_ms``, ``ts``) and a
   source-row locator (the pinned Parquet file + DuckDB's physical
   ``file_row_number``) are projected and sorted. The long ``path`` and the
   other wide detail columns are never part of the sort, so a few dozen
   exported rows no longer force DuckDB to sort every row's long details.
2. **Detail enrichment.** The top ``limit`` locators are re-read from the same
   pinned Parquet version with a point lookup on ``file_row_number``, and the
   full detail rows are reassembled in sorted order.

Version consistency: before phase 1 every source file is pinned into a
per-job ``snap/`` directory (hard link when the filesystem allows it,
otherwise a byte copy). Both phases read those pinned files, so an atomic
rename-replace of the same-named source cannot mix versions. The live source
paths are identity-checked (device/inode/size/mtime; ctime is excluded
because hard-linking the pin itself bumps it) after pinning and between the
phases; if a same-named file was atomically swapped and the live path no
longer names the pinned version, :class:`ParquetFileReplacedError` aborts the
job — the API then exposes no result rows.
"""
from __future__ import annotations

import datetime as dt
import errno
import glob
import os
import shutil
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import duckdb

from .config import Settings


class JobCancelledError(Exception):
    """Raised inside the worker when the job's cancel event is set."""


class SpillLimitExceededError(Exception):
    """DuckDB ran out of temp-directory space for this job."""


class ParquetFileReplacedError(Exception):
    """A same-named source Parquet was atomically replaced mid-job.

    Raised when the live file identity no longer matches the version pinned
    for the sort/enrichment pair (or the pinned snapshot became unreadable).
    The job must fail without returning detail rows.
    """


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


# Detail columns returned by the API, in the original order (the API shape is
# unchanged by the two-phase refactor).
DETAIL_COLUMNS: tuple[str, ...] = (
    "ts",
    "request_id",
    "gateway",
    "method",
    "path",
    "status",
    "latency_ms",
    "upstream_ms",
    "client_ip",
    "user_agent",
    "bytes_sent",
    "trace_id",
)

# The enrichment phase issues batched IN-list point reads against the pinned
# files. With DuckDB's parallel Parquet scanner (threads>1) those filtered wide
# scans can hit the per-connection memory_limit with large parallel read
# buffers; a single-threaded streaming scan stays comfortably inside the same
# memory budget and still returns 10k rows in under a second. The expensive
# full sort keeps the configured DUCKDB_THREADS parallelism.
ENRICHMENT_THREADS = 1


@dataclass(frozen=True)
class PinnedSource:
    """One source Parquet and the immutable copy/link the job actually reads."""

    logical_path: str          # original path matched for the date range
    snapshot_path: str         # per-job pinned file (same bytes/version)
    identity: tuple[int, ...]  # os.stat identity of the original at pin time


def _stat_identity(path: str) -> tuple[int, ...]:
    # NOTE: deliberately excludes st_ctime. Creating a hard-link snapshot of
    # the same inode increments st_nlink and therefore bumps ctime of the
    # pinned source itself, which would look like a replacement. dev+ino is
    # definitive for atomic rename-replace (a new inode); size+mtime catch
    # in-place rewrites.
    st = os.stat(path)
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def pin_sources(files: list[str], snap_dir: Path) -> list[PinnedSource]:
    """Pin every source file into ``snap_dir``.

    A hard link keeps the exact inode (and therefore the exact version) with
    zero extra disk; on cross-device filesystems (e.g. the read-only bind
    mount ``/data`` vs the ``/spill`` volume in Docker Compose) we fall back
    to a byte copy. Snapshot paths preserve the ``dt=.../<name>.parquet``
    suffix, so their lexical order equals the original file-path order used
    by the tie-break.
    """
    snap_dir = snap_dir.resolve()
    snap_dir.mkdir(parents=True, exist_ok=True)
    pins: list[PinnedSource] = []
    for logical in files:
        identity = _stat_identity(logical)  # fails fast if the file is already gone
        src = Path(logical)
        rel = f"{src.parent.name}/{src.name}"
        snapshot = snap_dir / rel
        snapshot.parent.mkdir(parents=True, exist_ok=True)
        if not snapshot.exists():
            try:
                os.link(logical, snapshot)
            except OSError as exc:
                if exc.errno in (
                    errno.EXDEV,
                    errno.EPERM,
                    errno.EACCES,
                    errno.ENOSYS,
                    errno.EMLINK,
                ):
                    shutil.copyfile(logical, snapshot)
                else:
                    raise
        try:
            snap_stat = snapshot.stat()
        except OSError as exc:
            raise ParquetFileReplacedError(
                f"pinned Parquet snapshot is unreadable for {logical!r}: {exc}"
            ) from exc
        if snap_stat.st_size != identity[2]:
            raise ParquetFileReplacedError(
                f"pinned Parquet snapshot for {logical!r} has size "
                f"{snap_stat.st_size} but the source reported {identity[2]}; "
                "refusing to read an inconsistent version"
            )
        pins.append(
            PinnedSource(
                logical_path=logical,
                snapshot_path=str(snapshot),
                identity=identity,
            )
        )
    return pins


def verify_source_versions(pins: list[PinnedSource], stage: str) -> None:
    """Re-check that every live source path still names the pinned version.

    Atomic replacement (``rename(2)`` over the same name) changes the inode
    (and usually size/mtime); an in-place rewrite changes size/mtime. Either
    way the job must not proceed to enrichment with a possibly different
    version. Raises :class:`ParquetFileReplacedError` with an explicit
    file-swapped message (Chinese marker included for operators).
    """
    for pin in pins:
        try:
            current = _stat_identity(pin.logical_path)
        except FileNotFoundError as exc:
            raise ParquetFileReplacedError(
                f"source Parquet is missing at {pin.logical_path!r} ({stage}): "
                "the same-named file was atomically replaced/removed "
                "(同名文件已被原子替换，原版读不到). The job aborts and returns "
                "no detail rows."
            ) from exc
        if current != pin.identity:
            old = pin.identity
            raise ParquetFileReplacedError(
                f"source Parquet file was atomically replaced while the job "
                f"was running ({stage}): {pin.logical_path!r} "
                f"[before: dev={old[0]} ino={old[1]} size={old[2]} "
                f"mtime_ns={old[3]}; now: dev={current[0]} ino={current[1]} "
                f"size={current[2]} mtime_ns={current[3]}]. "
                "同名 Parquet 文件已被替换，排序与取明细必须使用同一版；"
                "aborting this job without result rows."
            )
        if not Path(pin.snapshot_path).is_file():
            raise ParquetFileReplacedError(
                f"pinned snapshot {pin.snapshot_path!r} for "
                f"{pin.logical_path!r} is no longer readable ({stage}); "
                "the original Parquet version cannot be used for enrichment."
            )


def _enrich_details(
    con: duckdb.DuckDBPyConnection,
    pins: list[PinnedSource],
    locators: list[tuple[int, int]],
) -> list[dict]:
    """Fetch the wide detail rows for the selected locators, in sorted order.

    Each locator is ``(file_order, physical file_row_number)`` where
    ``file_order`` is the rank of the pinned file's ORIGINAL path in ascending
    path order (the tie-break key). Duplicate ``request_id`` values are just
    different physical rows and each gets its own lookup. Reads go through the
    pinned snapshots only.
    """
    grouped: dict[int, list[int]] = {}
    for file_order, row_pos in locators:
        grouped.setdefault(file_order, []).append(row_pos)

    select_cols = ", ".join(DETAIL_COLUMNS)
    fetched: dict[tuple[int, int], dict] = {}
    for file_order, positions in grouped.items():
        if not (0 <= file_order < len(pins)):
            raise ParquetFileReplacedError(
                f"sort returned unknown source file order {file_order}; "
                "cannot map the locator to a pinned Parquet version"
            )
        pin = pins[file_order]
        positions = sorted(set(int(p) for p in positions))
        # Explicit placeholders (rather than an unnest LIST subquery): the
        # latter picks a heavier plan that allocates large parallel buffers
        # under a tight memory_limit. Up to MAX_RESULT_ROWS=10000 placeholders
        # per file are accepted and run in <1s single-threaded.
        placeholders = ", ".join("?" for _ in positions)
        sql = f"""
            SELECT file_row_number AS _source_row, {select_cols}
            FROM read_parquet(?, file_row_number = true)
            WHERE file_row_number IN ({placeholders})
        """
        cur = con.execute(sql, [pin.snapshot_path] + positions)
        columns = [d[0] for d in cur.description if d[0] != "_source_row"]
        for record in cur.fetchall():
            row_pos = int(record[0])
            fetched[(file_order, row_pos)] = dict(zip(columns, record[1:]))

    rows: list[dict] = []
    for file_order, row_pos in locators:
        detail = fetched.get((file_order, row_pos))
        if detail is None:
            raise ParquetFileReplacedError(
                f"could not re-read detail row for file#{file_order} "
                f"{pins[file_order].logical_path}#row={row_pos} from the "
                "pinned Parquet version; refusing to return partial or "
                "mixed-version results"
            )
        rows.append(detail)
    return rows


def _open_connection(
    ctx: JobExecutionContext,
    temp_dir: Path,
    settings: Settings,
    spill_bytes: int,
    threads: int,
) -> duckdb.DuckDBPyConnection:
    """Open a per-phase in-memory connection with the spill/memory settings."""
    temp_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    ctx.attach_connection(con)
    con.execute(f"SET temp_directory='{temp_dir.resolve()}'")
    con.execute(f"SET max_temp_directory_size='{spill_bytes}B'")
    con.execute(f"SET memory_limit='{settings.memory_limit}'")
    con.execute(f"SET threads={threads}")
    return con


def _close_connection(ctx: JobExecutionContext, con) -> None:
    ctx.detach_connection()
    try:
        con.close()
    except Exception:
        pass


def _classify_duckdb_error(exc: Exception) -> None:
    """Translate DuckDB interrupt/OOM into the job-level exception types."""
    if isinstance(exc, duckdb.InterruptException):
        raise JobCancelledError() from exc
    if isinstance(exc, duckdb.OutOfMemoryException) and _is_spill_error(exc):
        raise SpillLimitExceededError(str(exc)) from exc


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
    """Execute the slow-request query; returns rows in export order.

    Ordering contract (stable for exact key ties):
    ``latency_ms DESC, ts DESC, source file path ASC, physical row order ASC``.

    The two phases run on separate connections so the sort's memory/spill
    state is fully released before the wide-column enrichment reads.
    """
    job_dir = Path(job_spill_dir)
    sort_tmp = job_dir / "tmp-sort"
    detail_tmp = job_dir / "tmp-enrich"
    snap_dir = job_dir / "snap"
    sort_tmp.mkdir(parents=True, exist_ok=True)
    detail_tmp.mkdir(parents=True, exist_ok=True)

    if ctx.cancel_event.is_set():
        raise JobCancelledError()

    if not files:
        return []

    # Canonical path order: file_order below is the ascending source-file-path
    # rank used by the tie-break, and the locator carried through the sort is
    # this compact integer (plus the physical row number) rather than any wide
    # detail or even the path string.
    files = sorted(files)

    # Pin the exact version used by BOTH phases before opening DuckDB.
    pins = pin_sources(files, snap_dir)
    verify_source_versions(pins, stage="after pinning")
    snap_paths = [p.snapshot_path for p in pins]

    # Half-open interval [date_from, date_to + 1 day) on the timestamp.
    ts_from = dt.datetime.combine(date_from, dt.time.min)
    ts_to = dt.datetime.combine(date_to + dt.timedelta(days=1), dt.time.min)

    # ------------------------------------------------------- Phase 1: narrow sort
    con_sort = _open_connection(
        ctx, sort_tmp, settings, spill_bytes, settings.duckdb_threads
    )
    locator_rows: list[tuple] = []
    try:
        if ctx.cancel_event.is_set():
            raise JobCancelledError()
        verify_source_versions(pins, stage="before sort")

        # Map each pinned snapshot back to its ascending-path rank. The sort
        # joins the tiny map only to resolve the file tie-break to file_order;
        # the sorted stream itself carries fixed-width keys + locator ints.
        con_sort.execute(
            "CREATE TEMP TABLE source_map ("
            "snapshot_path VARCHAR, file_order BIGINT)"
        )
        con_sort.executemany(
            "INSERT INTO source_map VALUES (?, ?)",
            [(pin.snapshot_path, order) for order, pin in enumerate(pins)],
        )

        # Full narrow sort carrying only the two ordering keys and the source
        # locator (file_order + physical file_row_number). Tie order is exactly:
        # latency DESC, ts DESC, ORIGINAL file path ASC (file_order is the
        # sorted-path rank), then physical row order ASC.
        # Deliberately no SQL LIMIT: ORDER BY without LIMIT is a blocking
        # external sort that spills past memory_limit, which is the behavior
        # the spill quota governs; we then take the first row_limit locators
        # off the sorted cursor.
        sort_sql = """
            SELECT
                sorted.latency_ms  AS latency_ms,
                sorted.ts          AS ts,
                m.file_order       AS source_file_order,
                sorted.source_row  AS source_row
            FROM (
                SELECT
                    latency_ms,
                    ts,
                    filename AS source_file,
                    file_row_number AS source_row
                FROM read_parquet(?, filename = true, file_row_number = true)
                WHERE ts >= ?::TIMESTAMP AND ts < ?::TIMESTAMP
            ) AS sorted
            JOIN source_map AS m
                ON m.snapshot_path = sorted.source_file
            ORDER BY
                sorted.latency_ms DESC,
                sorted.ts DESC,
                m.file_order ASC,
                sorted.source_row ASC
        """
        cur = con_sort.execute(sort_sql, [snap_paths, ts_from, ts_to])
        locator_rows = cur.fetchmany(row_limit)

        if ctx.cancel_event.is_set():
            raise JobCancelledError()

        # Version gate between the sort and the detail read.
        verify_source_versions(pins, stage="between sort and enrichment")
    except Exception as exc:
        _classify_duckdb_error(exc)
        raise
    finally:
        # Closing the sort connection releases its sort memory and its temp
        # files before the enrichment connection starts.
        _close_connection(ctx, con_sort)

    locators = [
        (int(source_file_order), int(source_row))
        for (_latency, _ts, source_file_order, source_row) in locator_rows
    ]

    # ------------------------------------------------- Phase 2: detail enrichment
    con_detail = _open_connection(
        ctx, detail_tmp, settings, spill_bytes, ENRICHMENT_THREADS
    )
    try:
        if ctx.cancel_event.is_set():
            raise JobCancelledError()
        rows = _enrich_details(con_detail, pins, locators)
        if ctx.cancel_event.is_set():
            raise JobCancelledError()
        return rows
    except Exception as exc:
        _classify_duckdb_error(exc)
        raise
    finally:
        _close_connection(ctx, con_detail)


def cleanup_spill_dir(job_spill_dir: Path) -> None:
    """Remove a job's spill + snapshot directory; quota is released after."""
    shutil.rmtree(job_spill_dir, ignore_errors=True)
