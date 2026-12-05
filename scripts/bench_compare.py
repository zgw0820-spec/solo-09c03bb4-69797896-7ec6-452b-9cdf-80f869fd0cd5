#!/usr/bin/env python3
"""Before/after benchmark for the slow-request query refactor.

Runs BOTH query styles against the same Parquet dataset with the SAME DuckDB
memory limit, thread count and per-job spill cap, and reports whether each one
fits the spill budget:

  * legacy  : the pre-refactor query — one full ORDER BY over the wide
              projection (long ``path`` and all detail columns sorted together);
  * current : the refactored ``app.executor.run_query`` — narrow full sort of
              (latency_ms, ts) + source locator, then detail enrichment from a
              pinned Parquet snapshot.

Example (inside the compose api image, same config as the service):

    docker compose exec api python scripts/bench_compare.py --cap 64MB
    docker compose run --rm api python scripts/bench_compare.py --cap 64MB

Or locally with the project venv:

    PYTHONPATH=/workspace /tmp/srv-venv/bin/python scripts/bench_compare.py \
        --data-dir /workspace/data --cap 64MB
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import shutil
import sys
import threading
import time
from pathlib import Path

# Allow running straight from the scripts/ directory without installing app.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import duckdb  # noqa: E402

from app.config import Settings, parse_size  # noqa: E402
from app.executor import (  # noqa: E402
    JobExecutionContext,
    SpillLimitExceededError,
    ParquetFileReplacedError,
    parquet_files_for_range,
    run_query,
)


class DirSizeMonitor(threading.Thread):
    """Sample a directory's total size while a query runs (peak spill proxy)."""

    def __init__(self, root: Path, interval: float = 0.005,
                 exclude_names: set[str] | None = None) -> None:
        super().__init__(daemon=True)
        self.root = root
        self.interval = interval
        self.exclude_names = exclude_names or set()
        self.peak = 0
        self._stop_evt = threading.Event()

    def run(self) -> None:
        while not self._stop_evt.is_set():
            total = 0
            try:
                for dirpath, dirnames, names in os.walk(self.root):
                    if self.exclude_names:
                        dirnames[:] = [d for d in dirnames if d not in self.exclude_names]
                    for name in names:
                        try:
                            total += os.path.getsize(os.path.join(dirpath, name))
                        except OSError:
                            pass
            except OSError:
                pass
            if total > self.peak:
                self.peak = total
            self._stop_evt.wait(self.interval)

    def stop(self) -> int:
        self._stop_evt.set()
        self.join(timeout=3)
        return self.peak


LEGACY_WIDE_SQL = """
    SELECT
        ts, request_id, gateway, method, path, status,
        latency_ms, upstream_ms, client_ip, user_agent,
        bytes_sent, trace_id
    FROM read_parquet(?)
    WHERE ts >= ?::TIMESTAMP AND ts < ?::TIMESTAMP
    ORDER BY latency_ms DESC, ts DESC
"""


def _range_dates(start: str, end: str) -> tuple[dt.date, dt.date]:
    return dt.date.fromisoformat(start), dt.date.fromisoformat(end)


def run_legacy(files: list[str], args, cap_bytes: int, work_root: Path) -> dict:
    """Reproduce the original single wide ORDER BY query."""
    temp_dir = (work_root / "legacy-tmp").resolve()
    shutil.rmtree(temp_dir, ignore_errors=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    monitor = DirSizeMonitor(temp_dir)
    con = duckdb.connect(database=":memory:")
    monitor.start()
    t0 = time.monotonic()
    outcome = "ok"
    error = ""
    row_count = 0
    top = []
    try:
        con.execute(f"SET temp_directory='{temp_dir}'")
        con.execute(f"SET max_temp_directory_size='{cap_bytes}B'")
        con.execute(f"SET memory_limit='{args.memory_limit}'")
        con.execute(f"SET threads={args.threads}")
        d_from, d_to = _range_dates(args.start, args.end)
        cur = con.execute(
            LEGACY_WIDE_SQL,
            [
                files,
                dt.datetime.combine(d_from, dt.time.min),
                dt.datetime.combine(d_to + dt.timedelta(days=1), dt.time.min),
            ],
        )
        rows = cur.fetchmany(args.limit)
        row_count = len(rows)
        top = [
            {"latency_ms": r[6], "ts": str(r[0])[:19], "path_len": len(r[4] or "")}
            for r in rows[:5]
        ]
    except duckdb.OutOfMemoryException as exc:
        outcome = "spill-limit-exceeded"
        error = str(exc).splitlines()[0][:240]
    except Exception as exc:  # noqa: BLE001 - benchmark must report any failure
        outcome = f"error:{type(exc).__name__}"
        error = str(exc).splitlines()[0][:240]
    finally:
        elapsed = time.monotonic() - t0
        peak = monitor.stop()
        try:
            con.close()
        except Exception:
            pass
        shutil.rmtree(temp_dir, ignore_errors=True)
    return {
        "style": "legacy wide ORDER BY (all detail columns sorted)",
        "outcome": outcome,
        "seconds": elapsed,
        "peak_temp_bytes": peak,
        "rows": row_count,
        "error": error,
        "top": top,
    }


def run_current(files: list[str], args, cap_bytes: int, work_root: Path) -> dict:
    """Run the real refactored service executor (pin + narrow sort + enrich)."""
    job_dir = work_root / "current-job"
    shutil.rmtree(job_dir, ignore_errors=True)
    job_dir.mkdir(parents=True, exist_ok=True)
    # Monitor both phase temp dirs but exclude the pinned snapshot copies.
    monitor = DirSizeMonitor(job_dir, exclude_names={"snap"})
    settings = Settings(
        data_dir=Path(args.data_dir),
        spill_dir=work_root,
        total_spill_bytes=cap_bytes,
        memory_limit=args.memory_limit,
        duckdb_threads=args.threads,
        max_result_rows=args.max_result_rows,
        job_ttl_seconds=0,
    )
    ctx = JobExecutionContext()
    d_from, d_to = _range_dates(args.start, args.end)
    monitor.start()
    t0 = time.monotonic()
    outcome = "ok"
    error = ""
    rows: list[dict] = []
    try:
        rows = run_query(
            ctx,
            settings,
            job_dir,
            files,
            d_from,
            d_to,
            cap_bytes,
            args.limit,
        )
    except SpillLimitExceededError as exc:
        outcome = "spill-limit-exceeded"
        error = str(exc).splitlines()[0][:240]
    except ParquetFileReplacedError as exc:
        outcome = "file-replaced"
        error = str(exc).splitlines()[0][:240]
    except Exception as exc:  # noqa: BLE001
        outcome = f"error:{type(exc).__name__}"
        error = str(exc).splitlines()[0][:240]
    finally:
        elapsed = time.monotonic() - t0
        peak = monitor.stop()
    top = [
        {
            "latency_ms": r.get("latency_ms"),
            "ts": str(r.get("ts"))[:19],
            "request_id": r.get("request_id"),
            "path_len": len(r.get("path") or ""),
        }
        for r in rows[:5]
    ]
    return {
        "style": "current two-phase (narrow sort + pinned enrichment)",
        "outcome": outcome,
        "seconds": elapsed,
        "peak_temp_bytes": peak,
        "rows": len(rows),
        "error": error,
        "top": top,
    }


def print_result(r: dict) -> None:
    print(f"\n[{r['style']}]")
    print(f"  outcome        : {r['outcome']}")
    print(f"  wall time      : {r['seconds']:.2f}s")
    print(f"  peak duckdb tmp: {r['peak_temp_bytes'] / 1024 / 1024:.1f} MiB "
          f"(sampled)")
    print(f"  rows delivered : {r['rows']}")
    if r["error"]:
        print(f"  error          : {r['error']}")
    for i, t in enumerate(r["top"], 1):
        print(f"  top{i}: {t}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--data-dir", default=os.environ.get("DATA_DIR", "/data"))
    ap.add_argument("--start", default="2026-12-01")
    ap.add_argument("--end", default="2026-12-05")
    ap.add_argument("--limit", type=int, default=20)
    ap.add_argument("--max-result-rows", type=int, default=10_000)
    ap.add_argument("--memory-limit", default=os.environ.get("DUCKDB_MEMORY_LIMIT", "128MB"))
    ap.add_argument("--cap", default="64MB",
                    help="per-job max_temp_directory_size / spill quota")
    ap.add_argument("--threads", type=int, default=int(os.environ.get("DUCKDB_THREADS", "2")))
    ap.add_argument("--spill-root", default=os.environ.get("BENCH_SPILL_ROOT", "/tmp/bench-spill"))
    args = ap.parse_args()

    cap_bytes = parse_size(args.cap)
    d_from, d_to = _range_dates(args.start, args.end)
    files = parquet_files_for_range(Path(args.data_dir), d_from, d_to)
    print(f"data-dir   : {args.data_dir}")
    print(f"range      : {args.start} .. {args.end}  ({len(files)} parquet files)")
    print(f"memory     : {args.memory_limit} per connection, threads={args.threads}")
    print(f"spill cap  : {args.cap} = {cap_bytes} bytes "
          f"(max_temp_directory_size)")
    if not files:
        print("no parquet files found; nothing to benchmark")
        return 2

    work_root = Path(args.spill_root)
    work_root.mkdir(parents=True, exist_ok=True)

    try:
        legacy = run_legacy(files, args, cap_bytes, work_root)
        current = run_current(files, args, cap_bytes, work_root)
        print_result(legacy)
        print_result(current)

        print("\n== comparison ==")
        legacy_overflow = legacy["outcome"] == "spill-limit-exceeded"
        current_ok = current["outcome"] == "ok"
        if legacy_overflow and current_ok:
            print(
                f"PASS: under the identical {args.memory_limit} memory limit and "
                f"{args.cap} spill cap, the legacy wide sort exceeded the quota "
                f"while the two-phase query completed with {current['rows']} rows "
                f"in {current['seconds']:.2f}s."
            )
            return 0
        if current_ok and not legacy_overflow:
            print("INFO: both styles fit this cap; lower --cap to show the overflow boundary.")
            return 0
        if not current_ok:
            print(f"FAIL: current query did not succeed: {current['outcome']} {current['error']}")
            return 1
        print("NOTE: legacy succeeded too; see measured peak temp above.")
        return 0
    finally:
        # The benchmark's pinned copies/temp files are scratch; remove them so
        # a shared spill volume (e.g. the compose /spill volume) stays clean.
        shutil.rmtree(work_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
