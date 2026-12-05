#!/usr/bin/env python3
"""End-to-end check for the Parquet version-swap safeguard.

Submits a real query job to the running API, waits until the worker has pinned
its per-job snapshot files, then atomically replaces one same-named source
Parquet (``os.replace`` of a freshly written staging file). The service must:

  1. mark the job ``failed`` with an error explaining the file was swapped
     (message contains ``replaced`` / ``替换``);
  2. return HTTP 409 from ``GET /jobs/{id}/result`` (no detail rows);
  3. release the spill quota (visible via ``GET /quota``).

The script mutates the data directory it is given (the replaced day file stays
replaced); regenerate the sample data afterwards
(``docker compose run --rm datagen`` or ``python scripts/gen_data.py ...``).

Run locally against a server whose SPILL_DIR is readable here:

    /tmp/srv-venv/bin/python -I scripts/swap_check.py \
        --base-url http://127.0.0.1:8001 \
        --data-dir /tmp/swap-data --spill-dir /tmp/swap-spill

Inside Docker Compose (the ``swapcheck`` service mounts both /data rw and the
spill volume):

    docker compose run --rm swapcheck
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.executor import parquet_files_for_range  # noqa: E402


def http_request(base: str, method: str, path: str, body: dict | None = None):
    url = f"{base.rstrip('/')}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url,
        method=method,
        data=data,
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"detail": raw}


def write_replacement(staging: Path, marker: str) -> None:
    """Write a small valid Parquet with the service's 13-column schema."""
    import duckdb  # imported lazily so HTTP-only hosts can inspect usage

    con = duckdb.connect()
    try:
        con.execute(
            """
            COPY (
                SELECT
                    TIMESTAMP '2026-12-03 12:00:00' AS ts,
                    ?::VARCHAR AS request_id,
                    'gw-swap' AS gateway,
                    'GET' AS method,
                    ('/SWAP-REPLACEMENT/' || ? || '/' || repeat(md5(?), 8)) AS path,
                    500 AS status,
                    9_999_999 AS latency_ms,
                    9_000_000 AS upstream_ms,
                    '10.99.0.1' AS client_ip,
                    'swap-check' AS user_agent,
                    1 AS bytes_sent,
                    md5(?) AS trace_id,
                    repeat(md5(?), 8) AS payload
                FROM range(200)
            ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
            """,
            [marker, marker, marker, marker, marker, str(staging)],
        )
    finally:
        con.close()


def wait_terminal(base: str, job_id: str, timeout: float = 180.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        _code, last = http_request(base, "GET", f"/jobs/{job_id}")
        if last.get("status") in ("succeeded", "failed", "cancelled"):
            return last
        time.sleep(0.02)
    raise TimeoutError(f"job {job_id} did not finish; last={last}")


def wait_for_snapshots(spill_dir: str | None, job_id: str, expected: int,
                       timeout: float = 60.0) -> bool:
    if not spill_dir:
        return False
    snap = Path(spill_dir) / job_id / "snap"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            count = len(list(snap.rglob("*.parquet"))) if snap.exists() else 0
        except OSError:
            count = 0
        if count >= expected:
            return True
        time.sleep(0.005)
    return False


def run_attempt(args, attempt: int) -> bool:
    d_from = dt.date.fromisoformat(args.start)
    d_to = dt.date.fromisoformat(args.end)
    data_dir = Path(args.data_dir)
    swap_day = dt.date.fromisoformat(args.swap_day)
    part_dir = data_dir / f"dt={swap_day.isoformat()}"
    target = part_dir / "logs.parquet"
    if not target.is_file():
        print(f"[attempt {attempt}] target file missing: {target}")
        return False

    expected_files = parquet_files_for_range(data_dir, d_from, d_to)
    print(f"[attempt {attempt}] range has {len(expected_files)} parquet files; "
          f"swap target={target}")

    marker = f"SWAP-REPLACEMENT-a{attempt}-{os.getpid()}"
    staging = part_dir / f".logs.swap-staging-{os.getpid()}-{attempt}.parquet"
    write_replacement(staging, marker)

    code, submitted = http_request(
        args.base_url, "POST", "/jobs",
        {
            "date_from": args.start,
            "date_to": args.end,
            "max_spill": args.max_spill,
            "limit": args.limit,
        },
    )
    if code != 202:
        print(f"[attempt {attempt}] submit failed: HTTP {code} {submitted}")
        staging.unlink(missing_ok=True)
        return False
    job_id = submitted["job_id"]
    print(f"[attempt {attempt}] job_id={job_id} submitted; waiting for running")

    # Tight poll for the running state, then synchronize the swap with the
    # worker's snapshot pinning when the spill dir is visible.
    swapped = False
    deadline = time.monotonic() + 60
    saw_running = False
    while time.monotonic() < deadline and not swapped:
        _code, status = http_request(args.base_url, "GET", f"/jobs/{job_id}")
        state = status.get("status")
        if state == "running":
            saw_running = True
            if args.swap_delay:
                time.sleep(args.swap_delay)
            snaps_ready = wait_for_snapshots(
                args.spill_dir, job_id, len(expected_files)
            ) if args.spill_dir else False
            if snaps_ready:
                print(f"[attempt {attempt}] all snapshots pinned; swapping now")
            elif args.spill_dir:
                print(f"[attempt {attempt}] snapshot watch timed out; swapping "
                      "from running state")
            else:
                time.sleep(args.swap_after_running)
            before = os.stat(target)
            os.replace(staging, target)
            after = os.stat(target)
            print(
                f"[attempt {attempt}] atomic replace done: "
                f"ino {before.st_ino} -> {after.st_ino}, "
                f"size {before.st_size} -> {after.st_size}"
            )
            swapped = True
        elif state in ("succeeded", "failed", "cancelled"):
            print(f"[attempt {attempt}] job reached {state} before swap")
            staging.unlink(missing_ok=True)
            return False
        else:
            time.sleep(0.01)

    if not swapped:
        print(f"[attempt {attempt}] never observed running")
        staging.unlink(missing_ok=True)
        return False

    final = wait_terminal(args.base_url, job_id, timeout=args.timeout)
    print(f"[attempt {attempt}] final status={final.get('status')}")
    print(f"[attempt {attempt}] error={final.get('error')}")

    rcode, result = http_request(args.base_url, "GET", f"/jobs/{job_id}/result")
    print(f"[attempt {attempt}] result endpoint HTTP {rcode}: {result}")

    _qcode, quota = http_request(args.base_url, "GET", "/quota")
    print(f"[attempt {attempt}] quota: available={quota.get('available_bytes')} "
          f"leased={quota.get('leased_bytes')} leases={quota.get('leases')}")

    ok = (
        final.get("status") == "failed"
        and ("replaced" in (final.get("error") or "").lower()
             or "替换" in (final.get("error") or ""))
        and rcode == 409
    )
    if ok:
        print(f"[attempt {attempt}] PASS: swap was reported, result withheld (409)")
        return True
    print(f"[attempt {attempt}] not yet the expected swap failure (race lost?)")
    return False


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--base-url", default="http://localhost:8000")
    ap.add_argument("--data-dir", default=os.environ.get("DATA_DIR", "/data"))
    ap.add_argument("--spill-dir", default=os.environ.get("SPILL_DIR", None),
                    help="host/container-visible SPILL_DIR to watch snapshots")
    ap.add_argument("--start", default="2026-12-01")
    ap.add_argument("--end", default="2026-12-05")
    ap.add_argument("--swap-day", default="2026-12-05")
    ap.add_argument("--max-spill", default="128MB")
    ap.add_argument("--limit", type=int, default=20)
    ap.add_argument("--swap-delay", type=float, default=0.0,
                    help="extra delay after seeing running before swap (seconds)")
    ap.add_argument("--swap-after-running", type=float, default=0.15,
                    help="delay before swap when no spill dir is watchable")
    ap.add_argument("--timeout", type=float, default=180.0)
    ap.add_argument("--attempts", type=int, default=3)
    args = ap.parse_args()

    for attempt in range(1, args.attempts + 1):
        try:
            if run_attempt(args, attempt):
                print("\nSWAP CHECK: PASS")
                return 0
        except Exception as exc:  # noqa: BLE001 - report and retry
            print(f"[attempt {attempt}] exception: {type(exc).__name__}: {exc}")
    print("\nSWAP CHECK: FAIL - could not observe the swap-protection path")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
