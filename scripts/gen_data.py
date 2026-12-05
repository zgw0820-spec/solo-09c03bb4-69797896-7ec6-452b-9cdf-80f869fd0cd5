#!/usr/bin/env python3
"""Generate sample gateway slow-request logs as hive-partitioned parquet.

Layout:  <out>/dt=YYYY-MM-DD/logs.parquet

Two kinds of fat columns make the old "sort every detail column" query expensive:

* `payload` is ~1 KiB of random hex per row (kept for the original spill demo);
* `path` now carries long, realistic-looking deep URLs (several hundred chars
  on average, plus ~1 KiB ``LONG-PATH-SAMPLE`` anchor rows). The pre-refactor
  query ordered the whole wide projection (including these paths), so a full
  external sort spilled hundreds of MB. The refactored service sorts only
  ``latency_ms`` / ``ts`` plus a source locator and fetches the long fields for
  the few selected rows afterwards.

A few deterministic anchor rows are appended to every daily file so the demo
and tests can exercise the exact tie-break rules:

* ``dup-tie-crossfile``  - one row per day, identical (latency_ms=2_000_000,
  ts=2026-12-03 08:30:00) and the SAME request_id in every file. The five
  rows must come back ordered by source file path (dt=01 .. dt=05) and every
  duplicate request_id must carry its own row's long path.
* ``dup-tie-samefile``   - two rows per day sharing (latency_ms=1_999_999,
  ts=2026-12-03 09:00:00) and request_id; within a file they are ordered by
  physical row order (alpha before beta), across files by path.
"""
from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

import duckdb


# Fixed timestamps used by the cross-file / within-file tie fixtures.
TIE_TS_CROSSFILE = "2026-12-03 08:30:00"
TIE_TS_SAMEFILE = "2026-12-03 09:00:00"


def _long_path_expr() -> str:
    """A long but realistic gateway request path (~200-400 chars)."""
    return """
        ('/api/v' || (1 + floor(random() * 3))::VARCHAR || '/'
            || (['orders','users','search','checkout','inventory','payments'])[1 + floor(random()*6)::INT]
            || '/' || repeat(md5(random()::VARCHAR), 3)
            || '/' || floor(random() * 100000)::INT::VARCHAR
            || '/items/' || repeat(md5(random()::VARCHAR), 2)
            || '?trace=' || md5(random()::VARCHAR)
            || '&q=' || repeat(md5(random()::VARCHAR), 2)
            || '&ref=' || md5(random()::VARCHAR))
    """


def generate_day(
    con: duckdb.DuckDBPyConnection, out: Path, day: dt.date, rows: int
) -> Path:
    part_dir = out / f"dt={day.isoformat()}"
    part_dir.mkdir(parents=True, exist_ok=True)
    target = part_dir / "logs.parquet"
    day_start = dt.datetime.combine(day, dt.time.min)
    day_iso = day.isoformat()

    # The main random population UNION ALL the deterministic tie-break anchors.
    # Column order/types are the original 13-column log schema; the service
    # locates physical rows with DuckDB's file_row_number, so no extra column
    # is added to the API-visible schema.
    sql = f"""
        COPY (
            SELECT
                (?::TIMESTAMP + INTERVAL (floor(random() * 86400)) SECOND) AS ts,
                -- ~1% of rows reuse a small request-id pool (retries / dupes)
                (CASE WHEN random() < 0.01
                      THEN 'dup-req-' || (1 + floor(random() * 50))::VARCHAR
                      ELSE uuid()::VARCHAR END) AS request_id,
                ('gw-' || (['east','west','north','south'])[1 + floor(random()*4)::INT]
                          || '-' || (1 + floor(random()*3)::INT)::VARCHAR) AS gateway,
                (['GET','POST','PUT','DELETE'])[1 + floor(random()*4)::INT] AS method,
                {_long_path_expr()} AS path,
                (CASE WHEN random() < 0.9 THEN 200
                      WHEN random() < 0.6 THEN 500
                      WHEN random() < 0.5 THEN 502
                      ELSE 504 END) AS status,
                -- heavy-tailed latency: mostly fast, a long tail of slow ones
                floor(50 + 200 * (-ln(1 - random()))
                      * (CASE WHEN random() < 0.02 THEN 21 ELSE 1 END))::INT AS latency_ms,
                floor(30 + 150 * (-ln(1 - random())))::INT AS upstream_ms,
                ('10.' || floor(random()*256)::INT || '.' || floor(random()*256)::INT
                    || '.' || (1 + floor(random()*254)::INT)) AS client_ip,
                (['curl/8.0','okhttp/4.12','python-requests/2.32','Mozilla/5.0','grpc-java/1.6']
                    )[1 + floor(random()*5)::INT] AS user_agent,
                floor(200 + random() * 60000)::INT AS bytes_sent,
                md5(random()::VARCHAR) AS trace_id,
                -- fat column so the legacy wide sort spills past a small memory_limit
                repeat(md5(random()::VARCHAR), 32) AS payload
            FROM range(?)

            UNION ALL
            -- Anchor A: one row per day, identical key across all five files and
            -- a duplicated request_id; long path carries the day marker.
            SELECT
                TIMESTAMP '{TIE_TS_CROSSFILE}' AS ts,
                'dup-tie-crossfile' AS request_id,
                'gw-demo-1' AS gateway,
                'GET' AS method,
                ('/LONG-PATH-SAMPLE/crossfile/{day_iso}/'
                    || repeat(md5('crossfile-{day_iso}'), 12)
                    || '?marker=crossfile-{day_iso}&pad='
                    || repeat('PAD-{day_iso}-', 40)) AS path,
                200 AS status,
                2000000 AS latency_ms,
                1900000 AS upstream_ms,
                '10.255.0.1' AS client_ip,
                'tie-break-demo' AS user_agent,
                99999 AS bytes_sent,
                md5('trace-crossfile-{day_iso}') AS trace_id,
                repeat(md5('payload-crossfile-{day_iso}'), 32) AS payload

            UNION ALL
            -- Anchor B: two rows in this file sharing every sort key and the
            -- request_id; physical order alpha then beta decides the tie.
            SELECT
                TIMESTAMP '{TIE_TS_SAMEFILE}' AS ts,
                'dup-tie-samefile' AS request_id,
                'gw-demo-2' AS gateway,
                'POST' AS method,
                ('/LONG-PATH-SAMPLE/samefile/{day_iso}/'
                    || (CASE k WHEN 0 THEN 'alpha-row-first' ELSE 'beta-row-second' END)
                    || '/' || repeat(md5('samefile-{day_iso}-' || k::VARCHAR), 10)
                    || '?marker=samefile-{day_iso}-'
                    || (CASE k WHEN 0 THEN 'a' ELSE 'b' END)
                    || '&pad=' || repeat('SAME-{day_iso}-', 30)) AS path,
                500 AS status,
                1999999 AS latency_ms,
                1899999 AS upstream_ms,
                '10.255.0.2' AS client_ip,
                'tie-break-demo' AS user_agent,
                88888 AS bytes_sent,
                md5('trace-samefile-{day_iso}-' || k::VARCHAR) AS trace_id,
                repeat(md5('payload-samefile-{day_iso}-' || k::VARCHAR), 32) AS payload
            FROM range(2) AS t(k)
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
    """
    con.execute(sql, [day_start, rows, str(target)])
    return target


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/data", help="output data directory")
    ap.add_argument("--days", type=int, default=5)
    ap.add_argument("--rows-per-day", type=int, default=300_000)
    ap.add_argument(
        "--start",
        default=None,
        help="first day YYYY-MM-DD (default: today - days + 1)",
    )
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    if args.start:
        first = dt.date.fromisoformat(args.start)
    else:
        first = dt.date.today() - dt.timedelta(days=args.days - 1)

    con = duckdb.connect()
    for i in range(args.days):
        day = first + dt.timedelta(days=i)
        path = generate_day(con, out, day, args.rows_per_day)
        size_mb = path.stat().st_size / 1024 / 1024
        # Report the longest path seen so the long-path sample is visible.
        longest = con.execute(
            "SELECT max(length(path)) FROM read_parquet(?)", [str(path)]
        ).fetchone()[0]
        print(
            f"wrote {path}  rows={args.rows_per_day + 3}  "
            f"size={size_mb:.1f}MiB  max_path_len={longest}",
            flush=True,
        )


if __name__ == "__main__":
    main()
