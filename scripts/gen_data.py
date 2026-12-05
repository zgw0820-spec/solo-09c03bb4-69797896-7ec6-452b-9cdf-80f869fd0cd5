#!/usr/bin/env python3
"""Generate sample gateway slow-request logs as hive-partitioned parquet.

Layout:  <out>/dt=YYYY-MM-DD/logs.parquet

The `payload` column is intentionally fat (~1 KiB of random hex per row) so
that an ORDER BY over a few hundred thousand rows exceeds a small DuckDB
memory_limit and spills to the temp directory -- which is exactly what the
spill-quota demo needs.
"""
from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

import duckdb


def generate_day(con: duckdb.DuckDBPyConnection, out: Path, day: dt.date, rows: int) -> Path:
    part_dir = out / f"dt={day.isoformat()}"
    part_dir.mkdir(parents=True, exist_ok=True)
    target = part_dir / "logs.parquet"
    day_start = dt.datetime.combine(day, dt.time.min)
    con.execute(
        """
        COPY (
            SELECT
                (?::TIMESTAMP + INTERVAL (floor(random() * 86400)) SECOND) AS ts,
                uuid()::VARCHAR AS request_id,
                ('gw-' || (['east','west','north','south'])[1 + floor(random()*4)::INT]
                          || '-' || (1 + floor(random()*3)::INT)::VARCHAR) AS gateway,
                (['GET','POST','PUT','DELETE'])[1 + floor(random()*4)::INT] AS method,
                ('/api/v' || (1 + floor(random()*3)::INT)::VARCHAR || '/'
                    || (['orders','users','search','checkout','inventory','payments'])[1 + floor(random()*6)::INT]
                    || '/' || floor(random()*100000)::INT::VARCHAR) AS path,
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
                (['curl/8.0','okhttp/4.12','python-requests/2.32','Mozilla/5.0','grpc-java/1.6'])[1 + floor(random()*5)::INT] AS user_agent,
                floor(200 + random() * 60000)::INT AS bytes_sent,
                md5(random()::VARCHAR) AS trace_id,
                -- fat column so sorting spills past a small memory_limit
                repeat(md5(random()::VARCHAR), 32) AS payload
            FROM range(?)
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
        """,
        [day_start, rows, str(target)],
    )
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
        print(f"wrote {path}  rows={args.rows_per_day}  size={size_mb:.1f}MiB")


if __name__ == "__main__":
    main()
