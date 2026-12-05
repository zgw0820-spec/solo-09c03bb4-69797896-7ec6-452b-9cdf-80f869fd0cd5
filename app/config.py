"""Configuration for the slow-log query service.

All settings come from environment variables so the same image works in
docker-compose and local runs.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

_SIZE_UNITS = {
    "B": 1,
    "KB": 1024,
    "MB": 1024**2,
    "GB": 1024**3,
    "KIB": 1024,
    "MIB": 1024**2,
    "GIB": 1024**3,
}


def parse_size(value: "str | int") -> int:
    """Parse a byte size like '256MB', '1GiB', '4096' into bytes."""
    if isinstance(value, int):
        return value
    s = str(value).strip().upper()
    for unit in ("GIB", "MIB", "KIB", "GB", "MB", "KB", "B"):
        if s.endswith(unit):
            number = s[: -len(unit)].strip()
            return int(float(number) * _SIZE_UNITS[unit])
    return int(s)


def format_size(num_bytes: int) -> str:
    for unit in ("GiB", "MiB", "KiB"):
        step = {"GiB": 1024**3, "MiB": 1024**2, "KiB": 1024}[unit]
        if num_bytes >= step:
            return f"{num_bytes / step:.1f}{unit}"
    return f"{num_bytes}B"


@dataclass(frozen=True)
class Settings:
    data_dir: Path            # where the parquet logs live (dt=YYYY-MM-DD/logs.parquet)
    spill_dir: Path           # shared temp disk for DuckDB spill files
    total_spill_bytes: int    # total spill quota shared by all concurrent jobs
    memory_limit: str         # DuckDB memory_limit per connection (forces spill past this)
    duckdb_threads: int       # DuckDB threads per query
    max_result_rows: int      # hard cap on rows returned to a client
    job_ttl_seconds: int      # how long finished jobs are kept (0 = forever)


def load_settings() -> Settings:
    return Settings(
        data_dir=Path(os.environ.get("DATA_DIR", "/data")),
        spill_dir=Path(os.environ.get("SPILL_DIR", "/spill")),
        total_spill_bytes=parse_size(os.environ.get("TOTAL_SPILL_LIMIT", "1GB")),
        memory_limit=os.environ.get("DUCKDB_MEMORY_LIMIT", "128MB"),
        duckdb_threads=int(os.environ.get("DUCKDB_THREADS", "2")),
        max_result_rows=int(os.environ.get("MAX_RESULT_ROWS", "10000")),
        job_ttl_seconds=int(os.environ.get("JOB_TTL_SECONDS", "3600")),
    )
