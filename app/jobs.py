"""Job lifecycle management: submit, schedule, cancel, expire.

Every submitted job becomes an asyncio task. The task waits on the shared
spill-quota manager before DuckDB is allowed to run, so the sum of concurrent
spill caps never exceeds the configured total. Cancellation works in both
phases: while waiting (the acquire await is cancelled) and while running
(the DuckDB connection is interrupted).
"""
from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from pathlib import Path
from typing import Optional

from .config import Settings
from .executor import (
    JobCancelledError,
    JobExecutionContext,
    ParquetFileReplacedError,
    SpillLimitExceededError,
    cleanup_spill_dir,
    parquet_files_for_range,
    run_query,
)
from .models import JobStatus, TERMINAL_STATES
from .quota import SpillQuotaManager


class Job:
    def __init__(
        self,
        job_id: str,
        date_from: dt.date,
        date_to: dt.date,
        max_spill_bytes: int,
        limit: int,
    ) -> None:
        self.id = job_id
        self.date_from = date_from
        self.date_to = date_to
        self.max_spill_bytes = max_spill_bytes
        self.limit = limit
        self.status = JobStatus.QUEUED
        self.progress = 0.0
        self.message = "waiting for spill quota"
        self.error: Optional[str] = None
        self.created_at = dt.datetime.now(dt.timezone.utc)
        self.started_at: Optional[dt.datetime] = None
        self.finished_at: Optional[dt.datetime] = None
        self.rows: Optional[list[dict]] = None
        self.ctx = JobExecutionContext()
        self.task: Optional[asyncio.Task] = None

    @property
    def done(self) -> bool:
        return self.status in TERMINAL_STATES

    def to_status(self) -> dict:
        return {
            "job_id": self.id,
            "status": self.status,
            "progress": round(self.progress, 3),
            "message": self.message,
            "date_from": self.date_from,
            "date_to": self.date_to,
            "max_spill_bytes": self.max_spill_bytes,
            "limit": self.limit,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "error": self.error,
            "row_count": len(self.rows) if self.rows is not None else None,
        }


class JobManager:
    def __init__(self, settings: Settings, quota: SpillQuotaManager) -> None:
        self.settings = settings
        self.quota = quota
        self.jobs: dict[str, Job] = {}
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ API

    def submit(
        self,
        date_from: dt.date,
        date_to: dt.date,
        max_spill_bytes: int,
        limit: int,
    ) -> Job:
        job = Job(
            job_id=uuid.uuid4().hex[:12],
            date_from=date_from,
            date_to=date_to,
            max_spill_bytes=max_spill_bytes,
            limit=min(limit, self.settings.max_result_rows),
        )
        self.jobs[job.id] = job
        job.task = asyncio.create_task(self._run(job), name=f"job-{job.id}")
        return job

    def get(self, job_id: str) -> Optional[Job]:
        return self.jobs.get(job_id)

    def list_jobs(self) -> list[Job]:
        return sorted(self.jobs.values(), key=lambda j: j.created_at)

    async def cancel(self, job_id: str) -> Optional[Job]:
        job = self.jobs.get(job_id)
        if job is None or job.done:
            return job
        # Flag + interrupt the DuckDB query if one is in flight.
        job.ctx.request_cancel()
        if job.status == JobStatus.QUEUED and job.task is not None:
            job.task.cancel()
        # Give the worker a moment to unwind so the status we return is final.
        if job.task is not None and not job.task.done():
            try:
                await asyncio.wait_for(asyncio.shield(job.task), timeout=30)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
        # Defensive: if the task was cancelled before its body ever ran, the
        # _run() cleanup never executed — mark the job here instead.
        if job.status not in TERMINAL_STATES and job.task is not None and job.task.done():
            job.status = JobStatus.CANCELLED
            job.message = "cancelled while waiting for spill quota"
            job.finished_at = dt.datetime.now(dt.timezone.utc)
        return job

    async def reap_expired(self) -> None:
        """Drop finished jobs older than the configured TTL."""
        ttl = self.settings.job_ttl_seconds
        if ttl <= 0:
            return
        now = dt.datetime.now(dt.timezone.utc)
        async with self._lock:
            expired = [
                jid
                for jid, j in self.jobs.items()
                if j.done
                and j.finished_at is not None
                and (now - j.finished_at).total_seconds() > ttl
            ]
            for jid in expired:
                del self.jobs[jid]

    # ------------------------------------------------------------- internals

    def _spill_dir(self, job: Job) -> Path:
        return self.settings.spill_dir / job.id

    async def _run(self, job: Job) -> None:
        try:
            # 1. Wait for spill quota (cancelled here -> CancelledError).
            await self.quota.acquire(job.id, job.max_spill_bytes)

            # 2. Quota granted: run the query on a worker thread.
            job.status = JobStatus.RUNNING
            job.started_at = dt.datetime.now(dt.timezone.utc)
            job.progress = 0.1
            job.message = "spill quota granted, scanning parquet logs"

            files = parquet_files_for_range(
                self.settings.data_dir, job.date_from, job.date_to
            )
            loop = asyncio.get_running_loop()
            query_future = loop.run_in_executor(
                None,
                run_query,
                job.ctx,
                self.settings,
                self._spill_dir(job),
                files,
                job.date_from,
                job.date_to,
                job.max_spill_bytes,
                job.limit,
            )
            try:
                rows = await query_future
            except asyncio.CancelledError:
                # The asyncio task was cancelled while the DuckDB worker
                # thread was still running (cancel() already interrupted the
                # connection). Wait for the thread to unwind so the spill
                # cleanup in `finally` really is the last writer.
                try:
                    await asyncio.shield(query_future)
                except BaseException:
                    pass
                raise
            job.rows = rows
            job.status = JobStatus.SUCCEEDED
            job.progress = 1.0
            job.message = f"done, {len(rows)} row(s)"
        except asyncio.CancelledError:
            job.status = JobStatus.CANCELLED
            job.message = "cancelled while waiting for spill quota"
        except JobCancelledError:
            job.status = JobStatus.CANCELLED
            job.message = "cancelled"
        except SpillLimitExceededError as exc:
            job.status = JobStatus.FAILED
            job.error = (
                f"spill limit exceeded: job used its "
                f"{job.max_spill_bytes}-byte temp budget and still could not "
                f"fit. DuckDB: {exc}"
            )
            job.message = "spill limit exceeded"
        except ParquetFileReplacedError as exc:
            # Same-named Parquet was atomically swapped (or the pinned version
            # became unreadable). Sort and enrichment must share one version,
            # so the job fails and the result endpoint withholds all rows.
            job.status = JobStatus.FAILED
            job.error = f"parquet version mismatch: {exc}"
            job.message = "source parquet file replaced during job"
        except Exception as exc:  # genuine bug / IO error
            job.status = JobStatus.FAILED
            job.error = f"{type(exc).__name__}: {exc}"
            job.message = "query failed"
        finally:
            job.finished_at = dt.datetime.now(dt.timezone.utc)
            job.ctx.detach_connection()
            # Spill files are removed BEFORE the quota is handed back, so the
            # pool only ever accounts for disk that is really free.
            try:
                await asyncio.to_thread(cleanup_spill_dir, self._spill_dir(job))
            finally:
                await self.quota.release(job.id)
            if job.status == JobStatus.RUNNING:
                # Defensive: never leave a job in RUNNING.
                job.status = JobStatus.FAILED
                job.error = job.error or "worker exited unexpectedly"
