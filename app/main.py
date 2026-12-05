"""FastAPI surface for the slow-log query service."""
from __future__ import annotations

import asyncio
import shutil
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .config import Settings, load_settings
from .jobs import Job, JobManager
from .models import (
    JobResultResponse,
    JobStatus,
    JobStatusResponse,
    JobSubmitRequest,
    JobSubmitResponse,
    QuotaResponse,
)
from .quota import SpillQuotaManager


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    quota = SpillQuotaManager(settings.total_spill_bytes)
    manager = JobManager(settings, quota)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        settings.spill_dir.mkdir(parents=True, exist_ok=True)
        # Remove spill files left behind by a previous crash before serving.
        for child in settings.spill_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)

        async def reaper():
            while True:
                await asyncio.sleep(60)
                await manager.reap_expired()

        reaper_task = asyncio.create_task(reaper())
        yield
        reaper_task.cancel()
        # Ask in-flight jobs to stop and wait for their spill cleanup.
        pending = []
        for job in manager.list_jobs():
            if not job.done:
                job.ctx.request_cancel()
                if job.task is not None:
                    job.task.cancel()
                    pending.append(job.task)
        if pending:
            await asyncio.wait(pending, timeout=15)

    app = FastAPI(
        title="Gateway slow-request log query",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.quota = quota
    app.state.manager = manager

    def get_job_or_404(job_id: str) -> Job:
        job = manager.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"unknown job {job_id!r}")
        return job

    def _status_payload(job: Job) -> dict:
        return job.to_status()

    # ------------------------------------------------------------- routes

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.post("/jobs", response_model=JobSubmitResponse, status_code=202)
    async def submit_job(req: JobSubmitRequest) -> JobSubmitResponse:
        if not quota.fits(req.max_spill):
            raise HTTPException(
                status_code=422,
                detail=(
                    f"max_spill {req.max_spill} bytes exceeds the total spill "
                    f"quota of {quota.total} bytes; ask for less or split the "
                    f"date range"
                ),
            )
        job = manager.submit(
            date_from=req.date_from,
            date_to=req.date_to,
            max_spill_bytes=req.max_spill,
            limit=req.limit,
        )
        return JobSubmitResponse(
            job_id=job.id, status=job.status, max_spill_bytes=job.max_spill_bytes
        )

    @app.get("/jobs", response_model=list[JobStatusResponse])
    async def list_jobs() -> list[dict]:
        return [_status_payload(j) for j in manager.list_jobs()]

    @app.get("/jobs/{job_id}", response_model=JobStatusResponse)
    async def job_status(job_id: str) -> dict:
        job = get_job_or_404(job_id)
        return _status_payload(job)

    @app.get("/jobs/{job_id}/result", response_model=JobResultResponse)
    async def job_result(job_id: str) -> JobResultResponse:
        job = get_job_or_404(job_id)
        if job.status in (JobStatus.QUEUED, JobStatus.RUNNING):
            raise HTTPException(
                status_code=409,
                detail=f"job is {job.status.value}, result not ready",
            )
        if job.status != JobStatus.SUCCEEDED or job.rows is None:
            # Cancelled/failed jobs never expose detail rows.
            raise HTTPException(
                status_code=409,
                detail=f"job ended as {job.status.value}; no result rows available",
            )
        return JobResultResponse(
            job_id=job.id, row_count=len(job.rows), rows=job.rows
        )

    @app.post("/jobs/{job_id}/cancel", response_model=JobStatusResponse)
    async def cancel_job(job_id: str) -> dict:
        job = get_job_or_404(job_id)
        job = await manager.cancel(job_id)
        return _status_payload(job)

    @app.get("/quota", response_model=QuotaResponse)
    async def quota_status() -> dict:
        return quota.snapshot()

    return app


app = create_app()
