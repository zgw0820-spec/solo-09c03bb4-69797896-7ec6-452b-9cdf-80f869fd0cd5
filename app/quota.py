"""Spill-quota manager.

A fixed pool of bytes is shared by all jobs. A job must hold a lease for its
declared max_spill before DuckDB is allowed to write temp files. Leases are
only returned after the job's spill directory has been removed, so the quota
always reflects disk that is actually free again.

Waiters are served in FIFO order: a queued job takes quota only when it is at
the head of the queue and its full request fits. That way a large request is
never starved by a stream of smaller ones, and the sum of concurrent leases
can never exceed the configured total.
"""
from __future__ import annotations

import asyncio


class SpillQuotaManager:
    def __init__(self, total_bytes: int):
        if total_bytes <= 0:
            raise ValueError("total spill quota must be positive")
        self._total = total_bytes
        self._available = total_bytes
        self._leases: dict[str, int] = {}
        self._wait_queue: list[str] = []
        self._cond = asyncio.Condition()

    @property
    def total(self) -> int:
        return self._total

    @property
    def available(self) -> int:
        return self._available

    def fits(self, amount: int) -> bool:
        """A request larger than the total pool can never be served."""
        return 0 < amount <= self._total

    async def acquire(self, job_id: str, amount: int) -> None:
        """Wait until `amount` bytes are free, then take the lease."""
        async with self._cond:
            if job_id in self._leases:  # idempotent re-entry
                return
            self._wait_queue.append(job_id)
            try:
                while True:
                    if (
                        self._wait_queue[0] == job_id
                        and self._available >= amount
                    ):
                        self._available -= amount
                        self._leases[job_id] = amount
                        self._wait_queue.pop(0)
                        return
                    await self._cond.wait()
            except BaseException:
                # Cancelled while waiting: leave the queue so the FIFO stays
                # consistent, and wake the next waiter.
                if job_id in self._wait_queue:
                    self._wait_queue.remove(job_id)
                self._cond.notify_all()
                raise

    async def release(self, job_id: str) -> None:
        async with self._cond:
            amount = self._leases.pop(job_id, None)
            if amount is not None:
                self._available += amount
            if job_id in self._wait_queue:
                self._wait_queue.remove(job_id)
            self._cond.notify_all()

    def snapshot(self) -> dict:
        return {
            "total_bytes": self._total,
            "available_bytes": self._available,
            "leased_bytes": self._total - self._available,
            "leases": [
                {"job_id": jid, "bytes": n} for jid, n in self._leases.items()
            ],
        }
