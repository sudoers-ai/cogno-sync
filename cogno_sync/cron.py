"""A durable queue of scheduled jobs, and the worker that drains it.

A job is enqueued with the instant it becomes due (``next_run_at``, epoch seconds). A worker
acquires the DUE jobs, runs each one through a handler you inject, and records how it ended:
``COMPLETED``, ``FAILED`` or ``ORPHANED``. A recurring job (``interval_seconds > 0``) is enqueued
again after a run that succeeded, and only then.

What the module owns is the scheduling, not the work: :class:`CronStore` is the port,
:class:`InMemoryCronStore` the process-local default, :class:`CronWorker` the drain pass. The
durable adapter, the handler and the loop that calls :meth:`CronWorker.tick` are yours
(:mod:`cogno_sync.workers` has the lock and the heartbeat such a loop needs).

**An interval is ELAPSED time, not a wall clock, and it counts from the END of a run.** When a run
has succeeded and is recorded, the clock is read and the next one is due ``interval_seconds`` after
that instant; if you give :meth:`CronWorker.tick` a ``now``, it counts from that ``now`` instead. It
never counts from the instant the job was due: the runs of a job every 3600 s that takes 60 s are
3660 s apart or more, and the hour it runs at drifts. Nothing here knows a time zone either: a job every
86400 s that ran at 09:00 local runs at 08:00 or 10:00 after a daylight-saving change. For "every day
at 09:00 in this person's zone", compute ``next_run_at`` yourself and enqueue a job with no interval
each time.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Iterable, Optional, Protocol, runtime_checkable
from uuid import uuid4

log = logging.getLogger(__name__)


class UnknownCronAction(Exception):
    """Raised by a handler for an action it has no code for. The worker marks the job
    ``ORPHANED``: never ``COMPLETED``, never enqueued again.

    ``COMPLETED`` states that the work was DONE. A handler that returns ``True`` for an action it
    does not know makes that statement false, and on a recurring job it makes it false forever: the
    job runs, reports success, does nothing, and enqueues itself again.
    """

    def __init__(self, action: str) -> None:
        super().__init__(action)
        self.action = action


@dataclass
class CronJob:
    """One scheduled unit of work. ``interval_seconds`` > 0 makes it recurring."""

    tenant_id: str
    action: str                       # your own vocabulary; the handler dispatches on it
    next_run_at: float                # epoch seconds
    identity_id: str = ""
    node: str = ""
    payload: dict = field(default_factory=dict)
    interval_seconds: float = 0.0     # > 0 → enqueued again after a successful run
    status: str = "PENDING"
    id: str = field(default_factory=lambda: uuid4().hex)


#: Runs one job. ``True`` → ``COMPLETED`` (and enqueued again if recurring); ``False`` or an
#: exception → ``FAILED``; :class:`UnknownCronAction` → ``ORPHANED``, which is terminal.
CronHandler = Callable[[CronJob], Awaitable[bool]]


@runtime_checkable
class CronStore(Protocol):
    """A durable job queue. Two things a durable adapter must get right:

    * ``acquire_due`` is ATOMIC, so two workers never run the same job (``FOR UPDATE SKIP LOCKED``
      in SQL);
    * a claim EXPIRES. Nothing else in this module recovers a job whose runner died between the
      claim and ``complete``/``fail``: there is no retry and no sweep, so without an expiry that
      job stays ``RUNNING`` for good.
    """

    async def enqueue(self, job: CronJob) -> CronJob: ...
    async def acquire_due(self, *, now: Optional[float] = None, limit: int = 10,
                          worker: str = "") -> list[CronJob]: ...
    async def complete(self, job_id: str) -> None: ...
    async def fail(self, job_id: str) -> None: ...
    async def orphan(self, job_id: str) -> None: ...
    async def cancel(self, tenant_id: str, job_id: str) -> bool: ...
    async def list_jobs(self, tenant_id: str, *, statuses: Optional[list[str]] = None,
                        limit: int = 50, offset: int = 0) -> tuple[list[CronJob], int]: ...


class InMemoryCronStore:
    """A process-local job queue, for development and tests.

    ``internal_actions`` names the actions ``list_jobs`` never returns: maintenance a tenant did not
    schedule and has no reason to see. They still run.
    """

    def __init__(self, *, internal_actions: Iterable[str] = ()) -> None:
        self._jobs: dict[str, CronJob] = {}
        self._internal = frozenset(internal_actions)

    async def enqueue(self, job: CronJob) -> CronJob:
        self._jobs[job.id] = job
        return job

    async def acquire_due(self, *, now: Optional[float] = None, limit: int = 10,
                          worker: str = "") -> list[CronJob]:
        # No claim expiry here, on purpose, where the port asks a durable adapter for one: this
        # store dies with its process, so there is no crashed peer whose jobs need recovering.
        ts = time.time() if now is None else now
        due = sorted((j for j in self._jobs.values()
                      if j.status == "PENDING" and j.next_run_at <= ts),
                     key=lambda j: j.next_run_at)[:limit]
        for j in due:
            j.status = "RUNNING"
        return list(due)

    async def complete(self, job_id: str) -> None:
        if job_id in self._jobs:
            self._jobs[job_id].status = "COMPLETED"

    async def fail(self, job_id: str) -> None:
        if job_id in self._jobs:
            self._jobs[job_id].status = "FAILED"

    async def orphan(self, job_id: str) -> None:
        if job_id in self._jobs:
            self._jobs[job_id].status = "ORPHANED"

    async def cancel(self, tenant_id: str, job_id: str) -> bool:
        """Cancel a job that has not started. ``False`` for another tenant's job or any other state."""
        j = self._jobs.get(job_id)
        if j is None or j.tenant_id != tenant_id or j.status != "PENDING":
            return False
        j.status = "CANCELED"
        return True

    async def list_jobs(self, tenant_id: str, *, statuses: Optional[list[str]] = None,
                        limit: int = 50, offset: int = 0) -> tuple[list[CronJob], int]:
        """One page of a tenant's jobs by due instant, and the total before paging."""
        rows = [j for j in self._jobs.values()
                if j.tenant_id == tenant_id and j.action not in self._internal
                and (statuses is None or j.status in statuses)]
        rows.sort(key=lambda j: j.next_run_at)
        return rows[offset:offset + limit], len(rows)


class CronWorker:
    """Drains due jobs through the injected handler; a recurring job is enqueued again after a
    success."""

    def __init__(self, store: CronStore, handler: CronHandler, *, worker_id: str = "",
                 batch: int = 10) -> None:
        self._store = store
        self._handler = handler
        self._worker_id = worker_id or uuid4().hex[:8]
        self._batch = batch

    async def tick(self, *, now: Optional[float] = None) -> int:
        """Run one drain pass. Returns how many jobs were processed (ok, failed or orphaned).

        A handler's exception fails its own job and the pass goes on. A cancellation is not a
        failure and leaves at once: the job it interrupted, and the ones acquired behind it, stay
        ``RUNNING`` until the store's claim expires.

        A recurring job that succeeded takes TWO writes, ``complete`` and then the ``enqueue`` of its
        next run. A cancellation (or a store that fails) between them ENDS the recurrence: the job is
        ``COMPLETED``, there is no next one, and nothing here notices. If a job must not stop, look
        for its ``PENDING`` run when you start and enqueue it when there is none."""
        jobs = await self._store.acquire_due(now=now, limit=self._batch, worker=self._worker_id)
        for job in jobs:
            try:
                ok = await self._handler(job)
            except UnknownCronAction as exc:
                # Loud, and WITH THE NAME: a warning that does not say which action is unknown
                # sends its reader to the database to find out what is being ignored.
                log.warning(
                    "event=cron_job_orphaned action=%s job_id=%s tenant=%s — no handler for "
                    "this action; job will NOT re-enqueue", exc.action, job.id, job.tenant_id)
                await self._store.orphan(job.id)
                continue
            except Exception:   # noqa: BLE001 — one job's failure must not sink the drain pass
                ok = False
            if ok:
                await self._store.complete(job.id)
                if job.interval_seconds > 0:        # recurring → schedule the next run
                    base = (now if now is not None else time.time())
                    await self._store.enqueue(CronJob(
                        tenant_id=job.tenant_id, action=job.action, identity_id=job.identity_id,
                        node=job.node, payload=dict(job.payload),
                        interval_seconds=job.interval_seconds,
                        next_run_at=base + job.interval_seconds))
            else:
                await self._store.fail(job.id)
        return len(jobs)


__all__ = ["CronHandler", "CronJob", "CronStore", "CronWorker", "InMemoryCronStore",
           "UnknownCronAction"]
