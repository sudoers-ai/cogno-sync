"""The job queue: what is acquired, how a run is recorded, and when a recurring job comes back."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from cogno_sync import cron
from cogno_sync.cron import CronJob, CronStore, CronWorker, InMemoryCronStore, UnknownCronAction

DAY_S = 86400.0


async def _ok(job: CronJob) -> bool:
    return True


def _by_status(jobs: "list[CronJob]") -> "list[str]":
    return sorted(j.status for j in jobs)


# ── the store ────────────────────────────────────────────────────────────────────────────

async def test_only_due_jobs_are_acquired_in_due_order_and_once():
    store = InMemoryCronStore()
    for at in (300.0, 100.0, 200.0, 201.0):
        await store.enqueue(CronJob("acme", "REMIND", next_run_at=at))

    due = await store.acquire_due(now=200.0)
    assert [j.next_run_at for j in due] == [100.0, 200.0], "due means <= now, oldest first"
    assert _by_status(due) == ["RUNNING", "RUNNING"]
    assert await store.acquire_due(now=200.0) == [], "a claimed job is not handed out again"


async def test_the_limit_leaves_the_rest_pending():
    store = InMemoryCronStore()
    for at in (1.0, 2.0, 3.0):
        await store.enqueue(CronJob("acme", "REMIND", next_run_at=at))
    assert [j.next_run_at for j in await store.acquire_due(now=9.0, limit=2)] == [1.0, 2.0]
    assert [j.next_run_at for j in await store.acquire_due(now=9.0, limit=2)] == [3.0]


async def test_without_an_instant_the_clock_decides(monkeypatch):
    store = InMemoryCronStore()
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=1000.0))
    monkeypatch.setattr(cron.time, "time", lambda: 999.0)
    assert await store.acquire_due() == []
    monkeypatch.setattr(cron.time, "time", lambda: 1000.0)
    assert len(await store.acquire_due()) == 1


async def test_internal_actions_run_but_are_never_listed():
    store = InMemoryCronStore(internal_actions={"COMPACT"})
    await store.enqueue(CronJob("acme", "COMPACT", next_run_at=1.0))
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=2.0))
    jobs, total = await store.list_jobs("acme")
    assert (total, [j.action for j in jobs]) == (1, ["REMIND"])
    assert {j.action for j in await store.acquire_due(now=5.0)} == {"COMPACT", "REMIND"}


async def test_by_default_nothing_is_internal():
    store = InMemoryCronStore()
    await store.enqueue(CronJob("acme", "COMPACT", next_run_at=1.0))
    assert (await store.list_jobs("acme"))[1] == 1


async def test_the_list_is_one_tenants_paged_and_filtered_by_status():
    store = InMemoryCronStore()
    for at in (3.0, 1.0, 2.0):
        await store.enqueue(CronJob("acme", "REMIND", next_run_at=at))
    await store.enqueue(CronJob("globex", "REMIND", next_run_at=0.5))
    await store.acquire_due(now=1.0)

    page, total = await store.list_jobs("acme", limit=1, offset=1)
    assert ([j.next_run_at for j in page], total) == ([2.0], 3), "the total is before paging"
    pending, n = await store.list_jobs("acme", statuses=["PENDING"])
    assert ([j.next_run_at for j in pending], n) == ([2.0, 3.0], 2)


async def test_cancel_is_scoped_to_the_tenant_and_to_a_job_that_did_not_start():
    store = InMemoryCronStore()
    job = await store.enqueue(CronJob("acme", "REMIND", next_run_at=1.0))
    started = await store.enqueue(CronJob("acme", "REMIND", next_run_at=0.0))
    await store.acquire_due(now=0.0)

    assert await store.cancel("globex", job.id) is False
    assert job.status == "PENDING"
    assert await store.cancel("acme", job.id) is True
    assert job.status == "CANCELED"
    assert await store.cancel("acme", job.id) is False
    assert await store.cancel("acme", started.id) is False and started.status == "RUNNING"
    assert await store.cancel("acme", "no-such-job") is False


async def test_a_verdict_on_an_unknown_job_is_ignored():
    store = InMemoryCronStore()
    await store.complete("gone")
    await store.fail("gone")
    await store.orphan("gone")
    assert await store.list_jobs("acme") == ([], 0)


def test_the_in_memory_store_satisfies_the_port():
    assert isinstance(InMemoryCronStore(), CronStore)


def test_each_job_has_its_own_id_and_payload():
    a, b = CronJob("acme", "X", next_run_at=1.0), CronJob("acme", "X", next_run_at=1.0)
    assert a.id != b.id
    a.payload["n"] = 1
    assert b.payload == {}


# ── the worker ───────────────────────────────────────────────────────────────────────────

async def test_a_recurring_job_completes_and_a_new_one_is_due_an_interval_after_the_pass():
    store = InMemoryCronStore()
    first = await store.enqueue(CronJob("acme", "REMIND", next_run_at=10.0, identity_id="u1",
                                        node="n1", payload={"k": "v"}, interval_seconds=3600.0))
    assert await CronWorker(store, _ok).tick(now=20.0) == 1

    jobs, _ = await store.list_jobs("acme")
    assert _by_status(jobs) == ["COMPLETED", "PENDING"]
    nxt = next(j for j in jobs if j.status == "PENDING")
    assert nxt.next_run_at == 20.0 + 3600.0, "from the pass that ran it, not from when it was due"
    assert nxt.id != first.id
    assert (nxt.tenant_id, nxt.action, nxt.identity_id, nxt.node, nxt.payload,
            nxt.interval_seconds) == ("acme", "REMIND", "u1", "n1", {"k": "v"}, 3600.0)
    assert nxt.payload is not first.payload, "a handler that edits a payload must not edit the next one"


async def test_without_an_instant_the_next_run_starts_from_the_clock(monkeypatch):
    store = InMemoryCronStore()
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=1.0, interval_seconds=60.0))
    monkeypatch.setattr(cron.time, "time", lambda: 500.0)
    await CronWorker(store, _ok).tick()
    pending, _ = await store.list_jobs("acme", statuses=["PENDING"])
    assert [j.next_run_at for j in pending] == [560.0]


@pytest.mark.parametrize("now, base", [(None, 560.0), (400.0, 400.0)])
async def test_an_interval_counts_from_the_end_of_the_run_or_from_the_instant_given(
        monkeypatch, now, base):
    """The clock moves while the job runs. Left to the clock, the next run is due an interval after
    the end of this one; with an instant given, an interval after that instant."""
    at = {"t": 500.0}
    monkeypatch.setattr(cron.time, "time", lambda: at["t"])

    async def slow(_job: CronJob) -> bool:
        at["t"] += 60.0
        return True

    store = InMemoryCronStore()
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=100.0, interval_seconds=3600.0))
    await CronWorker(store, slow).tick(now=now)
    [nxt], _ = await store.list_jobs("acme", statuses=["PENDING"])
    assert nxt.next_run_at == base + 3600.0


async def test_a_one_off_job_does_not_come_back():
    store = InMemoryCronStore()
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=1.0))
    await CronWorker(store, _ok).tick(now=5.0)
    jobs, total = await store.list_jobs("acme")
    assert (total, _by_status(jobs)) == (1, ["COMPLETED"])


@pytest.mark.parametrize("how", ["raises", "returns False"])
async def test_a_failed_job_fails_alone_and_is_not_enqueued_again(how):
    store = InMemoryCronStore()
    bad = await store.enqueue(CronJob("acme", "BAD", next_run_at=1.0, interval_seconds=60.0))
    good = await store.enqueue(CronJob("acme", "GOOD", next_run_at=2.0))

    async def handler(job: CronJob) -> bool:
        if job.action == "BAD":
            if how == "raises":
                raise RuntimeError("boom")
            return False
        return True

    assert await CronWorker(store, handler).tick(now=5.0) == 2, "the pass goes on"
    assert (bad.status, good.status) == ("FAILED", "COMPLETED")
    assert (await store.list_jobs("acme"))[1] == 2


async def test_an_unknown_action_is_orphaned_by_name_and_never_comes_back(caplog):
    store = InMemoryCronStore()
    job = await store.enqueue(CronJob("acme", "WATER_PLANTS", next_run_at=1.0, interval_seconds=60.0))
    after = await store.enqueue(CronJob("acme", "REMIND", next_run_at=2.0))

    async def handler(j: CronJob) -> bool:
        if j.action != "REMIND":
            raise UnknownCronAction(j.action)
        return True

    with caplog.at_level(logging.WARNING, logger="cogno_sync.cron"):
        assert await CronWorker(store, handler).tick(now=5.0) == 2
    assert (job.status, after.status) == ("ORPHANED", "COMPLETED")
    assert (await store.list_jobs("acme"))[1] == 2, "a recurring unknown must not enqueue itself"
    [line] = [r.getMessage() for r in caplog.records]
    assert line.startswith(f"event=cron_job_orphaned action=WATER_PLANTS job_id={job.id} "
                           "tenant=acme ")


async def test_a_cancelled_pass_does_not_call_the_job_failed():
    """The process is stopping: nobody knows how far the job got, so no verdict is written. The
    store's claim expiry is what brings it back."""
    store = InMemoryCronStore()
    job = await store.enqueue(CronJob("acme", "REMIND", next_run_at=1.0, interval_seconds=60.0))
    behind = await store.enqueue(CronJob("acme", "REMIND", next_run_at=2.0))
    started = asyncio.Event()

    async def handler(_job: CronJob) -> bool:
        started.set()
        await asyncio.Event().wait()
        return True

    task = asyncio.create_task(CronWorker(store, handler).tick(now=5.0))
    await asyncio.wait_for(started.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert (job.status, behind.status) == ("RUNNING", "RUNNING")
    assert (await store.list_jobs("acme"))[1] == 2


async def test_a_cancellation_between_the_two_writes_ends_the_recurrence():
    """What `tick` says about its two writes, so that a caller who needs the job for ever looks for
    its next run at start-up."""
    reached = asyncio.Event()

    class SlowToEnqueue(InMemoryCronStore):
        async def enqueue(self, job: CronJob) -> CronJob:
            if self._jobs:                      # the first one is the test's own
                reached.set()
                await asyncio.Event().wait()
            return await super().enqueue(job)

    store = SlowToEnqueue()
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=1.0, interval_seconds=60.0))
    task = asyncio.create_task(CronWorker(store, _ok).tick(now=5.0))
    await asyncio.wait_for(reached.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    jobs, total = await store.list_jobs("acme")
    assert (total, _by_status(jobs)) == (1, ["COMPLETED"])


async def test_two_workers_on_one_store_never_run_the_same_job():
    store = InMemoryCronStore()
    for n in range(20):
        await store.enqueue(CronJob("acme", "REMIND", next_run_at=float(n)))
    ran: "list[str]" = []

    async def handler(job: CronJob) -> bool:
        await asyncio.sleep(0)
        ran.append(job.id)
        return True

    workers = [CronWorker(store, handler, batch=7) for _ in range(3)]
    done = await asyncio.gather(*(w.tick(now=100.0) for w in workers))
    assert sum(done) == 20
    assert len(ran) == len(set(ran)) == 20


async def test_the_worker_signs_its_claims_and_asks_for_its_batch():
    asked: "list[dict]" = []

    class Spy(InMemoryCronStore):
        async def acquire_due(self, **kw):  # type: ignore[override]
            asked.append(kw)
            return []

    await CronWorker(Spy(), _ok, worker_id="w-7", batch=3).tick(now=1.0)
    await CronWorker(Spy(), _ok).tick(now=1.0)
    assert asked[0] == {"now": 1.0, "limit": 3, "worker": "w-7"}
    assert asked[1]["limit"] == 10 and asked[1]["worker"]


# ── an interval is elapsed time ──────────────────────────────────────────────────────────

@pytest.mark.parametrize("zone, ran, wall", [
    # The clocks go forward in the night between the two runs, then back in the autumn.
    ("America/New_York", datetime(2026, 3, 7, 9, 0), "10:00"),
    ("America/New_York", datetime(2026, 10, 31, 9, 0), "08:00"),
    ("Europe/Lisbon", datetime(2026, 3, 28, 9, 0), "10:00"),
    ("Europe/Lisbon", datetime(2026, 10, 24, 9, 0), "08:00"),
    # No daylight saving at all: the control.
    ("Asia/Tokyo", datetime(2026, 3, 28, 9, 0), "09:00"),
])
async def test_a_daily_interval_is_86400_seconds_across_a_clock_change(zone, ran, wall):
    """What the module says it does NOT do: hold a wall-clock hour. The instant is exact, and the
    local time a person reads moves with the clock change."""
    tz = ZoneInfo(zone)
    start = ran.replace(tzinfo=tz).timestamp()
    store = InMemoryCronStore()
    await store.enqueue(CronJob("acme", "REMIND", next_run_at=start, interval_seconds=DAY_S))
    await CronWorker(store, _ok).tick(now=start)

    [nxt], _ = await store.list_jobs("acme", statuses=["PENDING"])
    assert nxt.next_run_at - start == DAY_S
    local = datetime.fromtimestamp(nxt.next_run_at, tz)
    assert local.date() == ran.date() + timedelta(days=1)
    assert local.strftime("%H:%M") == wall
