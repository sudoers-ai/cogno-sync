"""The pass that sends what is due: claim, read again, send, settle.

**What was cancelled or changed is not sent.** The rows of a batch go out one by one, and a person may act on
one of them while it waits its turn. So each row is read again right before its send, and leaves only if it
is still there, has not ended and is as it was claimed (:func:`~cogno_sync.jobs.reminders.asked_for`). One
that was cancelled is over; one that was moved waits for its new hour; one whose text or recipient changed
goes out at the next claim, as it is now. What comes AFTER that read cannot be seen, because the message is
already on its way: it arrives as it was, a cancellation leaves nothing to settle (and a repeating task
does not go on), a new hour is kept and sends it again at that hour, and a new text for the same hour does
not go out.

**A reminder may still arrive twice, in six ways.** Sending and settling are two steps in two systems,
so delivery is at least once:

1. **The process dies** (``kill -9``, power) between the send and the settle.
2. **The answer is lost.** The channel delivers, and the sender fails, or is cut at ``max_send_s``: the
   send counts as failed and is tried again.
3. **A stop cuts the send.** It takes longer than ``stop_grace_s``, and the message arrives anyway.
4. **The settle fails, and somebody else claims the row**: another process, or this one after a restart.
   Only the worker that sent it remembers that it did (``event=reminder_unsettled``).
5. **The settle is late.** ``mark_sent`` lands after the claim has ended, and another worker has already
   been handed the row.
6. **A failed try is written late.** ``bump_attempt`` or ``release`` lands after the claim has ended, while
   another worker is sending the row, and ends the claim of THAT worker: a third pass is handed the row. A
   store that writes who claimed, and lets nobody else end the claim, closes it.

Every other way is closed here, and each has a test:

* *two workers*: the store claims the rows it hands out, for ``lease_s`` seconds, and a store that does
  not declare it is refused. See :class:`~cogno_sync.jobs.reminders.ReminderStore`.
* *a slow batch*: a claim that ends while its rows wait would hand them to a second worker. Each send is
  bounded by ``max_send_s``, and none is started that the claim could not outlast.
* *a restart*: a cancellation gives the send in course ``stop_grace_s`` seconds to answer. One that has
  answered then has ``settle_grace_s`` MORE to be settled, whatever the send took: a slow channel does
  not eat the time of the write that keeps it from being sent again. Those behind it are not started.
* *a store that fails right after a send*: this worker remembers the row, and settles it on the next
  claim without sending it.
* *your code after a send*: the row is settled BEFORE ``on_sent`` runs, and an error there, or no answer
  in ``hook_timeout_s``, is only logged.
* *a store that repeats itself*: a row that is terminal, or appears twice in a batch, is skipped.

**One row stops nobody else**: not one whose send hangs, nor one the store cannot write (:meth:`tick
<ReminderWorker.tick>`).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
import time
from collections import OrderedDict
from datetime import datetime
from typing import Any, Awaitable, Callable, Collection, Coroutine, Mapping, Optional

from cogno_sync._numbers import count, seconds
from cogno_sync.jobs._calls import apart, ended, followed, hook, leave
from cogno_sync.jobs.recurring import STATUS_ACTIVE, arm_next, draw_due, hour_to_send
from cogno_sync.jobs.reminders import ERROR_OTHER, KIND_SCHEDULED_TASK, Reminder, asked_for
from cogno_sync.jobs.senders import Digest, SendOutcome, classify_send_exception, outcome_of, shown
from cogno_sync.workers.heartbeat import watched

log = logging.getLogger(__name__)


#: How many rows the worker remembers as changed since they were claimed, and how many as failing.
_REMEMBERED = 1000
#: How many rows in a row the store may fail on before the failure is the store's and the pass ends.
_STORE_DOWN = 3
#: How long a pass may take when the store does not say how long it claims for.
_NO_LEASE_PASS_S = 600.0


def _nobody() -> "Collection[str]":
    return ()


class ReminderWorker:
    """Sends the due reminders of every tenant. :meth:`tick` is one pass, :meth:`run` the loop.

    Required, because no number fits everybody:

    * ``now_fn``: the current hour as ``due_at`` is written
      (:meth:`~cogno_sync.jobs.reminders.WallClock.now`).
    * ``max_attempts``: how many failed sends until a reminder is abandoned.
    * ``max_send_s``: how long ONE send may take, with everything the sender does after it: longer
      than your channel's own timeout, and shorter than the store's lease. A send that is cut counts as
      failed and is tried again, although it may have arrived.

    ``tasks``, the :class:`~cogno_sync.jobs.recurring.ScheduledTaskStore`, is what makes repeating tasks go
    on: when an occurrence ends, however it ended, the worker writes the next one
    (:func:`~cogno_sync.jobs.recurring.arm_next`). It also asks it before each occurrence, and one whose task
    is not active, or whose hour is past the task's ``until``, is closed without sending. A row with a
    ``task_id`` it does not hold is such a one. After an outage a task fires ONCE and at its normal hour
    (:func:`~cogno_sync.jobs.recurring.hour_to_send`); a reminder that is not a task is always sent, however
    late, with ``reminder.late_s`` for the sender to say so.

    What the application may be told:

    * ``on_sent(reminder)``, after a delivery is settled; it answers whether it was counted. This is
      where a meter goes. A rehearsal is not a delivery.
    * ``on_abandoned(tenant_id, {error: how many})``, once per tenant and pass. Counts and classes only.

    Those two, and the sender's ``on_abandoned_row``, have ``hook_timeout_s`` seconds each. One that
    raises, or is cut, is logged and is not called again for that row; the rows behind it go on. One that
    ignores its cut goes on running behind the worker, which says how many there are
    (``event=reminder_call_left_behind``) and, from the eighth on, does not call it until one ends. What has
    NO limit here is the store, so give your driver one, and the plain functions (``now_fn``,
    ``rehearsal_tenants``, ``on_tick``), which must not block. A pass that has not ended in twice the
    store's ``lease_s`` is said at ERROR each time that passes again (``event=worker_pass_stuck
    name=reminders``), and until it ends the heartbeat of the process claims no health
    (:func:`~cogno_sync.workers.heartbeat.watched`).

    ``rehearsal_tenants()`` names the tenants whose reminders must not leave: they are logged, and end as
    ``rehearsed``. It is read before anything is claimed, and when it raises nothing is sent.
    ``rehearse_except`` lists the kinds whose sender rehearses on its own.

    Four options undo a protection, and each is armed only by its own value:

    * ``unclaimed_store=True`` accepts a store whose ``due`` does not say how long it claims for.
      **Unsafe with two workers**, in one process or in several: both send every row. It is also the
      only way to pass ``max_send_s=None``, a send with no limit.
    * ``every_missed=True`` sends every occurrence that an outage missed, one after the other: thirty-one
      messages for a month of a daily task.
    * ``rehearsal_as_delivered=True`` writes a rehearsal as a delivery, and counts it in the answer of
      :meth:`tick`. The row then says a person received what nobody sent.
    * ``stop_grace_s=0`` cuts the send in course on a cancellation, ``settle_grace_s=0`` cuts the settle
      that follows one, and ``unsettled_memory=0`` forgets what could not be settled: each may send again.

    A stop takes up to ``stop_grace_s + settle_grace_s`` seconds. Whatever stops this loop (a supervisor,
    :class:`~cogno_sync.workers.runner.TaskSpawner`) waits longer than that.
    """

    def __init__(self, store: Any, sender: Any, *, now_fn: "Callable[[], datetime]", max_attempts: int,
                 max_send_s: "Optional[float]", tasks: Any = None,
                 on_sent: "Optional[Callable[[Reminder], Awaitable[Any]]]" = None,
                 on_abandoned: "Optional[Callable[[str, dict[str, int]], Awaitable[Any]]]" = None,
                 rehearsal_tenants: "Callable[[], Collection[str]]" = _nobody,
                 rehearse_except: "Collection[str]" = (), digest: "Optional[Digest]" = None,
                 hook_timeout_s: float = 10.0, stop_grace_s: float = 5.0, settle_grace_s: float = 2.0,
                 unsettled_memory: int = 1000,
                 unclaimed_store: bool = False, rehearsal_as_delivered: bool = False,
                 every_missed: bool = False,
                 clock: "Callable[[], float]" = time.monotonic) -> None:
        self._store = store
        self._sender = sender
        self._tasks = tasks
        if tasks is not None and not callable(getattr(store, "rearm", None)):
            raise TypeError(f"{type(store).__name__} has no rearm: a repeating task could not go on")
        self._now = now_fn
        self._max_attempts = count(max_attempts, "max_attempts")
        self._on_sent = on_sent
        self._on_abandoned = on_abandoned
        self._rehearsal_tenants = rehearsal_tenants
        self._rehearse_except = frozenset(rehearse_except)
        self._digest = digest
        self._hook_s = seconds(hook_timeout_s, "hook_timeout_s")
        self._grace_s = seconds(stop_grace_s, "stop_grace_s", zero_ok=True)
        self._settle_s = seconds(settle_grace_s, "settle_grace_s", zero_ok=True)
        self._memory = count(unsettled_memory, "unsettled_memory", least=0)
        self._as_delivered = rehearsal_as_delivered is True
        self._every_missed = every_missed is True
        self._clock = clock
        #: What must not be sent again and could not be settled, oldest first: ``None`` for a delivery, and for
        #: a message given up on for good, which may have arrived, its outcome.
        self._unsettled: "OrderedDict[tuple[str, str, datetime], Optional[SendOutcome]]" = OrderedDict()
        #: What :meth:`_look` read in a row that had changed, for the next time it is claimed.
        self._changed: "OrderedDict[tuple[str, str, datetime], tuple[object, ...]]" = OrderedDict()
        #: The rows the store failed on the last time. They go last.
        self._failing: "OrderedDict[tuple[str, str, datetime], None]" = OrderedDict()
        self._lease_s, self._max_send_s = self._bounds(max_send_s, unclaimed_store is True)

    def _bounds(self, max_send_s: "Optional[float]", unclaimed: bool,
                ) -> "tuple[Optional[float], Optional[float]]":
        name = type(self._store).__name__
        needed = ["mark_abandoned", "get"] + ([] if unclaimed else ["note_doubt", "release"])
        for method in needed + ([] if self._as_delivered else ["mark_rehearsed"]):
            if not callable(getattr(self._store, method, None)):
                raise TypeError(f"{name} has no {method}: it cannot say how a reminder ended, nor "
                                "whether it still holds")
        lease = getattr(self._store, "lease_s", None)
        if lease is None and not unclaimed:
            raise TypeError(f"{name} has no lease_s: nothing says that `due` claims what it returns, and "
                            "two workers would send every reminder twice")
        lease = None if lease is None else seconds(lease, "lease_s")
        if max_send_s is None and unclaimed:
            return lease, None
        limit = seconds(max_send_s, "max_send_s")
        if lease is not None and limit >= lease:
            raise ValueError("max_send_s must be shorter than the store's lease_s")
        return lease, limit

    # ── one pass ─────────────────────────────────────────────────────────────────────────
    async def tick(self, now: "Optional[datetime]" = None) -> int:
        """Send every reminder that is due. Returns how many were delivered.

        A failed send stays in the queue until ``max_attempts``.

        **One row the store cannot read or write holds nobody else.** It is said
        (``event=reminder_store_failed``), the rows behind it go on, it goes last from then on, and the pass
        raises that error when it ends. Three such rows with none in between that worked are read as the
        store itself failing: the pass ends there, so that nothing more is sent that could not be settled,
        and what was not sent goes back to the queue. Whoever was abandoned before that is still told to
        ``on_abandoned``; a cancellation tells nobody."""
        abandoned: "dict[str, dict[str, int]]" = {}
        with watched("reminders", 2 * self._lease_s if self._lease_s is not None else _NO_LEASE_PASS_S):
            try:
                return await self._drain(self._now() if now is None else now, abandoned)
            except asyncio.CancelledError:
                abandoned.clear()
                raise
            finally:
                await self._tell_abandoned(abandoned)

    async def _drain(self, now: datetime, abandoned: "dict[str, dict[str, int]]") -> int:
        rehearsed = self._rehearsals()
        started = self._clock()         # BEFORE the claim: it can only end later than this says
        until = math.inf if self._lease_s is None else started + self._lease_s
        # What each row said when it was claimed is taken NOW: a store may hand out its own objects.
        rows = [(r, (r.tenant_id, r.reminder_id, r.due_at), asked_for(r)) for r in await self._store.due(now)]
        rows.sort(key=lambda claim: claim[1] in self._failing)
        delivered = in_a_row = 0
        failure: "Optional[Exception]" = None
        seen: "set[tuple[str, str, datetime]]" = set()
        for i, (r, key, claimed) in enumerate(rows):
            why = ("no_tenant" if not r.tenant_id else "terminal" if r.sent
                   else "repeated" if key in seen else "")
            if why:
                log.error("event=reminder_refused id=%s reason=%s — not sent", r.reminder_id, why)
                continue
            seen.add(key)
            try:
                if key not in self._unsettled:      # one that left is only settled
                    there = await apart(None, self._look, r, key, claimed, until, now)
                    if there is None:
                        continue
                    r = there
                    r.late_s = max(0.0, (now - key[2]).total_seconds())
                if self._max_send_s is not None and until - self._clock() <= self._max_send_s:
                    log.warning("event=reminder_claim_expired left=%d — the claim could end before the next "
                                "send does; the rest waits for the next claim", len(rows) - i)
                    break
                rehearse = r.tenant_id in rehearsed and r.kind not in self._rehearse_except
                left: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
                delivered += await self._whole(self._deliver(r, key, now, rehearse, abandoned, left), left)
            except Exception as exc:  # noqa: BLE001 — only the store raises here; raised again below
                log.error("event=reminder_store_failed id=%s tenant=%s error=%s — this row goes last from now "
                          "on", r.reminder_id, r.tenant_id, type(exc).__name__)
                failure = failure or exc
                in_a_row += 1
                self._failing[key] = None
                while len(self._failing) > _REMEMBERED:
                    self._failing.popitem(last=False)
                if in_a_row == _STORE_DOWN:
                    await self._give_back([other for _r, other, _c in rows[i + 1:]], until)
                    break
            else:
                in_a_row = 0
                self._failing.pop(key, None)
        if failure is not None:
            raise failure
        return delivered

    async def _give_back(self, keys: "list[tuple[str, str, datetime]]", until: float) -> None:
        """End the claims of the rows nobody got to, so that they do not wait for a lease behind the ones the
        store fails on. A claim it cannot end does end by itself."""
        release = getattr(self._store, "release", None)
        for _tenant, reminder_id, due_at in keys:
            if release is None or self._clock() >= until:
                return
            with contextlib.suppress(Exception):
                await apart(None, release, reminder_id, due_at)

    def _of_task(self, r: Reminder) -> bool:
        return self._tasks is not None and r.kind == KIND_SCHEDULED_TASK and bool(r.task_id)

    async def _go_on(self, r: Reminder, key: "tuple[str, str, datetime]", now: datetime) -> None:
        """This occurrence is over: the row becomes the next one, unless its task ended or the row moved."""
        if self._of_task(r):
            await arm_next(self._store, self._tasks, r, after=key[2], now=now, every_missed=self._every_missed)

    async def _look(self, was: Reminder, key: "tuple[str, str, datetime]", claimed: "tuple[object, ...]",
                    until: float, now: datetime) -> "Optional[Reminder]":
        """The row as the store has it now, or ``None`` when it is not the message that was claimed: it is
        then not sent, and one that is still pending goes back to the queue."""
        tenant_id, reminder_id, due_at = key
        if self._of_task(was):
            task = await self._tasks.get(was.task_id, tenant_id)
            goes_on = (task is not None and task.status == STATUS_ACTIVE
                       and (task.until is None or due_at <= task.until))
            hour = hour_to_send(task.rule, due_at, now) if goes_on and not self._every_missed else due_at
            if hour != due_at:
                if hour > now:
                    hour = draw_due(task.rule, hour, random)
                if (task.until is None or hour <= task.until) and await self._store.rearm(
                        reminder_id, tenant_id, due_at, hour):
                    log.warning("event=reminder_occurrence_missed id=%s tenant=%s due_at=%s next=%s — too late "
                                "to be sent; the task goes on at that hour", reminder_id, tenant_id,
                                due_at.isoformat(), hour.isoformat())
                    return None
                goes_on = False         # it was past its last day, or the row was cancelled or moved just now
            if not goes_on:
                # Its row was left behind, or a sweep wrote it at the moment the task was cancelled or past
                # its end. It is closed and not deleted: whoever resumes the task now arms a later hour.
                await self._store.mark_abandoned(reminder_id, due_at, ERROR_OTHER)
                log.info("event=reminder_withdrawn id=%s tenant=%s reason=task_ended — not sent", reminder_id,
                         tenant_id)
                return None
        r = await self._store.get(reminder_id, tenant_id)       # the LAST thing before the send
        if r is not None and (r.tenant_id, r.reminder_id) != key[:2]:
            raise LookupError("the store answered with another row")
        before = self._changed.pop(key, None)
        why = "cancelled" if r is None else "ended" if r.sent else "moved" if r.due_at != due_at else ""
        # A store whose `due` and `get` do not read a field alike shows every row as changed, for ever. What
        # `get` answered twice in a row was changed by nobody.
        if not why and asked_for(r) not in (claimed, before):
            why = "changed"
            self._changed[key] = asked_for(r)
            while len(self._changed) > _REMEMBERED:
                self._changed.popitem(last=False)
            release = getattr(self._store, "release", None)
            if release is not None and self._clock() < until:       # after it, the claim may be another's
                await release(reminder_id, due_at)
        if why:
            log.info("event=reminder_withdrawn id=%s tenant=%s reason=%s — not sent", reminder_id, tenant_id,
                     why)
            return None
        return r

    def _rehearsals(self) -> "frozenset[str]":
        named = self._rehearsal_tenants()
        if named is None or isinstance(named, (str, bytes)):
            # `"ac" in "acme"` is true, and None would mean "nobody rehearses"
            raise TypeError("rehearsal_tenants must answer a collection of tenant ids")
        return frozenset(named)

    async def _whole(self, work: "Coroutine[Any, Any, int]", left: "asyncio.Future[None]") -> int:
        """Run one reminder from its send to its settle as a unit a cancellation does not cut in half: the
        send has ``stop_grace_s`` seconds to answer, and from then on (``left`` is done) the settle has
        ``settle_grace_s`` of its own. A second cancellation cuts it at once."""
        task = asyncio.ensure_future(work)
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:      # of the pass: it was asked to stop
            if self._grace_s and not left.done():
                first: "set[asyncio.Future[Any]]" = {task, left}
                await asyncio.wait(first, timeout=self._grace_s, return_when=asyncio.FIRST_COMPLETED)
            if self._settle_s and left.done():
                await asyncio.wait({task}, timeout=self._settle_s)
            raise
        finally:
            if not task.done():
                task.cancel()
            leave(task)
        return ended(task)

    async def _deliver(self, r: Reminder, key: "tuple[str, str, datetime]", now: datetime, rehearse: bool,
                       abandoned: "dict[str, dict[str, int]]", left: "asyncio.Future[None]") -> int:
        """One reminder, from the send to the settle. 1 when it was delivered. ``left`` is done when there
        is no send to wait for any more, only what is written after it."""
        due_at, doubt = r.due_at, r.doubt_channel    # as claimed: a store may hand out its own object
        if key in self._unsettled or rehearse:
            left.set_result(None)
        if key in self._unsettled:
            given_up = self._unsettled[key]
            if given_up is not None:
                await self._abandon(r, key, now, given_up, r.attempts, abandoned)
                return 0
            await self._settle(r, key)
            await self._go_on(r, key, now)
            return 0
        if rehearse:
            log.info("event=reminder_sunk reminder_id=%s tenant=%s to_sha=%s chars=%d", r.reminder_id,
                     r.tenant_id, shown(self._digest, r.recipient), len(r.summary or ""))
            return await self._rehearsed(r, key, now, False)
        out = await self._send(r)
        left.set_result(None)
        if out.rehearsed:
            return await self._rehearsed(r, key, now, out.self_settled)
        if out.ok:
            await self._delivered(r, key, now, out.self_settled)
            return 1
        if out.permanent:
            await self._abandon(r, key, now, out, r.attempts, abandoned)
            return 0
        if r.doubt_channel and r.doubt_channel != doubt:
            await self._store.note_doubt(r.reminder_id, due_at, r.doubt_channel)   # before the row goes back
        attempts = await self._store.bump_attempt(r.reminder_id, due_at)
        if attempts >= self._max_attempts:
            await self._abandon(r, key, now, out, attempts, abandoned)
        return 0

    async def _send(self, r: Reminder) -> SendOutcome:
        """One send, bounded, as a :class:`SendOutcome`. Never raises: one row must not take the others
        with it, and a sender that cancels ITSELF has failed like any other."""
        try:
            richer = getattr(self._sender, "send_outcome", None)
            if richer is None:
                ok = bool(await apart(self._max_send_s, self._sender.send, r))
                return SendOutcome(ok, "" if ok else ERROR_OTHER)
            out = await apart(self._max_send_s, richer, r)
        except Exception as exc:  # noqa: BLE001 — see the docstring
            log.warning("event=reminder_send_failed id=%s error=%s", r.reminder_id, type(exc).__name__)
            return SendOutcome(False, classify_send_exception(exc))
        return outcome_of(out)

    # ── how it ends ──────────────────────────────────────────────────────────────────────
    async def _settle(self, r: Reminder, key: "tuple[str, str, datetime]") -> None:
        """Write the delivery. Whatever cuts this in the middle, an error or a cancellation, leaves the row
        known as sent, and :meth:`_deliver` only settles it the next time it is claimed."""
        try:
            settled = await apart(None, self._store.mark_sent, r.reminder_id, key[2])
        except BaseException as exc:
            log.warning("event=reminder_unsettled id=%s tenant=%s error=%s — sent and not marked: "
                        "another worker, or this one after a restart, would send it again", r.reminder_id,
                        r.tenant_id, type(exc).__name__)
            self._remember(key, None)
            raise
        self._unsettled.pop(key, None)
        if not settled:
            log.warning("event=reminder_settle_refused id=%s sent_for=%s — the row moved since it was "
                        "claimed; it stays queued for its new hour", r.reminder_id, key[2])

    def _remember(self, key: "tuple[str, str, datetime]", given_up: "Optional[SendOutcome]") -> None:
        self._unsettled[key] = given_up
        while len(self._unsettled) > self._memory:
            self._unsettled.popitem(last=False)

    async def _delivered(self, r: Reminder, key: "tuple[str, str, datetime]", now: datetime,
                         self_settled: bool) -> None:
        failure: "Optional[Exception]" = None
        try:
            if not self_settled:
                await self._settle(r, key)
            await self._go_on(r, key, now)
        except Exception as exc:  # noqa: BLE001 — raised below: the message is out, and is counted
            failure = exc
        counted = False
        if self._on_sent is not None:
            try:
                counted = bool(await hook(self._hook_s, self._on_sent, r))
            except Exception as exc:  # noqa: BLE001 — a meter is never why a person is told twice
                log.warning("event=reminder_on_sent_failed id=%s error=%s", r.reminder_id,
                            type(exc).__name__)
        log.info("event=reminder_sent reminder_id=%s tenant=%s due_at=%s counted=%s late_s=%.0f",
                 r.reminder_id, r.tenant_id, key[2].isoformat(), counted, r.late_s)
        if failure is not None:
            raise failure

    async def _rehearsed(self, r: Reminder, key: "tuple[str, str, datetime]", now: datetime,
                         self_settled: bool) -> int:
        if self._as_delivered and not self_settled:
            await self._settle(r, key)
        elif not self_settled and not await self._store.mark_rehearsed(r.reminder_id, key[2]):
            log.warning("event=reminder_settle_refused id=%s sent_for=%s — the row moved since it was "
                        "claimed; it stays queued for its new hour", r.reminder_id, key[2])
        await self._go_on(r, key, now)
        return int(self._as_delivered and not self_settled)

    async def _abandon(self, r: Reminder, key: "tuple[str, str, datetime]", now: datetime, out: SendOutcome,
                       attempts: int, abandoned: "dict[str, dict[str, int]]") -> None:
        """Give up on a row. Whoever asked for it is told only when the give-up was WRITTEN: a refused one
        is a row that moved, or that somebody else delivered. One that is ``permanent`` and could not be written
        is remembered like a delivery: the message may have arrived, so the next claim only writes it."""
        try:
            settled = bool(await self._store.mark_abandoned(r.reminder_id, key[2], out.error))
        except BaseException:
            if out.permanent:
                self._remember(key, out)
            raise
        self._unsettled.pop(key, None)
        log.warning("event=reminder_abandoned id=%s tenant=%s attempts=%d error=%s settled=%s "
                    "permanent=%s to_sha=%s", r.reminder_id, r.tenant_id, attempts, out.error, settled,
                    out.permanent, shown(self._digest, r.recipient))
        if not settled:
            return
        failure: "Optional[Exception]" = None
        try:
            await self._go_on(r, key, now)
        except Exception as exc:  # noqa: BLE001 — raised below: whoever asked for it is still told
            failure = exc
        per_class = abandoned.setdefault(r.tenant_id, {})
        per_class[out.error] = per_class.get(out.error, 0) + 1
        notify = getattr(self._sender, "on_abandoned_row", None)
        if notify is not None:
            try:
                await hook(self._hook_s, notify, r, out.reason)
            except Exception as exc:  # noqa: BLE001 — a notice is said once, and is never retried
                log.warning("event=reminder_abandon_notice_row_failed id=%s error=%s", r.reminder_id,
                            type(exc).__name__)
        if failure is not None:
            raise failure

    async def _tell_abandoned(self, abandoned: "Mapping[str, dict[str, int]]") -> None:
        if self._on_abandoned is None:
            return
        for tenant_id in sorted(abandoned):
            try:
                await hook(self._hook_s, self._on_abandoned, tenant_id, dict(abandoned[tenant_id]))
            except Exception as exc:  # noqa: BLE001 — nor may it cost the tenants after it
                log.warning("event=reminder_abandon_notice_failed tenant=%s error=%s", tenant_id,
                            type(exc).__name__)

    # ── the loop ─────────────────────────────────────────────────────────────────────────
    async def run(self, *, interval_s: float, stop: "Optional[Callable[[], bool]]" = None,
                  on_tick: "Optional[Callable[[Optional[BaseException]], None]]" = None) -> None:
        """:meth:`tick`, then ``interval_s`` seconds of rest, until ``stop()`` is true.

        A pass that raises is logged and the loop goes on: the task of a loop that dies is one nobody
        awaits, and the reminders of every tenant stop with nothing red anywhere. Only a cancellation of
        THIS loop ends it; one that comes out of a sender, a hook or the store is that call's failure.
        ``on_tick(error)`` is told how each pass ended (``None``: well), for whatever watches the loop."""
        pause = seconds(interval_s, "interval_s", zero_ok=True)
        while not (stop and stop()):
            error: "Optional[BaseException]" = None
            try:
                await followed(self.tick())
            except Exception as exc:  # noqa: BLE001 — see the docstring
                error = exc
                log.error("event=reminder_tick_failed error=%s — the loop goes on", type(exc).__name__)
            if on_tick is not None:
                try:
                    on_tick(error)
                # not awaited, so a CancelledError here can only be its own
                except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 — it only watches
                    log.warning("event=reminder_tick_hook_failed error=%s", type(exc).__name__)
            await asyncio.sleep(pause)
