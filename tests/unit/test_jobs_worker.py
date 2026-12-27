"""The pass that claims, sends and settles, and every way a person could be told twice."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import sqlite3
import subprocess
import sys
import textwrap
from collections import Counter
from dataclasses import fields, replace
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

import virtual_time
from cogno_sync.jobs import _calls
from cogno_sync.jobs import reminders as rem
from cogno_sync.jobs.reminders import InMemoryReminderStore, Reminder, UnguardedReminderStore, WallClock
from cogno_sync.jobs.senders import EmailReminderSender, LoggingReminderSender, SendOutcome
from cogno_sync.jobs.worker import ReminderWorker
from cogno_sync.workers import heartbeat

NOON = datetime(2031, 5, 6, 12, 0)
FAIL = SendOutcome(False, "channel_5xx")


def row(rid: str = "r1", tenant: str = "acme", due: datetime = NOON, **over) -> Reminder:
    return Reminder(**{**dict(reminder_id=rid, tenant_id=tenant, due_at=due, recipient="ana-id",
                              summary="see you at six"), **over})


class Sender:
    """Answers from a script (the last answer repeats) and records every row it was given."""

    def __init__(self, *script) -> None:
        self.script, self.sent, self.told = list(script) or [SendOutcome(True)], [], []

    async def send(self, reminder):
        raise AssertionError("the richer method is preferred")

    async def send_outcome(self, reminder):
        self.sent.append(reminder.reminder_id)
        answer = self.script.pop(0) if len(self.script) > 1 else self.script[0]
        if callable(answer):
            answer = answer(reminder)
        if asyncio.iscoroutine(answer):
            answer = await answer
        if isinstance(answer, BaseException):
            raise answer
        return answer

    async def on_abandoned_row(self, reminder, reason):
        self.told.append((reminder.reminder_id, reason))


def worker(store, sender, **over) -> ReminderWorker:
    return ReminderWorker(store, sender, **{**dict(now_fn=lambda: NOON, max_attempts=3, max_send_s=5.0),
                                            **over})


async def filled(*rows, store=None):
    store = store or InMemoryReminderStore()
    for r in rows or [row()]:
        await store.add(r)
    return store


async def status(store, rid="r1", tenant="acme"):
    r = await store.get(rid, tenant)
    return r.status, r.last_error, r.attempts


# ── the plain pass ───────────────────────────────────────────────────────────────────────

async def test_what_is_due_goes_out_once_and_is_counted_after_it_is_settled(caplog):
    caplog.set_level(logging.INFO)
    store, sender, counted = await filled(row(), row("later", due=NOON + timedelta(hours=1))), Sender(), []

    async def on_sent(reminder):
        counted.append(await status(store))
        return True
    w = worker(store, sender, on_sent=on_sent)
    assert [await w.tick(), await w.tick()] == [1, 0]
    assert sender.sent == ["r1"] and counted == [("delivered", "", 0)]
    assert "event=reminder_sent reminder_id=r1 tenant=acme due_at=2031-05-06T12:00:00 counted=True" in caplog.text
    assert "ana-id" not in caplog.text and "see you" not in caplog.text
    assert await w.tick(NOON + timedelta(hours=2)) == 1


async def test_a_failure_is_tried_again_and_given_up_on_at_the_limit():
    store, sender, told = await filled(), Sender(FAIL, FAIL, SendOutcome(False, "x", reason="why")), []

    async def on_abandoned(tenant, classes):
        told.append((tenant, classes))
    w = worker(store, sender, on_abandoned=on_abandoned)
    seen = []
    for _ in range(4):
        assert await w.tick() == 0
        seen.append(await status(store))
    assert seen == [("pending", "", 1), ("pending", "", 2), ("abandoned", "other", 3), ("abandoned", "other", 3)]
    assert len(sender.sent) == 3 and sender.told == [("r1", "why")] and told == [("acme", {"other": 1})]


async def test_a_permanent_failure_is_given_up_on_at_once(caplog):
    store, sender = await filled(), Sender(SendOutcome(False, "no_recipient", permanent=True))
    assert await worker(store, sender, digest=lambda v: "d1gest").tick() == 0
    assert await status(store) == ("abandoned", "no_recipient", 0)
    assert "event=reminder_abandoned id=r1 tenant=acme attempts=0 error=no_recipient settled=True " \
           "permanent=True to_sha=d1gest" in caplog.text


async def test_a_tenant_that_is_switched_off_is_told_apart_from_a_channel_that_failed(caplog):
    store = await filled(row("a"), row("b"))
    sender, told = Sender(SendOutcome(False, "tenant_disabled", permanent=True),
                          SendOutcome(False, "transport", permanent=True)), []

    async def on_abandoned(tenant, classes):
        told.append((tenant, classes))
    assert await worker(store, sender, on_abandoned=on_abandoned).tick() == 0
    assert await status(store, "a") == ("abandoned", "tenant_disabled", 0)
    assert told == [("acme", {"tenant_disabled": 1, "transport": 1})]
    assert "event=reminder_abandoned id=a tenant=acme attempts=0 error=tenant_disabled" in caplog.text


async def five_passes_by_mail(*answers):
    """One row, and a mailer that gives these answers (the last one repeats): how many mails, how the row ended,
    who was told. The claim of a pass has ended when the next one comes, so a row that nobody settled is sent
    again."""
    clock, mails, told = Clock(), [], []

    class Mailer:
        def addresses(self, stored):
            return [stored]

        async def deliver(self, to, subject, body, event):
            mails.append(to)
            return answers[min(len(mails), len(answers)) - 1]

    class Tells(EmailReminderSender):
        async def on_abandoned_row(self, reminder, reason):
            told.append((reminder.reminder_id, reason))
    store = await filled(row(recipient="a@example.com"), store=InMemoryReminderStore(clock=clock))
    sender = Tells(Mailer(), clock=WallClock("UTC"), subject="Your visit", duration_minutes=40,
                   organizer_email="desk@example.com")
    w = worker(store, sender, max_attempts=5, clock=clock)
    for _ in range(5):
        await w.tick()
        clock.t += store.lease_s + 1
    return len(mails), await status(store), told


async def test_a_mail_the_server_may_have_taken_is_not_sent_again(caplog):
    caplog.set_level(logging.DEBUG)
    lost = SendOutcome(False, "transport", permanent=True, reason="answer_lost")
    assert await five_passes_by_mail(lost) == (1, ("abandoned", "transport", 0), [("r1", "answer_lost")])
    assert "event=reminder_abandoned id=r1" in caplog.text and "answer_lost" not in caplog.text


async def test_and_with_a_mailer_that_does_not_say_so_it_is_sent_until_the_limit():
    """The control: the same mailer, without ``permanent``."""
    mails, end, told = await five_passes_by_mail(SendOutcome(False, "transport", reason="answer_lost"))
    assert (mails, end) == (5, ("abandoned", "transport", 5)) and [rid for rid, _ in told] == ["r1"]


async def test_a_mail_refused_for_now_is_tried_again_and_arrives():
    refused = SendOutcome(False, "channel_4xx")
    assert await five_passes_by_mail(refused, refused, SendOutcome(True)) == (3, ("delivered", "", 2), [])


async def test_a_delivery_that_also_says_permanent_is_a_delivery():
    store = await filled()
    assert await worker(store, Sender(SendOutcome(True, permanent=True))).tick() == 1
    assert (await status(store))[0] == "delivered"


async def test_a_mailer_that_says_it_settled_the_row_does_not_keep_it_in_the_queue():
    assert await five_passes_by_mail(SendOutcome(True, self_settled=True)) == (1, ("delivered", "", 0), [])


async def test_a_sender_with_send_alone_answers_yes_or_no():
    class Plain:
        answer: object = True

        async def send(self, reminder):
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer
    plain = Plain()
    store = await filled(row("a"), row("b"), row("c"))
    w = worker(store, plain, max_attempts=1)
    assert await w.tick(NOON) == 3
    store = await filled()
    plain.answer = False
    await worker(store, plain, max_attempts=1).tick()
    assert await status(store) == ("abandoned", "other", 1)
    store = await filled()
    plain.answer = ConnectionError("https://example.com/bot-TOKEN")
    await worker(store, plain, max_attempts=1).tick()
    assert await status(store) == ("abandoned", "transport", 1)


async def test_an_outcome_that_leaves_a_field_out_is_read_the_careful_way():
    """No ``ok`` is not a delivery; no ``permanent`` is tried again; no ``self_settled`` is settled here."""
    for answer in (None, object(), SimpleNamespace(error="transport"), SimpleNamespace(ok=False)):
        store = await filled()
        assert await worker(store, Sender(answer)).tick() == 0
        assert await status(store) == ("pending", "", 1)
    store = await filled()
    assert await worker(store, Sender(SimpleNamespace(ok=True))).tick() == 1
    assert (await status(store))[0] == "delivered"


async def test_with_nobody_to_tell_nothing_is_logged_as_failed(caplog):
    class Plain:
        async def send(self, reminder):
            return reminder.reminder_id == "good"
    caplog.set_level(logging.INFO)
    store = await filled(row("good"), row("bad"))
    w = worker(store, Plain(), max_attempts=1)
    ticks = iter([False, True])
    await asyncio.wait_for(w.run(interval_s=0, stop=lambda: next(ticks)), 5)
    lines = [r.message.split()[0] for r in caplog.records]
    assert sorted(lines) == ["event=reminder_abandoned", "event=reminder_sent"] and "counted=False" in caplog.text
    assert "error=other" in caplog.text


async def test_the_abandoned_are_told_per_tenant_and_one_bad_notice_costs_nobody_else(caplog):
    rows = [row("a"), row("b"), row("c", tenant="globex"), row("d", tenant="initech")]
    store, sender, told = await filled(*rows), Sender(SendOutcome(False, "transport", permanent=True)), []

    async def notice(reminder, reason):
        raise RuntimeError("ana-id")

    async def on_abandoned(tenant, classes):
        if tenant == "acme":
            raise RuntimeError("ana-id")
        told.append((tenant, classes))
    sender.on_abandoned_row = notice
    await worker(store, sender, on_abandoned=on_abandoned).tick()
    assert told == [("globex", {"transport": 1}), ("initech", {"transport": 1})]
    assert caplog.text.count("event=reminder_abandon_notice_row_failed") == 4
    assert "event=reminder_abandon_notice_failed tenant=acme error=RuntimeError" in caplog.text
    assert "ana-id" not in caplog.text


async def test_a_doubt_is_stored_before_the_row_goes_back_to_the_queue():
    calls = []

    class Store(InMemoryReminderStore):
        async def note_doubt(self, *args):
            calls.append("doubt")
            return await super().note_doubt(*args)

        async def bump_attempt(self, *args):
            calls.append("bump")
            return await super().bump_attempt(*args)

    def in_doubt(reminder):
        reminder.doubt_channel = "wa"
        return FAIL
    store = await filled(store=Store())
    w = worker(store, Sender(in_doubt))
    await w.tick()
    await w.tick()
    assert calls == ["doubt", "bump", "bump"], "and it is written once"


async def test_a_sender_that_settled_the_row_itself_is_left_alone(caplog):
    def armed_again(reminder):
        store._by_id["r1"] = row(due=NOON + timedelta(days=1))
        return SendOutcome(True, self_settled=True)
    store = await filled()
    assert await worker(store, Sender(armed_again)).tick() == 1
    assert (await status(store))[0] == "pending" and "settle_refused" not in caplog.text


async def test_a_row_that_moved_during_the_send_keeps_its_new_hour(caplog):
    async def moved(reminder):
        reminder.due_at = NOON + timedelta(hours=3)          # the store hands out its own object
        return SendOutcome(True)
    store = await filled()
    w = worker(store, Sender(moved, SendOutcome(True)))
    assert await w.tick() == 1 and (await status(store))[0] == "pending"
    assert "event=reminder_settle_refused id=r1 sent_for=2031-05-06 12:00:00" in caplog.text
    assert await w.tick(NOON + timedelta(hours=3)) == 1 and (await status(store))[0] == "delivered"


async def test_only_true_says_permanent_settled_or_rehearsed():
    class Odd:
        ok, error, permanent, self_settled, rehearsed = True, "", 1, "yes", "no"
    store = await filled()
    assert await worker(store, Sender(Odd())).tick() == 1
    assert (await status(store))[0] == "delivered", "'yes' did not leave the row unsettled, to be sent again"
    store, Odd.ok = await filled(), False
    await worker(store, Sender(Odd())).tick()
    assert (await status(store))[0] == "pending"


# ── cancelled or changed while it waits its turn ─────────────────────────────────────────

class Waits(InMemoryReminderStore):
    """Hands out copies, as a database does; ``get`` takes ``turns`` of the loop and READS at the middle one."""

    turns = 4
    read = None

    async def due(self, now):
        return [replace(r) for r in await super().due(now)]

    async def get(self, reminder_id, tenant_id):
        for _ in range(self.turns // 2):
            await asyncio.sleep(0)
        found = await super().get(reminder_id, tenant_id)
        if self.read is not None:
            self.read(reminder_id, found)
        found = found and replace(found)
        for _ in range(self.turns // 2):
            await asyncio.sleep(0)
        return found


KEPT_BY_THE_WORKER = {"sent", "status", "attempts", "delivered_at", "last_error", "doubt_channel", "late_s"}


def asked(r):
    """What a person asked for with this row: said here again, and not read from the module under test."""
    return tuple(getattr(r, f.name) for f in fields(Reminder) if f.name not in KEPT_BY_THE_WORKER)


#: Everything a person can do to a pending reminder, as the row that is there afterwards (None: cancelled).
ACTS = {
    "cancelled": lambda r: None,
    "moved": lambda r: replace(r, due_at=r.due_at + timedelta(minutes=7)),
    "moved back": lambda r: replace(r, due_at=r.due_at - timedelta(minutes=7)),
    **{f.name: (lambda r, name=f.name: replace(r, **{name: "other" if name != "start_at" and name != "media_at"
                                                     else NOON})) for f in fields(Reminder)
       if f.name not in KEPT_BY_THE_WORKER | {"reminder_id", "tenant_id", "due_at"}},
}


@pytest.mark.parametrize("act", ACTS)
async def test_at_every_step_what_was_changed_before_it_was_read_does_not_go_out(act, caplog):
    """One row, two before it, and the act of the person after 0, 1, 2, … turns of the loop. If it lands
    before the read, the row as it was is NEVER sent; and what it became is, at its hour, once."""
    caplog.set_level(logging.INFO)
    before = after = 0
    for turn in range(80):
        store, out, reads, acted = Waits(), [], [], []
        store.read = lambda rid, found: rid == "x" and reads.append(asked(found) if found else None)
        await filled(row("a"), row("b"), row("x"), store=store)
        old = store._by_id["x"]
        new = ACTS[act](old)

        async def goes(reminder):
            out.append(asked(reminder))
            await asyncio.sleep(0)
            return SendOutcome(True)

        async def person():
            for _ in range(turn):
                await asyncio.sleep(0)
            acted.append((len(reads), store._by_id["x"].sent))
            if new is None:
                await store.cancel("x", "acme")
            elif not acted[0][1]:
                await store.add(replace(new))
        w = worker(store, Sender(goes))
        doing = asyncio.create_task(person())
        await w.tick()
        await doing
        sent = [o for o in out if o[0] == "x"]
        reads_before, was_over = acted[0]
        if was_over:
            assert sent == [asked(old)]
            continue
        if reads_before == 0:
            before += 1
            assert asked(old) not in sent, turn
            why = "cancelled" if new is None else "moved" if act.startswith("moved") else "changed"
            assert f"event=reminder_withdrawn id=x tenant=acme reason={why}" in caplog.text
        else:
            after += 1
            assert sent == [asked(old)], "it was already on its way"
        for later in (1, 8, 16):
            await w.tick(NOON + timedelta(minutes=later))
        sent = [o for o in out if o[0] == "x"]
        if reads_before == 0:
            assert sent == ([] if new is None else [asked(new)]), turn
        elif act.startswith("moved"):
            assert sent == [asked(old), asked(new)], "a new hour is a new message"
        else:
            assert sent == [asked(old)], "a change that came too late sends nothing more"
    assert before > 5 and after > 3, (before, after)


def test_no_reminder_goes_out_as_it_was_before_the_last_time_it_was_read(caplog):
    """The property over 80 seeded batches, in virtual time: slow sends, slow reads, two workers, and people
    who cancel and change what is waiting. What leaves is what the store had at the read right before it;
    what was wanted in the end, and was in time, arrives; a cancelled one that was read never does."""
    totals, stale = Counter(), []
    for seed in range(80):
        r = random.Random(seed)

        async def batch():
            clock = asyncio.get_running_loop().time
            store = Waits(lease_s=120, clock=clock)
            store.turns = 0
            last_read, sent, touched = {}, {}, {}

            def read(rid, found):
                last_read[rid] = found and asked(found)

            async def slowly(reminder_id, tenant_id):
                await asyncio.sleep(r.choice([0, 0.01, 3]))
                found = await Waits.get(store, reminder_id, tenant_id)
                await asyncio.sleep(r.choice([0, 0.01]))
                return found
            store.read, store.get = read, slowly

            async def goes(reminder):
                if asked(reminder) != last_read.get(reminder.reminder_id):
                    stale.append((seed, reminder.reminder_id))      # and not raised: the worker would catch it
                sent.setdefault(reminder.reminder_id, []).append((clock(), asked(reminder)))
                await asyncio.sleep(r.uniform(0, 9))
                return SendOutcome(True)

            def now():
                return NOON + timedelta(seconds=clock())
            ids = [f"r{i}" for i in range(r.randint(3, 15))]
            await filled(*[row(i, due=NOON + timedelta(seconds=r.uniform(0, 60))) for i in ids], store=store)

            async def person():
                while clock() < 200:
                    await asyncio.sleep(r.choice([0, 0.01, r.uniform(0, 12)]))
                    rid = r.choice(ids)
                    there = store._by_id.get(rid)
                    if there is None or there.sent:
                        continue
                    touched.setdefault(rid, []).append(clock())
                    how = r.random()
                    if how < 0.4:
                        await store.cancel(rid, "acme")
                    elif how < 0.7:
                        await store.add(replace(there, due_at=now() + timedelta(seconds=r.uniform(-5, 60))))
                    else:
                        await store.add(replace(there, summary=f"words {r.random()}"))
            loops = [asyncio.create_task(worker(store, Sender(goes), now_fn=now, clock=clock, max_send_s=10)
                                         .run(interval_s=r.choice([3, 10]))) for _ in range(2)]
            await person()
            await asyncio.sleep(400)
            for loop in loops:
                assert not loop.done()
                loop.cancel()
            for rid in ids:
                there, went = store._by_id.get(rid), sent.get(rid, [])
                totals["sent"] += len(went)
                if there is not None:
                    assert there.sent and went, (seed, rid, "lost")
                    late = touched.get(rid) and touched[rid][-1] >= went[-1][0]
                    assert late or went[-1][1] == asked(there), (seed, rid)
                else:
                    totals["cancelled"] += 1
                    totals["cancelled and never sent"] += not went
        caplog.clear()
        virtual_time.run(batch())
    assert stale == []
    assert totals["cancelled and never sent"] > 100 and totals["sent"] > 300, totals


async def test_a_store_whose_two_reads_disagree_delays_a_reminder_and_does_not_lose_it(caplog):
    """``due`` leaves a column out and ``get`` reads it, so every row looks changed. What ``get`` answers twice
    was changed by nobody, and goes out."""
    caplog.set_level(logging.INFO)

    class Half(InMemoryReminderStore):
        async def due(self, now):
            return [replace(r, location="") for r in await super().due(now)]
    store, sender = await filled(row(location="the garden"), store=Half()), Sender()
    w = worker(store, sender)
    assert [await w.tick(), await w.tick(), await w.tick()] == [0, 1, 0] and sender.sent == ["r1"]
    assert caplog.text.count("event=reminder_withdrawn id=r1 tenant=acme reason=changed") == 1


async def test_a_store_that_goes_on_handing_out_the_old_hour_sends_nothing_early(caplog):
    """``due`` reads a copy that is behind, and ``get`` the row that was moved. However often it is asked, the
    message does not go out before the hour that is there now."""
    caplog.set_level(logging.INFO)

    class Behind(InMemoryReminderStore):
        async def due(self, now):
            return [row()] if now < NOON + timedelta(hours=2) else await super().due(now)
    store, sender = await filled(row(due=NOON + timedelta(hours=2)), store=Behind()), Sender()
    w = worker(store, sender)
    assert [await w.tick() for _ in range(4)] == [0] * 4 and sender.sent == []
    assert caplog.text.count("reason=moved") == 4
    assert await w.tick(NOON + timedelta(hours=2)) == 1


async def test_a_row_that_ended_while_it_waited_is_not_sent_again(caplog):
    """The settle of another worker, late, or a person who marked it by hand."""
    caplog.set_level(logging.INFO)
    store = await filled(row("a"), row("b"), row("c"), store=Waits())

    async def ends_the_others(reminder):
        await store.mark_sent("b", NOON)
        await store.mark_abandoned("c", NOON, "other")
        return SendOutcome(True)
    sender = Sender(ends_the_others)
    assert await worker(store, sender).tick() == 1 and sender.sent == ["a"]
    assert caplog.text.count("reason=ended") == 2 and (await status(store, "c"))[0] == "abandoned"


async def test_a_claim_that_may_be_anothers_by_now_is_not_released():
    clock, released = Clock(), []

    class Late(InMemoryReminderStore):
        async def get(self, *args):
            clock.t += 121
            return replace(await super().get(*args), summary="new words")

        async def release(self, *args):
            released.append(args)
    store, sender = await filled(store=Late(clock=clock)), Sender()
    assert await worker(store, sender, clock=clock).tick() == 0 and sender.sent == released == []


async def test_a_read_that_answers_with_another_row_sends_nothing():
    class Wrong(InMemoryReminderStore):
        async def get(self, *args):
            return row(tenant="globex")
    store, sender = await filled(store=Wrong()), Sender()
    with pytest.raises(LookupError):
        await worker(store, sender).tick()
    assert sender.sent == []


async def test_a_stop_that_comes_during_the_read_starts_no_send():
    reading = asyncio.Event()

    class Slowly(InMemoryReminderStore):
        async def get(self, *args):
            reading.set()
            await asyncio.sleep(0.01)
            return await super().get(*args)
    store, sender = await filled(store=Slowly()), Sender()
    task = asyncio.create_task(worker(store, sender).tick())
    await asyncio.wait_for(reading.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.02)
    assert sender.sent == []


# ── told twice: two workers ──────────────────────────────────────────────────────────────

async def test_two_workers_at_the_same_time_send_each_row_once():
    store = await filled(*[row(f"r{i}") for i in range(20)])
    barrier = asyncio.Event()

    async def slow(reminder):
        await barrier.wait()
        return SendOutcome(True)
    senders = [Sender(slow), Sender(slow)]
    passes = [asyncio.create_task(worker(store, s).tick()) for s in senders]
    await asyncio.sleep(0)
    barrier.set()
    assert sum(await asyncio.gather(*passes)) == 20
    assert max(Counter(senders[0].sent + senders[1].sent).values()) == 1


async def test_a_store_that_does_not_claim_is_refused_and_the_option_shows_why():
    store = await filled(store=UnguardedReminderStore())
    with pytest.raises(TypeError, match="UnguardedReminderStore has no mark_rehearsed|has no lease_s"):
        worker(store, Sender())
    for not_true in (1, "true", None):
        with pytest.raises(TypeError, match="has no lease_s: nothing says that `due` claims"):
            worker(store, Sender(), unclaimed_store=not_true)
    barrier = asyncio.Event()

    async def slow(reminder):
        await barrier.wait()
        return SendOutcome(True)
    senders = [Sender(slow), Sender(slow)]
    passes = [asyncio.create_task(worker(store, s, unclaimed_store=True, max_send_s=None).tick())
              for s in senders]
    await asyncio.sleep(0)
    barrier.set()
    await asyncio.gather(*passes)
    assert senders[0].sent == senders[1].sent == ["r1"], "sent twice: this is what the option accepts"


@pytest.mark.parametrize("missing", ["mark_abandoned", "note_doubt", "mark_rehearsed", "get", "release"])
def test_a_store_that_cannot_say_how_a_row_ended_or_stands_is_refused(missing):
    store = InMemoryReminderStore()
    setattr(store, missing, None)
    with pytest.raises(TypeError, match=f"has no {missing}"):
        worker(store, Sender())


def test_an_option_asks_the_store_only_for_what_it_uses():
    store = InMemoryReminderStore()
    store.mark_rehearsed = None
    worker(store, Sender(), rehearsal_as_delivered=True)
    store.note_doubt = store.release = None
    worker(store, Sender(), rehearsal_as_delivered=True, unclaimed_store=True)
    store.mark_abandoned = None
    with pytest.raises(TypeError, match="has no mark_abandoned"):
        worker(store, Sender(), rehearsal_as_delivered=True, unclaimed_store=True)


@pytest.mark.parametrize("over", [
    {"max_send_s": None}, {"max_send_s": 0}, {"max_send_s": float("nan")},
    {"max_send_s": 120.0}, {"max_attempts": 0}, {"max_attempts": float("inf")}, {"max_attempts": None},
    {"stop_grace_s": -1}, {"stop_grace_s": float("inf")}, {"settle_grace_s": -1}, {"settle_grace_s": None},
    {"hook_timeout_s": 0}, {"hook_timeout_s": None}, {"hook_timeout_s": float("inf")}, {"unsettled_memory": -1}, {"unsettled_memory": 1.5},
], ids=lambda o: "-".join(f"{k}={v}" for k, v in o.items()))
def test_a_number_that_would_mean_no_limit_is_refused(over):
    with pytest.raises(ValueError):
        worker(InMemoryReminderStore(lease_s=120), Sender(), **over)


# ── told twice: a slow batch ─────────────────────────────────────────────────────────────

class Clock:
    t = 0.0

    def __call__(self) -> float:
        return self.t


async def test_no_send_is_started_that_the_claim_could_not_outlast(caplog):
    clock = Clock()
    store = await filled(*[row(f"r{i}") for i in range(5)], store=InMemoryReminderStore(lease_s=30, clock=clock))

    def takes_ten(reminder):
        clock.t += 10
        return SendOutcome(True)
    first, second = Sender(takes_ten), Sender()
    assert await worker(store, first, clock=clock, max_send_s=10).tick() == 2
    assert "event=reminder_claim_expired left=3" in caplog.text
    clock.t += 30
    assert await worker(store, second, clock=clock, max_send_s=11).tick() == 3
    assert max(Counter(first.sent + second.sent).values()) == 1


async def test_the_time_the_claim_took_to_answer_is_time_the_claim_has_lost(caplog):
    """The lease runs from inside ``due``. Read after it, the clock would promise what is already gone,
    and the send would outlast the claim."""
    clock = Clock()

    class Slowly(InMemoryReminderStore):
        async def due(self, now):
            claimed = await super().due(now)
            clock.t += 21
            return claimed
    store, sender = await filled(store=Slowly(lease_s=30, clock=clock)), Sender()
    assert await worker(store, sender, clock=clock, max_send_s=10).tick() == 0
    assert sender.sent == [] and "event=reminder_claim_expired left=1" in caplog.text
    store, sender = await filled(store=Slowly(lease_s=30, clock=clock)), Sender()
    assert await worker(store, sender, clock=clock, max_send_s=8).tick() == 1, "8 seconds still fit"


async def test_a_send_that_hangs_is_cut_and_counts_as_no_answer(caplog):
    store, sender = await filled(row("a"), row("b")), Sender(lambda r: asyncio.sleep(60), SendOutcome(True))
    assert await asyncio.wait_for(worker(store, sender, max_send_s=0.02, max_attempts=1).tick(), 5) == 1
    assert await status(store, "a") == ("abandoned", "transport", 1)
    assert "event=reminder_send_failed id=a error=TimeoutError" in caplog.text


# ── told twice: a restart ────────────────────────────────────────────────────────────────

async def _cancel_in_the_middle(**over):
    store, going = await filled(row("a"), row("b")), asyncio.Event()

    async def slow(reminder):
        going.set()
        await asyncio.sleep(0.05)
        return SendOutcome(True)
    sender, told = Sender(slow), []

    async def on_abandoned(*args):
        told.append(args)
    task = asyncio.create_task(worker(store, sender, on_abandoned=on_abandoned, **over).tick())
    await going.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert told == []
    return store, sender


async def test_a_cancellation_lets_the_reminder_in_course_finish_and_starts_no_other():
    store, sender = await _cancel_in_the_middle()
    assert sender.sent == ["a"] and (await status(store, "a"))[0] == "delivered"
    assert (await status(store, "b"))[0] == "pending"


@pytest.mark.parametrize("grace", [0, 0.001])
async def test_without_time_to_finish_it_is_cut_and_stays_queued(grace):
    store, sender = await _cancel_in_the_middle(stop_grace_s=grace)
    for _ in range(5):
        await asyncio.sleep(0)
    assert not _calls._LEFT, "the send itself was cut, and does not go on behind the stop"
    await asyncio.sleep(0.08)
    assert sender.sent == ["a"] and (await status(store, "a"))[0] == "pending"


class Slow(InMemoryReminderStore):
    """``mark_sent`` takes ``takes`` seconds, and says when it has begun."""

    def __init__(self, takes: float) -> None:
        super().__init__()
        self.takes, self.marking = takes, asyncio.Event()

    async def mark_sent(self, reminder_id, due_at):
        self.marking.set()
        await asyncio.sleep(self.takes)
        return await super().mark_sent(reminder_id, due_at)


@pytest.mark.parametrize("stopped", ["during the send", "during the settle"])
async def test_what_was_sent_has_its_own_time_to_be_settled_when_a_stop_comes(stopped):
    """The settle takes longer than the send was given. It is not cut: that would send it again."""
    store, going, answer = await filled(store=Slow(0.3)), asyncio.Event(), asyncio.Event()

    async def slow(reminder):
        going.set()
        await answer.wait()
        return SendOutcome(True)
    task = asyncio.create_task(worker(store, Sender(slow), stop_grace_s=0.1, settle_grace_s=30).tick())
    await going.wait()
    if stopped == "during the settle":
        answer.set()
        await store.marking.wait()
    task.cancel()
    await asyncio.sleep(0)
    answer.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await status(store))[0] == "delivered"


@pytest.mark.parametrize("own, cut", [(30, False), (0.02, True), (0, True)])
async def test_the_time_to_settle_does_not_come_from_the_time_to_send_and_it_ends(own, cut, caplog):
    store, sender = await filled(store=Slow(0.3)), Sender()
    task = asyncio.create_task(worker(store, sender, stop_grace_s=0, settle_grace_s=own).tick())
    await store.marking.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    await asyncio.sleep(0)
    assert (await status(store))[0] == ("pending" if cut else "delivered")
    assert ("event=reminder_unsettled id=r1 tenant=acme error=CancelledError" in caplog.text) is cut


async def test_a_cancelled_pass_calls_nobody_on_its_way_out():
    store, going, told = await filled(row("a"), row("b")), asyncio.Event(), []

    async def slow(reminder):
        going.set()
        await asyncio.sleep(60)

    async def on_abandoned(*args):
        told.append(args)
    sender = Sender(SendOutcome(False, "transport", permanent=True), slow)
    task = asyncio.create_task(worker(store, sender, on_abandoned=on_abandoned, stop_grace_s=0).tick())
    await going.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await status(store, "a"))[0] == "abandoned" and told == []


async def test_a_second_cancellation_does_not_wait():
    store, going = await filled(), asyncio.Event()

    async def slow(reminder):
        going.set()
        await asyncio.sleep(60)
    task = asyncio.create_task(worker(store, Sender(slow), stop_grace_s=60).tick())
    await going.wait()
    task.cancel()
    await asyncio.sleep(0.01)
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)


# ── told twice: the store fails after the send ───────────────────────────────────────────

class Flaky(InMemoryReminderStore):
    """``mark_sent`` fails while ``down``; the claim is dropped, as when its lease ends."""

    down = True

    async def mark_sent(self, reminder_id, due_at):
        if self.down:
            self._claims.clear()
            raise ConnectionError("the database is away")
        return await super().mark_sent(reminder_id, due_at)


async def test_a_message_that_left_and_could_not_be_settled_is_settled_and_not_sent_again():
    store, sender, counted = await filled(store=Flaky()), Sender(), []

    async def on_sent(reminder):
        counted.append(reminder.reminder_id)
        return True
    w = worker(store, sender, on_sent=on_sent)
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await w.tick()
    store.down = False
    assert await w.tick() == 0
    assert sender.sent == counted == ["r1"] and (await status(store))[0] == "delivered"
    await store.add(row("r1", due=NOON))
    assert w._unsettled == {}, "and it is forgotten"


@pytest.mark.parametrize("memory, times", [(1000, 1), (0, 3)], ids=["remembered", "no memory"])
async def test_a_message_given_up_on_for_good_is_not_sent_again_when_that_could_not_be_written(memory, times):
    """It may have arrived. The next claims only write the end of the row, and whoever asked is told once."""
    class Away(InMemoryReminderStore):
        down = True

        async def mark_abandoned(self, *args):
            if self.down:
                self._claims.clear()
                raise ConnectionError("the database is away")
            return await super().mark_abandoned(*args)
    lost = SendOutcome(False, "transport", permanent=True, reason="answer_lost")
    store, sender = await filled(store=Away()), Sender(lost)
    w = worker(store, sender, unsettled_memory=memory)
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await w.tick()
    assert sender.told == []
    store.down = False
    assert await w.tick() == 0 and await status(store) == ("abandoned", "transport", 0)
    assert sender.sent == ["r1"] * times and sender.told == [("r1", "answer_lost")]
    assert w._unsettled == {}, "and it is forgotten"


async def test_the_memory_is_bounded_and_zero_is_none():
    for size, again in ((1, ["a", "b", "a"]), (0, ["a", "b", "a", "b"])):
        store, sender = await filled(row("a"), row("b"), store=Flaky()), Sender()
        w = worker(store, sender, unsettled_memory=size)
        for rid in ("a", "b"):
            keep = store._by_id.pop("b" if rid == "a" else "a")
            with pytest.raises(ConnectionError):
                await w.tick()
            store._by_id[keep.reminder_id] = keep
        store.down = False
        store._by_id = dict(sorted(store._by_id.items()))
        await w.tick()
        assert sender.sent == again


WRITES = ("mark_sent", "mark_abandoned", "bump_attempt")


def _failing_on(poisoned, calls=WRITES, *, slow=0.0):
    """A store that never manages these calls for these rows, and says so after ``slow`` seconds."""
    def failing(name):
        async def call(self, reminder_id, *args):
            if reminder_id in poisoned:
                await asyncio.sleep(slow)
                raise ConnectionError()
            return await getattr(InMemoryReminderStore, name)(self, reminder_id, *args)
        return call
    return type("Poisoned", (InMemoryReminderStore,), {name: failing(name) for name in calls})


def test_rows_that_cannot_be_written_delay_nobody_else_beyond_a_tick(caplog):
    """The property over 200 seeded stores. ONE poisoned row: every other row goes out in the very pass that
    claims it. Several: three more of them are known after each pass, and the others are behind none."""
    several = 0
    for seed in range(200):
        r = random.Random(seed)
        n, k = r.randint(2, 25), r.choice([1, 1, 2, 5, 9])
        ids = [f"r{i}" for i in range(n)]
        bad = set(r.sample(ids, min(k, n - 1)))
        calls = r.choice([WRITES, ("get",), ("mark_sent",), (*WRITES, "get", "release")])
        caplog.clear()

        async def one():
            clock = asyncio.get_running_loop().time
            store = await filled(*[row(i, tenant=f"t{r.randint(0, 3)}") for i in ids],
                                 store=_failing_on(bad, calls, slow=r.choice([0, 2]))(lease_s=300, clock=clock))
            sender = Sender(*[r.choice([SendOutcome(True), SendOutcome(True), FAIL]) for _ in range(9 * n)])
            w = worker(store, sender, clock=clock, max_attempts=1, max_send_s=100)
            passes = 0
            while passes < 20 and not all(store._by_id[i].sent for i in ids if i not in bad):
                passes += 1
                with contextlib.suppress(ConnectionError):
                    await w.tick()
                await asyncio.sleep(1)
            assert passes <= 1 + len(bad) // 3, (seed, passes, len(bad))
            await store.add(row("new"))                 # and what comes later is not behind them either
            while not store._by_id["new"].sent and passes < 30:
                passes += 1
                with contextlib.suppress(ConnectionError):
                    await w.tick()
                await asyncio.sleep(1)
            assert passes <= 2 + len(bad) // 3, (seed, passes, len(bad))
            assert set(Counter(i for i in sender.sent if i not in bad).values()) == {1}, seed
            return passes
        several += virtual_time.run(one()) > 1
        named = {m.getMessage().split()[1][3:] for m in caplog.records
                 if "event=reminder_store_failed" in m.getMessage() and m.levelno == logging.ERROR}
        assert named <= bad and (named or calls == ("mark_sent",)), seed
    assert several > 20, "some of them needed the second pass"


def test_when_the_store_writes_nothing_at_all_a_pass_sends_three_and_stops():
    async def one(readable):
        ids = [f"r{i}" for i in range(12)]
        store = await filled(*map(row, ids), store=_failing_on(ids, (*WRITES, "release", *([] if readable else ["get"])))())
        sender = Sender()
        with pytest.raises(ConnectionError):
            await worker(store, sender).tick()
        return sender.sent
    assert virtual_time.run(one(True)) == ["r0", "r1", "r2"], "and those three are remembered as sent"
    assert virtual_time.run(one(False)) == [], "with nothing to be read, nothing is sent"


async def test_what_the_worker_remembers_of_changed_and_failing_rows_is_bounded(monkeypatch):
    monkeypatch.setattr("cogno_sync.jobs.worker._REMEMBERED", 2)

    class Half(InMemoryReminderStore):
        async def due(self, now):
            return [replace(r, location="") for r in await super().due(now)]
    w = worker(await filled(*[row(f"r{i}", location="the garden") for i in range(6)], store=Half()), Sender())
    await w.tick()
    assert len(w._changed) == 2
    ids = [f"r{i}" for i in range(6)]
    w = worker(await filled(*map(row, ids), store=_failing_on(ids)()), Sender())
    with pytest.raises(ConnectionError):
        await w.tick()
    assert len(w._failing) == 2


async def test_rows_nobody_got_to_are_not_given_back_after_the_claim_ended():
    clock, released = Clock(), []

    class Slow(_failing_on({"r0", "r1", "r2"})):
        async def mark_sent(self, *args):
            clock.t += 5 if args[0] != "r2" else 200
            return await super().mark_sent(*args)

        async def release(self, *args):
            released.append(args)
    store = await filled(*[row(f"r{i}") for i in range(6)], store=Slow(clock=clock))
    with pytest.raises(ConnectionError):
        await worker(store, Sender(), clock=clock).tick()
    assert released == [], "by then they may be another worker's"


async def test_a_row_that_can_be_written_again_takes_its_place_again():
    bad = {"a"}
    store, sender = await filled(row("a"), row("b"), store=_failing_on(bad)()), Sender(FAIL)
    w = worker(store, sender, max_attempts=9)
    with pytest.raises(ConnectionError):
        await w.tick()
    store._claims.clear()
    bad.clear()
    for _ in range(2):
        await w.tick()
    assert sender.sent == ["a", "b", "b", "a", "a", "b"]


async def test_a_settle_that_is_cut_leaves_the_row_known_as_sent():
    class Hangs(InMemoryReminderStore):
        hang = True

        async def mark_sent(self, reminder_id, due_at):
            if self.hang:
                self._claims.clear()
                await asyncio.Event().wait()
            return await super().mark_sent(reminder_id, due_at)
    store, sender = await filled(store=Hangs()), Sender()
    w = worker(store, sender, stop_grace_s=0.01)
    task = asyncio.create_task(w.tick())
    await asyncio.sleep(0.02)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.01)
    store.hang = False
    assert await w.tick() == 0 and sender.sent == ["r1"] and (await status(store))[0] == "delivered"


async def test_a_moved_row_is_a_new_message_even_if_the_old_one_was_not_settled():
    store, sender = await filled(store=Flaky()), Sender()
    w = worker(store, sender)
    with pytest.raises(ConnectionError):
        await w.tick()
    store.down = False
    await store.add(row(due=NOON - timedelta(minutes=5)))
    assert await w.tick() == 1 and sender.sent == ["r1", "r1"]


MAYBE_THERE = SendOutcome(False, "transport", permanent=True, reason="answer_lost")


async def _given_up_on_and_not_written(*rids, answer=MAYBE_THERE, **over):
    """A worker that gave these rows up while the store could not write it. The store can now."""
    stuck = set(rids)
    store = await filled(*map(row, rids), store=_failing_on(stuck, ("mark_abandoned",))())
    sender = Sender(answer)
    w = worker(store, sender, **over)
    with pytest.raises(ConnectionError):
        await w.tick()
    stuck.clear()
    store._claims.clear()
    return store, sender, w


@pytest.mark.parametrize("over, again", [({}, []), ({"unsettled_memory": 1}, ["a"]),
                                         ({"unsettled_memory": 0}, ["a", "b"])], ids=["the default", "one", "none"])
async def test_what_was_given_up_on_is_remembered_within_the_same_bound(over, again):
    """Past the bound the oldest is forgotten, and goes out again. Nobody has to ask for the memory."""
    store, sender, w = await _given_up_on_and_not_written("a", "b", **over)
    assert len(w._unsettled) == 2 - len(again)
    assert await w.tick() == 0 and sender.sent == ["a", "b", *again]
    assert w._unsettled == {} and {(await status(store, r))[0] for r in "ab"} == {"abandoned"}


async def test_it_holds_back_that_message_and_no_other_one_to_the_same_person():
    """Another reminder goes out in the very pass that only writes the first; and so does the first, moved."""
    store, sender, w = await _given_up_on_and_not_written("r1")
    sender.script = [SendOutcome(True)]
    await store.add(row("r2"))
    assert await w.tick() == 1 and sender.sent == ["r1", "r2"] and (await status(store))[0] == "abandoned"
    store, sender, w = await _given_up_on_and_not_written("r1")
    sender.script = [SendOutcome(True)]
    await store.add(row("r1", due=NOON - timedelta(minutes=5)))
    assert await w.tick() == 1 and sender.sent == ["r1", "r1"] and sender.told == []


async def test_a_failure_that_was_not_for_good_is_not_held_back_even_at_its_limit():
    """Nobody said that it may have arrived: it is tried once more, and that may be the try that delivers it."""
    store, sender, w = await _given_up_on_and_not_written("r1", answer=FAIL, max_attempts=1)
    sender.script = [SendOutcome(True)]
    assert await w.tick() == 1 and sender.sent == ["r1", "r1"] and (await status(store))[0] == "delivered"


async def test_a_give_up_whose_write_is_cut_by_a_stop_is_remembered_too():
    writing = asyncio.Event()

    class Hangs(InMemoryReminderStore):
        hang = True

        async def mark_abandoned(self, *args):
            if self.hang:
                self._claims.clear()
                writing.set()
                await asyncio.Event().wait()
            return await super().mark_abandoned(*args)
    store, sender = await filled(store=Hangs()), Sender(MAYBE_THERE)
    w = worker(store, sender, settle_grace_s=0.01)
    task = asyncio.create_task(w.tick())
    await asyncio.wait_for(writing.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.01)
    store.hang = False
    assert await w.tick() == 0 and sender.sent == ["r1"] and (await status(store))[0] == "abandoned"


async def test_a_give_up_recorded_later_tells_how_late_the_reminder_was():
    """The pass that only writes it hands over the row as the store has it, and a store keeps no ``late_s``."""
    told = []

    class Copies(InMemoryReminderStore):       # as a database does: what the worker wrote on a row is not there
        down = True

        async def due(self, now):
            return [replace(r, late_s=0.0) for r in await super().due(now)]

        async def get(self, *args):
            return replace(await super().get(*args), late_s=0.0)

        async def mark_abandoned(self, *args):
            if self.down:
                self._claims.clear()
                raise ConnectionError("the database is away")
            return await super().mark_abandoned(*args)

    class Tells(Sender):
        async def on_abandoned_row(self, reminder, reason):
            told.append((reminder.reminder_id, reason, reminder.late_s))
    store, sender = await filled(store=Copies()), Tells(MAYBE_THERE)
    w = worker(store, sender)
    with pytest.raises(ConnectionError):
        await w.tick(NOON + timedelta(seconds=120))
    store.down = False
    assert await w.tick(NOON + timedelta(seconds=300)) == 0 and sender.sent == ["r1"]
    assert told == [("r1", "answer_lost", 300.0)]


async def test_a_worker_that_did_not_give_it_up_does_not_know_and_sends_it_again():
    """The fourth way the module names: another process, or this one after a restart."""
    store, sender, _gave_up = await _given_up_on_and_not_written("r1")
    assert await worker(store, sender).tick() == 0 and sender.sent == ["r1", "r1"]
    assert await status(store) == ("abandoned", "transport", 0) and sender.told == [("r1", "answer_lost")]


# ── told twice: the ways that are left ───────────────────────────────────────────────────

@pytest.mark.parametrize("way", ["the answer is lost", "a stop cuts the send", "the settle fails", "the settle is late"])
async def test_a_reminder_arrives_twice_in_the_ways_the_module_names(way, caplog):
    """What :mod:`cogno_sync.jobs.worker` says it cannot close, so that nobody reads it as closed. The
    sixth is the next test, and a process that dies the last one of this file."""
    clock, arrived, twice = Clock(), [], []

    class Store(InMemoryReminderStore):
        async def mark_sent(self, reminder_id, due_at):
            if not twice and way == "the settle fails":
                raise ConnectionError()
            if not twice and way == "the settle is late":
                clock.t += 31
                await second()
            return await super().mark_sent(reminder_id, due_at)
    store = await filled(store=Store(lease_s=30, clock=clock))

    async def arrives(reminder):
        arrived.append(reminder.reminder_id)
        if not twice and way in ("the answer is lost", "a stop cuts the send"):
            await asyncio.sleep(60)
        return SendOutcome(True)

    async def second():
        twice.append(True)
        await worker(store, Sender(arrives), clock=clock).tick()
    first = asyncio.create_task(worker(
        store, Sender(arrives), clock=clock, stop_grace_s=0.01,
        max_send_s=0.02 if way == "the answer is lost" else 5).tick())
    await asyncio.sleep(0)
    if way == "a stop cuts the send":
        while not arrived:
            await asyncio.sleep(0)
        first.cancel()
    await asyncio.wait({first})
    clock.t += 31                                           # its claim ends, and another worker comes
    if not twice:
        await second()
    assert arrived == ["r1", "r1"] and (await status(store))[0] == "delivered"
    assert ("event=reminder_unsettled" in caplog.text) is (way == "the settle fails")


async def test_a_failed_try_that_is_written_late_ends_the_claim_of_another_worker():
    """The sixth way: worker A's ``bump_attempt`` lands while B is sending the row, and C is handed it too. The
    store in memory does not know who claimed."""
    clock, arrived, others = Clock(), [], []

    class Store(InMemoryReminderStore):
        async def bump_attempt(self, reminder_id, due_at):
            clock.t += 31                                   # A's claim ends before its write lands
            others.append(asyncio.create_task(worker(self, Sender(slow), clock=clock).tick()))
            while not arrived:
                await asyncio.sleep(0)
            return await super().bump_attempt(reminder_id, due_at)

    async def slow(reminder):
        arrived.append(reminder.reminder_id)
        await asyncio.sleep(0.02)
        return SendOutcome(True)
    store = await filled(store=Store(lease_s=30, clock=clock))
    await worker(store, Sender(FAIL), clock=clock).tick()
    await worker(store, Sender(slow), clock=clock).tick()
    await asyncio.wait(others)
    assert arrived == ["r1", "r1"]


# ── told twice: what runs after the send, and a store that repeats itself ────────────────

async def test_a_meter_that_fails_does_not_send_it_again(caplog):
    async def on_sent(reminder):
        raise RuntimeError("ana-id")
    store, sender = await filled(), Sender()
    w = worker(store, sender, on_sent=on_sent)
    assert [await w.tick(), await w.tick()] == [1, 0] and sender.sent == ["r1"]
    assert "event=reminder_on_sent_failed id=r1 error=RuntimeError" in caplog.text and "ana-id" not in caplog.text


@pytest.mark.parametrize("deaf", [False, True], ids=["hangs", "and ignores its cut"])
@pytest.mark.parametrize("hook, line", [
    ("on_sent", "event=reminder_on_sent_failed id=r1 error=TimeoutError"),
    ("on_abandoned_row", "event=reminder_abandon_notice_row_failed id=r2 error=TimeoutError"),
    ("on_abandoned", "event=reminder_abandon_notice_failed tenant=acme error=TimeoutError"),
])
async def test_a_hook_that_hangs_costs_its_own_reminder_and_not_the_queue(hook, line, deaf, caplog, monkeypatch):
    monkeypatch.setattr(_calls, "CUT_S", 0.01)
    bad, heard, over = SendOutcome(False, "transport", permanent=True), [], asyncio.Event()

    async def hangs_once(*args):
        first = args[0] if isinstance(args[0], str) else args[0].reminder_id
        heard.append(first)
        while first in ("r1", "r2", "acme") and not over.is_set():
            try:
                await over.wait()
            except asyncio.CancelledError:
                if not deaf:
                    raise
    rows = [row("r1"), row("r2"), row("r3"), row("r4", tenant="globex")]
    store, sender = await filled(*rows), Sender(SendOutcome(True), bad, SendOutcome(True), bad)
    hooks = {}
    if hook == "on_abandoned_row":
        sender.on_abandoned_row = hangs_once
    else:
        hooks[hook] = hangs_once
    try:
        assert await asyncio.wait_for(worker(store, sender, hook_timeout_s=0.02, **hooks).tick(), 5) == 2
    finally:
        over.set()
    assert [(await status(store, r.reminder_id, r.tenant_id))[0] for r in rows] == \
        ["delivered", "abandoned", "delivered", "abandoned"]
    assert heard == {"on_sent": ["r1", "r3"], "on_abandoned_row": ["r2", "r4"],
                     "on_abandoned": ["acme", "globex"]}[hook]
    assert [r.getMessage() for r in caplog.records if "_failed" in r.getMessage()] == [line]


def test_what_ignores_its_cut_is_counted_said_and_bounded(caplog):
    """The property over 40 seeded days: a hook has at most 8 calls running behind the worker, each one was
    announced with the count, and no reminder waits for them."""
    refused = 0
    for seed in range(40):
        r = random.Random(seed)
        n, deaf = r.randint(1, 40), r.choice([0.2, 0.6, 1.0])
        caplog.clear()

        async def day():
            running, most, kept = Counter(), Counter(), Counter()

            def hears(name):
                async def call(*args):
                    if r.random() > deaf:
                        return True
                    running[name] += 1
                    most[name] = max(most[name], running[name])
                    until = asyncio.get_running_loop().time() + r.uniform(5, 4000)
                    kept[name] += 1
                    while asyncio.get_running_loop().time() < until:
                        with contextlib.suppress(asyncio.CancelledError):
                            await asyncio.sleep(5)
                    running[name] -= 1
                return call
            store = await filled(*[row(f"r{i}", tenant=f"t{i % 5}") for i in range(n)])
            sender = Sender(*[SendOutcome(True) if r.random() < 0.5 else
                              SendOutcome(False, "transport", permanent=True) for _ in range(n)])
            sender.on_abandoned_row = hears("row")
            w = worker(store, sender, on_sent=hears("sent"), on_abandoned=hears("tenant"), hook_timeout_s=1,
                       clock=asyncio.get_running_loop().time)
            for _ in range(20):
                await w.tick()
                await asyncio.sleep(130)
            assert len(sender.sent) == n and all(x.sent for x in store._by_id.values()), seed
            assert max(most.values(), default=0) <= _calls.MAX_LEFT == 8, (seed, most)
            await asyncio.sleep(5000)
            assert not _calls._LEFT, "and each is let go when it ends"
            return sum(kept.values())
        kept = virtual_time.run(day())
        said = [m.getMessage() for m in caplog.records if "event=reminder_call_left_behind" in m.getMessage()]
        assert len(said) == kept and (not said or "same=1 all=1 " in said[0]), seed
        refused += caplog.text.count("error=TooManyLeft")
    assert refused > 50, "the bound was reached"


async def test_a_row_that_is_terminal_repeated_or_nobodys_is_not_sent(caplog):
    class Repeats(InMemoryReminderStore):
        async def due(self, now):
            return [row("a"), row("a"), row("b", status="delivered"), row("c", tenant=""), row("a", tenant="globex")]

        async def get(self, reminder_id, tenant_id):
            return row(reminder_id, tenant=tenant_id)
    sender = Sender()
    await worker(Repeats(), sender).tick()
    assert sender.sent == ["a", "a"], "the same id in two tenants is two rows"
    assert [r.message.split()[2] for r in caplog.records if "event=reminder_refused" in r.message] == \
        ["reason=repeated", "reason=terminal", "reason=no_tenant"]


# ── rehearsals ───────────────────────────────────────────────────────────────────────────

async def test_a_rehearsing_tenant_receives_nothing_and_the_row_says_so(caplog):
    caplog.set_level(logging.INFO)
    task_row = row("t", kind=rem.KIND_SCHEDULED_TASK)
    store, sender, counted = await filled(row(), row("x", tenant="globex"), task_row), Sender(), []

    async def on_sent(reminder):
        counted.append(reminder.reminder_id)
    w = worker(store, sender, rehearsal_tenants=lambda: ["acme"], on_sent=on_sent)
    assert await w.tick() == 1 and sender.sent == counted == ["x"]
    assert (await status(store))[0] == (await status(store, "t"))[0] == "rehearsed"
    assert "event=reminder_sunk reminder_id=r1 tenant=acme to_sha=- chars=14" in caplog.text

    store, sender = await filled(row(), row("t", kind=rem.KIND_SCHEDULED_TASK)), Sender()
    await worker(store, sender, rehearsal_tenants=lambda: {"acme"},
                 rehearse_except={rem.KIND_SCHEDULED_TASK}).tick()
    assert sender.sent == ["t"], "a kind whose sender rehearses on its own is handed to it"


@pytest.mark.parametrize("answer", [None, "acme-and-more", b"acme", RuntimeError()], ids=["none", "text", "bytes", "raises"])
async def test_when_nobody_can_say_who_rehearses_nothing_is_claimed_or_sent(answer):
    def tenants():
        if isinstance(answer, Exception):
            raise answer
        return answer
    store, sender = await filled(), Sender()
    with pytest.raises((TypeError, RuntimeError)):
        await worker(store, sender, rehearsal_tenants=tenants).tick()
    assert sender.sent == [] and len(await store.due(NOON)) == 1


async def test_a_rehearsal_reads_as_delivered_only_when_asked_to():
    for options, end, count in (({}, "rehearsed", 0), ({"rehearsal_as_delivered": 1}, "rehearsed", 0),
                                ({"rehearsal_as_delivered": True}, "delivered", 1)):
        store = await filled()
        assert await worker(store, Sender(), rehearsal_tenants=lambda: {"acme"}, **options).tick() == count
        assert (await status(store))[0] == end
        store = await filled()
        assert await worker(store, LoggingReminderSender(), **options).tick() == count
        assert (await status(store))[0] == end


async def test_a_rehearsal_does_not_land_on_a_row_that_moved_nor_on_one_the_sender_settled(caplog):
    def moves(reminder):
        reminder.due_at = NOON + timedelta(hours=1)
        return SendOutcome(True, rehearsed=True)
    store = await filled()
    assert await worker(store, Sender(moves)).tick() == 0
    assert (await status(store))[0] == "pending" and "event=reminder_settle_refused" in caplog.text
    store = await filled()
    assert await worker(store, Sender(SendOutcome(False, rehearsed=True, self_settled=True))).tick() == 0
    assert (await status(store))[0] == "pending"


async def test_a_give_up_that_was_not_written_is_told_to_nobody():
    def delivered_elsewhere(reminder):
        reminder.sent, reminder.status = True, "delivered"
        return SendOutcome(False, "transport", permanent=True)
    store, sender, told = await filled(), Sender(delivered_elsewhere), []

    async def on_abandoned(*args):
        told.append(args)
    await worker(store, sender, on_abandoned=on_abandoned).tick()
    assert sender.told == told == [] and (await status(store))[0] == "delivered"


async def test_a_pass_that_breaks_still_tells_what_it_had_given_up_on():
    class Breaks(InMemoryReminderStore):
        async def bump_attempt(self, *args):
            raise ConnectionError()
    told = []

    async def on_abandoned(*args):
        told.append(args)
    store = await filled(row("a"), row("b"), store=Breaks())
    sender = Sender(SendOutcome(False, "transport", permanent=True), FAIL)
    with pytest.raises(ConnectionError):
        await worker(store, sender, on_abandoned=on_abandoned).tick()
    assert told == [("acme", {"transport": 1})]


# ── the loop ─────────────────────────────────────────────────────────────────────────────

async def test_a_pass_that_raises_does_not_end_the_loop_nor_does_a_watcher(caplog):
    class Fails(ReminderWorker):
        passes = 0

        async def tick(self, now=None):
            self.passes += 1
            if self.passes == 2:
                raise RuntimeError("ana-id")
            return 0
    w, heard = Fails(InMemoryReminderStore(), Sender(), now_fn=lambda: NOON, max_attempts=1, max_send_s=1), []

    def on_tick(error):
        heard.append(type(error).__name__)
        raise ValueError("ana-id")
    await asyncio.wait_for(w.run(interval_s=0, stop=lambda: w.passes >= 4, on_tick=on_tick), 5)
    assert heard == ["NoneType", "RuntimeError", "NoneType", "NoneType"]
    assert caplog.text.count("event=reminder_tick_failed error=RuntimeError") == 1
    assert caplog.text.count("event=reminder_tick_hook_failed error=ValueError") == 4 and "ana-id" not in caplog.text
    w.passes = 0
    await asyncio.wait_for(w.run(interval_s=0, stop=lambda: w.passes >= 1), 5)
    with pytest.raises(ValueError, match="interval_s"):
        await w.run(interval_s=float("nan"))


async def _loop_until(w, done, **kw):
    """The loop, until ``done()``; it is then stopped, and must still have been running."""
    task = asyncio.create_task(w.run(interval_s=0, **kw))
    for _ in range(500):
        if done() or task.done():
            break
        await asyncio.sleep(0.001)
    assert not task.done(), "the loop ended and nobody had stopped it"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def _cancels_itself(*args, **kwargs):
    raise asyncio.CancelledError()


async def _cancels_itself_later(*args, **kwargs):
    await asyncio.sleep(0)
    raise asyncio.CancelledError()


@pytest.mark.parametrize("cancels", [_cancels_itself, _cancels_itself_later], ids=["called", "awaited"])
@pytest.mark.parametrize("method", ["send", "send_outcome"])
async def test_a_sender_that_cancels_itself_fails_its_reminder_and_the_loop_goes_on(method, cancels, caplog):
    """It is not the stop of the worker, and it is not a reason for every other tenant to go without."""
    class Cancels:
        sent = []

        async def answer(self, reminder):
            if reminder.tenant_id == "acme":
                return await cancels()
            self.sent.append(reminder.reminder_id)
            return True if method == "send" else SendOutcome(True)
    setattr(Cancels, method, Cancels.answer)
    store = await filled(row("a"), row("b", tenant="globex"), row("c", tenant="initech"))
    w = worker(store, Cancels())
    await _loop_until(w, lambda: store._by_id["a"].sent)
    assert sorted(Cancels.sent) == ["b", "c"] and await status(store, "a") == ("abandoned", "other", 3)
    assert caplog.text.count("event=reminder_send_failed id=a error=CancelledInside") == 3
    assert "reminder_tick_failed" not in caplog.text


async def test_a_hook_that_cancels_itself_costs_neither_the_loop_nor_the_rows_behind_it(caplog):
    good, bad = SendOutcome(True), SendOutcome(False, "transport", permanent=True)
    store, sender = await filled(row("a"), row("b"), row("c")), Sender(good, bad, good)
    sender.on_abandoned_row = _cancels_itself_later
    passes = []

    def on_tick(error):
        passes.append(error)
        raise asyncio.CancelledError()
    w = worker(store, sender, on_sent=_cancels_itself_later, on_abandoned=_cancels_itself_later)
    await _loop_until(w, lambda: len(passes) > 2, on_tick=on_tick)
    assert [(await status(store, r))[0] for r in "abc"] == ["delivered", "abandoned", "delivered"]
    assert sender.sent == ["a", "b", "c"] and set(passes) == {None}
    said = Counter(r.getMessage().split()[0] for r in caplog.records)
    assert (said["event=reminder_on_sent_failed"], said["event=reminder_abandon_notice_row_failed"],
            said["event=reminder_abandon_notice_failed"]) == (2, 1, 1)
    assert said["event=reminder_tick_hook_failed"] == len(passes)


@pytest.mark.parametrize("call", ["due", "mark_sent", "bump_attempt"])
async def test_a_store_that_cancels_itself_fails_that_pass_and_not_the_loop(call, caplog):
    class Cancels(InMemoryReminderStore):
        left = 1

    async def once(self, *args):
        if self.left:
            self.left -= 1
            self._claims.clear()
            raise asyncio.CancelledError()
        return await getattr(InMemoryReminderStore, call)(self, *args)
    setattr(Cancels, call, once)
    store, counted = await filled(store=Cancels()), []

    async def on_sent(reminder):
        counted.append(reminder.reminder_id)
    sender = Sender(*([FAIL] if call == "bump_attempt" else []), SendOutcome(True))
    await _loop_until(worker(store, sender, on_sent=on_sent), lambda: store._by_id["r1"].sent)
    assert (await status(store))[0] == "delivered" and counted == ["r1"]
    assert sender.sent == ["r1"] * (2 if call == "bump_attempt" else 1), "one that left is not sent again"
    assert caplog.text.count("event=reminder_tick_failed error=CancelledInside") == 1


async def test_a_pass_never_ends_as_cancelled_when_nobody_cancelled_it():
    """For whoever calls ``tick`` from a loop of his own. What was given up on before it is still told."""
    class Cancels(InMemoryReminderStore):
        async def bump_attempt(self, *args):
            raise asyncio.CancelledError()
    told = []

    async def on_abandoned(*args):
        told.append(args)
    store = await filled(row("a"), row("b"), store=Cancels())
    sender = Sender(SendOutcome(False, "transport", permanent=True), FAIL)
    with pytest.raises(_calls.CancelledInside):
        await worker(store, sender, on_abandoned=on_abandoned).tick()
    assert told == [("acme", {"transport": 1})]


async def test_a_sender_that_ignores_its_cut_is_left_behind_and_does_not_hold_the_queue(monkeypatch, caplog):
    monkeypatch.setattr(_calls, "CUT_S", 0.02)
    clock = asyncio.get_running_loop().time
    until = clock() + 1.0

    async def deaf(reminder):
        while clock() < until:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(0.05)
    store, sender = await filled(row("a"), row("b")), Sender(deaf, SendOutcome(True))
    assert await worker(store, sender, max_send_s=0.02).tick() == 1
    assert clock() < until and len(_calls._LEFT) == 1, "the queue did not wait for it"
    assert "event=reminder_call_left_behind same=1 all=1" in caplog.text
    assert await status(store, "a") == ("pending", "", 1)
    until = 0.0
    await asyncio.sleep(0.1)
    assert not _calls._LEFT, "and it is let go when it ends"


async def test_a_send_that_answers_while_it_is_being_cut_has_answered():
    async def answers_late(reminder):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            return SendOutcome(True)            # the message was already on its way
    store, sender = await filled(), Sender(answers_late)
    assert await worker(store, sender, max_send_s=0.02).tick() == 1
    assert (await status(store))[0] == "delivered"


def test_a_store_that_never_answers_is_said_and_the_heartbeat_stops_claiming_health(tmp_path, monkeypatch, caplog):
    """The property over 25 seeded days: one call of the store goes mute for a while. The pass is said to be
    stuck once per two leases and no more, the beats agree with it, and what was due goes out after it."""
    monkeypatch.setenv(heartbeat.STATE_DIR_ENV, str(tmp_path))
    for seed in range(25):
        r = random.Random(seed)
        lease, mute = r.choice([30.0, 300.0]), r.choice(["due", "mark_sent", "bump_attempt"])
        silent_for = r.uniform(0, 20 * lease)
        if seed == 0:
            lease, silent_for = 300.0, 86_401.0
        caplog.clear()

        async def day():
            clock, silent = asyncio.get_running_loop().time, []

            async def slow(self, *args):
                if not silent:
                    silent.append((clock(), clock() + silent_for))
                    await asyncio.sleep(silent_for)
                return await getattr(InMemoryReminderStore, mute)(self, *args)
            store = type("Mute", (InMemoryReminderStore,), {mute: slow})(lease_s=lease, clock=clock)
            await filled(row("a"), row("b"), store=store)
            w = worker(store, Sender(*([FAIL] if mute == "bump_attempt" else []), SendOutcome(True)), clock=clock)
            loop = asyncio.create_task(w.run(interval_s=5))
            beat = heartbeat.Heartbeat("reminders", now=clock)
            while not silent or clock() < silent[0][1] + 3 * lease:
                await asyncio.sleep(lease / 3 + 0.01)
                beat.write()
                stuck = bool(silent) and silent[0][0] + 2 * lease < clock() < silent[0][1]
                assert heartbeat.is_stale(heartbeat.read_heartbeat("reminders"), now=clock(),
                                          stale_after_s=lease) is stuck, seed
            assert all(x.sent for x in store._by_id.values()), seed
            loop.cancel()
        virtual_time.run(day())
        lines = [m for m in caplog.records if "event=worker_pass_stuck name=reminders" in m.getMessage()]
        assert len(lines) == int(silent_for // (2 * lease)) and {m.levelname for m in lines} <= {"ERROR"}, seed
        if seed == 0:       # a whole day: it used to be a day with no line, and a heartbeat that said "alive"
            assert len(lines) == 144 and "times=144 waited_s=86400" in lines[-1].getMessage()


async def test_the_loop_sends_and_rests():
    store, sender = await filled(), Sender()
    task = asyncio.create_task(worker(store, sender).run(interval_s=30))
    await asyncio.sleep(0.05)
    assert sender.sent == ["r1"] and not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ── the contract, with two PROCESSES over one file ───────────────────────────────────────

SHARED = textwrap.dedent('''
    import asyncio, json, sqlite3, sys, time
    from datetime import datetime
    from cogno_sync.jobs.reminders import InMemoryReminderStore, Reminder
    from cogno_sync.jobs.worker import ReminderWorker
    db, out, claims, die_after = sys.argv[1], sys.argv[2], sys.argv[3] == "claims", int(sys.argv[4])
    NOON = datetime(2031, 5, 6, 12, 0)

    class Shared:
        """The port over a file two processes open. `claims` is what makes it one."""
        lease_s = 2.0
        def __init__(self):
            self.c = sqlite3.connect(db, isolation_level=None, timeout=20)
        async def due(self, now):
            t = time.time()
            self.c.execute("BEGIN IMMEDIATE")
            rows = self.c.execute("SELECT id, tenant FROM r WHERE NOT sent AND locked < ? LIMIT 10",
                                  (t,)).fetchall()
            if claims:
                self.c.executemany("UPDATE r SET locked = ? WHERE id = ?", [(t + self.lease_s, i) for i, _ in rows])
            self.c.execute("COMMIT")
            return [Reminder(i, tenant, NOON, "ana-id", "hi") for i, tenant in rows]
        async def mark_sent(self, rid, due_at):
            return self.c.execute("UPDATE r SET sent = 1 WHERE id = ?", (rid,)).rowcount > 0
        async def get(self, rid, tenant):
            found = self.c.execute("SELECT sent FROM r WHERE id = ? AND tenant = ?", (rid, tenant)).fetchone()
            return found and Reminder(rid, tenant, NOON, "ana-id", "hi", sent=bool(found[0]))
        async def bump_attempt(self, rid, due_at): return 1
        async def note_doubt(self, *a): return True
        async def release(self, *a): return True
        async def mark_abandoned(self, *a): return True
        async def mark_rehearsed(self, *a): return True

    sent = 0
    class Sender:
        async def send(self, r):
            global sent
            with open(out, "a") as f:
                f.write(json.dumps([r.tenant_id, r.reminder_id]) + "\\n")
            sent += 1
            if sent == die_after:
                import os; os._exit(9)              # between the send and the settle
            await asyncio.sleep(0.004)
            return True

    async def main():
        w = ReminderWorker(Shared(), Sender(), now_fn=lambda: NOON, max_attempts=3, max_send_s=0.5)
        print("ready", flush=True)
        sys.stdin.readline()                        # both start together
        until = time.time() + float(sys.argv[5])
        while time.time() < until:
            await w.tick()
            await asyncio.sleep(0.005)
    asyncio.run(main())
''')


def _two_processes(tmp_path: Path, mode: str, *, die_after: int = 0, run_s: float = 1.0) -> "Counter[str]":
    db, out = tmp_path / "queue.db", tmp_path / "sent.jsonl"
    with sqlite3.connect(db) as c:
        c.execute("CREATE TABLE r (id TEXT PRIMARY KEY, tenant TEXT, sent INTEGER, locked REAL)")
        c.executemany("INSERT INTO r VALUES (?, ?, 0, 0)", [(f"r{i}", f"t{i % 3}") for i in range(60)])
    script = tmp_path / "one_worker.py"
    script.write_text(SHARED)
    running = [subprocess.Popen([sys.executable, str(script), str(db), str(out), mode, str(die), str(run_s)],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
               for die in (die_after, 0)]
    for p in running:
        assert p.stdout.readline().strip() == "ready"
    for p in running:
        p.stdin.write("go\n")
        p.stdin.flush()
    codes = [p.wait(timeout=60) for p in running]
    for p in running:
        p.stdin.close()
        p.stdout.close()
    assert codes == [9 if die_after else 0, 0]
    lines = [json.loads(line) for line in out.read_text().splitlines()]
    assert all(tenant == f"t{int(rid[1:]) % 3}" for tenant, rid in lines), "each row for its own tenant"
    return Counter(rid for _, rid in lines)


def test_two_processes_over_one_store_send_every_row_once(tmp_path):
    sent = _two_processes(tmp_path, "claims")
    assert len(sent) == 60 and set(sent.values()) == {1}


def test_and_without_the_claim_they_do_not(tmp_path):
    """The control: the same two processes and the same file, with a ``due`` that only reads."""
    assert max(_two_processes(tmp_path, "reads").values()) > 1


def test_a_process_that_dies_loses_no_row_and_repeats_at_most_the_one_in_its_hands(tmp_path):
    sent = _two_processes(tmp_path, "claims", die_after=3, run_s=3.5)
    assert len(sent) == 60, "its claims expired, and the other process sent them"
    assert sorted(sent.values(), reverse=True)[:2] == [2, 1], "at least once: only the unsettled one repeats"
