"""The closed rule of a repeating task, its next hour on a wall clock, and the store of the tasks."""

from __future__ import annotations

import asyncio
import random
import textwrap
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import virtual_time
from cogno_sync.jobs import recurring as rec
from cogno_sync.jobs.recurring import (InMemoryScheduledTaskStore, ScheduledTask, ScheduledTaskStore, TaskRule,
                                       UnguardedScheduledTaskStore, draw_due, next_occurrence, parse_rule)
from cogno_sync.jobs.reminders import (KIND_SCHEDULED_TASK, InMemoryReminderStore, OwnedByAnotherTenant,
                                       Reminder, WallClock)
from cogno_sync.jobs.senders import ChannelReminderSender, SendOutcome
from cogno_sync.jobs.worker import ReminderWorker


def rule(text: str, **kw) -> TaskRule:
    parsed, why = parse_rule(text, **kw)
    assert parsed is not None and why == "", why
    return parsed


# ── the rule ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("text, canonical", [
    ("daily 06:45", "daily 06:45"),
    ("  DAILY   6:5 ", "daily 06:05"),
    ("weekly sun,tue,,tue 21:10", "weekly tue,sun 21:10"),
    ("monthly 31 00:00", "monthly 31 00:00"),
    ("daily 23:59 ~45", "daily 23:59 ~45"),
    ("daily 23:59 ~0", "daily 23:59"),
    ("daily 23:59 ~1", "daily 23:59 ~1"),
    ("monthly 1 06:45", "monthly 1 06:45"),
])
def test_a_rule_is_read_and_its_canonical_form_reads_back_equal(text, canonical):
    got = rule(text, max_jitter_min=45)
    assert got.canonical() == canonical
    assert rule(canonical, max_jitter_min=45) == got


@pytest.mark.parametrize("raw, code", [
    ("", "empty"), ("   ", "empty"), (None, "empty"), ("~5", "empty"),
    (42, "unknown_kind"), (b"daily 06:45", "unknown_kind"), ("hourly 06:45", "unknown_kind"),
    ("* * * * *", "unknown_kind"),
    ("daily", "wrong_shape"), ("daily 06:45 07:45", "wrong_shape"), ("weekly 06:45", "wrong_shape"),
    ("monthly 3", "wrong_shape"),
    ("daily 24:00", "bad_time"), ("daily 06:60", "bad_time"), ("daily 6am", "bad_time"), ("daily :", "bad_time"),
    ("daily -1:00", "bad_time"), ("daily \u00b2:00", "bad_time"), ("daily \u0668:00", "bad_time"),
    ("weekly mon,noday 06:45", "bad_weekday"), ("weekly , 06:45", "bad_weekday"),
    ("monthly 0 06:45", "bad_day_of_month"), ("monthly 32 06:45", "bad_day_of_month"),
    ("monthly \u00b3 06:45", "bad_day_of_month"),
    ("daily 06:45 ~46", "bad_window"), ("daily 06:45 ~-1", "bad_window"), ("daily 06:45 ~", "bad_window"),
    ("daily 06:45 ~\u00b2", "bad_window"),
    ("daily 06:45 " * 40, "too_long"), ("daily " + "9" * 5000, "too_long"),
], ids=repr)
def test_anything_outside_the_vocabulary_is_refused_with_a_code(raw, code):
    assert parse_rule(raw, max_jitter_min=45) == (None, code)
    assert code in rec.VALID_RULE_ERRORS


def test_the_edges_of_a_rule():
    assert rule("daily 06:45") == TaskRule("daily", 6, 45, (), 0, 0)
    assert rule("daily 06:45 ~1", max_jitter_min=1).jitter_min == 1
    assert rule("daily 06:45".ljust(200)) and parse_rule("daily 06:45".ljust(201)) == (None, "too_long")


def test_the_refusal_never_repeats_what_was_written():
    assert parse_rule("call-me-on-5550123 06:45") == (None, "unknown_kind")


@pytest.mark.parametrize("limit", [0, -5, None, True, "60", 60.0, float("inf")], ids=repr)
def test_a_window_is_refused_unless_a_whole_number_of_minutes_allows_it(limit):
    assert parse_rule("daily 06:45 ~1", max_jitter_min=limit) == (None, "window_not_allowed")
    assert parse_rule("daily 06:45 ~1") == (None, "window_not_allowed")


@pytest.mark.parametrize("text, after, expected", [
    ("daily 06:45", datetime(2031, 3, 4, 6, 44, 59), datetime(2031, 3, 4, 6, 45)),
    ("daily 06:45", datetime(2031, 3, 4, 6, 45), datetime(2031, 3, 5, 6, 45)),       # strictly after
    ("daily 06:45", datetime(2031, 12, 31, 9), datetime(2032, 1, 1, 6, 45)),
    ("weekly tue 06:45", datetime(2031, 3, 4, 6), datetime(2031, 3, 4, 6, 45)),      # a Tuesday
    ("weekly tue 06:45", datetime(2031, 3, 4, 7), datetime(2031, 3, 11, 6, 45)),
    ("weekly tue 06:45", datetime(2031, 3, 4, 6, 45), datetime(2031, 3, 11, 6, 45)),
    ("weekly mon,sat 06:45", datetime(2031, 3, 4, 7), datetime(2031, 3, 8, 6, 45)),
    ("monthly 20 06:45", datetime(2031, 3, 4), datetime(2031, 3, 20, 6, 45)),
    ("monthly 20 06:45", datetime(2031, 12, 20, 6, 45), datetime(2032, 1, 20, 6, 45)),
    ("monthly 31 06:45", datetime(2031, 4, 1), datetime(2031, 4, 30, 6, 45)),
    ("monthly 30 06:45", datetime(2031, 2, 1), datetime(2031, 2, 28, 6, 45)),
    ("monthly 30 06:45", datetime(2032, 2, 1), datetime(2032, 2, 29, 6, 45)),
    ("monthly 31 06:45", datetime(2031, 4, 30, 7), datetime(2031, 5, 31, 6, 45)),
])
def test_the_next_hour_is_strictly_after(text, after, expected):
    assert next_occurrence(rule(text), after) == expected


def test_a_chain_of_occurrences_keeps_its_hour():
    at, r = datetime(2031, 1, 30, 9, 30), rule("monthly 31 06:45")
    days = []
    for _ in range(4):
        at = next_occurrence(r, at)
        days.append((at.month, at.day, at.hour, at.minute))
    assert days == [(1, 31, 6, 45), (2, 28, 6, 45), (3, 31, 6, 45), (4, 30, 6, 45)]


def test_a_rule_that_was_not_parsed_fails_and_never_loops():
    with pytest.raises(ValueError, match="no weekday"):
        next_occurrence(TaskRule("weekly", 6, 45), datetime(2031, 1, 1))
    with pytest.raises(ValueError, match="unknown rule kind$"):
        next_occurrence(TaskRule("hourly", 6, 45), datetime(2031, 1, 1))


def test_the_drawn_minute_is_inside_the_window_and_a_rule_without_one_draws_nothing():
    planned = datetime(2031, 3, 4, 6, 45)
    drawn = {draw_due(rule("daily 06:45 ~3", max_jitter_min=3), planned, random.Random(i)) for i in range(80)}
    assert drawn == {planned + timedelta(minutes=m) for m in range(4)}, "both ends are drawn"
    narrow = {draw_due(rule("daily 06:45 ~1", max_jitter_min=1), planned, random.Random(i)) for i in range(40)}
    assert narrow == {planned, planned + timedelta(minutes=1)}
    assert draw_due(rule("daily 06:45"), planned, None) == planned


# ── the ids ──────────────────────────────────────────────────────────────────────────────

def test_the_ids_are_stable_and_frozen():
    """A stored row is found again by these exact strings: a change here loses every one of them."""
    r = rule("daily 06:45")
    assert rec.scheduled_task_id("acme", "ana", r, "self", "", " water the plants ") == "st_68daf65ea96dec63d19e7f02"
    assert rec.action_task_id("acme", "water", "garden") == "st_ee9038ba613940b736e68b60"
    assert rec.task_reminder_id("st_1") == "sched_task:st_1"


def test_every_field_makes_another_id_and_the_instruction_may_hold_anything():
    r = rule("daily 06:45")
    base = ("acme", "ana", r, "self", "t", "text")
    changed = [("globex", *base[1:]), (*base[:1], "bia", *base[2:]), (*base[:2], rule("daily 06:46"), *base[3:]),
               (*base[:3], "group", *base[4:]), (*base[:4], "u", "text"), (*base[:5], "other")]
    ids = {rec.scheduled_task_id(*args) for args in [base, *changed]}
    assert len(ids) == 7
    assert rec.scheduled_task_id(*base[:5], "a\x1fb \ud800").startswith("st_")
    assert rec.scheduled_task_id(*base[:5], None) == rec.scheduled_task_id(*base[:5], "")


def test_one_tenant_cannot_write_the_id_of_another():
    r = rule("daily 06:45")
    for args in [("ac\x1fme", "ana"), ("acme", "a\x1fna")]:
        with pytest.raises(ValueError, match="separator"):
            rec.scheduled_task_id(*args, r, "self", "", "text")
    for args in [("ac\x1fme", "x", "k"), ("acme", "x\x1fy", "k"), ("acme", "x", "k\x1fz")]:
        with pytest.raises(ValueError, match="separator"):
            rec.action_task_id(*args)
    with pytest.raises(ValueError, match="needs a tenant_id"):
        rec.scheduled_task_id("", "ana", r, "self", "", "text")
    with pytest.raises(ValueError, match="needs a tenant_id"):
        rec.action_task_id("", "x", "k")


# ── the store ────────────────────────────────────────────────────────────────────────────

def task(tid: str = "t1", tenant: str = "acme", **over) -> ScheduledTask:
    kw = dict(requester_id="ana", requester_label="Ana", requester_role="editor", rule=rule("daily 06:45"),
              to_kind="self", target_id="", target_label="", instruction="water the plants")
    return ScheduledTask(task_id=tid, tenant_id=tenant, **{**kw, **over})


async def test_no_tenant_reaches_the_task_of_another():
    store = InMemoryScheduledTaskStore()
    assert isinstance(store, ScheduledTaskStore)
    await store.add(task())
    with pytest.raises(OwnedByAnotherTenant) as err:
        await store.add(task(tenant="globex"))
    assert "acme" not in str(err.value) and "globex" not in str(err.value)
    with pytest.raises(ValueError, match="needs a tenant_id"):
        await store.add(task("t2", tenant=""))
    with pytest.raises(TypeError):
        await store.get("t1")
    for other in ("globex", "", None):
        assert await store.get("t1", other) is None
        assert await store.set_status("t1", other, "ana", "paused", allowed=("active",)) is None
        assert await store.note_occurrence("t1", other, sent=False, pause_threshold=1) is None
        assert await store.update_action_fields("t1", other, "turn", params={"n": 1}) is None
    kept = await store.get("t1", "acme")
    assert (kept.tenant_id, kept.status, kept.consecutive_failures, kept.params) == ("acme", "active", 0, {})


async def test_adding_again_keeps_the_task_that_is_there():
    store = InMemoryScheduledTaskStore()
    await store.add(task(status="paused"))
    await store.add(task(instruction="another"))
    assert (await store.get("t1", "acme")).status == "paused"


async def test_the_views_show_a_persons_own_tasks_newest_first():
    store = InMemoryScheduledTaskStore()
    first = datetime(2031, 1, 1, tzinfo=timezone.utc)
    await store.add(task("old", created_at=first))
    await store.add(task("undated"))
    await store.add(task("new", created_at=first + timedelta(days=1), status="paused"))
    await store.add(task("code", action="water"))
    await store.add(task("hers", requester_id="bia"))
    await store.add(task("theirs", tenant="globex"))
    mine = await store.by_requester("acme", "ana")
    assert [t.task_id for t in mine] == ["new", "old", "undated"]
    assert [t.task_id for t in await store.by_requester("acme", "ana", status="active", limit=1)] == ["old"]
    assert await store.by_requester("acme", "ana", limit=-1) == []
    assert await store.count_active("acme") == 3, "neither the paused one nor the one that runs code"


async def test_a_status_moves_only_from_an_allowed_state_for_its_owner_and_its_action():
    store = InMemoryScheduledTaskStore()
    await store.add(task(status="cancelled"))
    await store.add(task("code", action="water"))
    assert await store.set_status("t1", "acme", "ana", "active", allowed=("paused",)) is None
    assert await store.set_status("t1", "acme", "bia", "active", allowed=("cancelled",)) is None
    assert await store.set_status("code", "acme", "ana", "paused", allowed=("active",)) is None
    assert (await store.get("code", "acme")).status == (await store.get("code", "acme")).status == "active"
    moved = await store.set_status("t1", "acme", "ana", "active", allowed=("cancelled",))
    assert moved.status == "active"
    assert (await store.set_status("code", "acme", "ana", "done", allowed=("active",), action="water")).status == "done"
    with pytest.raises(TypeError):
        await store.set_status("t1", "acme", "ana", "paused")
    with pytest.raises(TypeError, match="collection of states"):
        await store.set_status("t1", "acme", "ana", "paused", allowed="active")
    with pytest.raises(ValueError, match="unknown task status"):
        await store.set_status("t1", "acme", "ana", "asleep", allowed=("active",))


async def test_failures_in_a_row_pause_the_task_in_the_same_write():
    store = InMemoryScheduledTaskStore()
    await store.add(task())
    seen = [await store.note_occurrence("t1", "acme", sent=s, pause_threshold=2) and
            ((await store.get("t1", "acme")).consecutive_failures, (await store.get("t1", "acme")).status)
            for s in (False, True, False, False)]
    assert seen == [(1, "active"), (0, "active"), (1, "active"), (2, "paused")]
    await store.add(task("gone", status="cancelled", consecutive_failures=9))
    assert (await store.note_occurrence("gone", "acme", sent=False, pause_threshold=2)).status == "cancelled"
    for never in (0, -1, float("nan"), None):
        with pytest.raises(ValueError, match="pause_threshold"):
            await store.note_occurrence("t1", "acme", sent=False, pause_threshold=never)


async def test_the_fields_of_an_action_are_replaced_and_an_unreadable_rule_changes_nothing():
    store = InMemoryScheduledTaskStore(max_jitter_min=10)
    await store.add(task("code", action="water", params={"a": 1}))
    given = {"b": 2}
    got = await store.update_action_fields("code", "acme", "water", params=given, rule="weekly sun 07:00 ~10")
    given["c"] = 3
    assert (got.params, got.rule.canonical()) == ({"b": 2}, "weekly sun 07:00 ~10")
    assert await store.update_action_fields("code", "acme", "water", params={}, rule="daily 07:00 ~11") is None
    assert await store.update_action_fields("code", "acme", "other", params={}) is None
    assert (await store.update_action_fields("code", "acme", "water")).params == {"b": 2}
    strict = InMemoryScheduledTaskStore()
    await strict.add(task("code", action="water"))
    assert await strict.update_action_fields("code", "acme", "water", rule="daily 07:00 ~1") is None
    with pytest.raises(ValueError, match="max_jitter_min"):
        InMemoryScheduledTaskStore(max_jitter_min=float("inf"))


async def test_the_unguarded_store_has_none_of_it():
    store = UnguardedScheduledTaskStore()
    await store.add(task(status="cancelled", action="water"))
    await store.add(task(tenant="globex"))
    assert (await store.get("t1")).tenant_id == "acme"
    assert await store.get("t1", "globex") is None
    assert await store.set_status("t1", "globex", "ana", "active") is None
    assert (await store.set_status("t1", "acme", "ana", "active")).status == "active"
    assert await store.set_status("t1", "acme", "ana", "paused", allowed=("done",)) is None
    assert await store.set_status("t1", "acme", "ana", "paused", action="turn") is None
    kept = await store.update_action_fields("t1", "acme", "water", params={"n": 1}, rule="nonsense")
    assert (kept.params, kept.rule.canonical()) == ({"n": 1}, "daily 06:45")
    assert (await store.update_action_fields("t1", "acme", "water", rule="daily 08:00")).rule.hour == 8


def test_an_operation_answers_whether_it_happened_and_a_sentence():
    assert rec.ScheduleTaskResult(True, "done").ok


# ── a task that goes on ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("copy", [False, True], ids=["a new row", "a copy of the last"])
@pytest.mark.parametrize("fails", [lambda i: False, lambda i: i % 3 == 0, lambda i: True],
                         ids=["all sent", "one in three abandoned", "all abandoned"])
@pytest.mark.parametrize("text", ["daily 08:00", "weekly mon,thu 08:00"])
async def test_a_task_armed_from_the_hooks_fires_every_time_it_is_due(text, fails, copy):
    """Thirty days, a pass every hour. The next occurrence is added where the last one ends."""
    first, days = datetime(2031, 5, 5), 30                      # a Monday, at midnight
    due = [d for d in (first + timedelta(days=i, hours=8) for i in range(days))
           if text.startswith("daily") or d.weekday() in (0, 3)]
    store, fired, ends = InMemoryReminderStore(), [], []

    def armed(after: datetime) -> Reminder:
        return Reminder(reminder_id=rec.task_reminder_id("t1"), tenant_id="acme", recipient="ana",
                        summary="water the plants", kind=KIND_SCHEDULED_TASK, task_id="t1",
                        due_at=rec.next_occurrence(rule(text), after))

    async def arm(reminder, *reason):
        ends.append((await store.get(reminder.reminder_id, "acme")).status)
        following = armed(reminder.due_at)
        await store.add(replace(reminder, due_at=following.due_at) if copy else following)

    class Sender:
        on_abandoned_row = staticmethod(arm)

        async def send_outcome(self, reminder):
            fired.append(reminder.due_at)
            bad = fails(len(fired) - 1)
            return SendOutcome(not bad, "transport" if bad else "", permanent=bad)
    await store.add(armed(first))
    now = [first]
    worker = ReminderWorker(store, Sender(), now_fn=lambda: now[0], max_attempts=3, max_send_s=5, on_sent=arm)
    for hour in range(days * 24):
        now[0] = first + timedelta(hours=hour)
        await worker.tick()
    assert fired == due
    assert ends == ["abandoned" if fails(i) else "delivered" for i in range(len(due))]


MONDAY = datetime(2031, 5, 5)


def guide(name: str, change=lambda source: source) -> dict:
    """What the example of ``docs/HOST_INTEGRATION.md`` that defines ``name`` leaves behind when it is run."""
    text = (Path(__file__).resolve().parents[2] / "docs" / "HOST_INTEGRATION.md").read_text(encoding="utf-8")
    [source] = [block for block in (part.split("```")[0] for part in text.split("```python\n")[1:])
                if f" {name}(" in block]
    left: dict = {}
    exec(change(textwrap.dedent("  " + source.lstrip())), left)      # noqa: S102 — our own document
    return left


class Copies(InMemoryReminderStore):
    """Hands out copies and takes a turn of the loop on every call, as a database does."""

    async def due(self, now):
        await asyncio.sleep(0)
        return [replace(r) for r in await super().due(now)]

    async def get(self, *args):
        await asyncio.sleep(0)
        found = await super().get(*args)
        return found and replace(found)

    async def mark_sent(self, *args):
        await asyncio.sleep(0)
        return await super().mark_sent(*args)

    async def rearm(self, *args):
        await asyncio.sleep(0)
        return await super().rearm(*args)


def first(rule_text: str = "daily 08:00", tid: str = "t1", after: datetime = MONDAY, **over) -> Reminder:
    return Reminder(**{**dict(reminder_id=rec.task_reminder_id(tid), tenant_id="acme", recipient="ana",
                              summary="water the plants", kind=KIND_SCHEDULED_TASK, task_id=tid,
                              due_at=rec.next_occurrence(rule(rule_text), after)), **over})


def at_eight(tid: str = "t1") -> ScheduledTask:
    return task(tid, rule=rule("daily 08:00"))


def row_of(of: ScheduledTask, due_at: datetime) -> Reminder:
    return first(tid=of.task_id, due_at=due_at)


async def cancel(tasks, reminders, order, tid="t1"):
    async def record():
        await tasks.set_status(tid, "acme", "ana", "cancelled", allowed=("active", "paused"))

    async def its_row():
        await reminders.cancel(rec.task_reminder_id(tid), "acme")
    for write in {"record first": (record, its_row), "row first": (its_row, record), "record only": (record,),
                  "row only": (its_row,)}[order]:
        await write()
        await asyncio.sleep(0)


BY_THE_WORKER = [("the worker", order, end) for order in ("record first", "row first", "record only", "row only")
                 for end in ("sent", "abandoned", "rehearsed")]
BY_THE_HOOKS = [("the hooks", order, end) for order in ("record first", "row first") for end in ("sent", "abandoned")]


@pytest.mark.parametrize("armed_by, order, end", BY_THE_WORKER + BY_THE_HOOKS)
async def test_a_task_cancelled_at_any_step_of_a_pass_never_comes_back(armed_by, order, end):
    """A person cancels after 0, 1, 2, … turns of the loop, during the read, the send, the settle and the
    write of the next occurrence. Whatever was in course, nothing is sent on any later day."""
    came_too_late = 0
    for turn in range(45):
        store, tasks, out = Copies(), InMemoryScheduledTaskStore(), []
        await tasks.add(at_eight())
        await store.add(first())

        class Sender:
            async def send_outcome(self, reminder):
                out.append(reminder.due_at)
                for _ in range(4):
                    await asyncio.sleep(0)
                return {"sent": SendOutcome(True), "abandoned": SendOutcome(False, "transport", permanent=True),
                        "rehearsed": SendOutcome(False, rehearsed=True)}[end]
        now = [MONDAY + timedelta(hours=8)]
        sender, ways = Sender(), {"tasks": tasks}
        if armed_by == "the hooks":
            async def arm(reminder, *reason):
                await rec.arm_next(store, tasks, reminder, now=now[0])
            sender.on_abandoned_row, ways = arm, {"on_sent": arm}
        w = ReminderWorker(store, sender, now_fn=lambda: now[0], max_attempts=3, max_send_s=5, **ways)

        async def person():
            for _ in range(turn):
                await asyncio.sleep(0)
            await cancel(tasks, store, order)
        doing = asyncio.create_task(person())
        await w.tick()
        await doing
        came_too_late += bool(out)
        for hours in range(1, 24 * 4):
            now[0] = MONDAY + timedelta(hours=8 + hours)
            await w.tick()
        assert out in ([], [MONDAY + timedelta(hours=8)]), (turn, out)
        assert not [r for r in store._by_id.values() if not r.sent], turn
    assert 5 < came_too_late < 45


async def test_new_words_for_a_task_are_kept_whenever_they_arrive():
    """A person changes the text after 0, 1, 2, … turns of a pass. The occurrence in course may have left with the
    old one; every later day has the new one, for the next occurrence takes the hour and nothing else."""
    kept = 0
    for turn in range(45):
        store, tasks, out = Copies(), InMemoryScheduledTaskStore(), []
        await tasks.add(at_eight())
        await store.add(first())

        class Sender:
            async def send_outcome(self, reminder):
                out.append(reminder.summary)
                for _ in range(4):
                    await asyncio.sleep(0)
                return SendOutcome(True)
        now = [MONDAY + timedelta(hours=8)]
        w = ReminderWorker(store, Sender(), now_fn=lambda: now[0], max_attempts=3, max_send_s=5, tasks=tasks)

        async def person():
            for _ in range(turn):
                await asyncio.sleep(0)
            there = store._by_id[rec.task_reminder_id("t1")]
            if there.sent:          # in between the two writes: the store says that it ignored it
                return False
            await store.add(replace(there, summary="new words"))
            return True
        doing = asyncio.create_task(person())
        await w.tick()
        changed = await doing
        kept += changed
        for hour in range(1, 24 * 4):
            now[0] = MONDAY + timedelta(hours=8 + hour)
            await w.tick()
        assert out[-3:] == ["new words" if changed else "water the plants"] * 3, turn
    assert kept > 35


async def test_and_an_add_in_a_hook_brings_a_cancelled_task_back_every_day():
    """The control, and why the guide says never to do it: the same cancellation, with ``add`` in ``on_sent``."""
    store, out = InMemoryReminderStore(), []
    await store.add(first())

    class Sender:
        async def send_outcome(self, reminder):
            out.append(reminder.due_at)
            await store.cancel(reminder.reminder_id, "acme")
            return SendOutcome(True)

    async def on_sent(reminder):
        await store.add(first(after=reminder.due_at))
    now = [MONDAY]
    w = ReminderWorker(store, Sender(), now_fn=lambda: now[0], max_attempts=3, max_send_s=5, on_sent=on_sent)
    for hour in range(4 * 24):
        now[0] = MONDAY + timedelta(hours=hour)
        await w.tick()
    assert len(out) == 4


def test_repeating_tasks_fire_every_time_they_should_and_never_after_they_were_cancelled():
    """The property over 40 seeded weeks in virtual time: two workers, slow sends that also fail, hooks
    that fail, tasks cancelled, paused, resumed and moved at any moment, and the hourly sweep of the guide."""
    totals, the_sweep = Counter(), guide("sweep")["sweep"]
    for seed in range(40):
        r = random.Random(seed)

        async def week():
            clock = asyncio.get_running_loop().time
            store, tasks = Copies(lease_s=300, clock=clock), InMemoryScheduledTaskStore()
            ids = [f"t{i}" for i in range(4)]
            fired, stopped, moved = {i: [] for i in ids}, {}, set()

            def now():
                return MONDAY + timedelta(seconds=clock())

            class Sender:
                async def send_outcome(self, reminder):
                    fired[reminder.task_id].append((reminder.due_at, clock()))
                    await asyncio.sleep(r.choice([0, 1, 60]))
                    return r.choice([SendOutcome(True)] * 4 + [SendOutcome(False, "transport", permanent=True)])

            async def on_sent(reminder):
                if r.random() < 0.3:
                    raise RuntimeError()
            for i in ids:
                await tasks.add(at_eight(i))
                await store.add(first(tid=i))

            async def sweep():
                while True:
                    active = [t for t in [await tasks.get(i, "acme") for i in ids] if t.status == "active"]
                    await the_sweep(active, store, now(), row_of)
                    await asyncio.sleep(3600)

            async def person():
                while True:
                    # most often in the minute in which the tasks fire
                    day = int(clock() // 86400) + r.random() * 3
                    at = (int(day) * 86400 + 8 * 3600 + r.uniform(-2, 90)) if r.random() < 0.8 else day * 86400
                    await asyncio.sleep(max(1, at - clock()))
                    i = r.choice(ids)
                    status = (await tasks.get(i, "acme")).status
                    if status == "active" and r.random() < 0.6:
                        await cancel(tasks, store, r.choice(["record first", "record only"]), i)
                        stopped[i] = clock()
                    elif status == "active":
                        moved.add(i)
                        new = rule(f"daily {r.choice(['09:00', '08:01', '20:30'])}")
                        (await tasks.get(i, "acme")).rule = new
                        await store.add(first(new.canonical(), i, now()))
                    elif r.random() < 0.3:
                        (await tasks.get(i, "acme")).status = "active"
                        await store.add(first((await tasks.get(i, "acme")).rule.canonical(), i, now()))
                        moved.add(i)
                        stopped.pop(i)
            for w in range(2):
                asyncio.create_task(ReminderWorker(store, Sender(), now_fn=now, max_attempts=3, max_send_s=100,
                                                   tasks=tasks, on_sent=on_sent, clock=clock).run(interval_s=300))
            asyncio.create_task(sweep())
            asyncio.create_task(person())
            await asyncio.sleep(7 * 86400)
            for i in ids:
                hours = [due for due, _at in fired[i]]
                assert len(hours) == len(set(hours)), (seed, i, "an occurrence was sent twice")
                if i in stopped:
                    totals["stopped"] += 1
                    late = [at for _due, at in fired[i] if at > stopped[i]]
                    assert not late, (seed, i, "sent after it was cancelled")
                elif i not in moved:
                    totals["untouched"] += 1
                    assert hours == [MONDAY + timedelta(days=d, hours=8) for d in range(7)], (seed, i)
                totals["fired"] += len(hours)
        virtual_time.run(week())
    assert totals["stopped"] > 60 and totals["untouched"] > 20, totals


async def test_the_next_occurrence_is_one_write_over_the_row_that_ended():
    store, tasks = InMemoryReminderStore(), InMemoryScheduledTaskStore()
    await tasks.add(at_eight())
    await store.add(first(attempts=2, doubt_channel="wa"))
    ended = replace(await store.get(rec.task_reminder_id("t1"), "acme"))
    await store.mark_abandoned(ended.reminder_id, ended.due_at, "transport")
    assert await rec.arm_next(store, tasks, ended, now=ended.due_at) == ended.due_at + timedelta(days=1)
    there = await store.get(ended.reminder_id, "acme")
    assert (there.due_at, there.status, there.sent, there.attempts, there.last_error, there.doubt_channel) == \
        (ended.due_at + timedelta(days=1), "pending", False, 0, "", "")
    assert await rec.arm_next(store, tasks, ended, now=ended.due_at) is None, "it has moved: the second call finds nothing"
    following = there.due_at + timedelta(days=1)
    for rid, tenant in ((there.reminder_id, "globex"), (there.reminder_id, ""), ("r9", "acme")):
        assert await store.rearm(rid, tenant, there.due_at, following) is False
    await store.add(Reminder("r9", "acme", there.due_at, "ana", "not a task"))
    assert await store.rearm("r9", "acme", there.due_at, following) is False
    for bad in (there.due_at, there.due_at - timedelta(days=1)):
        with pytest.raises(ValueError, match="later than"):
            await store.rearm(there.reminder_id, "acme", there.due_at, bad)


@pytest.mark.parametrize("how, status", [("sent", "delivered"), ("abandoned", "abandoned"),
                                         ("rehearsed", "rehearsed"), ("its tenant rehearses", "rehearsed")])
async def test_a_task_goes_on_however_its_occurrence_ended(how, status):
    store, tasks, ends = InMemoryReminderStore(), InMemoryScheduledTaskStore(), []
    await tasks.add(at_eight())
    await store.add(first())
    outcomes = {"sent": SendOutcome(True), "abandoned": SendOutcome(False, "transport", permanent=True),
                "rehearsed": SendOutcome(False, rehearsed=True)}

    class Sender:
        async def send_outcome(self, reminder):
            return outcomes[how]
    rearm = store.rearm

    async def seen(reminder_id, tenant_id, after, due_at):
        ends.append((after, store._by_id[reminder_id].status))
        return await rearm(reminder_id, tenant_id, after, due_at)
    store.rearm = seen
    now = [MONDAY]
    w = ReminderWorker(store, Sender(), now_fn=lambda: now[0], max_attempts=3, max_send_s=5, tasks=tasks,
                       rehearsal_tenants=lambda: ["acme"] if how.startswith("its") else [])
    for hour in range(5 * 24):
        now[0] = MONDAY + timedelta(hours=hour)
        await w.tick()
    assert ends == [(MONDAY + timedelta(days=d, hours=8), status) for d in range(5)]


@pytest.mark.parametrize("status", ["cancelled", "paused", "done", "somebody else's"])
async def test_no_next_occurrence_is_written_for_a_task_that_does_not_go_on(status):
    store, tasks = InMemoryReminderStore(), InMemoryScheduledTaskStore()
    await tasks.add(replace(at_eight(), status=status) if status in rec.VALID_TASK_STATUS
                    else replace(at_eight(), tenant_id="globex"))
    await store.add(first())
    row = replace(await store.get(rec.task_reminder_id("t1"), "acme"))
    assert await rec.arm_next(store, tasks, row, now=row.due_at) is None
    assert (await store.get(row.reminder_id, "acme")).due_at == row.due_at


@pytest.mark.parametrize("call, bad", [("mark_sent", False), ("mark_abandoned", True), ("rearm", False),
                                       ("rearm", True)])
async def test_a_task_goes_on_after_a_write_that_failed_and_whoever_asked_is_told(call, bad):
    """The settle fails once: the next claim settles it, sends nothing and arms the next. The arming fails: the
    pass says so, the hooks were still told, and the sweep of the guide finds a row that ended."""
    class Fails(InMemoryReminderStore):
        left = 1

    async def once(self, *args):
        if self.left:
            self.left -= 1
            self._claims.clear()
            raise ConnectionError()
        return await getattr(InMemoryReminderStore, call)(self, *args)
    setattr(Fails, call, once)
    store, tasks, out, told = Fails(), InMemoryScheduledTaskStore(), [], []
    await tasks.add(at_eight())
    await store.add(first())

    class Sender:
        async def send_outcome(self, reminder):
            out.append(reminder.due_at)
            return SendOutcome(not bad, "transport" if bad else "", permanent=bad)

        async def on_abandoned_row(self, reminder, reason):
            told.append(reminder.due_at)

    async def on_sent(reminder):
        told.append(reminder.due_at)
    eight = MONDAY + timedelta(hours=8)
    w = ReminderWorker(store, Sender(), now_fn=lambda: eight, max_attempts=3, max_send_s=5, tasks=tasks,
                       on_sent=on_sent)
    with pytest.raises(ConnectionError):
        await w.tick()
    await w.tick()
    there = await store.get(rec.task_reminder_id("t1"), "acme")
    assert told == [eight] and out == [eight], "neither a delivery nor what was given up on for good goes twice"
    assert (there.due_at, there.sent) == ((eight, True) if call == "rearm" else (eight + timedelta(days=1), False))


async def test_a_task_ends_after_its_last_day_and_draws_its_minute_when_it_is_armed():
    class Last:
        def randint(self, low, high):
            return high
    store, tasks = InMemoryReminderStore(), InMemoryScheduledTaskStore()
    rolled, _ = parse_rule("daily 08:00 ~20", max_jitter_min=30)
    await tasks.add(replace(at_eight(), rule=rolled, until=MONDAY + timedelta(days=1, hours=9)))
    await store.add(first())
    row = await store.get(rec.task_reminder_id("t1"), "acme")
    assert await rec.arm_next(store, tasks, replace(row), now=row.due_at, rng=Last())
    row = await store.get(rec.task_reminder_id("t1"), "acme")
    assert row.due_at == MONDAY + timedelta(days=1, hours=8, minutes=20)
    assert await rec.arm_next(store, tasks, replace(row), now=row.due_at, rng=Last()) is None, "past its last day"


def test_a_worker_with_tasks_needs_a_store_that_can_arm_them():
    store = InMemoryReminderStore()
    store.rearm = None
    with pytest.raises(TypeError, match="has no rearm"):
        ReminderWorker(store, None, now_fn=None, max_attempts=1, max_send_s=1, tasks=InMemoryScheduledTaskStore())


# ── after an outage ──────────────────────────────────────────────────────────────────────

async def _back_after(down: timedelta, text: str, *, days: int = 3, by_hooks: bool = False, every: int = 5, **over):
    """A task whose service stops on Monday at midnight and is back ``down`` later, for ``days`` days with a
    pass every ``every`` minutes: ``[(the hour it was due, the hour it left, late_s)]``."""
    store, tasks, out = Copies(), InMemoryScheduledTaskStore(), []
    await tasks.add(replace(at_eight(), rule=rule(text)))
    await store.add(first(text))
    now = [MONDAY + down]

    class Sender:
        async def send_outcome(self, reminder):
            out.append((reminder.due_at, now[0], reminder.late_s))
            return SendOutcome(True)

    async def on_sent(reminder):
        await rec.arm_next(store, tasks, reminder, now=now[0])
    w = ReminderWorker(store, Sender(), now_fn=lambda: now[0], max_attempts=3, max_send_s=5,
                       **({"on_sent": on_sent} if by_hooks else {"tasks": tasks}), **over)
    while now[0] < MONDAY + down + timedelta(days=days):
        await w.tick()
        now[0] += timedelta(minutes=every)
    return out


@pytest.mark.parametrize("back_at", [0, 3, 8, 9, 19, 21, 23])
async def test_after_31_days_down_a_daily_task_fires_once_and_at_its_normal_hour(back_at, caplog):
    out = await _back_after(timedelta(days=31, hours=back_at, minutes=10), "daily 08:00", days=2)
    today = MONDAY + timedelta(days=31, hours=8)
    expected = today if back_at <= 8 else today + timedelta(days=1)     # at 08:10 today's is still at its hour
    assert [due for due, _at, _late in out] == [expected + timedelta(days=d) for d in range(3 if back_at == 8 else 2)]
    assert all(at - due < timedelta(minutes=16) and late == (at - due).total_seconds() for due, at, late in out)
    lines = [r.getMessage() for r in caplog.records]
    assert [ln.split(" — ")[0] for ln in lines] == [
        f"event=reminder_occurrence_missed id=sched_task:t1 tenant=acme due_at=2031-05-05T08:00:00 "
        f"next={expected.isoformat()}"], "and it is said, once"


async def test_every_missed_occurrence_is_sent_only_when_that_is_asked_for():
    down = timedelta(days=31, minutes=10)
    out = await _back_after(down, "daily 08:00", days=1, every_missed=True)
    assert [due for due, *_ in out] == [MONDAY + timedelta(days=d, hours=8) for d in range(32)]
    assert out[0][2] == (down - timedelta(hours=8)).total_seconds()
    for not_true in (1, "yes", None):
        assert len(await _back_after(down, "daily 08:00", days=1, every_missed=not_true)) == 1


async def test_armed_from_the_hooks_it_fires_once_on_the_return_and_then_at_its_hours():
    """With no ``tasks=`` the worker does not know the rule, so the row that waited is sent when it is found."""
    out = await _back_after(timedelta(days=31, hours=3, minutes=10), "daily 08:00", days=2, by_hooks=True)
    assert [due for due, *_ in out] == [MONDAY + timedelta(hours=8)] + \
        [MONDAY + timedelta(days=d, hours=8) for d in (31, 32)]


@pytest.mark.parametrize("text, down, sent_late", [
    ("daily 08:00", timedelta(hours=8, minutes=20), True), ("daily 08:00", timedelta(hours=19), True),
    ("daily 08:00", timedelta(hours=20), False), ("daily 08:00", timedelta(hours=23), False),
    ("weekly tue 08:00", timedelta(days=4), True), ("weekly tue 08:00", timedelta(days=7), False),
    ("monthly 6 08:00", timedelta(days=9), True), ("monthly 6 08:00", timedelta(days=29), False),
])
async def test_a_short_outage_sends_it_late_and_a_long_one_waits_for_the_nearer_hour(text, down, sent_late):
    out = await _back_after(down, text, days=1)
    late = [o for o in out if o[2] > 600]
    assert [due for due, *_ in late] == ([rec.next_occurrence(rule(text), MONDAY)] if sent_late else [])


def test_no_outage_of_any_length_sends_a_task_twice_in_a_row():
    """The property over 300 seeded outages, up to 40 days, of every kind of rule: on the return at most ONE
    message leaves for an hour that had passed. It is the last one that did; it is the only one that was missed
    and nearer than the next, or it is less than an hour old. Every hour after the return is sent, once."""
    late_ones = 0
    for seed in range(300):
        r = random.Random(seed)
        text = r.choice([f"daily {r.randint(0, 23):02d}:{r.randint(0, 59):02d}",
                         f"weekly {r.choice(['mon', 'tue,fri', 'wed', 'sat,sun'])} {r.randint(0, 23):02d}:30",
                         f"monthly {r.randint(1, 31)} {r.randint(0, 23):02d}:15"])
        down = timedelta(minutes=r.randint(0, 40 * 1440))
        out = virtual_time.run(_back_after(down, text, days=9, every=30))
        back, normal = MONDAY + down, []
        due = rec.next_occurrence(rule(text), back - timedelta(minutes=1))
        while due <= back + timedelta(days=9, minutes=-30):
            normal.append(due)
            due = rec.next_occurrence(rule(text), due)
        late = [o for o in out if o[0] < back]
        assert [o[0] for o in out if o[0] >= back] == normal, (seed, text, down)
        assert len(late) <= 1, (seed, text, down)
        for due, at, late_s in late:
            late_ones += 1
            assert at - back <= timedelta(minutes=30) and late_s == (at - due).total_seconds()
            following = rec.next_occurrence(rule(text), due)
            assert following > back, (seed, "a later one had come due")
            only_one = due == rec.next_occurrence(rule(text), MONDAY)
            assert back - due < (following - back if only_one else timedelta(hours=1)), seed
    assert 30 < late_ones < 270


def test_the_hour_a_task_that_waited_should_send():
    daily, at = rule("daily 08:00"), lambda day, hour, minute=0: MONDAY + timedelta(days=day, hours=hour, minutes=minute)
    seen = [rec.hour_to_send(daily, at(0, 8), now) for now in (
        at(0, 8), at(0, 19, 59), at(0, 20), at(1, 7, 59), at(1, 8), at(1, 8, 59), at(1, 9), at(31, 3))]
    assert seen == [at(0, 8), at(0, 8), at(1, 8), at(1, 8), at(1, 8), at(1, 8), at(2, 8), at(31, 8)]


async def test_a_reminder_that_is_not_a_task_is_sent_however_late_and_can_say_so(caplog):
    caplog.set_level("INFO")
    store, said = InMemoryReminderStore(), []

    class Channel:
        async def send(self, recipient, message):
            said.append(message)
            return SendOutcome(True)
    await store.add(Reminder("r1", "acme", MONDAY, "ana", "call the dentist"))
    await store.add(Reminder("r2", "acme", MONDAY + timedelta(days=31), "ana", "water the plants"))
    sender = ChannelReminderSender(Channel(), message=str, text=lambda reminder: (
        f"({reminder.late_s / 86400:.0f} days late) {reminder.summary}" if reminder.late_s > 3600
        else reminder.summary))
    back = MONDAY + timedelta(days=31, minutes=1)
    w = ReminderWorker(store, sender, now_fn=lambda: back, max_attempts=3, max_send_s=5,
                       tasks=InMemoryScheduledTaskStore())
    assert [await w.tick(), await w.tick()] == [2, 0]
    assert said == ["(31 days late) call the dentist", "water the plants"]
    assert "reminder_id=r1 tenant=acme due_at=2031-05-05T00:00:00 counted=False late_s=2678460" in caplog.text


async def test_a_task_whose_last_day_passed_in_the_outage_is_closed():
    store, tasks = InMemoryReminderStore(), InMemoryScheduledTaskStore()
    await tasks.add(replace(at_eight(), until=MONDAY + timedelta(days=3)))
    await store.add(first())
    w = ReminderWorker(store, None, now_fn=lambda: MONDAY + timedelta(days=9), max_attempts=3, max_send_s=5,
                       tasks=tasks)
    assert await w.tick() == 0
    assert (await store.get(rec.task_reminder_id("t1"), "acme")).status == "abandoned"


def test_no_occurrence_is_sent_after_the_end_of_its_task(caplog):
    """The property over 60 seeded rules with an end, and a sweep that knows nothing of ends and adds the next
    hour whenever the row has ended: every occurrence up to the end is sent, once, and none after it."""
    caplog.set_level("INFO")
    sent = 0
    for seed in range(60):
        r = random.Random(seed)
        text = r.choice([f"daily {r.randint(0, 23):02d}:{r.randint(0, 59):02d}",
                         f"weekly {r.choice(['mon', 'tue,fri', 'wed', 'sat,sun'])} {r.randint(0, 23):02d}:30",
                         f"monthly {r.randint(1, 31)} {r.randint(0, 23):02d}:15"])
        until, every_missed, out = MONDAY + timedelta(minutes=r.randint(0, 20 * 1440)), r.random() < 0.3, []
        if r.random() < 0.3:        # the end IS an occurrence, which still goes out
            until = rec.next_occurrence(rule(text), until)

        async def days():
            store, tasks, now = Copies(), InMemoryScheduledTaskStore(), [MONDAY]
            await tasks.add(replace(at_eight(), rule=rule(text), until=until))

            class Sender:
                async def send_outcome(self, reminder):
                    out.append(reminder.due_at)
                    return SendOutcome(True)
            w = ReminderWorker(store, Sender(), now_fn=lambda: now[0], max_attempts=3, max_send_s=5, tasks=tasks,
                               every_missed=every_missed)
            while now[0] < until + timedelta(days=35):
                there = await store.get(rec.task_reminder_id("t1"), "acme")
                if there is None or there.sent:
                    await store.add(first(text, after=now[0]))
                await w.tick()
                now[0] += timedelta(minutes=30)
        virtual_time.run(days())
        expected, due = [], rec.next_occurrence(rule(text), MONDAY)
        while due <= until:
            expected.append(due)
            due = rec.next_occurrence(rule(text), due)
        assert out == expected, (seed, text, until)
        sent += len(out)
    assert sent > 200
    assert "event=reminder_withdrawn id=sched_task:t1 tenant=acme reason=task_ended" in caplog.text


@pytest.mark.parametrize("counted_from, monday_and_tuesday", [("there.due_at", [0, 1]), ("now", [0])])
async def test_the_sweep_of_the_guide_loses_no_occurrence_to_a_crash(counted_from, monday_and_tuesday):
    """The process died on Monday between the end of the occurrence and the next write, and is back on Tuesday
    at 08:18. Counted from now, the hour of Tuesday would disappear and no line would say so."""
    sweep = guide("sweep", lambda source: source.replace("there.due_at", counted_from))["sweep"]
    store, out, back = InMemoryReminderStore(), [], MONDAY + timedelta(days=1, hours=8, minutes=18)
    tasks, ends = InMemoryScheduledTaskStore(), replace(at_eight(), until=MONDAY + timedelta(days=1, hours=9))
    await tasks.add(ends)

    class Sender:
        async def send_outcome(self, reminder):
            out.append((reminder.due_at - MONDAY).days)
            return SendOutcome(True)

    async def one_pass(now, **over):
        await sweep([ends], store, now, row_of)
        w = ReminderWorker(store, Sender(), now_fn=lambda: now, max_attempts=3, max_send_s=5, **over)
        await w.tick()
    await one_pass(MONDAY)
    await one_pass(MONDAY + timedelta(hours=8))         # with no `tasks=`: nobody writes the next one
    for minutes in range(0, 3 * 1440, 30):
        await one_pass(back + timedelta(minutes=minutes), tasks=tasks)
    assert out == monday_and_tuesday
    there = await store.get(rec.task_reminder_id("t1"), "acme")
    assert there.sent and there.due_at <= ends.until, "and past its last day the sweep adds nothing"


async def test_a_rule_that_changed_fires_at_its_new_hour_when_the_add_comes_after_the_change():
    change, store, tasks = guide("change_rule")["change_rule"], InMemoryReminderStore(), InMemoryScheduledTaskStore()
    await tasks.add(at_eight())
    await store.add(first())
    noon, out = MONDAY + timedelta(hours=12), []
    assert await change(tasks, store, await tasks.get("t1", "acme"), "daily 7pm", noon, row_of) is None
    assert (await store.get(rec.task_reminder_id("t1"), "acme")).due_at.hour == 8, "an unreadable rule moves nothing"
    assert await change(tasks, store, await tasks.get("t1", "acme"), "daily 19:00", noon, row_of)

    class Sender:
        async def send_outcome(self, reminder):
            out.append(reminder.due_at)
            return SendOutcome(True)
    for hour in range(48):
        w = ReminderWorker(store, Sender(), now_fn=lambda: MONDAY + timedelta(hours=12 + hour), max_attempts=3,
                           max_send_s=5, tasks=tasks)
        await w.tick()
    assert out == [MONDAY + timedelta(days=d, hours=19) for d in (0, 1)]


async def test_the_sender_of_the_guide_gives_up_on_a_reminder_that_is_days_late():
    said, told = [], []

    class Channel:
        async def send(self, recipient, message):
            said.append(message)
            return SendOutcome(True)

    class InTime(guide("InTime", lambda source: source.replace("RoutingReminderSender", "ChannelReminderSender"))[
            "InTime"]):
        async def on_abandoned_row(self, reminder, reason):
            told.append((reminder.reminder_id, reason))
    store, back = InMemoryReminderStore(), MONDAY + timedelta(days=3)
    await store.add(Reminder("acme:1", "acme", MONDAY, "ana", "the visit of Monday"))
    await store.add(Reminder("acme:2", "acme", back - timedelta(hours=1), "ana", "the visit of today"))
    w = ReminderWorker(store, InTime(Channel(), message=str), now_fn=lambda: back, max_attempts=3, max_send_s=5)
    assert [await w.tick(), await w.tick()] == [1, 0]
    assert said == ["the visit of today"] and told == [("acme:1", "too_late")]
    assert (await store.get("acme:1", "acme")).status == "abandoned"


@pytest.mark.parametrize("night, hours_that_day", [
    (datetime(2031, 3, 30), 23), (datetime(2031, 10, 26), 25)], ids=["spring", "autumn"])
async def test_on_the_night_the_clock_changes_nothing_is_lost_and_only_the_repeated_hour_is_early(
        night, hours_that_day):
    """Lisbon, minute by minute. One reminder for every ten minutes of real time, one task inside the hour that
    is missing or repeated and one after it."""
    clock, store, tasks, left = WallClock("Europe/Lisbon"), InMemoryReminderStore(), InMemoryScheduledTaskStore(), {}
    start = night.replace(tzinfo=clock.zone()).astimezone(timezone.utc)
    minutes = [start + timedelta(minutes=m) for m in range(hours_that_day * 60)]
    asked = {f"r{i}": instant for i, instant in enumerate(minutes[:-30:10])}
    for rid, instant in asked.items():
        await store.add(Reminder(rid, "acme", clock.to_wall(instant), "ana", "hello"))
    for tid, text in (("t1", "daily 01:30"), ("t2", "daily 08:00")):
        await tasks.add(replace(at_eight(tid), rule=rule(text)))
        await store.add(first(text, tid, clock.to_wall(start)))

    class Sender:
        async def send_outcome(self, reminder):
            left.setdefault(reminder.reminder_id, []).append(at)
            return SendOutcome(True)
    w = ReminderWorker(store, Sender(), now_fn=lambda: clock.to_wall(at), max_attempts=3, max_send_s=5, tasks=tasks)
    for at in minutes:
        await w.tick()
    assert {rid: len(when) for rid, when in left.items()} == {**dict.fromkeys(asked, 1), "sched_task:t1": 1,
                                                             "sched_task:t2": 1}
    early = {rid: asked[rid] - left[rid][0] for rid in asked if left[rid][0] != asked[rid]}
    if hours_that_day == 23:
        assert early == {}
        assert clock.to_wall(left["sched_task:t1"][0]).time().isoformat() == "02:00:00", "01:30 did not exist"
    else:
        assert len(early) == 6 and set(early.values()) == {timedelta(hours=1)}
        assert all(asked[rid].astimezone(clock.zone()).fold == 1 for rid in early), "the second 01:00 to 02:00"
        assert clock.to_wall(left["sched_task:t1"][0]).time().isoformat() == "01:30:00"
    assert clock.to_wall(left["sched_task:t2"][0]).time().isoformat() == "08:00:00"
