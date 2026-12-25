"""The closed rule of a repeating task, its next hour on a wall clock, and the store of the tasks."""

from __future__ import annotations

import random
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from cogno_sync.jobs import recurring as rec
from cogno_sync.jobs.recurring import (InMemoryScheduledTaskStore, ScheduledTask, ScheduledTaskStore, TaskRule,
                                       UnguardedScheduledTaskStore, draw_due, next_occurrence, parse_rule)
from cogno_sync.jobs.reminders import (KIND_SCHEDULED_TASK, InMemoryReminderStore, OwnedByAnotherTenant,
                                       Reminder)
from cogno_sync.jobs.senders import SendOutcome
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
