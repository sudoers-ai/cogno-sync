"""The reminder row, its wall clock, and what a store guarantees."""

from __future__ import annotations

import math
from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from cogno_sync._numbers import count, seconds
from cogno_sync.jobs import reminders as rem
from cogno_sync.jobs.reminders import (InMemoryReminderStore, OwnedByAnotherTenant, Reminder, ReminderStore,
                                       UnguardedReminderStore, WallClock)

NOON = datetime(2031, 5, 6, 12, 0)


def row(rid: str = "r1", tenant: str = "acme", due: datetime = NOON, **over) -> Reminder:
    return Reminder(reminder_id=rid, tenant_id=tenant, due_at=due, recipient="ana", summary="hello", **over)


# ── the numbers ──────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("bad", [0, -1, math.nan, math.inf, -math.inf, True, "5", None, 10 ** 400],
                         ids=["zero", "negative", "nan", "inf", "-inf", "bool", "text", "none", "huge"])
def test_a_bound_that_cannot_be_read_is_refused_and_never_means_no_bound(bad):
    with pytest.raises(ValueError, match="lease_s must be a finite number of seconds above 0") as err:
        seconds(bad, "lease_s")
    assert "nan" not in str(err.value)
    with pytest.raises(ValueError, match="whole number from 1 up"):
        count(bad if bad != 10 ** 400 else 1.0, "tries")


def test_zero_only_where_zero_means_something():
    assert seconds(0, "x", zero_ok=True) == 0.0 and count(0, "x", least=0) == 0
    assert (seconds(2, "x"), seconds(0.5, "x")) == (2.0, 0.5) and count(3, "x") == 3
    with pytest.raises(ValueError, match="from 0"):
        seconds(-0.1, "x", zero_ok=True)


# ── the clock ────────────────────────────────────────────────────────────────────────────

def test_the_hour_is_read_in_the_declared_zone_and_not_in_the_one_of_the_process(monkeypatch):
    instant = datetime(2031, 7, 1, 15, 30, tzinfo=timezone.utc)
    clock = WallClock("Asia/Tokyo")
    assert clock.to_wall(instant) == datetime(2031, 7, 2, 0, 30)
    assert clock.to_instant(datetime(2031, 7, 2, 0, 30)) == instant
    assert clock.to_wall(NOON) is NOON, "a naive value is already a reading of this clock"
    now = clock.now()
    assert now.tzinfo is None
    assert abs(now - datetime.now(timezone.utc).astimezone(clock.zone()).replace(tzinfo=None)) < timedelta(seconds=5)


def test_a_zone_that_moves_with_daylight_saving_is_read_by_name():
    clock = WallClock("America/New_York")
    hours = [clock.to_wall(datetime(2031, m, 10, 12, tzinfo=timezone.utc)).hour for m in (1, 7)]
    assert hours == [7, 8]


def test_the_name_is_asked_on_every_call():
    names = iter(["America/New_York", "Asia/Tokyo"])
    clock = WallClock(lambda: next(names))
    assert [clock.zone().key, clock.zone().key] == ["America/New_York", "Asia/Tokyo"]


@pytest.mark.parametrize("name", ["Nowhere/City", "America/New York", "../../etc/passwd", "", None, 7],
                         ids=["unknown", "typo", "path", "blank", "none", "number"])
def test_an_unknown_zone_raises_and_the_fallback_has_to_be_named(name, caplog):
    with pytest.raises(ValueError, match="the declared time zone is unknown") as err:
        WallClock(name).now()
    assert str(name) not in str(err.value) or not name
    assert not caplog.records
    kept = WallClock(name, fallback="Asia/Tokyo")
    assert kept.zone().key == "Asia/Tokyo"
    assert "event=reminder_tz_invalid" in caplog.text and "fallback=Asia/Tokyo" in caplog.text


def test_a_fallback_that_is_itself_unknown_fails_when_it_is_set():
    with pytest.raises(Exception):
        WallClock("Asia/Tokyo", fallback="Nowhere/City")


# ── what kind of row it is ───────────────────────────────────────────────────────────────

ACTIONS = {"water_plants": "garden"}


@pytest.mark.parametrize("over, kind, origin", [
    ({"start_at": NOON}, "appointment", "system"),
    ({"start_at": NOON, "sender_id": "bia"}, "reminder", "person"),
    ({}, "reminder", "person"),
    ({"kind": rem.KIND_SCHEDULED_SEND}, "scheduled_send", "person"),
    ({"kind": rem.KIND_SCHEDULED_GROUP_NOTICE}, "group_notice", "person"),
    ({"kind": rem.KIND_SCHEDULED_TASK}, "scheduled_task", "person"),
    ({"kind": rem.KIND_SCHEDULED_TASK, "task_action": "water_plants"}, "garden", "person"),
    ({"kind": rem.KIND_SCHEDULED_TASK, "task_action": "unheard"}, "scheduled_task", "person"),
    ({"kind": "from_a_newer_version"}, "other", "unknown"),
])
def test_what_a_calendar_shows_for_each_kind_of_row(over, kind, origin):
    r = row(**over)
    assert rem.reminder_calendar_kind(r, ACTIONS) == kind
    assert rem.reminder_origin(r, ACTIONS) == origin
    assert rem.reminder_is_reschedulable(r) is (kind in ("reminder", "scheduled_send"))


def test_an_action_nobody_declared_is_not_given_an_origin():
    assert rem.calendar_kind_origin("garden") == "unknown"
    assert rem.calendar_kind_origin("garden", ACTIONS) == "person"


@pytest.mark.parametrize("status", ["delivered", "abandoned", "rehearsed"])
def test_a_terminal_row_is_never_moved(status):
    r = row(status=status)
    assert r.sent is True and rem.reminder_is_reschedulable(r) is False


def test_sent_alone_reads_as_a_delivery():
    assert (row(sent=True).status, row().status) == ("delivered", "pending")


def test_only_the_closed_alphabet_reaches_last_error():
    assert rem.error_class("transport") == "transport"
    for value in ("401 at https://example.com/bot-TOKEN", None, 4, ["other"]):
        assert rem.error_class(value) == "other"


def test_the_reasons_keep_their_order_and_a_new_one_goes_last():
    """An application may keep a copy of this list, so a value never moves and never changes its text."""
    assert rem.VALID_REMINDER_ERRORS == ("channel_4xx", "channel_5xx", "no_channel", "no_recipient", "transport",
                                         "other", "tenant_disabled")
    assert rem.VALID_REMINDER_ERRORS[-1] == rem.ERROR_TENANT_DISABLED


async def test_a_row_closed_because_its_tenant_is_switched_off_says_so():
    assert rem.error_class("tenant_disabled") == "tenant_disabled"
    store = InMemoryReminderStore()
    await store.add(row())
    assert await store.mark_abandoned("r1", NOON, "tenant_disabled") is True
    r = await store.get("r1", "acme")
    assert (r.sent, r.status, r.last_error, r.delivered_at) == (True, "abandoned", "tenant_disabled", None)


# ── the store ────────────────────────────────────────────────────────────────────────────

class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


async def test_due_claims_what_it_returns_until_the_lease_ends():
    clock = Clock()
    store = InMemoryReminderStore(lease_s=30, clock=clock)
    assert isinstance(store, ReminderStore)
    await store.add(row("now"))
    await store.add(row("later", due=NOON + timedelta(minutes=1)))
    assert [r.reminder_id for r in await store.due(NOON)] == ["now"], "due means <= now"
    clock.t += 29.5
    assert await store.due(NOON) == [], "a second caller is not handed a claimed row"
    clock.t += 0.5
    assert [r.reminder_id for r in await store.due(NOON)] == ["now"], "the claim of whoever died expires"


async def test_a_failed_try_gives_the_row_back_and_a_row_that_moved_is_not_the_claimed_one():
    store = InMemoryReminderStore(lease_s=30)
    await store.add(row())
    await store.due(NOON)
    assert await store.bump_attempt("r1", NOON) == 1
    assert len(await store.due(NOON)) == 1

    await store.add(row(due=NOON - timedelta(hours=1)))         # moved while it was claimed
    assert await store.mark_sent("r1", NOON) is False
    assert await store.mark_abandoned("r1", NOON, "other") is False
    assert await store.mark_rehearsed("r1", NOON) is False
    assert await store.note_doubt("r1", NOON, "wa") is False
    assert await store.bump_attempt("r1", NOON) == 0
    assert [r.due_at for r in await store.due(NOON)] == [NOON - timedelta(hours=1)]


async def test_scheduling_again_while_it_is_claimed_does_not_hand_it_out_twice():
    store = InMemoryReminderStore(lease_s=30)
    await store.add(row())
    await store.due(NOON)
    await store.add(row(location="room 2"))
    assert await store.due(NOON) == []


@pytest.mark.parametrize("settle, status, error", [
    (lambda s: s.mark_sent("r1", NOON), "delivered", ""),
    (lambda s: s.mark_abandoned("r1", NOON, "401 https://example.com/bot-TOKEN"), "abandoned", "other"),
    (lambda s: s.mark_rehearsed("r1", NOON), "rehearsed", ""),
], ids=["sent", "abandoned", "rehearsed"])
async def test_each_end_says_which_it_was_and_is_not_undone_by_scheduling_again(settle, status, error):
    store = InMemoryReminderStore()
    await store.add(row())
    assert await settle(store) is True
    await store.add(row(due=NOON - timedelta(days=1)))
    r = await store.get("r1", "acme")
    assert (r.sent, r.status, r.last_error, r.delivered_at is not None) == (True, status, error,
                                                                            status == "delivered")
    assert await store.due(NOON) == []
    assert await store.mark_abandoned("r1", r.due_at, "transport") is False, "a terminal row stays as it is"
    assert await store.mark_rehearsed("r1", r.due_at) is False
    assert await store.note_doubt("r1", r.due_at, "wa") is False


def occurrence(due: datetime = NOON, **over) -> Reminder:
    return row(due=due, **{**dict(kind=rem.KIND_SCHEDULED_TASK, task_id="t1"), **over})


@pytest.mark.parametrize("end", ["delivered", "abandoned", "rehearsed"])
async def test_the_next_occurrence_of_a_task_starts_its_row_afresh(end, caplog):
    store = InMemoryReminderStore()
    over = dict(status=end, attempts=3, last_error="transport", doubt_channel="wa", delivered_at=NOON)
    await store.add(occurrence(**over))
    await store.add(occurrence(NOON + timedelta(days=1), **over))      # a copy of the one that ended
    r = await store.get("r1", "acme")
    assert (r.sent, r.status, r.attempts, r.last_error, r.doubt_channel, r.delivered_at) == \
        (False, "pending", 0, "", "", None)
    assert await store.due(NOON) == [] and len(await store.due(NOON + timedelta(days=1))) == 1
    assert not caplog.records


LATER = NOON + timedelta(days=1)


@pytest.mark.parametrize("ended, again", [
    (dict(), dict(due=NOON)), (dict(), dict(due=NOON - timedelta(days=1))), (dict(), dict(task_id="t2")),
    (dict(), dict(kind="")), (dict(kind=""), dict()), (dict(kind="", task_id=""), dict(kind="", task_id="")),
], ids=["same hour", "earlier", "another task", "a task no more", "not a task before", "never a task"])
async def test_an_add_over_a_row_that_ended_is_ignored_and_said(ended, again, caplog):
    store = InMemoryReminderStore()
    await store.add(occurrence(**ended, status="delivered"))
    await store.add(occurrence(**{"due": LATER, **again}))
    assert (await store.get("r1", "acme")).status == "delivered"
    assert await store.due(NOON + timedelta(days=9)) == []
    assert "event=reminder_add_ignored id=r1 tenant=acme status=delivered" in caplog.text
    assert len(caplog.records) == 1 and "hello" not in caplog.text


@pytest.mark.parametrize("store", [InMemoryReminderStore, UnguardedReminderStore])
@pytest.mark.parametrize("bad", [
    NOON.replace(tzinfo=timezone.utc), NOON.replace(tzinfo=ZoneInfo("Asia/Tokyo")), None, NOON.date(),
    "2031-05-06 12:00", 0,
], ids=["utc", "zone", "none", "date", "text", "number"])
async def test_an_hour_in_any_other_form_is_refused_when_it_is_added(bad, store):
    """Kept, it would raise in ``due`` for as long as it is there: nobody of any tenant is sent anything."""
    kept = store()
    await kept.add(row("good"))
    with pytest.raises(ValueError, match="due_at must be a datetime with no time zone") as err:
        await kept.add(row("bad", due=bad))
    assert "2031" not in str(err.value)
    with pytest.raises(ValueError):
        await kept.add(row("good", due=bad))
    assert [(r.reminder_id, r.due_at) for r in await kept.due(NOON)] == [("good", NOON)]


def test_an_aware_instant_becomes_an_hour_through_the_clock():
    instant = datetime(2031, 5, 6, 3, 0, tzinfo=timezone.utc)
    assert rem.wall_hour(WallClock("Asia/Tokyo").to_wall(instant)) == NOON


async def test_an_occurrence_that_has_not_ended_moves_with_what_it_carries():
    """It was tried and is put off: it is the same occurrence, and what is known of it is kept."""
    store = InMemoryReminderStore()
    await store.add(occurrence())
    await store.add(occurrence(LATER, attempts=1, doubt_channel="wa"))
    r = await store.get("r1", "acme")
    assert (r.due_at, r.sent, r.attempts, r.doubt_channel) == (LATER, False, 1, "wa")


async def test_a_claim_ends_with_its_row():
    store = InMemoryReminderStore(lease_s=30)
    for rid in ("sent", "abandoned", "rehearsed", "cancelled"):
        await store.add(row(rid))
    await store.due(NOON)
    await store.mark_sent("sent", NOON)
    await store.mark_abandoned("abandoned", NOON, "other")
    await store.mark_rehearsed("rehearsed", NOON)
    await store.cancel("cancelled", "acme")
    assert store._claims == {}, "nothing piles up in a process that runs for months"
    await store.add(row("cancelled"))
    assert len(await store.due(NOON)) == 1, "asked for again after a cancellation, it goes out now"


async def test_a_delivery_clears_the_error_and_a_doubt_is_kept():
    store = InMemoryReminderStore()
    await store.add(row(last_error="transport"))
    assert await store.note_doubt("r1", NOON, "wa") is True
    await store.mark_sent("r1", NOON)
    r = await store.get("r1", "acme")
    assert (r.last_error, r.doubt_channel) == ("", "wa")
    assert r.delivered_at.tzinfo is not None


async def test_no_tenant_reads_cancels_or_takes_over_the_row_of_another():
    store = InMemoryReminderStore()
    await store.add(row())
    for other in ("globex", "", None):
        assert await store.get("r1", other) is None
        assert await store.cancel("r1", other) is False
    with pytest.raises(TypeError):
        await store.get("r1")
    with pytest.raises(TypeError):
        await store.cancel("r1")
    with pytest.raises(OwnedByAnotherTenant) as err:
        await store.add(row(tenant="globex"))
    assert "acme" not in str(err.value) and "globex" not in str(err.value)
    with pytest.raises(ValueError, match="needs a tenant_id"):
        await store.add(row("r2", tenant=""))
    assert (await store.get("r1", "acme")).tenant_id == "acme"
    assert await store.cancel("r1", "acme") is True
    assert await store.get("r1", "acme") is None


async def test_the_views_are_of_one_tenant_soonest_first():
    store = InMemoryReminderStore()
    send = rem.KIND_SCHEDULED_SEND
    await store.add(row("a2", due=NOON + timedelta(hours=2)))
    await store.add(row("a1", due=NOON + timedelta(hours=1)))
    await store.add(row("s2", kind=send, sender_id="bia", due=NOON + timedelta(hours=4)))
    await store.add(row("s1", kind=rem.KIND_SCHEDULED_GROUP_NOTICE, sender_id="bia", due=NOON))
    await store.add(row("t1", kind=rem.KIND_SCHEDULED_TASK, sender_id="bia"))
    await store.add(row("x1", tenant="globex", kind=send, sender_id="bia"))
    await store.add(row("done", kind=send, sender_id="bia", status="abandoned"))

    def ids(rows):
        return [r.reminder_id for r in rows]
    assert ids(await store.pending("acme", "ana", id_prefix="a")) == ["a1", "a2"]
    assert ids(await store.pending("acme", "ana", id_prefix="a", limit=1)) == ["a1"]
    assert ids(await store.pending("acme", "ana", limit=-3)) == [], "a negative limit is not 'all but 3'"
    assert await store.pending("acme", "bia") == []
    assert ids(await store.scheduled_pending("acme", "bia")) == ["s1", "s2"], "a task is listed by task"
    assert ids(await store.scheduled_pending("acme", "bia", limit=1)) == ["s1"]
    assert await store.scheduled_pending("acme", "bia", limit=-1) == []


async def test_what_a_person_still_has_to_receive_is_of_one_tenant():
    """The same person, known to two tenants by the same id: nothing but the tenant tells the rows apart."""
    store = InMemoryReminderStore()
    for tenant in ("acme", "globex"):
        await store.add(row(f"r-{tenant}", tenant=tenant, kind=rem.KIND_SCHEDULED_SEND, sender_id="bia"))
    for tenant in ("acme", "globex"):
        assert [r.reminder_id for r in await store.pending(tenant, "ana")] == [f"r-{tenant}"]
        assert [r.reminder_id for r in await store.pending(tenant, "ana", id_prefix="r-")] == [f"r-{tenant}"]
        assert [r.reminder_id for r in await store.scheduled_pending(tenant, "bia")] == [f"r-{tenant}"]
    assert await store.pending("", "ana") == []


async def test_the_list_filters_by_status_and_counts_before_paging():
    store = InMemoryReminderStore()
    ends = ["pending", "delivered", "abandoned", "rehearsed", "pending"]
    for i, status in enumerate(ends):
        await store.add(row(f"r{i}", due=NOON + timedelta(hours=i), status=status))
    await store.add(row("x", tenant="globex"))
    want = {"pending": ["r4", "r0"], "sent": ["r3", "r2", "r1"], "delivered": ["r1"], "abandoned": ["r2"],
            "rehearsed": ["r3"], None: ["r4", "r3", "r2", "r1", "r0"], "what": ["r4", "r3", "r2", "r1", "r0"]}
    for status, ids in want.items():
        rows, total = await store.list_reminders("acme", status=status)
        assert ([r.reminder_id for r in rows], total) == (ids, len(ids)), status
    page, total = await store.list_reminders("acme", limit=2, offset=1)
    assert ([r.reminder_id for r in page], total) == (["r3", "r2"], 5)
    assert [r.reminder_id for r in (await store.list_reminders("acme", limit=1, offset=-2))[0]] == ["r4"]
    assert (await store.list_reminders("acme", limit=-1))[0] == []
    assert await store.status_counts("acme") == {"pending": 2, "delivered": 1, "abandoned": 1, "rehearsed": 1}
    assert await store.status_counts("nobody") == {"pending": 0, "delivered": 0, "abandoned": 0, "rehearsed": 0}


async def test_the_unguarded_store_has_none_of_it():
    store = UnguardedReminderStore()
    assert store.lease_s is None, "which is what makes a worker refuse it"
    await store.add(row())
    await store.add(row("later", due=NOON + timedelta(minutes=1)))
    await store.add(row("over", sent=True))
    assert [[r.reminder_id for r in await store.due(NOON)] for _ in range(2)] == [["r1"], ["r1"]]
    assert (await store.get("r1")).tenant_id == "acme"
    assert await store.get("r1", "globex") is None
    await store.add(row(tenant="globex"))
    assert (await store.get("r1")).tenant_id == "globex"
    await store.add(row("r2", tenant=""))
    assert set(await store.status_counts("globex")) == {"pending", "delivered", "abandoned"}
    assert await store.cancel("r1", "acme") is False
    assert await store.cancel("r1") is True


async def test_a_claim_that_was_not_used_is_given_back_and_costs_no_attempt():
    store = InMemoryReminderStore()
    await store.add(row())
    assert await store.release("r1", NOON) is False, "nobody had claimed it"
    assert len(await store.due(NOON)) == 1 and await store.due(NOON) == []
    assert await store.release("r1", NOON + timedelta(hours=1)) is False, "a claim is for its hour"
    assert await store.release("other", NOON) is False
    assert await store.release("r1", NOON) is True and [r.attempts for r in await store.due(NOON)] == [0]
    await store.mark_sent("r1", NOON)
    assert await store.release("r1", NOON) is False and await store.due(NOON) == []


def test_every_field_is_what_a_person_asked_for_unless_the_worker_writes_it():
    """A field added to the row later counts as a change of the message without anybody listing it."""
    asked = rem.asked_for(row())
    assert len(asked) + len(rem.WRITTEN_BY_THE_WORKER) == len(fields(Reminder))
    assert rem.asked_for(row(sent=True, attempts=3, doubt_channel="wa", last_error="other")) == asked
    assert rem.asked_for(replace(row(), summary="other words")) != asked
    assert rem.asked_for(replace(row(), recipient="bia")) != asked
