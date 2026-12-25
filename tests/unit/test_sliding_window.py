"""The exact sliding window — one pure rule, and the three readers that must agree on it.

The replay over a history and the store that serves live traffic run the SAME ``evaluate``; most
of this file drives the replay because it is the cheapest way to say a timeline, and the stores
are then held to its answers. Every instant is given: nothing here reads a clock.
"""

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import inspect
import json
import traceback
from dataclasses import replace

import pytest

from cogno_sync import sliding_window
from cogno_sync.sliding_window import (
    RATE_LIMITED_CONTACT,
    RATE_LIMITED_TENANT,
    InMemoryRateStore,
    KeyState,
    RateLimits,
    RateStore,
    RateStoreContended,
    RedisRateStore,
    evaluate,
    replay,
)

CONTACT = RateLimits(per_minute=6, per_hour=40)
OFF = RateLimits()


def _burst(sender: str, n: int, *, start: float = 0.0, step: float = 1.0):
    return [(sender, start + i * step) for i in range(n)]


def _replay(rows, **kw):
    return replay(rows, contact_limits=CONTACT, **kw)


# ── the limits ───────────────────────────────────────────────────────────────────────
def test_a_zero_switches_a_window_off_and_no_limits_is_the_default():
    assert not OFF.enabled and OFF.windows() == () and OFF.horizon_s == 0.0
    assert RateLimits(per_minute=3).windows() == (("minute", 60.0, 3),)
    assert RateLimits(per_hour=5).windows() == (("hour", 3600.0, 5),)
    assert CONTACT.enabled and CONTACT.horizon_s == 3600.0


# ── the rule ─────────────────────────────────────────────────────────────────────────
def test_six_in_a_minute_pass_and_the_seventh_is_refused():
    """Mutation: ``len(inside) >= limit`` → ``> limit`` in ``_binding_window`` lets the 7th by."""
    assert [(t.sender, t.at, t.code, t.window) for t in _replay(_burst("ana", 7))] == [
        ("ana", 6.0, RATE_LIMITED_CONTACT, "minute")]


def test_six_pass_untouched():
    """The other half of the pair above: 6 is the limit, not 5."""
    assert _replay(_burst("ana", 6)) == []


def test_the_minute_window_slides_exactly():
    """What counts is after ``t - 60``: a delivery exactly 60 s after the oldest admitted one is
    admitted, one a millisecond earlier is not."""
    base = _burst("ana", 6)
    assert [t.at for t in _replay(base + [("ana", 59.999)])] == [59.999]
    assert _replay(base + [("ana", 60.0)]) == []


def test_refused_deliveries_do_not_spend_the_budget():
    """Had the refusals counted, the window would stay full for as long as the bot kept sending,
    and no delivery would ever be admitted again."""
    trips = _replay(_burst("bot", 100, step=0.5) + [("bot", 60.0)])
    assert len(trips) == 94 and 60.0 not in [t.at for t in trips]


def test_the_hour_window_refuses_a_steady_rhythm_the_minute_one_allows():
    trips = _replay(_burst("ana", 41, step=59.0))
    assert [(t.at, t.window) for t in trips] == [(40 * 59.0, "hour")]


def test_when_both_windows_refuse_the_one_shut_LONGEST_is_reported():
    """``retry_after_s`` is when a delivery can pass, and that needs every window open."""
    state = KeyState(admitted=(0.0, 1.0))
    out = evaluate(state, KeyState(), 2.0, contact_limits=RateLimits(per_minute=2, per_hour=2),
                   tenant_limits=OFF)
    assert (out.refusal.window, out.refusal.retry_after_s) == ("hour", 3598.0)


def test_another_contact_of_the_same_tenant_is_not_affected():
    trips = _replay(_burst("ana", 30, step=0.2) + _burst("bob", 5, start=1.0))
    assert ({t.sender for t in trips}, len(trips)) == ({"ana"}, 24)


# ── episodes ─────────────────────────────────────────────────────────────────────────
def test_one_notice_per_episode_and_the_episode_ends_when_the_window_empties():
    """A refusal after a slot drained but BEFORE the window emptied is the same episode; one
    after the window emptied is a new one, and it is told again."""
    timeline = (_burst("ana", 8)                        # 6 admitted (0..5), refused at 6 and 7
                + [("ana", 60.5), ("ana", 60.6)]        # a slot drained: admitted, then full again
                + _burst("ana", 7, start=200.0))        # empty since 120.5 → a new episode
    assert [(t.at, t.new_episode, t.notify) for t in _replay(timeline)] == [
        (6.0, True, True), (7.0, False, False), (60.6, False, False), (206.0, True, True)]


def test_the_end_of_an_episode_reports_how_many_it_refused():
    limits = {"contact_limits": RateLimits(per_minute=1), "tenant_limits": OFF}
    out = evaluate(KeyState(), KeyState(), 0.0, **limits)
    for at in (1.0, 2.0, 3.0):
        out = evaluate(out.contact, out.tenant, at, **limits)
        assert not out.allowed and out.closed == ()
    assert out.contact.episode.denied == 3
    out = evaluate(out.contact, out.tenant, 60.0, **limits)
    assert out.allowed and out.closed == ((RATE_LIMITED_CONTACT, 3),)


def test_an_instant_AHEAD_of_this_one_counts_and_does_not_end_the_episode():
    """Two workers read their clocks and then race to the state, so the earlier instant may land
    last. What it finds ahead of itself was admitted all the same: it fills the window, and the
    episode it belongs to is still open, so nobody is told twice."""
    limits = {"contact_limits": RateLimits(per_minute=1), "tenant_limits": OFF}
    first = evaluate(KeyState(), KeyState(), 10.1, **limits)
    second = evaluate(first.contact, first.tenant, 10.2, **limits)
    assert first.allowed and second.refusal.notify
    late = evaluate(second.contact, second.tenant, 10.0, **limits)
    assert not late.allowed and late.contact.admitted == (10.1,)
    assert (late.refusal.new_episode, late.refusal.notify, late.closed) == (False, False, ())
    assert late.contact.episode.denied == 2 and late.refusal.retry_after_s == pytest.approx(60.1)


# ── the tenant's ceiling ─────────────────────────────────────────────────────────────
def test_the_tenant_ceiling_is_off_unless_it_is_given():
    assert _replay([(f"contact-{i:03d}", i * 0.5) for i in range(100)]) == []


def test_the_tenant_ceiling_is_one_episode_and_tells_each_contact_once():
    many = [(f"contact-{i:03d}", i * 1.0) for i in range(13)] + [("contact-011", 13.0)]
    trips = _replay(many, tenant_limits=RateLimits(per_minute=10))
    assert [(t.sender, t.code, t.new_episode, t.notify) for t in trips] == [
        ("contact-010", RATE_LIMITED_TENANT, True, True),
        ("contact-011", RATE_LIMITED_TENANT, False, True),
        ("contact-012", RATE_LIMITED_TENANT, False, True),
        ("contact-011", RATE_LIMITED_TENANT, False, False),   # already told in this episode
    ]


def test_the_contacts_own_limit_is_decided_before_the_tenants():
    trips = _replay(_burst("ana", 7), tenant_limits=RateLimits(per_minute=6))
    assert [t.code for t in trips] == [RATE_LIMITED_CONTACT]


def test_admission_is_all_or_nothing_over_the_two_keys():
    limits = {"contact_limits": RateLimits(per_minute=1), "tenant_limits": RateLimits(per_minute=5)}
    first = evaluate(KeyState(), KeyState(), 0.0, **limits)
    second = evaluate(first.contact, first.tenant, 1.0, **limits)
    assert first.allowed and second.refusal.code == RATE_LIMITED_CONTACT
    assert second.tenant.admitted == first.tenant.admitted == (0.0,)
    limits = {"contact_limits": RateLimits(per_minute=5), "tenant_limits": RateLimits(per_minute=1)}
    other = evaluate(KeyState(), first.tenant, 2.0, **limits)
    assert other.refusal.code == RATE_LIMITED_TENANT and other.contact.admitted == ()


# ── the replay ───────────────────────────────────────────────────────────────────────
def test_replay_takes_datetimes_and_puts_the_deliveries_in_time_order():
    t0 = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    rows = [("ana", t0 + dt.timedelta(seconds=i)) for i in range(7)]
    assert [t.at for t in _replay(reversed(rows))] == [t0.timestamp() + 6]


# ── the stores ───────────────────────────────────────────────────────────────────────
async def _send(store, sender, at, *, tenant_limits=OFF):
    return await store.evaluate(f"c:{sender}", "t:acme", at, contact_limits=CONTACT,
                                tenant_limits=tenant_limits)


async def _through(store, rows, *, tenant_limits=OFF):
    refused = []
    for sender, at in rows:
        out = await _send(store, sender, at, tenant_limits=tenant_limits)
        if not out.allowed:
            refused.append((sender, at, out.refusal.code, out.refusal.notify))
    return refused


def _tuples(trips):
    return [(t.sender, t.at, t.code, t.notify) for t in trips]


def _mixed_timeline():
    return sorted(_burst("ana", 12) + _burst("bob", 3, start=2.0)
                  + [(f"contact-{i}", 30.0 + i) for i in range(12)], key=lambda r: r[1])


async def test_the_in_memory_store_decides_what_the_replay_decides():
    rows, tenant = _mixed_timeline(), RateLimits(per_minute=18)
    got = await _through(InMemoryRateStore(), rows, tenant_limits=tenant)
    assert got == _tuples(_replay(rows, tenant_limits=tenant)) and got


async def test_the_in_memory_store_forgets_idle_keys():
    store = InMemoryRateStore(sweep_every=1)
    await _through(store, _burst("ana", 3))
    assert store.keys() == {"c:ana"}                 # a ceiling that is off keeps no state at all
    await _through(store, [("bob", 10_000.0)])
    assert store.keys() == {"c:bob"}                 # ana's hour is over


async def test_a_sweep_forgets_each_key_by_ITS_OWN_horizon():
    """One store, two limits: the call that happens to sweep may have a one-minute window, and
    that says nothing about a contact who is counted by the hour."""
    store = InMemoryRateStore(sweep_every=1)
    hourly, by_minute = RateLimits(per_hour=2), RateLimits(per_minute=2)

    async def send(sender, at, limits):
        return (await store.evaluate(f"c:{sender}", "t:acme", at, contact_limits=limits,
                                     tenant_limits=OFF)).allowed

    assert [await send("ana", at, hourly) for at in (0.0, 1.0, 2.0)] == [True, True, False]
    assert await send("bob", 200.0, by_minute)       # sweeps, and ana's two are still inside
    assert store.keys() == {"c:ana", "c:bob"}
    assert not await send("ana", 201.0, hourly)
    assert await send("eve", 300.0, by_minute)
    assert store.keys() == {"c:ana", "c:eve"}        # bob's minute is over, ana's hour is not
    assert await send("eve", 3801.0, by_minute)
    assert store.keys() == {"c:eve"}


class _FakePipeline:
    """The slice of ``redis.asyncio`` the store uses: WATCH, immediate GETs, MULTI, buffered
    SET/DELETE, EXECUTE, and a ``WatchError`` when a watched key moved in between."""

    def __init__(self, redis: "_FakeRedis") -> None:
        self._r = redis
        self._watched: dict = {}
        self._buffer: list = []
        self._multi = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def watch(self, *keys):
        if self._r.hung:
            await self._r.time_out()
        self._watched = {k: self._r.version.get(k, 0) for k in keys}

    async def get(self, key):
        await asyncio.sleep(0)                       # a round trip: other tasks run here
        return self._r.kv.get(key)

    def multi(self):
        self._multi = True

    def set(self, key, value, ex=None):
        assert self._multi
        self._buffer.append(("set", key, value, ex))

    def delete(self, key):
        assert self._multi
        self._buffer.append(("delete", key))

    async def execute(self):
        from redis.exceptions import WatchError
        if self._r.rivals:                           # another worker's delivery landed in between
            key, at = self._r.rivals.pop(0)
            state = KeyState.loads(self._r.kv.get(key))
            self._r.kv[key] = replace(state, admitted=state.admitted + (at,)).dumps()
            self._r.version[key] = self._r.version.get(key, 0) + 1
        if any(self._r.version.get(k, 0) != v for k, v in self._watched.items()):
            raise WatchError("watched key changed")
        for op in self._buffer:
            if op[0] == "set":
                self._r.kv[op[1]], self._r.ttl[op[1]] = op[2], op[3]
            else:
                self._r.kv.pop(op[1], None)
            self._r.version[op[1]] = self._r.version.get(op[1], 0) + 1


TIMEOUT_S = 5.0


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict = {}
        self.ttl: dict = {}
        self.version: dict = {}
        self.rivals: "list[tuple[str, float]]" = []
        self.broken = False
        self.hung = False
        self.waited = 0.0                            # seconds spent on timeouts, one after another

    async def time_out(self):
        """A hung server as its client sees it: the whole timeout goes by, and then it raises."""
        from redis.exceptions import TimeoutError as RedisTimeout
        await asyncio.sleep(0)                       # everybody else runs while this one waits
        self.waited += TIMEOUT_S
        raise RedisTimeout("Timeout reading from socket")

    def pipeline(self, transaction=True):
        if self.broken:
            raise ConnectionError("redis is down")
        return _FakePipeline(self)


async def test_the_redis_store_decides_what_the_replay_decides():
    rows, tenant, r = _mixed_timeline(), RateLimits(per_minute=18), _FakeRedis()
    got = await _through(RedisRateStore(r), rows, tenant_limits=tenant)
    assert got == _tuples(_replay(rows, tenant_limits=tenant)) and got


async def test_the_redis_keyspace_is_bounded_and_holds_only_what_was_admitted():
    r = _FakeRedis()
    await _through(RedisRateStore(r), _burst("ana", 12))
    assert set(r.kv) == {"cogno:inrate:c:ana"}       # nothing for a tenant with no ceiling
    assert r.ttl == {"cogno:inrate:c:ana": 3601}     # the longest window + 1 s
    assert len(json.loads(r.kv["cogno:inrate:c:ana"])["a"]) == 6


async def test_a_state_that_became_empty_is_deleted():
    r = _FakeRedis()
    r.kv["cogno:inrate:t:acme"] = KeyState(admitted=(1.0,)).dumps()
    await _through(RedisRateStore(r), [("ana", 2.0)])     # the tenant's ceiling was switched off
    assert set(r.kv) == {"cogno:inrate:c:ana"}


@pytest.mark.parametrize("landed", [[6.1, 6.2], [7.1, 7.2]], ids=["before_it", "ahead_of_it"])
@pytest.mark.parametrize("already,refused", [(3, False), (4, True)])
async def test_a_contended_write_is_decided_AGAIN(already, refused, landed):
    """Two workers on one contact at once: the loser re-reads, so the limit holds across workers
    instead of admitting one per worker. The other worker's writes ADMIT a delivery each, so a
    store that kept its first reading would let a seventh through; so would one that looked only
    at the instants before its own."""
    r = _FakeRedis()
    store = RedisRateStore(r)
    await _through(store, _burst("ana", already))
    r.rivals = [("cogno:inrate:c:ana", at) for at in landed]
    assert bool(await _through(store, [("ana", 7.0)])) is refused
    stored = json.loads(r.kv["cogno:inrate:c:ana"])["a"]
    assert r.rivals == [] and stored[already:already + 2] == landed and len(stored) == 6


async def test_two_stores_on_one_redis_admit_the_limit_and_NOT_one_more():
    """One slot left, two workers. Both read their clocks, then race: the later instant lands
    first, and the earlier one loses the write and decides again. Mutation: count only up to
    ``now`` in ``_binding_window`` and it does not see what beat it, so seven are admitted."""
    r = _FakeRedis()
    one, two = RedisRateStore(r), RedisRateStore(r)
    await _through(one, _burst("ana", 5))
    first, last = await asyncio.gather(_send(two, "ana", 10.1), _send(one, "ana", 10.0))
    assert (first.allowed, last.allowed) == (True, False)
    assert json.loads(r.kv["cogno:inrate:c:ana"])["a"] == [0.0, 1.0, 2.0, 3.0, 4.0, 10.1]


async def test_a_burst_in_ONE_process_is_counted_and_never_contended():
    """Fifty at once on one contact, all in flight together: six pass, the rest are refused by
    the rule. Without turns inside the process they would beat each other to every write, and the
    caller would be left with a contention error where there was an answer."""
    r = _FakeRedis()
    store = RedisRateStore(r)
    outs = await asyncio.gather(
        *(_send(store, "ana", 1.0 + i / 100) for i in range(50)), return_exceptions=True)
    assert [o for o in outs if isinstance(o, BaseException)] == []
    assert sum(o.allowed for o in outs) == 6
    assert len(json.loads(r.kv["cogno:inrate:c:ana"])["a"]) == 6


async def test_whoever_queued_behind_a_HUNG_store_waits_ONE_timeout_and_not_one_each():
    """Twenty deliveries at once and a Redis that hangs. Taking turns must not turn one timeout
    into twenty in a row: the one in front waits it out, and the rest receive what it received."""
    from redis.exceptions import TimeoutError as RedisTimeout
    r = _FakeRedis()
    r.hung = True
    store = RedisRateStore(r)

    async def fails(i):
        with pytest.raises(RedisTimeout) as said:
            await _send(store, f"contact-{i}", 1.0)
        return said.value, r.waited, len(traceback.extract_tb(said.value.__traceback__))

    got = await asyncio.wait_for(asyncio.gather(*(fails(i) for i in range(20))), 5)
    assert {waited for _, waited, _ in got} == {TIMEOUT_S}
    assert all(error is got[0][0] for error, _, _ in got)
    assert max(depth for _, _, depth in got) == got[0][2]     # a traceback of its own, not all 20
    await fails(20)                                  # who arrives AFTER it asks the store again
    assert r.waited == 2 * TIMEOUT_S


async def test_a_store_that_failed_answers_again_when_redis_does():
    """The turn is given back on the way out of an error: one bad minute of Redis must not leave
    every later delivery waiting for a turn nobody holds."""
    r = _FakeRedis()
    store = RedisRateStore(r)
    r.broken = True
    with pytest.raises(ConnectionError):
        await _send(store, "ana", 0.0)
    r.broken = False
    assert (await asyncio.wait_for(_send(store, "ana", 1.0), 5)).allowed


async def test_only_an_ERROR_of_the_store_is_shared_with_who_waited():
    """Contention is about the keys of ONE delivery, and a caller that gave up says nothing about
    the store: whoever was behind either of them gets its own answer."""
    r = _FakeRedis()
    r.rivals = [("cogno:inrate:c:ana", 0.5)]
    store = RedisRateStore(r, max_attempts=1)
    ana, bob = await asyncio.gather(_send(store, "ana", 1.0), _send(store, "bob", 1.0),
                                    return_exceptions=True)
    assert isinstance(ana, RateStoreContended) and bob.allowed
    left, behind = (asyncio.create_task(_send(store, who, 2.0)) for who in ("ana", "bob"))
    await asyncio.sleep(0)                           # one holds the turn, the other waits for it
    left.cancel()
    assert (await asyncio.wait_for(behind, 5)).allowed and left.cancelled()


async def test_the_redis_store_RAISES_and_the_caller_decides():
    """The one adapter here that does not fail open by itself: it cannot know whether a delivery
    it did not count should pass."""
    contended = _FakeRedis()
    contended.rivals = [("cogno:inrate:c:ana", i / 1000) for i in range(5)]
    with pytest.raises(RateStoreContended):
        await _through(RedisRateStore(contended, max_attempts=3), [("ana", 1.0)])
    assert len(contended.rivals) == 2                # three attempts, three landed before it
    assert KeyState.loads(contended.kv["cogno:inrate:c:ana"]).admitted == (0.0, 0.001, 0.002)
    down = _FakeRedis()
    down.broken = True
    with pytest.raises(ConnectionError):
        await _through(RedisRateStore(down), [("ana", 0.0)])


def test_both_stores_are_the_port():
    assert isinstance(InMemoryRateStore(), RateStore)
    assert isinstance(RedisRateStore(_FakeRedis()), RateStore)


# ── the stored form ──────────────────────────────────────────────────────────────────
def test_the_stored_form_is_FROZEN_and_comes_back():
    """Workers of two versions share the keys during a roll-out: these bytes are a contract."""
    out = evaluate(KeyState(admitted=(1.0, 2.5)), KeyState(), 3.0,
                   contact_limits=RateLimits(per_minute=2), tenant_limits=OFF)
    assert out.contact.dumps() == '{"a":[1.0,2.5],"e":[3.0,60.0,1],"t":null}'
    told = KeyState(admitted=(1.0,), told_tenant_episode=3.0)
    assert told.dumps() == '{"a":[1.0],"e":null,"t":3.0}'
    for state in (out.contact, told):
        assert KeyState.loads(state.dumps()) == KeyState.loads(state.dumps().encode()) == state


@pytest.mark.parametrize("raw", [None, "", b"", "{not json", "[]", '{"a":["x"]}', '{"e":[1]}'])
def test_an_unreadable_state_is_a_fresh_window(raw):
    assert KeyState.loads(raw) == KeyState()


# ── no clock ─────────────────────────────────────────────────────────────────────────
def test_the_module_never_reads_a_clock():
    """The replay is the live rule only as long as the instant is always an argument. A clock read
    anywhere in here would make a recorded history answer for the day it is replayed."""
    tree = ast.parse(inspect.getsource(sliding_window))
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    calls = {n.func.attr for n in ast.walk(tree)
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    assert "asyncio" in imported and "timestamp" in calls, "else this reads nothing"
    assert "time" not in imported and not calls & {"now", "utcnow", "today", "monotonic"}
