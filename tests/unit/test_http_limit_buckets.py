"""The two stores: what one of them forgets, how large it grows, and what the other says of a failure."""

from __future__ import annotations

import logging
import math
import random
from collections import Counter

import pytest

from cogno_sync.http_limits.buckets import MAX_CALLERS, ProcessBuckets, RedisBuckets, buckets_for
from cogno_sync.http_limits.limits import Allowance, BucketStore, Limit, Limiter, Outcome, StoreUnreadable
from cogno_sync.ratelimit import (
    _LUA_TOKEN_BUCKET,
    InMemoryTokenBucketLimiter,
    RateLimitDecision,
    RedisTokenBucketLimiter,
)

TWO = Allowance(burst=2, rate_per_sec=0.5)          # full again after 4 s


class Clock:
    def __init__(self, at: float = 100.0) -> None:
        self.at = at

    def __call__(self) -> float:
        return self.at


async def _says(store, *callers, limit="gate", allowance=TWO):
    return [(await store.take(limit, caller, allowance)).allowed for caller in callers]


# ── one process: the bucket ──────────────────────────────────────────────────────────

async def test_the_burst_then_a_wait_then_one_more():
    clock = Clock()
    store = ProcessBuckets(clock=clock)
    assert await _says(store, "a", "a", "a") == [True, True, False]
    assert await store.take("gate", "a", TWO) == RateLimitDecision(False, retry_after=2.0)
    clock.at += 1.0
    assert await store.take("gate", "a", TWO) == RateLimitDecision(False, retry_after=1.0)
    clock.at += 1.0
    assert await _says(store, "a", "a") == [True, False]


async def test_a_quiet_hour_does_not_save_calls_up():
    clock = Clock()
    store = ProcessBuckets(clock=clock)
    await _says(store, "a")
    clock.at += 3600
    assert await _says(store, "a", "a", "a") == [True, True, False]


async def test_one_caller_does_not_spend_what_another_has_nor_one_limit_what_the_other_has():
    store = ProcessBuckets(clock=Clock())
    assert await _says(store, "a", "a", "a", "b") == [True, True, False, True]
    assert await _says(store, "a", limit="menu") == [True]


async def test_a_clock_that_goes_back_adds_nothing_until_it_has_caught_up():
    clock = Clock()
    store = ProcessBuckets(clock=clock)
    assert await _says(store, "a", "a") == [True, True]
    for at in (40.0, 100.0, 40.0, 101.9):
        clock.at = at
        assert await _says(store, "a") == [False], at
    clock.at = 102.0
    assert await _says(store, "a", "a") == [True, False]


@pytest.mark.parametrize("now", [math.nan, math.inf, -math.inf])
async def test_a_clock_that_tells_no_time_counts_nothing_and_says_so(now):
    clock = Clock()
    store = ProcessBuckets(clock=clock)
    await _says(store, "a", "a")
    clock.at = now
    with pytest.raises(StoreUnreadable):
        await store.take("gate", "a", TWO)
    assert not (await Limiter(store).check(Limit("gate", TWO), "a")).allowed
    clock.at = 100.0
    assert await _says(store, "a") == [False]


def test_it_reads_a_clock_of_its_own_when_it_is_given_none():
    import time
    assert ProcessBuckets()._clock is time.monotonic


# ── one process: the ceiling ─────────────────────────────────────────────────────────

async def test_a_flood_of_callers_that_never_repeat_takes_no_more_room():
    """The bound is a count: 20 000 callers, 300 places, and never more than one bucket beside them."""
    store = ProcessBuckets(max_callers=300, clock=Clock())
    most, let_through = 0, 0
    for n in range(20_000):
        let_through += (await store.take("gate", f"stranger {n}", TWO)).allowed
        most = max(most, len(store))
    assert most == len(store) == 301
    assert let_through == 302                       # one each for the 300, and one shared bucket


async def test_a_flood_gives_no_spent_bucket_back_its_calls():
    store = ProcessBuckets(max_callers=300, clock=Clock())
    assert await _says(store, "guesser", "guesser", "guesser") == [True, True, False]
    for n in range(5_000):
        await store.take("gate", f"stranger {n}", TWO)
    assert await _says(store, "guesser") == [False]


async def test_a_flood_on_one_limit_does_not_touch_another():
    store = ProcessBuckets(max_callers=10, clock=Clock())
    for n in range(1_000):
        await store.take("menu", f"stranger {n}", TWO)
    assert await _says(store, *(f"known {n}" for n in range(10))) == [True] * 10


async def test_a_place_is_given_back_when_its_bucket_is_full_again_and_nothing_is_lost():
    clock = Clock()
    store = ProcessBuckets(max_callers=2, clock=clock)
    assert await _says(store, "a", "b", "b") == [True, True, True]
    clock.at = 101.5                                # `a` spent one, and is full at 102
    await _says(store, "c")
    assert set(store._tables["gate"].callers) == {"a", "b"} and len(store) == 3     # `c` has no place
    clock.at = 102.0
    assert await _says(store, "d") == [True]
    assert set(store._tables["gate"].callers) == {"b", "d"} and len(store) == 3
    assert await _says(store, "b", "b") == [True, False]        # what `b` owes was not forgotten


async def test_at_most_two_places_are_given_back_for_each_new_caller():
    """So no call pays for the whole table, and a table that filled up still empties."""
    clock = Clock()
    store = ProcessBuckets(max_callers=100, clock=clock)
    await _says(store, *(f"old {n}" for n in range(100)))
    clock.at += 60
    held = []
    for n in range(100):
        await store.take("gate", f"new {n}", TWO)
        held.append(len(store))
    assert held == [*range(99, 49, -1), *range(51, 101)]        # two go and one comes, until none is old


async def test_the_quietest_caller_is_the_first_to_go():
    clock = Clock()
    store = ProcessBuckets(max_callers=2, clock=clock)
    await _says(store, "a")
    clock.at += 1
    await _says(store, "b")
    clock.at += 0.9
    await _says(store, "a")                         # `a` called again: `b` is now the quietest
    clock.at += 1.2                                 # `b` is full again, `a` is not
    await _says(store, "c")
    assert set(store._tables["gate"].callers) == {"a", "c"}


async def test_nobody_is_ever_allowed_more_than_the_limit_however_crowded_it_is():
    """Whoever moves from the shared bucket to one of their own begins with what the shared one has. The
    reference is a bucket per caller with no ceiling, fed only with the calls that went through: it would
    have refused the first one too many."""
    draw = random.Random(20310)
    for max_callers in (1, 2, 5):
        clock = Clock()
        store = ProcessBuckets(max_callers=max_callers, clock=clock)
        exact = InMemoryTokenBucketLimiter(rate_per_sec=0.5, burst=2, clock=clock)
        seen: "Counter[bool]" = Counter()
        for _ in range(4_000):
            clock.at += draw.choice([0, 0, 0.3, 1, 2.5])
            caller = f"c{draw.randrange(12)}"
            allowed = (await store.take("gate", caller, TWO)).allowed
            seen[allowed] += 1
            if allowed:
                assert (await exact.check(caller)).allowed, caller
        assert min(seen[True], seen[False]) > 200


async def test_who_moves_to_a_place_of_their_own_begins_with_what_the_shared_bucket_has():
    clock = Clock()
    store = ProcessBuckets(max_callers=1, clock=clock)
    assert await _says(store, "a", "b", "b", "b") == [True, True, True, False]
    clock.at += 2.0                                 # `a` is full again; the shared one has a single call
    assert await _says(store, "b", "b") == [True, False]


async def test_the_same_answers_as_the_limiter_without_a_ceiling_while_there_is_room():
    draw = random.Random(7)
    for allowance in (TWO, Allowance(burst=5, rate_per_sec=3.0), Allowance.one_every(70, burst=1)):
        clock = Clock()
        store = ProcessBuckets(clock=clock)
        plain = InMemoryTokenBucketLimiter(rate_per_sec=allowance.rate_per_sec, burst=allowance.burst,
                                           clock=clock)
        for _ in range(3_000):
            clock.at += draw.choice([0, 0, 0.01, 0.4, 3, draw.random() * 90])
            caller = f"c{draw.randrange(9)}"
            assert await store.take("gate", caller, allowance) == await plain.check(caller)


async def test_a_crowded_table_says_it_once_and_again_only_after_it_was_half_empty(caplog):
    clock = Clock()
    store = ProcessBuckets(max_callers=4, clock=clock)
    with caplog.at_level(logging.INFO):
        for n, clock.at in enumerate((100.0, 100.5, 101.0, 101.5)):
            await _says(store, f"c{n}")
        await _says(store, *(f"d{n}" for n in range(30)))
        for n, clock.at in enumerate((102.0, 102.5, 103.0)):    # a place is given back, and taken at once
            await _says(store, f"e{n}", f"f{n}")
    said = [r.getMessage() for r in caplog.records]
    assert len(said) == 1 and said[0].startswith("event=http_limit_crowded limit=gate callers=4 ")
    assert caplog.records[0].levelname == "WARNING"
    clock.at = 200.0
    caplog.clear()
    with caplog.at_level(logging.INFO):
        await _says(store, *(f"g{n}" for n in range(3)))
        assert caplog.records == []
        await _says(store, *(f"h{n}" for n in range(30)))
    assert len(caplog.records) == 1


@pytest.mark.parametrize("places, calls", [
    (1, [(100.0, "a b c"), (102.0, "d e")]),
    (4, [(100.0, "a b"), (101.5, "c d e"), (102.0, "f g h")])], ids=["one place", "exactly half"])
async def test_half_empty_is_enough_for_it_to_be_said_again(places, calls, caplog):
    clock = Clock()
    store = ProcessBuckets(max_callers=places, clock=clock)
    with caplog.at_level(logging.INFO):
        for clock.at, callers in calls:
            await _says(store, *callers.split())
    assert len(caplog.records) == 2


@pytest.mark.parametrize("most", [0, -1, 2.0, True, None, math.inf])
def test_the_ceiling_is_a_count(most):
    with pytest.raises(ValueError, match="^max_callers must"):
        ProcessBuckets(max_callers=most)


async def test_there_is_a_ceiling_when_nobody_names_one():
    assert ProcessBuckets()._max == MAX_CALLERS == 65_536


# ── Redis ────────────────────────────────────────────────────────────────────────────

class Client:
    """``eval`` answers, or raises, what it is told to."""

    def __init__(self, answer) -> None:
        self.answer = answer
        self.asked: "list[tuple]" = []

    async def eval(self, *args):
        self.asked.append(args)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


async def test_redis_is_asked_with_the_script_the_other_limiter_uses():
    ours, theirs = Client([1, 0]), Client([1, 0])
    assert await RedisBuckets(ours, key_prefix="app:").take("gate", "abc", TWO) == RateLimitDecision(True)
    await RedisTokenBucketLimiter(theirs, key_prefix="app:gate:", rate_per_sec=0.5, burst=2).check("abc")
    assert ours.asked == theirs.asked == [(_LUA_TOKEN_BUCKET, 1, "app:gate:abc", 0.5, 2)]


@pytest.mark.parametrize("answer, decision", [
    ([1, 0], RateLimitDecision(True)), ((1, 0), RateLimitDecision(True)),
    ([1, 900], RateLimitDecision(True)), ([0, 1500], RateLimitDecision(False, retry_after=1.5))],
    ids=["allowed", "a tuple", "allowed, with a wait", "refused"])
async def test_what_redis_answers(answer, decision):
    assert await RedisBuckets(Client(answer)).take("gate", "abc", TWO) == decision


@pytest.mark.parametrize("answer", [
    None, "10", b"10", 1, [], [1], [1, 0, 0], [None, 0], [True, 0], ["1", 0], [2, 0], [-1, 0], [1, 0.0]],
    ids=lambda answer: f"{type(answer).__name__} {answer}")
async def test_an_answer_that_is_not_the_scripts_counts_nothing(answer):
    with pytest.raises(StoreUnreadable):
        await RedisBuckets(Client(answer)).take("gate", "abc", TWO)


async def test_a_redis_that_fails_raises_and_the_limiter_closes_the_route():
    """The opposite of the limiter beside it, over the same broken client."""
    broken = Client(ConnectionError("nobody there"))
    with pytest.raises(ConnectionError):
        await RedisBuckets(broken).take("gate", "abc", TWO)
    result = await Limiter(RedisBuckets(broken)).check(Limit("gate", TWO), "a")
    assert (result.outcome, result.error) == (Outcome.UNREADABLE, "ConnectionError")
    assert (await RedisTokenBucketLimiter(broken, rate_per_sec=0.5, burst=2).check("a")).allowed is True


def test_its_keys_do_not_meet_those_of_the_other_limiter():
    assert RedisBuckets(Client(None))._key("gate:abc") == "cogno:http-limit:gate:abc"
    assert not RedisTokenBucketLimiter(Client(None), rate_per_sec=1, burst=1)._key("x").startswith("cogno:http")


def test_it_needs_a_client_or_a_url():
    with pytest.raises(ValueError):
        RedisBuckets()
    assert isinstance(RedisBuckets(url="redis://cache.example"), BucketStore)


# ── which one ────────────────────────────────────────────────────────────────────────

def test_with_a_client_it_is_the_shared_one_whatever_else_is_said(caplog):
    client = Client(None)
    for asked in (False, True):
        store = buckets_for(client, per_process_without_client=asked, key_prefix="app:")
        assert isinstance(store, RedisBuckets) and store._conn() is client and store._key("k") == "app:k"
    assert buckets_for(client)._key("k") == "cogno:http-limit:k"
    assert caplog.records == []


@pytest.mark.parametrize("asked", [False, None, 1, "true", "yes"])
def test_without_a_client_nothing_counts_per_process_unless_it_is_asked_by_name(asked):
    with pytest.raises(ValueError, match="per_process_without_client=True"):
        buckets_for(None, per_process_without_client=asked)
    with pytest.raises(ValueError):
        buckets_for(None)


async def test_asked_by_name_it_counts_per_process_and_says_so(caplog):
    clock = Clock()
    with caplog.at_level(logging.INFO):
        store = buckets_for(None, per_process_without_client=True, max_callers=1, clock=clock)
    assert [r.levelname for r in caplog.records] == ["WARNING"]
    assert caplog.records[0].getMessage().startswith("event=http_limit_per_process ")
    assert isinstance(store, ProcessBuckets) and store._clock is clock
    await _says(store, "a", "b", "c")
    assert len(store) == 2


def test_an_empty_url_is_not_a_client():
    """An unset variable read with a default of ``""`` must not turn into a store."""
    with pytest.raises(ValueError):
        buckets_for("", per_process_without_client=True)
