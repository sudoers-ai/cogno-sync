"""One limit, one caller, one typed answer: the numbers, the names, and every way a store can fail."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
from dataclasses import FrozenInstanceError

import pytest
import virtual_time

from cogno_sync.http_limits.limits import (
    MAX_BURST,
    MAX_REFILL_S,
    STORE_WAIT_S,
    Allowance,
    BucketStore,
    Limit,
    Limiter,
    LimitResult,
    Outcome,
    StoreUnreadable,
)
from cogno_sync.ratelimit import InMemoryTokenBucketLimiter, RateLimitDecision

GATE = Limit("gate", Allowance(burst=2, rate_per_sec=0.5))
MENU = Limit("menu", Allowance(burst=2, rate_per_sec=0.5), protected=False)
CALLER = "198.51.100.23"


class Says:
    """A store that answers, or raises, what it is told to, and remembers what it was asked."""

    def __init__(self, *answers) -> None:
        self.answers = list(answers)
        self.asked: "list[tuple]" = []

    async def take(self, limit, caller, allowance):
        self.asked.append((limit, caller, allowance))
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, BaseException):
            raise answer
        return answer


YES = RateLimitDecision(True)


# ── the numbers ──────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("burst", [
    0, -1, True, False, 2.0, math.nan, math.inf, "3", None, MAX_BURST + 1, pytest.param(10**400, id="huge")])
def test_a_burst_that_is_no_count_is_refused(burst):
    with pytest.raises(ValueError, match="^burst must"):
        Allowance(burst=burst, rate_per_sec=1.0)


@pytest.mark.parametrize("rate", [
    0, 0.0, -1.0, True, math.nan, math.inf, -math.inf, "1", None, MAX_BURST + 1, pytest.param(10**400, id="huge")])
def test_a_rate_that_is_no_rate_is_refused(rate):
    with pytest.raises(ValueError, match="^rate_per_sec must"):
        Allowance(burst=1, rate_per_sec=rate)


@pytest.mark.parametrize("rate", [5e-324, 1e-300, 0.9 / MAX_REFILL_S])
def test_a_bucket_that_would_never_be_full_again_is_refused(rate):
    """Redis takes no expiry that long, and the wait would not fit in a header."""
    with pytest.raises(ValueError, match="full again"):
        Allowance(burst=1, rate_per_sec=rate)


def test_the_edges_are_allowed_and_a_whole_rate_becomes_a_float():
    assert (MAX_BURST, MAX_REFILL_S) == (2_147_483_647, 2_147_483_646)
    assert Allowance(burst=1, rate_per_sec=1).rate_per_sec == 1.0
    assert type(Allowance(burst=1, rate_per_sec=1).rate_per_sec) is float
    assert Allowance(burst=MAX_BURST, rate_per_sec=MAX_BURST).burst == MAX_BURST
    assert Allowance(burst=1, rate_per_sec=1 / MAX_REFILL_S).spacing_s == pytest.approx(MAX_REFILL_S)


def test_a_bucket_of_the_largest_burst_still_loses_a_token():
    """The reason for the ceiling: 2**54 minus one is 2**54, and that limit would never empty."""
    assert float(MAX_BURST) - 1.0 < float(MAX_BURST)
    assert float(2**54) - 1.0 == float(2**54)


def test_one_every_is_the_same_numbers_the_other_way_round():
    assert Allowance.one_every(40, burst=3) == Allowance(burst=3, rate_per_sec=1 / 40)
    assert Allowance.one_every(40, burst=3).spacing_s == 40.0


@pytest.mark.parametrize("every_s", [0, -1, math.nan, math.inf, True, "9"])
def test_one_every_nothing_is_refused(every_s):
    with pytest.raises(ValueError, match="^every_s must"):
        Allowance.one_every(every_s, burst=1)


# ── the name and the switch ──────────────────────────────────────────────────────────

@pytest.mark.parametrize("name", [
    "", " ", "Gate", "9gate", "gate one", "gate\n", "gate/198.51.100.23", "g" * 65, None, 5])
def test_a_name_that_could_carry_something_else_is_refused(name):
    with pytest.raises(ValueError, match="^the name of a limit must"):
        Limit(name, GATE.allowance)


def test_the_longest_name():
    assert Limit("g" + "-_9a" * 15 + "xyz", GATE.allowance).name.startswith("g-_9a")


@pytest.mark.parametrize("protected", [None, 0, 1, "", "false", "no"])
def test_only_a_literal_boolean_says_whether_a_limit_is_protected(protected):
    """``protected=0`` out of a settings file must not open a login."""
    with pytest.raises(TypeError, match="^protected must"):
        Limit("gate", GATE.allowance, protected)


def test_a_limit_is_protected_unless_it_says_no():
    assert GATE.protected is True and MENU.protected is False


@pytest.mark.parametrize("what, name, value", [
    (GATE, "protected", False), (Allowance(burst=1, rate_per_sec=1.0), "burst", 9),
    (LimitResult(Outcome.OVER), "outcome", Outcome.ALLOWED)], ids=["limit", "allowance", "result"])
def test_nothing_is_changed_after_it_was_checked(what, name, value):
    with pytest.raises(FrozenInstanceError):
        setattr(what, name, value)


def test_a_limit_takes_an_allowance_and_nothing_else():
    with pytest.raises(TypeError, match="^allowance must"):
        Limit("gate", 5)


# ── what the result says ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize("outcome, allowed", [
    (Outcome.ALLOWED, True), (Outcome.UNCOUNTED, True), (Outcome.BYPASSED, True),
    (Outcome.UNLIMITED, True), (Outcome.OVER, False), (Outcome.UNREADABLE, False),
    (Outcome.NO_CALLER, False)], ids=lambda value: str(getattr(value, "value", value)))
def test_whether_a_call_goes_on_is_read_from_the_outcome_alone(outcome, allowed):
    assert LimitResult(outcome).allowed is allowed


def test_the_words_of_the_outcomes():
    """They are what an application writes down about a call, so they do not change."""
    assert [outcome.value for outcome in Outcome] == [
        "allowed", "uncounted", "bypassed", "unlimited", "over", "unreadable", "no_caller"]


def test_a_result_says_nothing_it_was_not_told():
    result = LimitResult(Outcome.UNLIMITED)
    assert (result.limit, result.retry_after, result.error) == ("", 0.0, "")


def test_an_outcome_nobody_knows_lets_nobody_through():
    assert LimitResult("fine").allowed is False


# ── the check ────────────────────────────────────────────────────────────────────────

async def test_a_call_within_the_limit():
    assert await Limiter(Says(YES)).check(GATE, CALLER) == LimitResult(Outcome.ALLOWED, "gate")


async def test_a_call_over_the_limit_says_how_long(caplog):
    with caplog.at_level(logging.INFO):
        result = await Limiter(Says(RateLimitDecision(False, 1.25))).check(GATE, CALLER)
    assert result == LimitResult(Outcome.OVER, "gate", retry_after=1.25)
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("WARNING", "event=http_limit_refused limit=gate")]


@pytest.mark.parametrize("wait", [math.nan, math.inf, -1, None, "3", True, 3.5, pytest.param(10**400, id="huge")])
async def test_a_wait_this_limit_cannot_ask_for_is_the_longest_one_it_can(wait):
    result = await Limiter(Says(RateLimitDecision(False, wait))).check(GATE, CALLER)
    assert result.outcome is Outcome.OVER and result.retry_after == 2.0


@pytest.mark.parametrize("wait", [0, 2.0, 2.7, 3.0])
async def test_a_wait_within_the_limit_is_told_as_it_is(wait):
    result = await Limiter(Says(RateLimitDecision(False, wait))).check(GATE, CALLER)
    assert result.retry_after == wait and type(result.retry_after) is float


FAILURES = {
    "it raised": (ConnectionError("no route to 192.0.2.9"), "ConnectionError"),
    "it says it cannot": (StoreUnreadable(), "StoreUnreadable"),
    "no answer at all": (None, "AttributeError"),
    "a word": (RateLimitDecision("yes"), "StoreUnreadable"),
    "a one": (RateLimitDecision(1), "StoreUnreadable"),
    "a zero": (RateLimitDecision(0), "StoreUnreadable"),
    "nothing": (RateLimitDecision(None), "StoreUnreadable"),
}


@pytest.mark.parametrize("failure", sorted(FAILURES))
async def test_a_store_that_cannot_be_read_closes_a_protected_limit(failure, caplog):
    answer, name = FAILURES[failure]
    with caplog.at_level(logging.INFO):
        result = await Limiter(Says(answer)).check(GATE, CALLER)
    assert result == LimitResult(Outcome.UNREADABLE, "gate", error=name)
    assert result.allowed is False
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("ERROR", f"event=http_limit_closed limit=gate error={name}")]


@pytest.mark.parametrize("failure", sorted(FAILURES))
async def test_the_other_limits_let_it_through_and_say_that_nothing_counted_it(failure, caplog):
    answer, name = FAILURES[failure]
    with caplog.at_level(logging.INFO):
        result = await Limiter(Says(answer)).check(MENU, CALLER)
    assert result == LimitResult(Outcome.UNCOUNTED, "menu", error=name)
    assert result.allowed is True and result.outcome is not Outcome.ALLOWED
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("WARNING", f"event=http_limit_uncounted limit=menu error={name}")]


@pytest.mark.parametrize("smuggled", [0, None, ""])
async def test_only_a_literal_false_opens_a_limit_whatever_way_it_got_there(smuggled):
    limit = Limit("gate", GATE.allowance)
    object.__setattr__(limit, "protected", smuggled)
    assert (await Limiter(Says(OSError())).check(limit, CALLER)).outcome is Outcome.UNREADABLE


@pytest.mark.parametrize("limit, outcome", [(GATE, Outcome.UNREADABLE), (MENU, Outcome.UNCOUNTED)],
                         ids=["protected", "not protected"])
def test_a_store_that_never_answers_is_one_that_cannot_be_read(limit, outcome):
    """In virtual time: nothing waits, and the instant the answer came is read off the loop's clock."""
    class Hangs:
        async def take(self, name, caller, allowance):
            await asyncio.sleep(10_000)
            return YES

    async def ask():
        result = await Limiter(Hangs(), store_wait_s=7).check(limit, CALLER)
        return result, asyncio.get_running_loop().time()

    result, at = virtual_time.run(ask())
    assert result == LimitResult(outcome, limit.name, error="TimeoutError") and at == 7


def test_a_slow_answer_in_time_is_an_answer():
    assert STORE_WAIT_S == 2.0 == Limiter(Says(YES)).store_wait_s

    class Slow:
        async def take(self, name, caller, allowance):
            await asyncio.sleep(1.9)
            return YES

    assert virtual_time.run(Limiter(Slow()).check(GATE, CALLER)).outcome is Outcome.ALLOWED


async def test_a_stop_is_not_an_answer():
    """The cancellation of the request goes on as one, and is never a call that was let through."""
    with pytest.raises(asyncio.CancelledError):
        await Limiter(Says(asyncio.CancelledError())).check(MENU, CALLER)


@pytest.mark.parametrize("caller", ["", "  ", "\t\n", None, 0, b"198.51.100.23", ["a"]])
@pytest.mark.parametrize("limit", [GATE, MENU], ids=["protected", "not protected"])
async def test_a_caller_nobody_named_is_refused_and_not_asked_about(limit, caller, caplog):
    store = Says(YES)
    with caplog.at_level(logging.INFO):
        result = await Limiter(store).check(limit, caller)
    assert result == LimitResult(Outcome.NO_CALLER, limit.name) and store.asked == []
    assert [r.getMessage() for r in caplog.records] == [f"event=http_limit_no_caller limit={limit.name}"]


# ── what the store is told, and what nobody is told ──────────────────────────────────

async def test_the_store_gets_a_digest_of_a_fixed_length_and_never_the_caller():
    store = Says(YES)
    limiter = Limiter(store)
    for caller in (CALLER, CALLER, "198.51.100.24", "x" * 100_000, "caf\u00e9 \ud800"):
        assert (await limiter.check(GATE, caller)).allowed
    await limiter.check(MENU, CALLER)
    digests = [caller for _, caller, _ in store.asked]
    assert digests[0] == hashlib.sha256(b"gate\x00198.51.100.23").hexdigest()       # a new one empties every bucket
    assert all(len(d) == 64 and set(d) <= set("0123456789abcdef") for d in digests)
    assert digests[0] == digests[1] and len(set(digests)) == 5      # the same caller, and nobody else
    assert store.asked[0][0] == "gate" and store.asked[0][2] is GATE.allowance
    assert store.asked[-1][0] == "menu" and digests[-1] != digests[0]


@pytest.mark.parametrize("answer", [RateLimitDecision(False, 9.0), ConnectionError(CALLER), None],
                         ids=["refused", "raised", "nonsense"])
async def test_no_line_and_no_result_carries_the_caller(answer, caplog):
    with caplog.at_level(logging.DEBUG):
        said = [await Limiter(Says(answer)).check(limit, CALLER) for limit in (GATE, MENU)]
    assert len(caplog.records) == 2
    assert CALLER not in repr(said) + "".join(f"{r.getMessage()}{vars(r)}" for r in caplog.records)


# ── several limits over one call ─────────────────────────────────────────────────────

async def test_the_first_refusal_is_the_answer_and_nothing_is_spent_behind_it():
    store = Says(YES, RateLimitDecision(False, 1.0), YES)
    asked = [(GATE, "a"), (MENU, "b"), (Limit("last", GATE.allowance), "c")]
    result = await Limiter(store).check_each(asked)
    assert (result.outcome, result.limit) == (Outcome.OVER, "menu")
    assert [name for name, _, _ in store.asked] == ["gate", "menu"]


@pytest.mark.parametrize("answers, outcome, limit", [
    ((YES, YES), Outcome.ALLOWED, "menu"),
    ((OSError(), YES), Outcome.UNCOUNTED, "menu"),
    ((YES, OSError()), Outcome.UNCOUNTED, "dish"),
], ids=["all counted", "the first was not", "the last was not"])
async def test_a_call_that_one_limit_did_not_count_is_not_said_to_be_counted(answers, outcome, limit):
    dish = Limit("dish", MENU.allowance, protected=False)
    result = await Limiter(Says(*answers)).check_each([(MENU, "a"), (dish, "a")])
    assert (result.outcome, result.limit) == (outcome, limit)


async def test_no_limit_at_all_is_an_error_and_not_a_yes():
    with pytest.raises(ValueError, match="no limit"):
        await Limiter(Says(YES)).check_each([])


# ── what a limiter is built with ─────────────────────────────────────────────────────

def test_a_limiter_that_hides_its_failures_is_not_a_store():
    """It lets the caller through when it cannot count, and its answer does not say so."""
    bucket = InMemoryTokenBucketLimiter(rate_per_sec=1.0, burst=1)
    assert not isinstance(bucket, BucketStore) and isinstance(Says(YES), BucketStore)
    for store in (bucket, None, "redis://cache.example"):
        with pytest.raises(TypeError, match="BucketStore"):
            Limiter(store)


@pytest.mark.parametrize("wait", [0, -1, math.nan, math.inf, None, True])
def test_the_store_has_a_limit_of_its_own(wait):
    with pytest.raises(ValueError, match="^store_wait_s must"):
        Limiter(Says(YES), store_wait_s=wait)
