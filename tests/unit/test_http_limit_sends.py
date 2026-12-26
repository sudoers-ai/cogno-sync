"""So many messages per mailbox, so many per caller, and so many a day for everybody together."""

from __future__ import annotations

import asyncio
import logging
import math

import pytest
import virtual_time

from cogno_sync import RedisDailyCap
from cogno_sync.http_limits.buckets import ProcessBuckets
from cogno_sync.http_limits.limits import Allowance, Limit, Limiter, LimitResult, Outcome
from cogno_sync.http_limits.sends import SendLimiter
from cogno_sync.ratelimit import RateLimitDecision

SEVEN_MINUTES = 420
CODE = Limit("code", Allowance.one_every(SEVEN_MINUTES, burst=2))
#: One address: five at once, and then one more each hour. 29 in a day, whoever they are for.
ASKED = Limit("asked", Allowance.one_every(3600, burst=5))


class Day:
    """A daily count, or what it is told to answer."""

    def __init__(self, answer=None) -> None:
        self.answer = answer
        self.hits: "list[str]" = []

    async def hit(self, key: str):
        self.hits.append(key)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.hits.count(key) if self.answer is None else self.answer[0]


def _sends(day, *, per_day=100, limit=CODE, today=lambda: "2031-05-09", clock=lambda: 0.0,
           **more) -> SendLimiter:
    """Without a limit per caller, unless ``more`` has one."""
    return SendLimiter(Limiter(ProcessBuckets(clock=clock)), per_recipient=limit, day=day,
                       day_name="codes", per_day=per_day, today=today,
                       **(more or {"one_caller_may_close_the_day": True}))


async def test_one_mailbox_gets_its_allowance_and_another_has_its_own():
    sends = _sends(Day())
    assert [(await sends.check("nora")).allowed for _ in range(3)] == [True, True, False]
    assert await sends.check("otto") == LimitResult(Outcome.ALLOWED, "code")


async def test_repeating_one_mailbox_does_not_use_up_the_day():
    day = Day()
    sends = _sends(day, per_day=3)
    for _ in range(50):
        await sends.check("nora")
    assert day.hits == ["codes:2031-05-09"] * 2
    assert [(await sends.check(name)).allowed for name in ("otto", "iris")] == [True, False]


async def test_new_mailboxes_stop_at_the_day_and_begin_again_with_the_next(caplog):
    today = ["2031-05-09"]
    sends = _sends(Day(), per_day=5, today=lambda: today[0])
    with caplog.at_level(logging.INFO):
        answers = [await sends.check(f"person {n}") for n in range(8)]
    assert [a.allowed for a in answers] == [True] * 5 + [False] * 3
    assert answers[-1] == LimitResult(Outcome.OVER, "codes", retry_after=pytest.approx(SEVEN_MINUTES))
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("WARNING", "event=send_day_ceiling limit=codes per_day=5")] * 3
    today[0] = "2031-05-10"
    assert (await sends.check("person 9")).allowed


@pytest.mark.parametrize("quiet_s", [0, 1, 120, 300, 419])
async def test_the_wait_says_neither_which_limit_was_met_nor_when_somebody_else_asked(quiet_s):
    """Nora used up her allowance ``quiet_s`` ago, and now a stranger types her address. A wait that got
    shorter with the time would tell the stranger that she asked, and when."""
    now = [0.0]
    mailbox = _sends(Day(), clock=lambda: now[0])
    for _ in range(2):
        await mailbox.check("nora")
    now[0] += quiet_s
    of_the_mailbox = await mailbox.check("nora")
    closed = _sends(Day(), per_day=1)
    await closed.check("otto")
    of_the_day = await closed.check("iris")
    assert of_the_mailbox.outcome is of_the_day.outcome is Outcome.OVER
    assert of_the_mailbox.retry_after == of_the_day.retry_after == CODE.allowance.spacing_s
    assert (of_the_mailbox.limit, of_the_day.limit) == ("code", "codes")       # for you, not for the caller


async def test_one_caller_does_not_close_the_day_for_everybody():
    """Three hundred invented mailboxes from one address, and then fifty people who want their code."""
    sends = _sends(Day(), per_day=60, per_caller=ASKED)
    one = [(await sends.check(f"invented {n}", caller="192.0.2.7")).outcome for n in range(300)]
    assert one == [Outcome.ALLOWED] * 5 + [Outcome.OVER] * 295
    assert [(await sends.check(f"person {n}", caller=f"198.51.100.{n}")).allowed for n in range(50)] == [
        True] * 50


async def test_not_even_with_a_whole_day_to_do_it():
    now = [0.0]
    sends = _sends(Day(), per_day=30, per_caller=ASKED, clock=lambda: now[0])
    sent = 0
    for n in range(24 * 60):
        now[0] = n * 60.0
        sent += (await sends.check(f"invented {n}", caller="192.0.2.7")).allowed
    assert sent == 28 and (await sends.check("nora", caller="192.0.2.8")).allowed


async def test_a_caller_over_its_limit_spends_nothing_of_the_mailbox_nor_of_the_day():
    day = Day()
    sends = _sends(day, per_caller=ASKED)
    for n in range(5):
        await sends.check(f"invented {n}", caller="192.0.2.7")
    for _ in range(20):
        assert (await sends.check("nora", caller="192.0.2.7")).limit == "asked"
    assert len(day.hits) == 5
    assert [(await sends.check("nora", caller="192.0.2.8")).allowed for _ in range(3)] == [True, True, False]


async def test_the_three_refusals_have_one_wait_and_it_is_the_longest():
    """Or the caller learns which one it met. And no caller comes back before its own allowance does."""
    asked = _sends(Day(), per_caller=ASKED)
    for n in range(5):
        await asked.check(f"person {n}", caller="192.0.2.7")
    mailbox = _sends(Day(), per_caller=ASKED)
    for n in range(2):
        await mailbox.check("nora", caller=f"192.0.2.{n}")
    closed = _sends(Day([101]), per_caller=ASKED)
    answers = [await asked.check("iris", caller="192.0.2.7"), await mailbox.check("nora", caller="192.0.2.9"),
               await closed.check("iris", caller="192.0.2.7")]
    assert [a.limit for a in answers] == ["asked", "code", "codes"]
    assert {a.retry_after for a in answers} == {ASKED.allowance.spacing_s}


async def test_a_caller_nobody_named_is_refused_when_there_is_a_limit_per_caller():
    day = Day()
    assert await _sends(day, per_caller=ASKED).check("nora") == LimitResult(Outcome.NO_CALLER, "asked")
    assert day.hits == []


async def test_a_caller_that_was_not_counted_is_said_when_the_rest_was():
    class Half:
        async def take(self, limit, caller, allowance):
            if limit == "asked":
                raise OSError()
            return RateLimitDecision(True)

    asked = Limit("asked", ASKED.allowance, protected=False)
    sends = SendLimiter(Limiter(Half()), per_recipient=CODE, per_caller=asked, day=Day(), day_name="codes",
                        per_day=100)
    said = await sends.check("nora", caller="192.0.2.7")
    assert said == LimitResult(Outcome.UNCOUNTED, "asked", error="OSError")


@pytest.mark.parametrize("more", [
    {"per_caller": None}, {"one_caller_may_close_the_day": False}, {"one_caller_may_close_the_day": 1},
    {"one_caller_may_close_the_day": "yes"}, {"per_caller": Limit("asked", Allowance(100, 1e-6))},
    {"per_caller": Limit("asked", Allowance.one_every(870, burst=1))}],
    ids=["none", "said no", "a one", "a word", "all of it at once", "all of it in a day"])
def test_a_day_that_one_caller_could_close_is_not_built(more):
    with pytest.raises(ValueError, match="^one caller could close the day for everybody: pass a per_caller"):
        _sends(Day(), per_day=100, **more)


def test_a_day_that_one_caller_could_close_is_built_when_the_application_says_so():
    for more in ({}, {"per_caller": Limit("asked", Allowance(1000, 1000))}):
        _sends(Day(), per_day=100, one_caller_may_close_the_day=True, **more)
    _sends(Day(), per_day=30, per_caller=ASKED)
    one_a_second = Limit("asked", Allowance(1, 1.0))
    _sends(Day(), per_day=86_402, per_caller=one_a_second)
    for per_day, limit in ((29, ASKED), (86_401, one_a_second)):
        with pytest.raises(ValueError, match="^one caller"):
            _sends(Day(), per_day=per_day, per_caller=limit)


def test_the_limit_per_caller_is_a_limit_with_a_name_of_its_own():
    with pytest.raises(TypeError, match="^per_caller must be a Limit"):
        _sends(Day(), per_caller=ASKED.allowance)
    with pytest.raises(ValueError, match="same name"):
        _sends(Day(), per_caller=Limit("code", ASKED.allowance))


async def test_the_shared_counter_that_failed_closes_the_send():
    """It answers 0 when it could not count, and does not raise. A 0 is not "no use yet"."""
    class Gone:
        async def eval(self, *args):
            raise ConnectionError("nobody there")

    result = await _sends(RedisDailyCap(Gone())).check("nora")
    assert result == LimitResult(Outcome.UNREADABLE, "codes", error="StoreUnreadable")


DAYS = {
    "zero": (Day([0]), "StoreUnreadable"),
    "below zero": (Day([-3]), "StoreUnreadable"),
    "nothing": (Day([None]), "StoreUnreadable"),
    "a yes": (Day([True]), "StoreUnreadable"),
    "a fraction": (Day([1.0]), "StoreUnreadable"),
    "not a number": (Day([math.nan]), "StoreUnreadable"),
    "it raised": (Day(OSError("192.0.2.9")), "OSError"),
}


@pytest.mark.parametrize("kind", sorted(DAYS))
async def test_a_day_that_cannot_be_read(kind, caplog):
    day, error = DAYS[kind]
    with caplog.at_level(logging.INFO):
        closed = await _sends(day).check("nora")
        opened = await _sends(day, limit=Limit("code", CODE.allowance, protected=False)).check("nora")
    assert closed == LimitResult(Outcome.UNREADABLE, "codes", error=error)
    assert opened == LimitResult(Outcome.UNCOUNTED, "codes", error=error)
    assert [r.getMessage() for r in caplog.records] == [
        f"event=http_limit_closed limit=codes error={error}",
        f"event=http_limit_uncounted limit=codes error={error}"]


async def test_a_clock_of_days_that_fails_closes_the_send():
    def no_day():
        raise RuntimeError()

    assert (await _sends(Day(), today=no_day).check("nora")).outcome is Outcome.UNREADABLE


def test_a_day_that_never_answers_is_one_that_cannot_be_read():
    class Hangs:
        async def hit(self, key):
            await asyncio.sleep(10_000)
            return 1

    async def ask():
        limiter = Limiter(ProcessBuckets(clock=lambda: 0.0), store_wait_s=3)
        result = await SendLimiter(limiter, per_recipient=CODE, day=Hangs(), day_name="codes",
                                   per_day=5, one_caller_may_close_the_day=True).check("nora")
        return result, asyncio.get_running_loop().time()

    result, at = virtual_time.run(ask())
    assert result == LimitResult(Outcome.UNREADABLE, "codes", error="TimeoutError") and at == 3


async def test_a_mailbox_nobody_named_is_not_counted_in_the_day():
    day = Day()
    assert (await _sends(day).check("")).outcome is Outcome.NO_CALLER
    assert day.hits == []


async def test_a_mailbox_that_was_not_counted_is_said_when_the_day_was():
    class Broken:
        async def take(self, limit, caller, allowance):
            raise OSError()

    sends = SendLimiter(Limiter(Broken()), per_recipient=Limit("code", CODE.allowance, protected=False),
                        day=Day(), day_name="codes", per_day=5, one_caller_may_close_the_day=True)
    assert await sends.check("nora") == LimitResult(Outcome.UNCOUNTED, "code", error="OSError")


@pytest.mark.parametrize("per_day", [0, -1, True, 2.0, None, math.inf])
def test_the_day_is_a_count(per_day):
    with pytest.raises(ValueError, match="^per_day must"):
        _sends(Day(), per_day=per_day)


def test_the_name_of_the_day_is_a_name():
    with pytest.raises(ValueError, match="^day_name must"):
        SendLimiter(Limiter(ProcessBuckets()), per_recipient=CODE, day=Day(), day_name="a b", per_day=1,
                    one_caller_may_close_the_day=True)


def test_the_day_is_the_utc_one_when_nobody_says():
    from cogno_sync import utc_day
    assert SendLimiter(Limiter(ProcessBuckets()), per_recipient=CODE, day=Day(), day_name="codes",
                       per_day=1, one_caller_may_close_the_day=True)._today is utc_day
