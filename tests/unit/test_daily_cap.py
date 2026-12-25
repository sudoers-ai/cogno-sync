"""Rolling daily counters — the in-process default and the Redis adapter.

The Redis adapter had no test at all where this code came from: it was constructed in
production wiring only, and the fail-open behaviour was asserted through a hand-written stand-in
that merely RETURNED 0, so nothing ever proved the real adapter does. Both are pinned here.
"""

from __future__ import annotations

import re
import textwrap

import pytest

from cogno_sync import DailyCap, InMemoryDailyCap, RedisDailyCap, utc_day
from cogno_sync import daily_cap as daily_cap_module


# ── the day stamp ────────────────────────────────────────────────────────────────────
def test_utc_day_is_a_sortable_utc_stamp():
    day = utc_day()
    assert len(day) == 10 and day.count("-") == 2
    assert day[:4].isdigit()


# ── InMemoryDailyCap ─────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_in_memory_cap_counts_per_key():
    cap = InMemoryDailyCap()
    assert [await cap.hit("a"), await cap.hit("a"), await cap.hit("b")] == [1, 2, 1]


@pytest.mark.asyncio
async def test_in_memory_cap_rolls_over_at_the_day_boundary(monkeypatch):
    """A counter that never resets is not a DAILY cap: the first user to reach the ceiling is
    walled forever."""
    monkeypatch.setattr(daily_cap_module, "utc_day", lambda: "2026-01-01")
    cap = InMemoryDailyCap()
    assert [await cap.hit("a"), await cap.hit("a")] == [1, 2]
    monkeypatch.setattr(daily_cap_module, "utc_day", lambda: "2026-01-02")
    assert await cap.hit("a") == 1, "a new day is a new allowance"


@pytest.mark.asyncio
async def test_an_in_memory_key_ends_with_its_day_and_a_hit_does_not_prolong_it(monkeypatch):
    """The in-process expiry is the UTC day a key was first hit in: hits near the boundary do not
    carry it over, and a key nobody hits again does not stay in memory either."""
    monkeypatch.setattr(daily_cap_module, "utc_day", lambda: "2026-01-01")
    cap = InMemoryDailyCap()
    for _ in range(3):
        await cap.hit("busy")
    await cap.hit("gone")
    monkeypatch.setattr(daily_cap_module, "utc_day", lambda: "2026-01-02")
    assert await cap.hit("busy") == 1
    assert cap._counts == {"busy": 1}


def test_both_caps_satisfy_the_port():
    assert isinstance(InMemoryDailyCap(), DailyCap)
    assert isinstance(RedisDailyCap(url="redis://x"), DailyCap)


# ── RedisDailyCap (a modelled server) ────────────────────────────────────────────────
class _Redis:
    """The counters and the expiries of one server, on a clock the test moves, and a client that can
    lose the connection: command number ``n`` never arrives when ``n`` is in ``lost``. ``refused``
    is a command its user has no right to.

    ``eval`` RUNS the script it is handed. The few Lua forms the script is written in read as Python
    after four substitutions, so the shipped text is what these tests exercise: take the ``EXPIRE``
    out of it, or its condition, and they fail."""

    def __init__(self, *, lost: "set[int] | None" = None, refused: str = "") -> None:
        self.now = 0
        self.counts: dict[str, int] = {}
        self.expires_at: dict[str, int] = {}
        self.sent = 0
        self._lost, self._refused = lost or set(), refused

    def call(self, command: str, key: str, *args):
        if command == self._refused:
            raise PermissionError(f"this user has no permissions to run {command}")
        if self.expires_at.get(key, self.now + 1) <= self.now:
            del self.counts[key], self.expires_at[key]
        if command == "INCR":
            self.counts[key] = self.counts.get(key, 0) + 1
            return self.counts[key]
        if command == "PTTL":
            if key not in self.counts:
                return -2
            return (self.expires_at[key] - self.now) * 1000 if key in self.expires_at else -1
        if command == "EXPIRE":
            self.expires_at[key] = self.now + int(args[0])
            return 1
        raise AssertionError(f"the model has no {command}")

    def _arrive(self) -> None:
        self.sent += 1
        if self.sent in self._lost:
            raise ConnectionError("the connection was lost")

    async def eval(self, script, numkeys, *args):
        self._arrive()
        keys, argv = list(args[:numkeys]), [str(a) for a in args[numkeys:]]
        body = re.sub(r"(KEYS|ARGV)\[(\d+)\]", lambda m: f"{m[1]}[{int(m[2]) - 1}]", script)
        body = body.replace("redis.call(", "call(").replace("local ", "")
        body = re.sub(r"^( *)if (.+) then$", r"\1if \2:", body, flags=re.M)
        lines = [line for line in body.splitlines() if line.strip() not in ("", "end")]
        scope: dict = {}
        exec("def script(call, KEYS, ARGV):\n" + textwrap.indent("\n".join(lines), "  "), scope)
        return scope["script"](self.call, keys, argv)

    async def incr(self, key):
        self._arrive()
        return self.call("INCR", key)

    async def expire(self, key, ttl):
        self._arrive()
        return self.call("EXPIRE", key, ttl)


@pytest.mark.asyncio
async def test_redis_cap_counts_and_prefixes_the_key():
    redis = _Redis()
    cap = RedisDailyCap(redis)
    assert [await cap.hit("ip"), await cap.hit("ip")] == [1, 2]
    assert list(redis.counts) == ["cogno:cap:ip"]


@pytest.mark.asyncio
async def test_the_first_hit_sets_an_EXPIRY_and_later_hits_do_not_move_it():
    """Two failures in one test, because the fix for either alone looks correct:

    * **no EXPIRE at all** → every key lives forever. The keyspace grows by one key per caller
      per day and nothing ever removes them; the counter also never resets, so the caller who
      reached the ceiling stays capped for good.
    * **EXPIRE on every hit** → the window slides forward with each request, so a caller who
      keeps calling keeps the key alive and its count never rolls over."""
    redis = _Redis()
    cap = RedisDailyCap(redis, ttl_seconds=99)
    for redis.now in (0, 40, 98):
        await cap.hit("ip")
        assert redis.expires_at == {"cogno:cap:ip": 99}, "set by the hit that created the key"
    redis.now = 99
    assert await cap.hit("ip") == 1, "the window ended: a new allowance"


@pytest.mark.asyncio
async def test_a_hit_is_ONE_command_so_its_expiry_cannot_be_lost_on_the_way():
    redis = _Redis()
    await RedisDailyCap(redis).hit("ip")
    assert redis.sent == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", [1, 2, 3])
async def test_a_lost_connection_never_leaves_a_counter_without_an_expiry(lost):
    """Whichever command is lost, the caller gets an answer, and the counter that IS on the server
    ends: a count that never resets walls its caller for good."""
    redis = _Redis(lost={lost})
    cap = RedisDailyCap(redis, ttl_seconds=99)
    said = [await cap.hit("ip") for _ in range(4)]
    assert 0 in said, "the hit whose command was lost is let through"
    assert redis.expires_at == {"cogno:cap:ip": 99}
    redis.now = 99
    assert await cap.hit("ip") == 1


@pytest.mark.asyncio
async def test_a_counter_found_without_an_expiry_is_given_one():
    redis = _Redis()
    redis.counts["cogno:cap:ip"] = 7
    cap = RedisDailyCap(redis, ttl_seconds=99)
    assert await cap.hit("ip") == 8
    assert redis.expires_at == {"cogno:cap:ip": 99}


@pytest.mark.asyncio
async def test_the_ttl_outlives_a_day_so_a_window_is_never_truncated():
    redis = _Redis()
    await RedisDailyCap(redis).hit("ip")
    assert redis.expires_at["cogno:cap:ip"] > 24 * 3600


@pytest.mark.asyncio
async def test_a_broken_counter_FAILS_OPEN(caplog):
    """The behaviour the callers are written against: ``0`` means "unknown", and a quota check
    reading it lets the caller through. A cost ceiling that turns into a wall when its cache
    blips is worse than one that briefly stops counting.

    Mutation: let the exception escape and this dies."""
    redis = _Redis(lost={1})
    with caplog.at_level("WARNING", logger="cogno_sync.daily_cap"):
        assert await RedisDailyCap(redis).hit("ip") == 0
    assert "event=daily_cap_error" in " ".join(r.message for r in caplog.records)
    assert redis.counts == {}


@pytest.mark.asyncio
async def test_the_key_prefix_is_configurable():
    redis = _Redis()
    await RedisDailyCap(redis, key_prefix="").hit("app:2026-01-01:ip")
    assert list(redis.counts) == ["app:2026-01-01:ip"], (
        "an empty prefix leaves a caller's own keyspace untouched")


@pytest.mark.asyncio
async def test_a_refused_PTTL_leaves_no_counter_behind():
    """A script stops where a command is refused, and what it wrote stays written: a count made
    before the refusal would be a counter with no expiry."""
    redis = _Redis(refused="PTTL")
    assert await RedisDailyCap(redis).hit("ip") == 0
    assert redis.counts == {}


@pytest.mark.parametrize("ttl", [0, 0.5, 0.999, -1, float("nan"), float("inf"), float("-inf"),
                                 2**31, 10**30, "", "0.5"])
def test_an_expiry_that_redis_would_not_hold_is_refused(ttl):
    """``0.5`` was cut to 0, and ``EXPIRE key 0`` deletes the key: a ceiling that counts 1 for ever."""
    with pytest.raises(ValueError):
        RedisDailyCap(_Redis(), ttl_seconds=ttl)


@pytest.mark.asyncio
async def test_the_shortest_expiry_still_counts():
    redis = _Redis()
    cap = RedisDailyCap(redis, ttl_seconds=1)
    assert [await cap.hit("ip"), await cap.hit("ip")] == [1, 2]
    assert redis.expires_at == {"cogno:cap:ip": 1}


@pytest.mark.asyncio
async def test_the_longest_expiry_is_taken_and_reaches_redis_whole():
    redis = _Redis()
    assert await RedisDailyCap(redis, ttl_seconds=2147483647).hit("ip") == 1
    assert redis.expires_at == {"cogno:cap:ip": 2147483647}


def test_redis_cap_requires_client_or_url():
    with pytest.raises(ValueError):
        RedisDailyCap()
