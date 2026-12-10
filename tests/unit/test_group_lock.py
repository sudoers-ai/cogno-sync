"""The per-key room lock — the in-process default and the Redis adapter.

Unlike :mod:`cogno_sync.locks`, this port FAILS CLOSED: a caller that cannot take the lock in
time, or that hits a backend error, is told so (the context manager yields ``False``) and does
NOT run the protected body. The Redis adapter is driven against a fake client so the owner-only
release — the whole reason release is a Lua script and not a bare ``DEL`` — is observable.
"""

from __future__ import annotations

import asyncio

import pytest

from cogno_sync import (InProcessRoomLock, RedisRoomLock, RoomLock, room_lock_for)


# ── InProcessRoomLock ─────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_in_process_serializes_one_key():
    lock = InProcessRoomLock(wait_s=1.0)
    trace: list[str] = []

    async def turn(tag: str) -> None:
        async with lock.hold("room:alpha", ttl=180) as held:
            assert held is True
            trace.append(f"enter-{tag}")
            await asyncio.sleep(0.01)
            trace.append(f"exit-{tag}")

    await asyncio.gather(turn("a"), turn("b"))
    assert trace in (["enter-a", "exit-a", "enter-b", "exit-b"],
                     ["enter-b", "exit-b", "enter-a", "exit-a"])


@pytest.mark.asyncio
async def test_in_process_two_keys_never_wait_on_each_other():
    lock = InProcessRoomLock(wait_s=0.2)
    trace: list[str] = []

    async def turn(key: str) -> None:
        async with lock.hold(key, ttl=180) as held:
            assert held is True
            trace.append(f"enter-{key}")
            await asyncio.sleep(0.01)
            trace.append(f"exit-{key}")

    await asyncio.gather(turn("room:alpha"), turn("room:beta"))
    assert trace[:2] == ["enter-room:alpha", "enter-room:beta"]


@pytest.mark.asyncio
async def test_in_process_a_second_waiter_gets_silence_then_the_lock_frees():
    """A turn that does not get the lock within ``wait_s`` is told ``False`` and runs nothing; the
    room answers the next turn once the holder lets go."""
    lock = InProcessRoomLock(wait_s=0.05)
    order: list[str] = []

    async def holder() -> None:
        async with lock.hold("room:alpha", ttl=180) as held:
            assert held is True
            order.append("holder-in")
            await asyncio.sleep(0.2)             # longer than the waiter's wait_s
            order.append("holder-out")

    async def waiter() -> None:
        await asyncio.sleep(0.01)                # let the holder take it first
        async with lock.hold("room:alpha", ttl=180) as held:
            order.append(f"waiter-{held}")

    await asyncio.gather(holder(), waiter())
    assert order == ["holder-in", "waiter-False", "holder-out"]
    # and the lock is usable again afterwards
    async with lock.hold("room:alpha", ttl=180) as held:
        assert held is True


def test_both_adapters_satisfy_the_port():
    assert isinstance(InProcessRoomLock(), RoomLock)
    assert isinstance(RedisRoomLock(object()), RoomLock)


def test_room_lock_for_picks_the_adapter_by_whether_a_client_is_given():
    assert isinstance(room_lock_for(None), InProcessRoomLock)
    assert isinstance(room_lock_for(object()), RedisRoomLock)


# ── RedisRoomLock (fake client) ─────────────────────────────────────────────────────────
class FakeRedis:
    """The two commands the lock uses (``set`` with ``NX``/``EX`` and ``eval``), plus a switch to
    make the server unreachable. ``eval`` reads the SCRIPT it is handed rather than hard-coding
    what it does, so an owner-only release is observable: a script that does not compare ``GET``
    against ``ARGV[1]`` deletes unconditionally and the owner-only test then fails, which is the
    point of writing it."""

    def __init__(self, *, fail: bool = False) -> None:
        self.kv: dict[str, str] = {}
        self.fail = fail
        self.evals: list[tuple] = []

    async def set(self, key, value, nx=False, ex=None):
        if self.fail:
            raise ConnectionError("redis down")
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def eval(self, script, n, key, arg):
        self.evals.append((key, arg))
        compares_the_owner = "get" in script.lower() and "ARGV[1]" in script and "==" in script
        if compares_the_owner and self.kv.get(key) != arg:
            return 0                              # someone else owns it now — leave it alone
        return 1 if self.kv.pop(key, None) is not None else 0


@pytest.mark.asyncio
async def test_redis_one_owner_and_a_second_waiter_fails_closed():
    r = FakeRedis()
    clock = [0.0]

    async def _sleep(s):
        clock[0] += s

    lock = RedisRoomLock(r, wait_s=1.0, clock=lambda: clock[0], sleep=_sleep)
    async with lock.hold("room:alpha", ttl=180) as first:
        assert first is True
        async with lock.hold("room:alpha", ttl=180) as second:
            assert second is False               # waited the full wait_s and gave up: CLOSED
        assert r.kv.get("room:alpha")            # the second never released the first's
    assert "room:alpha" not in r.kv              # the owner released it


@pytest.mark.asyncio
async def test_redis_fails_closed_when_the_server_is_unreachable():
    lock = RedisRoomLock(FakeRedis(fail=True), wait_s=1.0)
    async with lock.hold("room:alpha", ttl=180) as held:
        assert held is False                     # backend error: CLOSED, never open


@pytest.mark.asyncio
async def test_release_NEVER_deletes_a_lock_TAKEN_BY_SOMEONE_ELSE():
    """The reason release is a Lua compare-and-delete and not a bare ``DEL``.

    The holder's TTL expires while it is still working, a second turn takes the key, and then the
    first finishes: a bare ``DEL`` would delete the SECOND's lock. Mutation: replace the compare
    with an unconditional delete and this dies.
    """
    r = FakeRedis()
    lock = RedisRoomLock(r, wait_s=0.0)
    async with lock.hold("room:alpha", ttl=180) as held:
        assert held is True
        r.kv["room:alpha"] = "another-holders-token"   # the TTL expired; another turn took it
    assert r.kv.get("room:alpha") == "another-holders-token", "the other holder still owns it"


@pytest.mark.asyncio
async def test_a_busy_body_that_raises_propagates_as_is_and_is_no_acquire_failure(caplog):
    """A caller that chooses to run on ``held=False`` and raises gets its own exception — not one
    swallowed and reported as a lock failure, and the generator must not yield twice."""
    r = FakeRedis()
    r.kv["room:alpha"] = "another-holders-token"       # the room is taken
    lock = RedisRoomLock(r, wait_s=0.0)
    with pytest.raises(LookupError, match="body error"):
        async with lock.hold("room:alpha", ttl=180) as held:
            assert held is False
            raise LookupError("body error")
    assert "group_room_lock_failed" not in caplog.text


@pytest.mark.asyncio
async def test_a_release_that_fails_does_not_break_the_caller(caplog):
    class _ReleaseFails(FakeRedis):
        async def eval(self, *a, **k):
            raise RuntimeError("redis went away between acquire and release")

    lock = RedisRoomLock(_ReleaseFails(), wait_s=0.0)
    async with lock.hold("room:alpha", ttl=180) as held:
        assert held is True                      # must not raise out of the context manager
    assert "group_room_lock_failed" in caplog.text
