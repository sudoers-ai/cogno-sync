"""A per-room turn lock that fails CLOSED — one unit of work at a time per key, or silence.

:mod:`cogno_sync.locks` serializes a critical section and **fails OPEN**: a waiter that cannot
take the lock within ``max_wait`` runs the body anyway. That is the right trade for a request
path, where refusing to serve is the worse failure. It is the wrong trade for a shared resource
whose whole point is that only one holder may touch it at a time — a chat "room" where several
members can each trigger a turn, and two turns that both read-then-write the room's shared budget
would both pass the same reading and overspend.

This module is the opposite trade:

* a turn waits at most :data:`ROOM_LOCK_WAIT_S` for the room's lock. One that does not get it in
  time does **not** run: the caller learns the room was busy (the context manager yields
  ``False``) and stays silent for that turn;
* a backend that cannot answer also yields ``False`` — fail CLOSED
  (``event=group_room_lock_failed``): a room goes silent when the holder cannot be told whether
  another turn of it is already running.

The holder is the one that took the key: release is a compare-and-delete on a per-acquisition
token, so a holder that outlived its TTL can never delete the next holder's lock. The TTL is the
caller's to choose — pass the same bound the body's slowest run needs.

* :class:`RoomLock` — the port: ``hold(key, ttl=…)`` → an async context manager that yields
  ``True`` while the lock is held and ``False`` when it was not free in time.
* :class:`InProcessRoomLock` — the zero-infra default: one :class:`asyncio.Lock` per key. Correct
  inside ONE process, and only there.
* :class:`RedisRoomLock` — the cross-process adapter: ``SET NX EX`` retried up to ``wait_s``, plus
  an owner-only Lua compare-and-delete on release.

The in-process fallback waits with ``asyncio.wait({task}, timeout=…)`` and never with
``asyncio.wait_for``, which on Python 3.10 hangs on a task that swallows its cancellation.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from typing import (Any, AsyncIterator, Callable, Optional, Protocol,
                    runtime_checkable)

log = logging.getLogger(__name__)

#: Default seconds a turn waits for its room's lock before the call is treated as "busy". Each
#: adapter's CONSTRUCTOR takes ``wait_s`` (not ``hold``), so a caller tunes it per deployment.
ROOM_LOCK_WAIT_S = 60.0
#: How often the Redis adapter retries the acquisition.
POLL_S = 0.5

#: Compare-and-delete: only the token that took the key releases it — never a lock a later
#: acquirer took after this holder's TTL expired.
_RELEASE = ("if redis.call('get', KEYS[1]) == ARGV[1] then "
            "return redis.call('del', KEYS[1]) else return 0 end")


@runtime_checkable
class RoomLock(Protocol):
    """Yields ``True`` while the lock for ``key`` is held, ``False`` when it was not free in
    time. Unlike :class:`cogno_sync.locks.LockProvider`, this port FAILS CLOSED: a caller that
    receives ``False`` does not run the protected work."""

    def hold(self, key: str, *,
             ttl: int) -> "contextlib.AbstractAsyncContextManager[bool]": ...


class InProcessRoomLock:
    """One :class:`asyncio.Lock` per key, waited at most ``wait_s``. Process-local: dev and tests.

    Swap for :class:`RedisRoomLock` to serialize across processes.
    """

    def __init__(self, *, wait_s: float = ROOM_LOCK_WAIT_S) -> None:
        self._wait_s = wait_s
        self._locks: "dict[str, asyncio.Lock]" = {}

    @contextlib.asynccontextmanager
    async def hold(self, key: str, *, ttl: int) -> AsyncIterator[bool]:
        """Yield ``True`` while the lock is held, ``False`` when it was not free within ``wait_s``.

        ``ttl`` is accepted for parity with :class:`RedisRoomLock` and is unused here: an
        in-process lock cannot outlive the process, so there is nothing to expire.
        """
        lock = self._locks.setdefault(key, asyncio.Lock())
        task = asyncio.ensure_future(lock.acquire())
        try:
            done, _pending = await asyncio.wait({task}, timeout=self._wait_s)
        except BaseException:
            task.cancel()
            if task.done() and not task.cancelled() and task.exception() is None:
                lock.release()
            raise
        if not done:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            else:                     # it got the lock between the timeout and the cancel
                lock.release()
            yield False
            return
        try:
            yield True
        finally:
            lock.release()


class RedisRoomLock:
    """``SET key token NX EX ttl``, retried every ``poll_s`` for at most ``wait_s``; released by
    an owner-only compare-and-delete. A backend error yields ``False``: fail CLOSED.

    ``clock`` and ``sleep`` are injectable so a test can drive the waits on a fake clock.
    """

    def __init__(self, client: Any, *, wait_s: float = ROOM_LOCK_WAIT_S, poll_s: float = POLL_S,
                 clock: "Callable[[], float]" = time.monotonic,
                 sleep: "Callable[[float], Any]" = asyncio.sleep) -> None:
        self._r = client
        self._wait_s = wait_s
        self._poll_s = poll_s
        self._clock = clock
        self._sleep = sleep

    @contextlib.asynccontextmanager
    async def hold(self, key: str, *, ttl: int) -> AsyncIterator[bool]:
        token = uuid.uuid4().hex
        deadline = self._clock() + self._wait_s
        acquired = False
        try:
            while True:
                if await self._r.set(key, token, nx=True, ex=int(ttl)):
                    acquired = True
                    break
                if self._clock() >= deadline:
                    break
                await self._sleep(self._poll_s)
        except Exception as exc:  # noqa: BLE001 — fail CLOSED (see the module docstring)
            log.warning("event=group_room_lock_failed op=acquire error=%s", type(exc).__name__)
        if not acquired:
            # OUTSIDE the try: an exception the protected body raises propagates as it is, never
            # caught here as an acquire failure (which would also make the generator yield twice).
            yield False
            return
        try:
            yield True
        finally:
            try:
                await self._r.eval(_RELEASE, 1, key, token)
            except Exception as exc:  # noqa: BLE001 — the TTL frees it; the body already ran
                log.warning("event=group_room_lock_failed op=release error=%s",
                            type(exc).__name__)


def room_lock_for(redis_client: "Optional[Any]") -> RoomLock:
    """The lock a deployment uses: Redis when there is a client (every process, a handover), else
    the in-process one."""
    return RedisRoomLock(redis_client) if redis_client is not None else InProcessRoomLock()


__all__ = ["ROOM_LOCK_WAIT_S", "POLL_S", "RoomLock", "InProcessRoomLock", "RedisRoomLock",
           "room_lock_for"]
