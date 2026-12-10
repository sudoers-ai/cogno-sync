"""One runner per named loop, using a Postgres session advisory lock.

Some background loops are safe in N processes already: a worker that CLAIMS its rows with
``FOR UPDATE SKIP LOCKED`` plus a lease, or a counter claimed once per ``(key, period)``, can run
in parallel without stepping on itself — N workers drain one queue together. Those declare
``enabled=False`` here and take no lock; putting a second lock over them would serialize work the
store deliberately made concurrent.

A loop with **no per-unit claim** — a predicate over a whole table, a sweep over idle sessions —
has nothing to claim, so it needs a guard that lets exactly one process run it. This is that
guard, and it is ``pg_try_advisory_lock`` on purpose:

* it is a **TRY**: the loser is told NO immediately and stands down, instead of queueing behind
  the winner and eventually running the same sweep. (A fail-OPEN mutex — one that waits and then
  runs the body anyway — would turn every loser into a second runner, which is the exact double
  fire this exists to prevent.)
* it is **session-scoped**, so the server releases it when the connection ends — including
  ``kill -9``, a crashed container and a severed network. There is no TTL to tune, no renewal
  task, and no lease that outlives the process holding it.
* Postgres is the one dependency a worker cannot run without — the DSN is already its argument.
  A guard that disappears when an optional dependency is absent is a guard nobody can rely on.

**The connection is dedicated and never pooled.** A pooled connection is returned, recycled and
eventually closed under you — and the session lock goes with it, silently, while the worker keeps
sweeping. :meth:`SingletonLock.still_held` re-checks that connection on every heartbeat for the
same reason: the lock's whole value is that it is held for as long as the loop runs, and the one
way to lose it without noticing is the connection dying underneath.

``psycopg`` is imported lazily inside :func:`singleton_lock`, so importing this module needs no
database driver.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
from typing import Any, AsyncIterator, Optional

log = logging.getLogger(__name__)

#: Default namespace for the key hash. Advisory locks share ONE 64-bit space per database, so a
#: bare hash of ``"retention"`` could collide with any other advisory lock a future feature takes.
#: Override it to keep a deployment's keys stable across a rename of this module or package.
DEFAULT_LOCK_NAMESPACE = "cogno-sync.workers:"


def lock_key(name: str, *, namespace: str = DEFAULT_LOCK_NAMESPACE) -> int:
    """The advisory-lock id for a loop name — deterministic, and a signed 64-bit int.

    ``pg_try_advisory_lock(bigint)`` takes a SIGNED 8-byte integer, so the digest is read as
    signed: an unsigned read overflows for half of all names and Postgres rejects the call.

    The id is a pure function of ``(namespace, name)``, so a restart recomputes the SAME id and
    finds the lock the previous process held. Changing ``namespace`` changes every id: a
    deployment that must keep its keys stable across a rename passes the old namespace here.
    """
    digest = hashlib.blake2b((namespace + name).encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big", signed=True)


class SingletonLock:
    """The verdict, plus the connection that keeps it true. ``held=False`` means stand down."""

    def __init__(self, name: str, *, held: bool, conn: Any = None, enabled: bool = True,
                 namespace: str = DEFAULT_LOCK_NAMESPACE, key: "Optional[int]" = None) -> None:
        self.name = name
        # One source for the id: the caller may pass the key it already sent to Postgres, so
        # ``lock.key`` can never disagree with the value the acquire/release used.
        self.key = key if key is not None else lock_key(name, namespace=namespace)
        self.held = held
        self.enabled = enabled
        self._conn = conn

    async def still_held(self) -> bool:
        """Is the lock connection alive? ``True`` for a worker that never took one.

        A worker with ``enabled=False`` is safe by its store's own claim, so "no connection" is
        not "lost the lock" — answering ``False`` there would stop a healthy worker.
        """
        if not self.enabled or self._conn is None:
            return True
        try:
            await self._conn.execute("SELECT 1")
            return True
        except Exception as exc:   # noqa: BLE001 — any transport failure means the lock is gone
            log.warning("event=worker_lock_probe_failed worker=%s error=%s",
                        self.name, type(exc).__name__)
            return False


@contextlib.asynccontextmanager
async def singleton_lock(dsn: str, name: str, *, enabled: bool = True,
                         namespace: str = DEFAULT_LOCK_NAMESPACE
                         ) -> "AsyncIterator[SingletonLock]":
    """Take the loop's advisory lock for the life of the block (``enabled=False`` → no-op).

    Never raises on a database that will not answer: it logs and reports ``held=False``, so a
    worker that cannot prove it is alone stands down rather than assuming it is. Refusing to
    start is recoverable; two sweeps against one store is not.
    """
    key = lock_key(name, namespace=namespace)
    if not enabled:
        yield SingletonLock(name, held=True, enabled=False, key=key)
        return

    conn: Optional[Any] = None
    try:
        from psycopg import AsyncConnection
        conn = await AsyncConnection.connect(dsn, autocommit=True)
        cur = await conn.execute("SELECT pg_try_advisory_lock(%s)", (key,))
        row = await cur.fetchone()
        held = bool(row and row[0])
    except Exception as exc:   # noqa: BLE001 — see the docstring: unprovable == stand down
        log.error("event=worker_lock_unavailable worker=%s error=%s — cannot prove this process "
                  "is the only runner; standing down", name, type(exc).__name__)
        if conn is not None:
            with contextlib.suppress(Exception):
                await conn.close()
        yield SingletonLock(name, held=False, key=key)
        return

    try:
        yield SingletonLock(name, held=held, conn=conn, key=key)
    finally:
        # Closing the connection releases the lock; the explicit unlock is for the log's sake and
        # for the case where a future caller reuses the connection.
        if held:
            with contextlib.suppress(Exception):
                await conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
        with contextlib.suppress(Exception):
            await conn.close()


__all__ = ["SingletonLock", "lock_key", "singleton_lock", "DEFAULT_LOCK_NAMESPACE"]
