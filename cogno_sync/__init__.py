"""
cogno-sync — distributed coordination primitives for the Cogno stack.

Small coordination ports, each with a zero-infra in-process default and a Redis adapter that
shares the state across workers: a lock, a token-bucket rate limiter, a claim-once idempotency
store, and a rolling daily counter. Every adapter is async, every one **fails open**, and every
one takes the same constructor — a ready client, or a URL to build one from.

:mod:`cogno_sync.group_lock` adds the one port that FAILS CLOSED instead: a per-key turn lock
for a shared resource only one holder may touch at a time. :mod:`cogno_sync.sliding_window` is
an exact "N in the last minute / hour" over two keys, a pure rule with two stores; its Redis store
RAISES, and the caller decides. :mod:`cogno_sync.workers` is the worker skeleton — a Postgres
singleton lock and a heartbeat file — for processes that run a background loop.

Three modules are about the life of ONE process and are imported from their own names:
:mod:`cogno_sync.cron` is a queue of scheduled jobs and the pass that drains it,
:mod:`cogno_sync.inflight` counts the turns the process is running, and :mod:`cogno_sync.drain` is
the mode in which it refuses new ones while a graceful stop waits for that count to reach 0.

Redis is an optional extra (``cogno-sync[redis]``), imported only when a client is built; the
ASGI middleware lives in :mod:`cogno_sync.asgi` behind ``cogno-sync[asgi]``. Importing this
package pulls in neither.
"""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version

try:
    __version__ = _dist_version("cogno-sync")
except PackageNotFoundError:  # source tree without an installed dist (e.g. vendored checkout)
    __version__ = "0.0.0"


from cogno_sync._redis import client_from_url
from cogno_sync.daily_cap import DailyCap, InMemoryDailyCap, RedisDailyCap, utc_day
from cogno_sync.group_lock import (
    POLL_S,
    ROOM_LOCK_WAIT_S,
    InProcessRoomLock,
    RedisRoomLock,
    RoomLock,
    room_lock_for,
)
from cogno_sync.idempotency import (
    DEFAULT_CLAIM_TTL,
    IdempotencyStore,
    InMemoryIdempotencyStore,
    RedisIdempotencyStore,
)
from cogno_sync.locks import (
    DEFAULT_LOCK_TTL,
    InProcessLockProvider,
    LockProvider,
    RedisLockProvider,
)
from cogno_sync.ratelimit import (
    InMemoryTokenBucketLimiter,
    RateLimitDecision,
    RateLimiter,
    RedisTokenBucketLimiter,
)

__all__ = [
    "client_from_url",
    "LockProvider",
    "InProcessLockProvider",
    "RedisLockProvider",
    "DEFAULT_LOCK_TTL",
    "RateLimiter",
    "RateLimitDecision",
    "InMemoryTokenBucketLimiter",
    "RedisTokenBucketLimiter",
    "IdempotencyStore",
    "InMemoryIdempotencyStore",
    "RedisIdempotencyStore",
    "DEFAULT_CLAIM_TTL",
    "DailyCap",
    "InMemoryDailyCap",
    "RedisDailyCap",
    "utc_day",
    "RoomLock",
    "InProcessRoomLock",
    "RedisRoomLock",
    "room_lock_for",
    "ROOM_LOCK_WAIT_S",
    "POLL_S",
]
