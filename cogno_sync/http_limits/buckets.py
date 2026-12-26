"""The two stores behind a :class:`~cogno_sync.http_limits.limits.Limiter`.

:class:`RedisBuckets` is the one for more than one process: every worker counts in the same place.
:class:`ProcessBuckets` counts in the memory of ONE process, so N workers allow N times the limit and a
restart forgets it. Nothing here chooses it on its own: it is built by its name, or asked for by name in
:func:`buckets_for`.
"""

from __future__ import annotations

import logging
import math
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from cogno_sync._numbers import count
from cogno_sync._redis import _RedisAdapter
from cogno_sync.http_limits.limits import Allowance, BucketStore, StoreUnreadable
from cogno_sync.ratelimit import _LUA_TOKEN_BUCKET, RateLimitDecision

log = logging.getLogger(__name__)

#: The callers one limit remembers at once in this process, unless you say another number.
MAX_CALLERS = 65_536
#: The most places given back for each new caller. Two go for each one that comes, so a table that filled
#: up empties again, and no single call pays for all of it.
_GIVEN_BACK = 2


@dataclass
class _Table:
    """The buckets of one limit, each ``(tokens left, when that was so)``, and first the caller who has
    been quiet the longest."""

    callers: "OrderedDict[str, tuple[float, float]]" = field(default_factory=OrderedDict)
    #: The bucket that the callers with no place share, once there was one.
    shared: "Optional[tuple[float, float]]" = None
    crowded: bool = False


class ProcessBuckets:
    """Buckets in the memory of this process: exact for one process, N times looser across N workers.

    **Its memory has a ceiling**: ``max_callers`` buckets for each limit, whoever calls. A bucket that has
    filled up again is the same as none, so its place is given to the next caller and nothing is
    forgotten. When every place holds a caller who still owes calls, the callers with no place SHARE one
    more bucket of the same size. So a flood of callers that never repeat takes no more memory, is limited
    all together like one caller, and gives no spent bucket back its calls. A caller who gets a place later
    begins with what the shared bucket has then, so nobody is ever allowed more than the limit. The price
    is paid by whoever arrives for the first time in the middle of a flood. Each limit has a table of its
    own, and a flood on one route does not touch another.

    Places are given back from the caller who has been quiet the longest, and that one can hold back
    others who are full already; never for longer than an empty bucket takes to fill.

    Each call is decided with no ``await`` in the middle, so the calls of one event loop cannot race. Use
    one store per event loop. A ``clock`` that goes back adds nothing to a bucket until it has caught up,
    and one that answers ``nan`` or an infinity cannot be counted with."""

    def __init__(self, *, max_callers: int = MAX_CALLERS,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._max = count(max_callers, "max_callers")
        self._clock = clock
        self._tables: "dict[str, _Table]" = {}

    def __len__(self) -> int:
        """How many buckets are held, those that are shared included."""
        return sum(len(table.callers) + (table.shared is not None) for table in self._tables.values())

    async def take(self, limit: str, caller: str, allowance: Allowance) -> RateLimitDecision:
        now = self._clock()
        if not math.isfinite(now):
            raise StoreUnreadable()
        table = self._tables.setdefault(limit, _Table())
        held = table.callers.get(caller)
        if held is None and not self._has_room(limit, table, now, allowance):
            table.shared, decision = _spend(table.shared, now, allowance)
            return decision
        table.callers[caller], decision = _spend(table.shared if held is None else held, now, allowance)
        table.callers.move_to_end(caller)
        return decision

    def _has_room(self, limit: str, table: _Table, now: float, allowance: Allowance) -> bool:
        """Give back the places nobody owes anything on, and say whether one more caller fits."""
        callers = table.callers
        for _ in range(_GIVEN_BACK):
            if not callers or _filled(callers[next(iter(callers))], now, allowance) < allowance.burst:
                break
            callers.popitem(last=False)
        if len(callers) <= self._max // 2:      # half, so that a table at its brim says it once
            table.crowded = False
        if len(callers) < self._max:
            return True
        if not table.crowded:
            table.crowded = True
            log.warning("event=http_limit_crowded limit=%s callers=%d — whoever is new shares one bucket",
                        limit, len(callers))
        return False


def _filled(held: "tuple[float, float]", now: float, allowance: Allowance) -> float:
    """The tokens of a bucket at ``now``, never above the burst."""
    tokens, since = held
    return min(float(allowance.burst), tokens + max(0.0, now - since) * allowance.rate_per_sec)


def _spend(held: "Optional[tuple[float, float]]", now: float,
           allowance: Allowance) -> "tuple[tuple[float, float], RateLimitDecision]":
    """Take one token at ``now``. A caller with no bucket has a full one."""
    if held is None:
        held = (float(allowance.burst), now)
    tokens, since = _filled(held, now, allowance), max(held[1], now)
    if tokens >= 1.0:
        return (tokens - 1.0, since), RateLimitDecision(True)
    return (tokens, since), RateLimitDecision(False, retry_after=(1.0 - tokens) / allowance.rate_per_sec)


class RedisBuckets(_RedisAdapter):
    """Buckets in Redis, shared by every worker: the script and the clock of
    :class:`~cogno_sync.ratelimit.RedisTokenBucketLimiter`, with the opposite answer to a failure.

    **Errors PROPAGATE.** What the client raises comes out as it is, and an answer that is not the
    script's is a :class:`~cogno_sync.http_limits.limits.StoreUnreadable`: the
    :class:`~cogno_sync.http_limits.limits.Limiter` decides what an uncounted call is worth.

    A key expires a second after its bucket would be full, so what a flood leaves behind is gone by then.
    Until then each caller has a key: how much of it Redis takes is Redis' own ``maxmemory``."""

    def __init__(self, client: Any = None, *, url: str = "",
                 key_prefix: str = "cogno:http-limit:") -> None:
        super().__init__(client, url=url, key_prefix=key_prefix)

    async def take(self, limit: str, caller: str, allowance: Allowance) -> RateLimitDecision:
        answer = await self._conn().eval(_LUA_TOKEN_BUCKET, 1, self._key(f"{limit}:{caller}"),
                                         allowance.rate_per_sec, allowance.burst)
        if not isinstance(answer, (list, tuple)) or [type(part) for part in answer] != [int, int]:
            raise StoreUnreadable()
        allowed, wait_ms = answer
        if allowed not in (0, 1):
            raise StoreUnreadable()
        return RateLimitDecision(allowed == 1, retry_after=0.0 if allowed else wait_ms / 1000.0)


def buckets_for(client: Any, *, per_process_without_client: bool = False,
                key_prefix: str = "cogno:http-limit:", max_callers: int = MAX_CALLERS,
                clock: Callable[[], float] = time.monotonic) -> BucketStore:
    """The store of a process that has a Redis ``client``, or has none (``None``).

    With no client it is a ``ValueError``, because a limit that quietly counts per process is N times
    looser than the one you wrote. ``per_process_without_client=True`` asks for :class:`ProcessBuckets`
    then, and says so in the log. **It is unsafe with more than one worker**, and after every restart the
    counts begin again. Only the literal ``True`` asks for it. ``max_callers`` and ``clock`` are that
    store's."""
    if client is not None:
        return RedisBuckets(client, key_prefix=key_prefix)
    if per_process_without_client is not True:
        raise ValueError("there is no redis client: pass one, or per_process_without_client=True")
    log.warning("event=http_limit_per_process — there is no shared store: each worker counts by itself")
    return ProcessBuckets(max_callers=max_callers, clock=clock)


__all__ = ["ProcessBuckets", "RedisBuckets", "buckets_for", "MAX_CALLERS"]
