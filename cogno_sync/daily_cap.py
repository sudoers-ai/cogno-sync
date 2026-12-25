"""Per-key DAILY counters — a rolling cost ceiling for anonymous surfaces.

A per-second limiter bounds REQUESTS PER SECOND, not spend: at 10 rps one caller can still
drive an unbounded amount of expensive work over a day. A per-session counter does not close it
either whenever the session id comes from the client — omitting it starts a fresh session on
every request. A rolling daily count per caller is the missing ceiling: cheap, anonymous-
friendly (a real user never reaches it) and checkable BEFORE any money is spent.

A count starts at ``1``: every hit is included in the number it gets back. ``0`` is therefore never
a count. It is what :class:`RedisDailyCap` returns, after a ``WARNING``, when it could not measure,
whatever the reason, and a caller must read it as "not measured", never as "no use yet". The ceiling
**fails open**: let the caller through and count the warning. A quota exists to bound cost, not to
be a correctness barrier.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Protocol, runtime_checkable

from cogno_sync._redis import _RedisAdapter

log = logging.getLogger(__name__)


def utc_day() -> str:
    """The current UTC day stamp — the natural reset boundary for a rolling daily quota."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


@runtime_checkable
class DailyCap(Protocol):
    """Count one hit for ``key`` today; returns the count INCLUDING this hit, so it starts at 1.
    ``0`` means "not measured" (see the module docstring)."""

    async def hit(self, key: str) -> int: ...


class InMemoryDailyCap:
    """Process-local counter — dev / single worker. A multi-worker deployment injects the Redis
    one, or each worker hands out its own full allowance."""

    def __init__(self) -> None:
        self._day = utc_day()
        self._counts: dict[str, int] = {}

    async def hit(self, key: str) -> int:
        today = utc_day()
        if today != self._day:            # cheap rollover: drop yesterday wholesale
            self._day, self._counts = today, {}
        self._counts[key] = self._counts.get(key, 0) + 1
        return self._counts[key]


# One script, so a counter and its expiry are written together: a counter whose expiry was lost would
# never start again. It asks whether the key HAS an expiry, not whether this is the first hit, so a
# counter that has none is given one. It asks BEFORE it counts: Redis does not undo what a script
# wrote when a later command is refused (a user with no right to `PTTL`), so nothing is written yet.
_LUA_HIT = """
local left = redis.call('PTTL', KEYS[1])
local count = redis.call('INCR', KEYS[1])
if left < 0 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
"""


#: The longest expiry it takes, in seconds: 68 years. Redis refuses one that is past its clock, and it
#: would refuse it after the count was written.
_MAX_TTL_S = 2**31 - 1


def _whole_seconds(ttl_seconds: Any) -> int:
    """``ttl_seconds`` as Redis takes it. Below 1 there is no expiry to set: ``EXPIRE key 0`` deletes
    the key, and every hit would be the first one."""
    try:
        seconds = int(ttl_seconds)
    except OverflowError:                     # an infinity
        seconds = 0
    if not 1 <= seconds <= _MAX_TTL_S:
        raise ValueError(f"ttl_seconds must be between 1 and {_MAX_TTL_S}")
    return seconds


class RedisDailyCap(_RedisAdapter):
    """Shared counter across workers and restarts: ``INCR`` + a TTL that expires the key itself,
    in one atomic script. The Redis user needs ``EVAL``, ``INCR``, ``PTTL`` and ``EXPIRE``.

    The **caller** puts the day in the key (see :func:`utc_day`) — the window then rolls over on
    its own and yesterday's keys expire, so nothing has to be swept. The hit that creates a key
    sets its expiry and later hits leave it alone: re-setting it on every hit would let a caller
    who keeps hitting the key hold it alive forever, and the count would never reset.

    ``ttl_seconds`` below 1 is a ``ValueError``: such a key would not outlive the hit that counted it.
    """

    def __init__(self, client: Any = None, *, url: str = "", key_prefix: str = "cogno:cap:",
                 ttl_seconds: int = 26 * 3600) -> None:
        super().__init__(client, url=url, key_prefix=key_prefix)
        self._ttl = _whole_seconds(ttl_seconds)     # > 24h so a day boundary never truncates a window

    async def hit(self, key: str) -> int:
        try:
            return int(await self._conn().eval(_LUA_HIT, 1, self._key(key), self._ttl))
        except Exception as exc:  # noqa: BLE001 — a cache blip must not wall a legitimate user
            log.warning("event=daily_cap_error key=%s error=%s proceeding_fail_open",
                        key, type(exc).__name__)
            return 0


__all__ = ["DailyCap", "InMemoryDailyCap", "RedisDailyCap", "utc_day"]
