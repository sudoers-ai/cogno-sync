"""One limit, one caller, one typed answer.

A :class:`Limit` is protected unless it says otherwise. When its store cannot be read, or does not answer
in time, a protected limit REFUSES (:attr:`Outcome.UNREADABLE`). One built with ``protected=False`` lets
the caller through, and says that nothing was counted (:attr:`Outcome.UNCOUNTED`). There is no answer
that looks like a counted one and is not.

The store never sees who is calling. It is handed a digest of the limit's name and of the caller, so an
address or a token is in no store, no log line and no error, and a long one takes no more room than a
short one. A digest is not a secret: whoever can read the store can look for one address by trying it.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from dataclasses import dataclass
from enum import Enum
from typing import Any, Iterable, Optional, Protocol, runtime_checkable

from cogno_sync._numbers import seconds
from cogno_sync.ratelimit import RateLimitDecision

log = logging.getLogger(__name__)

#: The largest burst. Far above it a bucket stops losing a token when one is taken (a float has no room
#: for the difference), and a limit that never empties is no limit.
MAX_BURST = 2**31 - 1
#: The longest an empty bucket may take to be full again, in seconds: 68 years, the longest expiry Redis
#: takes, less the second its script adds.
MAX_REFILL_S = 2**31 - 2
#: How long a store has to answer before it counts as one that cannot be read.
STORE_WAIT_S = 2.0

_NAME = re.compile(r"[a-z][a-z0-9_-]{0,63}")


def named(value: object, what: str) -> str:
    """``value`` as a name that may be written in a log: lower case, digits, ``-`` and ``_``, at most 64."""
    if isinstance(value, str) and _NAME.fullmatch(value):
        return value
    raise ValueError(f"{what} must be lower-case letters, digits, '-' or '_', from a letter, at most 64")


@dataclass(frozen=True)
class Allowance:
    """``burst`` calls at once, and then ``rate_per_sec`` more for each second that passes.

    Both are checked here: zero, a negative, ``nan``, an infinity, a ``bool`` or a number too large to
    count with is a ``ValueError``, and never "no limit"."""

    burst: int
    rate_per_sec: float

    def __post_init__(self) -> None:
        if type(self.burst) is not int or not 1 <= self.burst <= MAX_BURST:
            raise ValueError(f"burst must be a whole number from 1 to {MAX_BURST}")
        rate = self.rate_per_sec
        if type(rate) not in (int, float) or not 0 < rate <= MAX_BURST:
            raise ValueError(f"rate_per_sec must be a number above 0, up to {MAX_BURST}")
        if not self.burst / rate <= MAX_REFILL_S:
            raise ValueError(f"an empty bucket must be full again within {MAX_REFILL_S} seconds")
        object.__setattr__(self, "rate_per_sec", float(rate))

    @classmethod
    def one_every(cls, every_s: float, *, burst: int) -> "Allowance":
        """``burst`` calls at once, and then one more each ``every_s`` seconds."""
        return cls(burst=burst, rate_per_sec=1 / seconds(every_s, "every_s"))

    @property
    def spacing_s(self) -> float:
        """How long one more call takes to be allowed, once the burst is spent."""
        return 1.0 / self.rate_per_sec


@dataclass(frozen=True)
class Limit:
    """An :class:`Allowance` with a name. Each caller has a bucket of its own under each limit.

    ``name`` goes in the store's keys and in every log line. It is the application's own literal, never
    a value a request can choose.

    ``protected`` is what happens when the store cannot be read. ``True``, the default, refuses. Only the
    literal ``False`` lets the caller through uncounted, and **it is unsafe on any route worth guessing
    at**: whoever can make the store fail, or wait for it to fail, calls it as often as they like. It is
    for a route where a limit only bounds a cost."""

    name: str
    allowance: Allowance
    protected: bool = True

    def __post_init__(self) -> None:
        named(self.name, "the name of a limit")
        if not isinstance(self.allowance, Allowance):
            raise TypeError("allowance must be an Allowance")
        if type(self.protected) is not bool:
            raise TypeError("protected must be True or False")


class Outcome(str, Enum):
    """Why a call was let through, or was not."""

    #: Counted, and within the limit.
    ALLOWED = "allowed"
    #: Let through and NOT counted: the store could not be read, and the limit is not protected.
    UNCOUNTED = "uncounted"
    #: Let through and not counted: the application's own function named it.
    BYPASSED = "bypassed"
    #: Let through: no limit covers this path.
    UNLIMITED = "unlimited"
    #: Refused: the caller is over the limit.
    OVER = "over"
    #: Refused: the store could not be read, and the limit is protected.
    UNREADABLE = "unreadable"
    #: Refused: the application's own function did not say who is calling.
    NO_CALLER = "no_caller"


_PASSES = (Outcome.ALLOWED, Outcome.UNCOUNTED, Outcome.BYPASSED, Outcome.UNLIMITED)


@dataclass(frozen=True)
class LimitResult:
    """The answer to one call. It holds nothing of the caller.

    ``limit`` is the name of the limit that decided (empty for :attr:`Outcome.UNLIMITED`).
    ``retry_after`` is in seconds, and means something for :attr:`Outcome.OVER` only. ``error`` is the
    CLASS of what the store raised, when it could not be read."""

    outcome: Outcome
    limit: str = ""
    retry_after: float = 0.0
    error: str = ""

    @property
    def allowed(self) -> bool:
        return self.outcome in _PASSES


class StoreUnreadable(Exception):
    """What a store holds, or answered, is not something to count with. It says no more than that."""


@runtime_checkable
class BucketStore(Protocol):
    """Takes one call out of a caller's bucket, or says how long until there is one.

    ``limit`` is the name of the limit and ``caller`` a digest. **A store that cannot count RAISES**,
    whatever its client raised or :class:`StoreUnreadable`. It never answers "allowed" instead, which is
    why the limiters of :mod:`cogno_sync.ratelimit` are not stores: they let the caller through on an
    error, and their answer does not show it."""

    async def take(self, limit: str, caller: str, allowance: Allowance) -> RateLimitDecision: ...


class Limiter:
    """Asks a :class:`BucketStore`, and turns every way it can fail into a typed answer.

    ``store_wait_s`` bounds each question: a store that accepts a connection and never answers is one
    that cannot be read, and not a request that hangs."""

    def __init__(self, store: BucketStore, *, store_wait_s: float = STORE_WAIT_S) -> None:
        if not callable(getattr(store, "take", None)):
            raise TypeError("store must be a BucketStore: it needs take(limit, caller, allowance)")
        self._store = store
        self.store_wait_s = seconds(store_wait_s, "store_wait_s")

    async def check(self, limit: Limit, caller: str) -> LimitResult:
        """Take one call of ``caller`` from ``limit``. A ``caller`` that is empty, or not a text, is
        refused, protected or not: it would be one bucket for everybody nobody could name."""
        if not isinstance(caller, str) or not caller.strip():
            log.warning("event=http_limit_no_caller limit=%s", limit.name)
            return LimitResult(Outcome.NO_CALLER, limit.name)
        try:
            decision = await asyncio.wait_for(
                self._store.take(limit.name, _digest(limit.name, caller), limit.allowance),
                self.store_wait_s)
            allowed, wait = decision.allowed, decision.retry_after
        except Exception as exc:  # noqa: BLE001 — whatever it raised, nothing was counted
            return unread(limit, type(exc).__name__)
        if allowed is True:
            return LimitResult(Outcome.ALLOWED, limit.name)
        if allowed is False:
            log.warning("event=http_limit_refused limit=%s", limit.name)
            return LimitResult(Outcome.OVER, limit.name, retry_after=_wait(wait, limit.allowance))
        return unread(limit, StoreUnreadable.__name__)

    async def check_each(self, asked: "Iterable[tuple[Limit, str]]") -> LimitResult:
        """Several limits over one call, in order: ``(limit, caller)`` each. The first refusal is the
        answer and the limits behind it are not asked, so it spends nothing there. When they all let the
        call through and one of them did not count it, that one is the answer.

        No limit at all is a ``ValueError``: a list that came out empty must not read as "allowed"."""
        answer: Optional[LimitResult] = None
        for limit, caller in asked:
            result = await self.check(limit, caller)
            if not result.allowed:
                return result
            if answer is None or result.outcome is Outcome.UNCOUNTED:
                answer = result
        if answer is None:
            raise ValueError("there is no limit to check")
        return answer


def unread(limit: Limit, cause: str) -> LimitResult:
    """The answer when nothing could be counted: only ``protected is False`` lets the call through.
    ``cause`` is the name of a class, never the text of an exception."""
    if limit.protected is False:
        log.warning("event=http_limit_uncounted limit=%s error=%s", limit.name, cause)
        return LimitResult(Outcome.UNCOUNTED, limit.name, error=cause)
    log.error("event=http_limit_closed limit=%s error=%s", limit.name, cause)
    return LimitResult(Outcome.UNREADABLE, limit.name, error=cause)


def _digest(limit: str, caller: str) -> str:
    # A name holds no NUL, so two pairs never read as the same text.
    return hashlib.sha256(f"{limit}\0{caller}".encode("utf-8", "surrogatepass")).hexdigest()


def _wait(said: Any, allowance: Allowance) -> float:
    """``said`` when it is a wait this allowance can ask for, and the longest one it can when not."""
    if type(said) in (int, float) and 0 <= said <= allowance.spacing_s + 1.0:
        return float(said)
    return allowance.spacing_s


__all__ = ["Allowance", "Limit", "Outcome", "LimitResult", "StoreUnreadable", "BucketStore", "Limiter",
           "MAX_BURST", "MAX_REFILL_S", "STORE_WAIT_S"]
