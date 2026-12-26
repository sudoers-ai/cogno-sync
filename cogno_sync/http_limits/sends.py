"""The limit of a message that goes to a person's mailbox: a code, a link.

A limit on who ASKS leaves two doors open. Callers who change address fill one mailbox, and a caller who
invents a new recipient each time never meets a limit per recipient, while every message leaves from the
one mailbox of the application. So there are two counts here: per RECIPIENT, and for everybody together
in a UTC day.

The count of the day opens a door of its own: one caller who invents recipients uses it up, and nobody
else is sent anything until tomorrow. So who ASKS is limited here too, and first.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Callable, Optional

from cogno_sync._numbers import count
from cogno_sync.daily_cap import DailyCap, utc_day
from cogno_sync.http_limits.limits import (
    Allowance,
    Limit,
    Limiter,
    LimitResult,
    Outcome,
    StoreUnreadable,
    named,
    unread,
)

log = logging.getLogger(__name__)

_DAY_S = 86_400


class SendLimiter:
    """The caller's allowance, the recipient's, and then everybody's day.

    **A limit per caller is required.** ``per_caller`` is that limit, by address as a rule: the ``caller``
    you pass to :meth:`check` is what a ``key`` of :mod:`cogno_sync.http_limits.routes` returns, something
    one caller cannot change at will. Everything it allows in a day has to stay under ``per_day``, or it
    is as good as none. Give it a small part of the day: it holds one caller back, and ten who each take a
    tenth close the day as well. Without it, or with one that is too loose, this is a ``ValueError``.

    ``one_caller_may_close_the_day=True`` builds it all the same. **It is unsafe wherever a stranger can
    ask**: one of them can keep everybody from getting a code until tomorrow. It is for an application that
    has such a limit in front already, on the route (a
    :class:`~cogno_sync.http_limits.routes.RouteLimit` by address). Only the literal ``True`` says so.

    Only a send that the first two allow is counted in the day, so repeating one address does not use it
    up. **Tell the caller the same thing for every refusal**: which one was met says whether somebody else
    asked for that address. ``retry_after`` is one number for all of them, for that reason: the longest
    ``allowance.spacing_s`` of the two limits, whatever is left of it. ``limit`` says which one it was, to
    you.

    ``day`` is any :class:`~cogno_sync.daily_cap.DailyCap`, counted under ``<day_name>:<today>``. Its
    adapters answer ``0`` when they could not measure, and never raise. Here a ``0`` is a day that cannot
    be read, and it closes the send unless ``per_recipient`` is ``protected=False``.

    ``per_day`` is how many messages everybody together may be sent in one ``today()``, the last one
    included."""

    def __init__(self, limiter: Limiter, *, per_recipient: Limit, day: DailyCap, day_name: str,
                 per_day: int, per_caller: Optional[Limit] = None,
                 one_caller_may_close_the_day: bool = False, today: Callable[[], str] = utc_day) -> None:
        self._limiter, self._per_recipient, self._per_caller = limiter, per_recipient, per_caller
        self._day, self._today = day, today
        self._all = Limit(named(day_name, "day_name"), per_recipient.allowance, per_recipient.protected)
        self._per_day = count(per_day, "per_day")
        self._wait_s = per_recipient.allowance.spacing_s
        if per_caller is not None:
            if not isinstance(per_caller, Limit):
                raise TypeError("per_caller must be a Limit")
            if per_caller.name == per_recipient.name:
                raise ValueError("per_caller and per_recipient have the same name: they would share buckets")
            self._wait_s = max(self._wait_s, per_caller.allowance.spacing_s)
        if one_caller_may_close_the_day is not True and (
                per_caller is None or _in_a_day(per_caller.allowance) >= self._per_day):
            raise ValueError("one caller could close the day for everybody: pass a per_caller that allows "
                             "less than per_day in a day, or one_caller_may_close_the_day=True")

    async def check(self, recipient: str, *, caller: str = "") -> LimitResult:
        """Take one send to ``recipient``, that ``caller`` asked for. Fold the recipient before (the case
        of an address, the punctuation of a number): two ways to write one mailbox are two allowances.
        With a ``per_caller``, a ``caller`` that is empty is refused; without one it is not read."""
        asked = [(self._per_recipient, recipient)]
        if self._per_caller is not None:
            asked = [(self._per_caller, caller), *asked]
        first = await self._limiter.check_each(asked)
        if first.outcome is Outcome.OVER:
            return self._over(first.limit)
        if not first.allowed:
            return first
        try:
            sent = await asyncio.wait_for(self._day.hit(f"{self._all.name}:{self._today()}"),
                                          self._limiter.store_wait_s)
        except Exception as exc:  # noqa: BLE001 — whatever it raised, nothing was counted
            return unread(self._all, type(exc).__name__)
        if type(sent) is not int or sent < 1:
            return unread(self._all, StoreUnreadable.__name__)
        if sent > self._per_day:
            log.warning("event=send_day_ceiling limit=%s per_day=%d", self._all.name, self._per_day)
            return self._over(self._all.name)
        return first

    def _over(self, limit: str) -> LimitResult:
        """The refusal, with the one wait there is: what is left of it would say when somebody asked."""
        return LimitResult(Outcome.OVER, limit, retry_after=self._wait_s)


def _in_a_day(allowance: Allowance) -> float:
    """The most calls one caller is allowed in a day that begins with a full bucket."""
    return round(allowance.burst + _DAY_S * allowance.rate_per_sec, 6)       # 28.999999999 is 29


__all__ = ["SendLimiter"]
