"""The limit of a message that goes to a person's mailbox: a code, a link.

A limit on who ASKS leaves two doors open. Callers who change address fill one mailbox, and a caller who
invents a new recipient each time never meets a limit per recipient, while every message leaves from the
one mailbox of the application. So there are two counts here: per RECIPIENT, and for everybody together
in a UTC day.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Callable

from cogno_sync._numbers import count
from cogno_sync.daily_cap import DailyCap, utc_day
from cogno_sync.http_limits.limits import Limit, Limiter, LimitResult, Outcome, StoreUnreadable, named, unread

log = logging.getLogger(__name__)


class SendLimiter:
    """The recipient's allowance, and then everybody's day.

    Only a send that the first allows is counted in the second, so repeating one address does not use up
    the day. **Tell the caller the same thing for both refusals**: which one was met says whether somebody
    else asked for that address. ``retry_after`` is one number for both, for that reason: the recipient's
    ``allowance.spacing_s``, whatever is left of it. ``limit`` says which one it was, to you.

    ``day`` is any :class:`~cogno_sync.daily_cap.DailyCap`, counted under ``<day_name>:<today>``. Its
    adapters answer ``0`` when they could not measure, and never raise. Here a ``0`` is a day that cannot
    be read, and it closes the send unless ``per_recipient`` is ``protected=False``.

    ``per_day`` is how many messages everybody together may be sent in one ``today()``, the last one
    included."""

    def __init__(self, limiter: Limiter, *, per_recipient: Limit, day: DailyCap, day_name: str,
                 per_day: int, today: Callable[[], str] = utc_day) -> None:
        self._limiter, self._per_recipient = limiter, per_recipient
        self._day, self._today = day, today
        self._all = Limit(named(day_name, "day_name"), per_recipient.allowance, per_recipient.protected)
        self._per_day = count(per_day, "per_day")

    async def check(self, recipient: str) -> LimitResult:
        """Take one send to ``recipient``. Fold it before (the case of an address, the punctuation of a
        number): two ways to write one mailbox are two allowances."""
        first = await self._limiter.check(self._per_recipient, recipient)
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
        return LimitResult(Outcome.OVER, limit, retry_after=self._per_recipient.allowance.spacing_s)


__all__ = ["SendLimiter"]
