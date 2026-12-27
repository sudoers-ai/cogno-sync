"""How a reminder leaves: the port, and senders over parts you inject.

:class:`ReminderSender` is the port. :class:`ChannelReminderSender` sends on one channel,
:class:`RoutingReminderSender` on the channel each person is on, :class:`EmailReminderSender` by
e-mail, and :class:`LoggingReminderSender` sends nothing and says so.

The transport is yours: a channel is any object with ``send(recipient, message)`` whose answer has
``ok`` and ``error``, and ``message`` is the function that turns a text into what that channel takes.
``text`` is the function that says a reminder in words, its ``summary`` by default: a reminder that waited
for an outage to end is sent late, and ``reminder.late_s`` is there for your text to say it.

**No sender lets a channel's own words out.** The text of a failure may quote a URL with a token in it,
so a failure becomes one of :data:`~cogno_sync.jobs.reminders.VALID_REMINDER_ERRORS`, and a log line
carries the CLASS of an exception. A recipient appears only through the ``digest`` you pass.
"""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from functools import lru_cache
from typing import Any, Awaitable, Callable, Optional, Protocol, Sequence, Union, runtime_checkable

from cogno_sync._numbers import seconds
from cogno_sync.jobs._calls import hook
from cogno_sync.jobs.reminders import (CALENDAR_KIND_REMINDER, ERROR_CHANNEL_4XX, ERROR_CHANNEL_5XX,
                                       ERROR_NO_CHANNEL, ERROR_NO_RECIPIENT, ERROR_OTHER,
                                       ERROR_TRANSPORT, Reminder, WallClock, error_class,
                                       reminder_calendar_kind)

log = logging.getLogger(__name__)


# ── what a send answers ──────────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class SendOutcome:
    """How one send ended, for a sender that can say more than yes or no."""

    ok: bool
    error: str = ""              # "" on success, else one of VALID_REMINDER_ERRORS
    #: Give up now: trying again cannot help (the person was removed, it is too late), or could tell the
    #: person twice (the message may have been taken, and the answer was lost).
    permanent: bool = False
    #: The fine reason, a closed code of YOURS, handed to ``on_abandoned_row``. Never logged.
    reason: str = ""
    #: The sender has already settled this row (or armed the next occurrence in its place).
    self_settled: bool = False
    #: Nothing was sent, on purpose. It is not a delivery and it is not a failure.
    rehearsed: bool = False


@runtime_checkable
class ReminderSender(Protocol):
    """``send`` is the whole contract: ``True`` when the message left. Two methods are optional, and a
    worker looks for them by name:

    * ``async send_outcome(reminder) -> SendOutcome``, preferred to ``send`` when it exists. With
      ``send`` alone a failure is recorded as ``other``: it failed, and nobody said how.
    * ``async on_abandoned_row(reminder, reason)``, called once for a row the worker gave up on, so the
      person who asked for it can be told.

    **Send for ``reminder.tenant_id`` and for nobody else.** The worker hands over the row as it is
    stored; the sender is what turns it into a channel, a credential and an address, so it is here that
    one tenant's message could leave through another's channel.
    """

    async def send(self, reminder: Reminder) -> bool: ...


def outcome_of(answer: object) -> SendOutcome:
    """``answer`` as a :class:`SendOutcome`, whatever object it is, read the careful way: with no ``ok`` it
    is not a delivery, only ``True`` itself says ``permanent``, ``self_settled`` or ``rehearsed``, a rehearsal
    is not a delivery, and the error of a failure is its class."""
    rehearsed = getattr(answer, "rehearsed", False) is True
    ok = bool(getattr(answer, "ok", False)) and not rehearsed
    return SendOutcome(ok, "" if ok else error_class(getattr(answer, "error", "")),
                       permanent=getattr(answer, "permanent", False) is True,
                       reason="" if ok else str(getattr(answer, "reason", "") or ""),
                       self_settled=getattr(answer, "self_settled", False) is True, rehearsed=rehearsed)


# ── reading a failure ────────────────────────────────────────────────────────────────────
# The two shapes in which a channel's text carries a status, both anchored: a number somewhere in a
# sentence ("chat 4001234 not found") is not a status.
_STATUS_FIRST = re.compile(r"\s*([45])\d\d(?=\s|$)")                              # "401 Unauthorized"
_STATUS_HTTPX = re.compile(r"(?:Client|Server) error '([45])\d\d(?=[\s'])")       # str(HTTPStatusError)


@lru_cache(maxsize=1)
def _transport_class_names() -> "frozenset[str]":
    """The class names of httpx's transport errors, read from httpx when it is installed: an adapter
    may answer with the bare name of an exception that carried no message."""
    try:
        import httpx
    except Exception:  # noqa: BLE001 — not installed: there is no name to know
        return frozenset()
    names: "set[str]" = set()
    stack: "list[type]" = [httpx.TransportError]
    while stack:
        cls = stack.pop()
        names.add(cls.__name__)
        stack.extend(cls.__subclasses__())
    return frozenset(names)


def classify_channel_error(text: object) -> str:
    """The class of a channel's failure text, and ``other`` whenever it cannot be READ. Narrow on
    purpose: it knows the two shapes above and a text that IS the name of a transport error. A class
    is never guessed from prose."""
    raw = str(text or "")
    m = _STATUS_FIRST.match(raw) or _STATUS_HTTPX.search(raw)
    if m is not None:
        return ERROR_CHANNEL_4XX if m.group(1) == "4" else ERROR_CHANNEL_5XX
    return ERROR_TRANSPORT if raw.strip() in _transport_class_names() else ERROR_OTHER


def classify_send_exception(exc: BaseException) -> str:
    """``transport`` for a timeout, a connection error or httpx's transport family; else ``other``."""
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError)):
        return ERROR_TRANSPORT
    try:
        import httpx
    except Exception:  # noqa: BLE001 — see `_transport_class_names`
        return ERROR_OTHER
    return ERROR_TRANSPORT if isinstance(exc, httpx.TransportError) else ERROR_OTHER


Digest = Callable[[str], str]


def shown(digest: "Optional[Digest]", value: object) -> str:
    """``value`` as a log line may carry it: through ``digest``, or ``-`` when there is none (or it
    failed). The value itself, a phone number or an address, is never the answer."""
    if digest is None:
        return "-"
    try:
        return str(digest(str(value or "")))
    except Exception:  # noqa: BLE001 — a log field is never why a send fails
        return "-"


# ── on a channel ─────────────────────────────────────────────────────────────────────────
#: Told, after a message left, that this person received a text no turn of theirs produced:
#: ``await said_outside(tenant_id=…, user_id=…, provider=…)``.
SaidOutside = Callable[..., Awaitable[Any]]


def _summary(reminder: Reminder) -> str:
    return reminder.summary


class _OnChannel:
    """What the two channel senders share: one send, its outcome, and the note after it."""

    def __init__(self, message: "Callable[[str], Any]", said_outside: "Optional[SaidOutside]",
                 note_timeout_s: "Optional[float]", text: "Callable[[Reminder], str]" = _summary) -> None:
        self._message = message
        self._text = text
        self._said_outside = said_outside
        self._note_timeout_s = (None if note_timeout_s is None
                                else seconds(note_timeout_s, "note_timeout_s"))

    async def send(self, reminder: Reminder) -> bool:
        return (await self.send_outcome(reminder)).ok

    async def send_outcome(self, reminder: Reminder) -> SendOutcome:
        raise NotImplementedError

    async def _through(self, channel: Any, provider: str, reminder: Reminder,
                       report: "Optional[list[Any]]" = None) -> SendOutcome:
        try:
            res = await channel.send(reminder.recipient, self._message(self._text(reminder)))
        except Exception as exc:
            if report is None:
                raise
            report.append(exc)
            return SendOutcome(False, classify_send_exception(exc))
        if report is not None:
            report.append(res)
        if not bool(getattr(res, "ok", False)):
            return SendOutcome(False, classify_channel_error(getattr(res, "error", "")))
        await self._note(reminder, provider)
        return SendOutcome(True)

    async def _note(self, reminder: Reminder, provider: str) -> None:
        # The message is already out. Nothing that happens here may turn it into a failure, which would
        # send it again: not an exception, not a cancellation of its own, and not a wait with no end.
        if self._said_outside is None:
            return
        try:
            await hook(self._note_timeout_s, self._said_outside, tenant_id=reminder.tenant_id,
                       user_id=reminder.recipient, provider=provider)
        except Exception as exc:  # noqa: BLE001 — see above
            log.warning("event=reminder_said_outside_failed id=%s error=%s", reminder.reminder_id,
                        type(exc).__name__)


class ChannelReminderSender(_OnChannel):
    """Every reminder through ONE channel. For a deployment of one tenant with one channel."""

    def __init__(self, channel: Any, *, message: "Callable[[str], Any]",
                 said_outside: "Optional[SaidOutside]" = None, note_timeout_s: "Optional[float]" = 5.0,
                 text: "Callable[[Reminder], str]" = _summary) -> None:
        super().__init__(message, said_outside, note_timeout_s, text)
        self._channel = channel

    async def send_outcome(self, reminder: Reminder) -> SendOutcome:
        if not reminder.recipient:
            return SendOutcome(False, ERROR_NO_RECIPIENT)
        return await self._through(self._channel, str(getattr(self._channel, "name", "") or ""), reminder)


class Directory(Protocol):
    """Who a recipient is. The answer's ``extra["provider"]`` names the channel the person is on."""

    async def get(self, tenant_id: str, recipient: str) -> Any: ...


class ChannelRegistry(Protocol):
    """The channels of each tenant. An answer has ``channel`` and, when it has them, ``provider`` and
    ``tenant_id``."""

    def for_provider(self, tenant_id: str, provider: str) -> Any: ...
    def for_tenant(self, tenant_id: str) -> Any: ...


#: ``await attempt(recipient, report)`` sends the reminder to ``recipient`` (``None``: the row's own)
#: on the channel that recipient is on. ``report`` is a list that receives the raw answer or exception.
Attempt = Callable[["Optional[str]", "Optional[list[Any]]"], Awaitable[SendOutcome]]
#: ``await reach(reminder, attempt)`` chooses, for a person who is on several channels, which attempts
#: to make, and answers the outcome. It may set ``reminder.doubt_channel``.
Reach = Callable[[Reminder, Attempt], Awaitable[SendOutcome]]


class RoutingReminderSender(_OnChannel):
    """Each reminder on the channel its recipient is on, among the channels of ITS tenant.

    ``directory`` says which channel that is. When it does not (it does not know the person, it names no
    channel, it could not be read), nothing is sent and the row is tried again: an id of one channel
    handed to another may be somebody else's. ``first_channel_fallback=True`` sends it through the first
    channel of the tenant instead. **Unsafe with more than one channel**, for that reason.

    ``reach`` is asked only about a reminder a person asked for. An appointment's reminder is answered on
    the channel it was booked on, and stays there.
    """

    def __init__(self, registry: ChannelRegistry, directory: "Optional[Directory]" = None, *,
                 message: "Callable[[str], Any]", said_outside: "Optional[SaidOutside]" = None,
                 note_timeout_s: "Optional[float]" = 5.0, reach: "Optional[Reach]" = None,
                 first_channel_fallback: bool = False,
                 text: "Callable[[Reminder], str]" = _summary) -> None:
        super().__init__(message, said_outside, note_timeout_s, text)
        self._first = first_channel_fallback is True
        if directory is None and not self._first:
            raise ValueError("with no directory nothing says which channel a person is on")
        self._registry = registry
        self._directory = directory
        self._reach = reach

    async def send_outcome(self, reminder: Reminder) -> SendOutcome:
        if not reminder.recipient:
            log.warning("event=reminder_no_recipient id=%s tenant=%s",
                        reminder.reminder_id, reminder.tenant_id)
            return SendOutcome(False, ERROR_NO_RECIPIENT)
        if self._reach is None or reminder_calendar_kind(reminder) != CALENDAR_KIND_REMINDER:
            return await self._send_to(reminder)

        async def attempt(recipient: "Optional[str]" = None,
                          report: "Optional[list[Any]]" = None) -> SendOutcome:
            row = reminder if recipient is None else replace(reminder, recipient=recipient)
            return await self._send_to(row, report)
        return await self._reach(reminder, attempt)

    async def _send_to(self, reminder: Reminder, report: "Optional[list[Any]]" = None) -> SendOutcome:
        found = await self._channel_for(reminder)
        if isinstance(found, SendOutcome):
            log.warning("event=reminder_no_channel tenant=%s id=%s", reminder.tenant_id,
                        reminder.reminder_id)
            return found
        provider = getattr(found, "provider", "") or getattr(found.channel, "name", "") or ""
        return await self._through(found.channel, str(provider), reminder, report)

    async def _channel_for(self, reminder: Reminder) -> Any:
        """The registered channel to use, or the outcome that says there is none."""
        tenant, none = reminder.tenant_id, SendOutcome(False, ERROR_NO_CHANNEL)
        provider = ""
        if self._directory is not None:
            try:
                person = await self._directory.get(tenant, reminder.recipient)
            except Exception as exc:  # noqa: BLE001 — "could not be read" is not "is nobody"
                log.warning("event=reminder_identity_error id=%s error=%s", reminder.reminder_id,
                            type(exc).__name__)
                if not self._first:
                    return SendOutcome(False, ERROR_OTHER)
                person = None
            provider = str((getattr(person, "extra", None) or {}).get("provider", "") or "")
        by_provider = getattr(self._registry, "for_provider", None)
        if provider and by_provider is not None:
            found = by_provider(tenant, provider)
            if found is None:
                log.warning("event=reminder_channel_unavailable id=%s tenant=%s",
                            reminder.reminder_id, tenant)
        else:
            found = self._registry.for_tenant(tenant) if self._first else None
        if found is None:
            return none
        if getattr(found, "tenant_id", tenant) != tenant:
            log.error("event=reminder_channel_refused id=%s tenant=%s — the registry answered with a "
                      "channel of another tenant; nothing was sent", reminder.reminder_id, tenant)
            return none
        return found


# ── by e-mail ────────────────────────────────────────────────────────────────────────────
class ReminderMailer(Protocol):
    """The e-mail half, yours: which addresses a stored value holds, a calendar event, and the send."""

    def addresses(self, stored: str) -> "Sequence[str]": ...
    def event(self, *, uid: str, summary: str, dtstart: datetime, dtend: datetime, organizer_email: str,
              organizer_name: str, attendees: "Sequence[str]", location: str) -> Any: ...
    # `event` is what the method above returned, or None for a plain message. Answer `permanent=True` when the
    # server may have taken the message and its answer was lost: it is then not sent again.
    async def deliver(self, to: "Sequence[str]", subject: str, body: str,
                      event: Any) -> SendOutcome: ...


class EmailReminderSender:
    """A reminder by e-mail. A row that has ``start_at`` takes a calendar event with it, from
    ``start_at`` (with its zone put back) and ``duration_minutes`` long; ``with_event=False`` sends only
    the text. How the send ended is what the mailer says, but for ``self_settled``, which it cannot say."""

    def __init__(self, mailer: ReminderMailer, *, clock: WallClock, subject: str,
                 duration_minutes: "Union[int, float]", organizer_email: str, organizer_name: str = "",
                 with_event: bool = True, text: "Callable[[Reminder], str]" = _summary) -> None:
        self._text = text
        self._mailer = mailer
        self._clock = clock
        self._subject = subject
        self._length = timedelta(minutes=seconds(duration_minutes, "duration_minutes"))
        self._organizer = {"organizer_email": organizer_email, "organizer_name": organizer_name}
        self._with_event = with_event

    async def send(self, reminder: Reminder) -> bool:
        return (await self.send_outcome(reminder)).ok

    async def send_outcome(self, reminder: Reminder) -> SendOutcome:
        to = list(self._mailer.addresses(reminder.recipient)) if reminder.recipient else []
        if not to:
            return SendOutcome(False, ERROR_NO_RECIPIENT)
        event = None
        if self._with_event and reminder.start_at is not None:
            start = self._clock.to_instant(reminder.start_at)
            event = self._mailer.event(
                uid=reminder.reminder_id, summary=reminder.summary, dtstart=start,
                dtend=start + self._length, attendees=to, location=reminder.location, **self._organizer)
        answer = await self._mailer.deliver(to, self._subject, self._text(reminder), event)
        out, reason = outcome_of(answer), getattr(answer, "reason", "")
        if out.rehearsed:
            return SendOutcome(False, rehearsed=True)
        if out.ok:
            return SendOutcome(True)
        # Not `self_settled`: a mailer does not touch the store, and a row nobody settled comes back for ever.
        # Nor a `reason` that is not a text: an exception put there would bring the server's words with it.
        return SendOutcome(False, out.error, permanent=out.permanent,
                           reason=reason if isinstance(reason, str) else "")


# ── none ─────────────────────────────────────────────────────────────────────────────────
class LoggingReminderSender:
    """Sends nothing: one line per reminder, for a machine with no channel configured.

    The outcome is ``rehearsed`` and ``send`` answers ``False``, because nobody received anything.
    ``as_delivered=True`` answers yes instead: the row then reads as DELIVERED and is counted as one,
    which is false, and is why it has to be asked for."""

    def __init__(self, *, digest: "Optional[Digest]" = None, as_delivered: bool = False) -> None:
        self._digest = digest
        self._as_delivered = as_delivered is True

    async def send(self, reminder: Reminder) -> bool:
        return (await self.send_outcome(reminder)).ok

    async def send_outcome(self, reminder: Reminder) -> SendOutcome:
        log.info("event=reminder_would_send id=%s to_sha=%s due=%s chars=%d", reminder.reminder_id,
                 shown(self._digest, reminder.recipient), reminder.due_at, len(reminder.summary or ""))
        return SendOutcome(True) if self._as_delivered else SendOutcome(False, rehearsed=True)
