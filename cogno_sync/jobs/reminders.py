"""One scheduled message: its row, its states, its clock and its store.

:class:`Reminder` is one message with an hour. ``reminder_id`` is chosen by the caller and is stable,
so scheduling the same thing twice updates one row. :class:`ReminderStore` is the port; what a durable
adapter must guarantee is written on it. :class:`InMemoryReminderStore` keeps the same guarantees
inside one process.

**Two fields say how a row ended.** ``sent`` means TERMINAL, nothing will try it again. ``status``
says which end it was: delivered, abandoned after too many failures, or only rehearsed. Whoever reads
``sent`` alone cannot tell a message that arrived from one that was given up on.

**``due_at`` is a wall clock**, naive, in ONE declared zone: the one of :class:`WallClock`. Nothing
reads the zone of the process, which changes with the machine and with how it was started. It is the one
form accepted (:func:`wall_hour`): ``add`` raises for an hour that carries a zone, and for none. One such
row compares with nothing, so the pass that meets it fails, and so does every reminder of every tenant.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, fields, replace
from datetime import datetime, timezone
from typing import Callable, Mapping, Optional, Protocol, Union, runtime_checkable
from zoneinfo import ZoneInfo

from cogno_sync._numbers import seconds

log = logging.getLogger(__name__)


# ── the clock ────────────────────────────────────────────────────────────────────────────
class WallClock:
    """The one zone in which ``due_at`` and ``start_at`` are written, by NAME (``"Europe/Lisbon"``).

    ``zone`` is the name, or a function that returns it and is asked on every call: for a setting that
    is loaded after this object is built. An offset is not enough, because it moves with daylight
    saving.

    An unknown name RAISES, and a worker whose clock raises sends nothing: a message at the wrong hour
    cannot be taken back. ``fallback`` names the zone to use instead, with a warning on every read
    (``event=reminder_tz_invalid``). It keeps the messages going out, at an hour that may be wrong.
    """

    def __init__(self, zone: "Union[str, Callable[[], str]]", *, fallback: Optional[str] = None) -> None:
        self._zone = zone
        self._fallback = None if fallback is None else ZoneInfo(fallback)

    def zone(self) -> ZoneInfo:
        """The declared zone, or the fallback when its name is unknown."""
        name = self._zone() if callable(self._zone) else self._zone
        try:
            return ZoneInfo(name)
        except Exception as exc:  # noqa: BLE001 — an unknown name, a path, or not a name at all
            if self._fallback is None:
                raise ValueError("the declared time zone is unknown") from None
            log.warning("event=reminder_tz_invalid error=%s fallback=%s",
                        type(exc).__name__, self._fallback.key)
            return self._fallback

    def now(self) -> datetime:
        """Now, naive, in the declared zone: what ``due_at`` is compared with."""
        return datetime.now(self.zone()).replace(tzinfo=None)

    def to_wall(self, when: datetime) -> datetime:
        """An aware instant as this clock reads it, naive. A naive value is already a reading of this
        clock and comes back as it is.

        On the night on which an hour happens twice, the two instants read the same, and what is due at that
        reading goes out at the first: up to one hour early for whoever meant the second."""
        return when if when.tzinfo is None else when.astimezone(self.zone()).replace(tzinfo=None)

    def to_instant(self, wall: datetime) -> datetime:
        """The opposite: a naive reading of this clock with its zone put back, for a document that
        leaves the system (a calendar file with no zone is read in the zone of whoever opens it)."""
        return wall.replace(tzinfo=self.zone())


def wall_hour(value: object) -> datetime:
    """``value``, when it is what ``due_at`` may be: a ``datetime`` with NO ``tzinfo``. Anything else is a
    ``ValueError`` that does not repeat it. Every store asks before it writes. An aware instant becomes
    one with :meth:`WallClock.to_wall`."""
    if isinstance(value, datetime) and value.tzinfo is None:
        return value
    raise ValueError("due_at must be a datetime with no time zone, as WallClock.to_wall gives it")


# ── what kind of row it is ───────────────────────────────────────────────────────────────
#: ``Reminder.kind`` says HOW a row is delivered. ``""`` is a plain reminder: an appointment's, or one
#: a person asked for. The others need a sender of their own.
KIND_SCHEDULED_SEND = "scheduled_send"                  # a message to a PERSON, held for an hour
KIND_SCHEDULED_GROUP_NOTICE = "scheduled_group_notice"  # a message to a GROUP, held for an hour
#: The NEXT occurrence of a repeating task (:mod:`cogno_sync.jobs.recurring`): one row per task.
KIND_SCHEDULED_TASK = "scheduled_task"
#: What ``scheduled_pending`` lists. A task is not here: it is listed and cancelled by TASK.
SCHEDULED_KINDS = frozenset({KIND_SCHEDULED_SEND, KIND_SCHEDULED_GROUP_NOTICE})

#: What a calendar shows. It is not ``kind``: the empty kind is two different events.
CALENDAR_KIND_APPOINTMENT = "appointment"
CALENDAR_KIND_REMINDER = "reminder"
CALENDAR_KIND_SCHEDULED_SEND = "scheduled_send"
CALENDAR_KIND_GROUP_NOTICE = "group_notice"
CALENDAR_KIND_SCHEDULED_TASK = "scheduled_task"
#: A ``kind`` this code does not know (a row written by a newer version). It is shown, not raised:
#: one strange row must not take the whole calendar down.
CALENDAR_KIND_OTHER = "other"
VALID_CALENDAR_KINDS = (CALENDAR_KIND_APPOINTMENT, CALENDAR_KIND_REMINDER, CALENDAR_KIND_SCHEDULED_SEND,
                        CALENDAR_KIND_GROUP_NOTICE, CALENDAR_KIND_SCHEDULED_TASK)

ORIGIN_PERSON = "person"
ORIGIN_SYSTEM = "system"
ORIGIN_UNKNOWN = "unknown"
VALID_REMINDER_ORIGINS = (ORIGIN_PERSON, ORIGIN_SYSTEM)

_PERSON_CALENDAR_KINDS = frozenset(VALID_CALENDAR_KINDS) - {CALENDAR_KIND_APPOINTMENT}
#: What may be moved to another hour from a calendar: only what a person wrote for one person. Moving
#: an appointment's reminder would leave the appointment where it was; a group's notice and a task's
#: occurrence belong to the group and to the task.
RESCHEDULABLE_CALENDAR_KINDS = frozenset({CALENDAR_KIND_REMINDER, CALENDAR_KIND_SCHEDULED_SEND})

_NO_ACTIONS: "Mapping[str, str]" = {}


def reminder_calendar_kind(reminder: "Reminder", actions: "Mapping[str, str]" = _NO_ACTIONS) -> str:
    """What a calendar shows for this row: one of :data:`VALID_CALENDAR_KINDS`, or ``other``.

    ``actions`` maps ``Reminder.task_action`` to a calendar kind of your own, for the tasks that run
    code instead of a turn. An action it does not name is shown as a plain ``scheduled_task``."""
    kind = reminder.kind or ""
    if kind == KIND_SCHEDULED_SEND:
        return CALENDAR_KIND_SCHEDULED_SEND
    if kind == KIND_SCHEDULED_GROUP_NOTICE:
        return CALENDAR_KIND_GROUP_NOTICE
    if kind == KIND_SCHEDULED_TASK:
        return actions.get(reminder.task_action or "", CALENDAR_KIND_SCHEDULED_TASK)
    if kind:
        return CALENDAR_KIND_OTHER
    # Two events share the empty kind. An appointment's reminder carries the hour of the appointment
    # and nobody sent it; anything else was asked for by a person.
    if reminder.start_at is not None and not reminder.sender_id:
        return CALENDAR_KIND_APPOINTMENT
    return CALENDAR_KIND_REMINDER


def calendar_kind_origin(calendar_kind: str, actions: "Mapping[str, str]" = _NO_ACTIONS) -> str:
    """Who put it there: ``person``, ``system``, or ``unknown`` for a kind that neither this module nor
    ``actions`` names. It is never guessed."""
    if calendar_kind in _PERSON_CALENDAR_KINDS or calendar_kind in actions.values():
        return ORIGIN_PERSON
    return ORIGIN_SYSTEM if calendar_kind == CALENDAR_KIND_APPOINTMENT else ORIGIN_UNKNOWN


def reminder_origin(reminder: "Reminder", actions: "Mapping[str, str]" = _NO_ACTIONS) -> str:
    """:func:`calendar_kind_origin` of this row's calendar kind, so the two cannot disagree."""
    return calendar_kind_origin(reminder_calendar_kind(reminder, actions), actions)


def reminder_is_reschedulable(reminder: "Reminder") -> bool:
    """May this row be moved to another hour? Only while it is pending: moving a terminal row would
    send it again."""
    return not reminder.sent and reminder_calendar_kind(reminder) in RESCHEDULABLE_CALENDAR_KINDS


# ── how it ended ─────────────────────────────────────────────────────────────────────────
STATUS_PENDING = "pending"
STATUS_DELIVERED = "delivered"      # the sender said yes
STATUS_ABANDONED = "abandoned"      # the worker gave up; `last_error` says why
STATUS_REHEARSED = "rehearsed"      # nothing was sent, on purpose
VALID_REMINDER_STATUS = (STATUS_PENDING, STATUS_DELIVERED, STATUS_ABANDONED, STATUS_REHEARSED)
TERMINAL_REMINDER_STATUS = frozenset({STATUS_DELIVERED, STATUS_ABANDONED, STATUS_REHEARSED})

#: Why a reminder did not go out: a CLOSED alphabet, never the channel's own text. That text may quote
#: the URL of the request, and a URL may carry a token.
ERROR_CHANNEL_4XX = "channel_4xx"
ERROR_CHANNEL_5XX = "channel_5xx"
ERROR_NO_CHANNEL = "no_channel"      # the tenant has no channel this person is on
ERROR_NO_RECIPIENT = "no_recipient"  # the row has nobody to send to
ERROR_TRANSPORT = "transport"        # no answer: a timeout, a connection
ERROR_OTHER = "other"                # it failed, and nothing above can be read off the failure
ERROR_TENANT_DISABLED = "tenant_disabled"  # the tenant was off at the hour: nothing was tried, no channel fault
VALID_REMINDER_ERRORS = (ERROR_CHANNEL_4XX, ERROR_CHANNEL_5XX, ERROR_NO_CHANNEL,
                         ERROR_NO_RECIPIENT, ERROR_TRANSPORT, ERROR_OTHER, ERROR_TENANT_DISABLED)


def error_class(value: object) -> str:
    """``value`` when it is one of :data:`VALID_REMINDER_ERRORS`, else ``other``. Every store applies it
    before it writes ``last_error``, so a sentence never reaches the column."""
    return value if isinstance(value, str) and value in VALID_REMINDER_ERRORS else ERROR_OTHER


# ── the row ──────────────────────────────────────────────────────────────────────────────
@dataclass
class Reminder:
    """One scheduled message."""

    reminder_id: str
    tenant_id: str
    due_at: datetime           # naive (see `wall_hour`), in the zone of the WallClock; sent once now >= due_at
    recipient: str             # an e-mail address or the person's id on a channel
    summary: str               # the text
    start_at: Optional[datetime] = None    # when the appointment starts (naive, same zone)
    location: str = ""
    sent: bool = False         # TERMINAL; `status` says which end
    attempts: int = 0          # failed sends so far
    persona_id: str = ""
    status: str = STATUS_PENDING
    delivered_at: Optional[datetime] = None    # an INSTANT (aware); None when it was not delivered
    last_error: str = ""       # why it was abandoned: one of VALID_REMINDER_ERRORS
    # How it is delivered, and the facts a sender of a scheduled message reads again at the hour. A
    # durable store may keep all of these in one opaque column.
    kind: str = ""
    sender_id: str = ""
    sender_label: str = ""
    sender_role: str = ""
    target_user_id: str = ""
    target_label: str = ""
    about: str = ""
    ask: str = ""
    # The repeating task this row is the next occurrence of, and its action when it is not a turn.
    task_id: str = ""
    task_action: str = ""
    # A file that goes with the message: a pointer to where it is staged, never to be logged or shown.
    media_token: str = ""
    media_at: Optional[datetime] = None
    media_kind: str = ""
    media_name: str = ""
    media_size: int = 0
    # The channel on which an attempt failed WITHOUT saying whether the message arrived. The next
    # attempts use that channel and no other of the person's, so nobody is told on two.
    doubt_channel: str = ""
    # How many seconds after `due_at` the pass that sends it began. The worker writes it on the row it hands
    # to the sender, whose text may say so; no store keeps it.
    late_s: float = 0.0

    def __post_init__(self) -> None:
        # One fact in two fields, so they cannot disagree on one object: a terminal `status` is `sent`,
        # and `sent` with no terminal status is a delivery.
        if self.status in TERMINAL_REMINDER_STATUS:
            self.sent = True
        elif self.sent:
            self.status = STATUS_DELIVERED


#: What the WORKER writes on a row. Every other field is what a person asked for.
WRITTEN_BY_THE_WORKER = frozenset({"sent", "status", "attempts", "delivered_at", "last_error", "doubt_channel",
                                   "late_s"})
_ASKED_FOR = tuple(f.name for f in fields(Reminder) if f.name not in WRITTEN_BY_THE_WORKER)


def asked_for(reminder: Reminder) -> "tuple[object, ...]":
    """What a person asked for with this row, to tell whether it was CHANGED since it was read: the hour, the
    recipient, the text, and every other field but the ones of :data:`WRITTEN_BY_THE_WORKER`. A field added
    to the row counts from the day it is added."""
    return tuple(getattr(reminder, name) for name in _ASKED_FOR)


def is_next_occurrence(there: Reminder, new: Reminder) -> bool:
    """Is ``new`` the NEXT occurrence of the repeating task whose last one is ``there``, a row that ended?

    A task has ONE row (:func:`~cogno_sync.jobs.recurring.task_reminder_id`), so the two share an id, and
    every store asks this in ``add`` before it takes ``new`` for something already over. The hour must be
    LATER: the same one again is the same occurrence, and it is not sent twice."""
    return (there.sent and there.kind == new.kind == KIND_SCHEDULED_TASK
            and there.task_id == new.task_id and new.due_at > there.due_at)


def _afresh(reminder: Reminder) -> None:
    # Often a copy of the occurrence that has just ended, so its end is not taken from it.
    reminder.sent, reminder.status, reminder.delivered_at = False, STATUS_PENDING, None
    reminder.last_error, reminder.attempts, reminder.doubt_channel = "", 0, ""


class OwnedByAnotherTenant(ValueError):
    """The id already names a row of another tenant. Nothing was written."""


# ── the store ────────────────────────────────────────────────────────────────────────────
@runtime_checkable
class ReminderStore(Protocol):
    """Where the rows live. These guarantees make a second message, or another tenant's, impossible to
    cause from here; an adapter that skips one of them has it back.

    * **``due`` CLAIMS what it returns**, atomically: no other caller, in this process or another, is
      handed the same row for ``lease_s`` seconds (``FOR UPDATE SKIP LOCKED`` and a stamp, in SQL).
      The claim expires by itself, so the rows of a process that died come back. Bound how many rows
      one call returns: they are sent one by one, inside the lease. A claim is for the hour it was made
      for: a row that ``add`` moves is not claimed any more.
    * **Every settle is CONDITIONAL on ``due_at``**, the value the row had when it was claimed. A row
      that moved in the meantime refuses (``False``, ``0``) and keeps its new hour. The argument has no
      default: a guard that may be left out is one that switches itself off.
    * **``add`` is idempotent on ``reminder_id`` and never revives a terminal row**, with one exception:
      the next occurrence of the same task (:func:`is_next_occurrence`) starts the row afresh, pending
      and with no trace of the last one. Any other ``add`` over a row that ended sends nothing, and is
      SAID (``event=reminder_add_ignored``).
    * **``add`` takes ``due_at`` in one form** (:func:`wall_hour`) and raises for any other.
    * **``add`` never changes the TENANT of a row.** An id that belongs to another one is an error
      (:class:`OwnedByAnotherTenant`) and nothing is written. In SQL the condition is part of the upsert.
    * **``get`` and ``cancel`` take the tenant.** It is required, and an empty one finds nothing.
    * **``get`` reads what is there NOW**, field by field as ``due`` answers it, and not a copy that is kept
      or a replica that is behind. The worker asks it right before each send, and what it answers is why a
      reminder that was cancelled or changed a moment ago does not go out.
    """

    #: How many seconds a claim holds. A worker sends nothing it could not finish inside it.
    lease_s: float

    async def add(self, reminder: Reminder) -> None: ...
    async def due(self, now: datetime) -> "list[Reminder]": ...
    # The three ends. `mark_abandoned` and `mark_rehearsed` also refuse a row that is already terminal:
    # they never overwrite a delivery somebody else made.
    async def mark_sent(self, reminder_id: str, due_at: datetime) -> bool: ...
    async def mark_abandoned(self, reminder_id: str, due_at: datetime, error: str) -> bool: ...
    async def mark_rehearsed(self, reminder_id: str, due_at: datetime) -> bool: ...
    # A failed try: one more in `attempts` (returned), and the row goes back to the queue. Hold it for
    # a while first, or several workers spend all the attempts within seconds. It and `release` end the claim
    # of whoever calls, never the one of another worker: write who claimed, and compare.
    async def bump_attempt(self, reminder_id: str, due_at: datetime) -> int: ...
    async def note_doubt(self, reminder_id: str, due_at: datetime, channel: str) -> bool: ...
    # An occurrence of a repeating task has ended: its row becomes the NEXT one, at `due_at` (pending, no
    # attempts, no error, no doubt, no claim), if it is still there and still at `after`, the hour that ended.
    # ONE write, never a read and then a write: a task that is cancelled at that moment must not come back.
    # It touches NOTHING a person wrote, for the text may have been changed during the send. `False`, and
    # nothing is written, when the row was cancelled or moved.
    async def rearm(self, reminder_id: str, tenant_id: str, after: datetime, due_at: datetime) -> bool: ...
    # The claim was not used: the row may be claimed again at once, and pays no attempt.
    async def release(self, reminder_id: str, due_at: datetime) -> bool: ...
    async def get(self, reminder_id: str, tenant_id: str) -> "Optional[Reminder]": ...
    async def cancel(self, reminder_id: str, tenant_id: str) -> bool: ...
    # What one person still has to receive, soonest first; and what one person scheduled for others
    # (SCHEDULED_KINDS), which belongs to whoever scheduled it.
    async def pending(self, tenant_id: str, recipient: str, *, limit: int = 20,
                      id_prefix: str = "") -> "list[Reminder]": ...
    async def scheduled_pending(self, tenant_id: str, sender_id: str, *,
                                limit: int = 20) -> "list[Reminder]": ...
    # `status`: pending, sent (= terminal), or one terminal status by name; anything else is all.
    async def list_reminders(self, tenant_id: str, *, status: "Optional[str]" = None, limit: int = 50,
                             offset: int = 0) -> "tuple[list[Reminder], int]": ...
    # Every status is a key, always: a 0 is a count, not an absence.
    async def status_counts(self, tenant_id: str) -> "dict[str, int]": ...


class InMemoryReminderStore:
    """The rows in a dict, for development and tests. It lives and dies with its process.

    It keeps every guarantee of :class:`ReminderStore`, the claim included: two workers in one process
    do not send the same row. It returns the stored objects, not copies.
    """

    #: The keys of :meth:`status_counts`.
    statuses: "tuple[str, ...]" = VALID_REMINDER_STATUS

    def __init__(self, *, lease_s: float = 120.0, clock: "Callable[[], float]" = time.monotonic) -> None:
        self.lease_s = seconds(lease_s, "lease_s")
        self._clock = clock
        self._by_id: "dict[str, Reminder]" = {}
        #: id -> (the hour it was claimed for, when the claim ends). A row that moved is not claimed.
        self._claims: "dict[str, tuple[datetime, float]]" = {}

    async def add(self, reminder: Reminder) -> None:
        if not reminder.tenant_id:
            raise ValueError("a reminder needs a tenant_id")
        existing = self._by_id.get(reminder.reminder_id)
        if existing is not None and existing.tenant_id != reminder.tenant_id:
            raise OwnedByAnotherTenant("this reminder_id belongs to another tenant")
        self._put(existing, reminder)

    def _put(self, existing: "Optional[Reminder]", reminder: Reminder) -> None:
        wall_hour(reminder.due_at)
        if existing is not None and is_next_occurrence(existing, reminder):
            _afresh(reminder)
        # Scheduling again refreshes the hour and the text, never the end: a terminal row stays
        # terminal, and stays the SAME terminal.
        elif existing is not None and existing.sent:
            log.warning("event=reminder_add_ignored id=%s tenant=%s status=%s — this row has ended, and "
                        "scheduling it again sends nothing", reminder.reminder_id, reminder.tenant_id,
                        existing.status)
            reminder.sent = True
            reminder.status = existing.status
            reminder.delivered_at = existing.delivered_at
            reminder.last_error = existing.last_error
        self._by_id[reminder.reminder_id] = reminder

    async def due(self, now: datetime) -> "list[Reminder]":
        at = self._clock()
        out = []
        for r in self._by_id.values():
            if r.sent or r.due_at > now:
                continue
            hour, until = self._claims.get(r.reminder_id, (None, 0.0))
            if hour == r.due_at and at < until:
                continue
            self._claims[r.reminder_id] = (r.due_at, at + self.lease_s)
            out.append(r)
        return out

    def _claimed(self, reminder_id: str, due_at: datetime) -> "Optional[Reminder]":
        """The row, when it is still due at the hour it was claimed for."""
        r = self._by_id.get(reminder_id)
        return r if r is not None and r.due_at == due_at else None

    async def mark_sent(self, reminder_id: str, due_at: datetime) -> bool:
        r = self._claimed(reminder_id, due_at)
        if r is None:
            return False
        r.sent, r.status, r.last_error = True, STATUS_DELIVERED, ""
        r.delivered_at = datetime.now(timezone.utc)
        self._claims.pop(reminder_id, None)
        return True

    async def mark_abandoned(self, reminder_id: str, due_at: datetime, error: str) -> bool:
        return self._end(reminder_id, due_at, STATUS_ABANDONED, error_class(error))

    async def mark_rehearsed(self, reminder_id: str, due_at: datetime) -> bool:
        return self._end(reminder_id, due_at, STATUS_REHEARSED, "")

    def _end(self, reminder_id: str, due_at: datetime, status: str, error: str) -> bool:
        r = self._claimed(reminder_id, due_at)
        if r is None or r.sent:
            return False
        r.sent, r.status, r.last_error = True, status, error
        self._claims.pop(reminder_id, None)
        return True

    async def bump_attempt(self, reminder_id: str, due_at: datetime) -> int:
        r = self._claimed(reminder_id, due_at)
        if r is None:
            return 0                # the row that moved does not pay for the old one's failure
        r.attempts += 1
        self._claims.pop(reminder_id, None)
        return r.attempts

    async def note_doubt(self, reminder_id: str, due_at: datetime, channel: str) -> bool:
        r = self._claimed(reminder_id, due_at)
        if r is None or r.sent:
            return False
        r.doubt_channel = channel
        return True

    async def rearm(self, reminder_id: str, tenant_id: str, after: datetime, due_at: datetime) -> bool:
        if wall_hour(due_at) <= after:
            raise ValueError("the next occurrence is later than the one that ended")
        r = self._claimed(reminder_id, after)
        if r is None or not tenant_id or r.tenant_id != tenant_id or r.kind != KIND_SCHEDULED_TASK:
            return False
        r = replace(r, due_at=due_at, sent=False, status=STATUS_PENDING)    # the one that ended is somebody's
        _afresh(r)
        self._by_id[reminder_id] = r
        self._claims.pop(reminder_id, None)
        return True

    async def release(self, reminder_id: str, due_at: datetime) -> bool:
        r = self._claimed(reminder_id, due_at)
        return r is not None and not r.sent and self._claims.pop(reminder_id, None) is not None

    def _find(self, reminder_id: str, tenant_id: "Optional[str]") -> "Optional[Reminder]":
        r = self._by_id.get(reminder_id)
        return r if r is not None and tenant_id and r.tenant_id == tenant_id else None

    async def get(self, reminder_id: str, tenant_id: str) -> "Optional[Reminder]":
        return self._find(reminder_id, tenant_id)

    async def cancel(self, reminder_id: str, tenant_id: str) -> bool:
        if self._find(reminder_id, tenant_id) is None:
            return False
        del self._by_id[reminder_id]
        self._claims.pop(reminder_id, None)
        return True

    async def pending(self, tenant_id: str, recipient: str, *, limit: int = 20,
                      id_prefix: str = "") -> "list[Reminder]":
        out = [r for r in self._by_id.values()
               if not r.sent and r.tenant_id == tenant_id and r.recipient == recipient
               and r.reminder_id.startswith(id_prefix)]
        out.sort(key=lambda r: r.due_at)
        return out[:max(0, limit)]

    async def scheduled_pending(self, tenant_id: str, sender_id: str, *,
                                limit: int = 20) -> "list[Reminder]":
        out = [r for r in self._by_id.values()
               if not r.sent and r.tenant_id == tenant_id
               and r.kind in SCHEDULED_KINDS and r.sender_id == sender_id]
        out.sort(key=lambda r: r.due_at)
        return out[:max(0, limit)]

    async def list_reminders(self, tenant_id: str, *, status: "Optional[str]" = None, limit: int = 50,
                             offset: int = 0) -> "tuple[list[Reminder], int]":
        """One page of a tenant's rows, latest first, and the total before paging."""
        rows = [r for r in self._by_id.values() if r.tenant_id == tenant_id]
        if status == STATUS_PENDING:
            rows = [r for r in rows if not r.sent]
        elif status == "sent":
            rows = [r for r in rows if r.sent]
        elif status in TERMINAL_REMINDER_STATUS:
            rows = [r for r in rows if r.status == status]
        rows.sort(key=lambda r: r.due_at, reverse=True)
        first = max(0, offset)
        return rows[first:first + max(0, limit)], len(rows)

    async def status_counts(self, tenant_id: str) -> "dict[str, int]":
        counts = dict.fromkeys(self.statuses, 0)
        for r in self._by_id.values():
            if r.tenant_id == tenant_id and r.status in counts:
                counts[r.status] += 1
        return counts


class UnguardedReminderStore(InMemoryReminderStore):
    """:class:`InMemoryReminderStore` WITHOUT the guarantees. **Unsafe outside a test or a one-tenant,
    one-worker development box**, and each reason is its own:

    * ``due`` only reads, so two passes at the same time send the same row twice. ``lease_s`` is
      ``None``, and a worker refuses this store unless it is told ``unclaimed_store=True``.
    * ``get`` and ``cancel`` take no tenant and then find ANY tenant's row by its id.
    * ``add`` accepts a row with no tenant, and takes over an id that belongs to another one.
    * a rehearsal has no state of its own here, so ``status_counts`` does not list it.
    """

    statuses = (STATUS_PENDING, STATUS_DELIVERED, STATUS_ABANDONED)

    def __init__(self) -> None:
        super().__init__()
        self.lease_s = None     # type: ignore[assignment]   # there is no claim to measure

    async def add(self, reminder: Reminder) -> None:
        self._put(self._by_id.get(reminder.reminder_id), reminder)

    async def due(self, now: datetime) -> "list[Reminder]":
        return [r for r in self._by_id.values() if not r.sent and r.due_at <= now]

    def _find(self, reminder_id: str, tenant_id: "Optional[str]") -> "Optional[Reminder]":
        r = self._by_id.get(reminder_id)
        return r if r is not None and tenant_id in (None, r.tenant_id) else None

    async def get(self, reminder_id: str, tenant_id: "Optional[str]" = None) -> "Optional[Reminder]":
        return self._find(reminder_id, tenant_id)

    async def cancel(self, reminder_id: str, tenant_id: "Optional[str]" = None) -> bool:
        return await super().cancel(reminder_id, tenant_id)     # type: ignore[arg-type]
