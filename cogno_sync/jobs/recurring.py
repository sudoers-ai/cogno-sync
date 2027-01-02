"""A task that repeats: its rule, its next hour, and its record.

The rule is a CLOSED vocabulary, because it is often written by a model, and nobody should run a cadence
that was guessed:

* ``daily HH:MM``
* ``weekly mon,thu HH:MM`` (``mon`` to ``sun``)
* ``monthly D HH:MM``, where a day the month does not have is its last one: 31 is the 30th in April

and, only where the caller allows it, ``~N`` at the end: the hour is drawn inside the next N minutes.

**The hour is a WALL CLOCK.** "Every day at 08:00" is 08:00 where the person lives, on both sides of a
daylight-saving change, so everything here works on naive datetimes of one zone
(:class:`~cogno_sync.jobs.reminders.WallClock`), and no arithmetic is done on instants. For a job every
N seconds, see :mod:`cogno_sync.cron`.

One :class:`ScheduledTask` is the authoritative record. What fires is ONE reminder row per task, its next
occurrence (:func:`task_reminder_id`). You ``add`` the first one; from then on the row is moved forward each
time an occurrence ends (:func:`arm_next`), by the :class:`~cogno_sync.jobs.worker.ReminderWorker` that was
given ``tasks=``. It is moved only while the task is active and the row is still there, in one write, so a
task that is cancelled while its message is being sent does not come back. A process that stops between the
end of one occurrence and that write leaves no next one: when you start, and every hour, ``add`` one for
each active task that has no pending row, counted from the hour that ended and never past ``until``.

**After an outage a task is not replayed.** The next hour is taken from now, not from the occurrence that
ended, so a month down is one message and not thirty, at the task's normal hour: :func:`hour_to_send` says
which. ``every_missed=True`` asks for the other thing.

To cancel a task (or to pause it), change its record FIRST and then ``cancel`` its row. In that order, the
two together stop it wherever the worker is; a row that was left behind is closed, and not sent.
"""

from __future__ import annotations

import calendar
import hashlib
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Collection, Optional, Protocol, runtime_checkable

from cogno_sync._numbers import count
from cogno_sync.jobs.reminders import OwnedByAnotherTenant, Reminder

RULE_DAILY = "daily"
RULE_WEEKLY = "weekly"
RULE_MONTHLY = "monthly"
VALID_RULE_KINDS = (RULE_DAILY, RULE_WEEKLY, RULE_MONTHLY)

# The same words, in the same order, as `cogno_homeo.vocabulary.dates.WEEKDAY_CODES`.
_WEEKDAY_TOKENS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")      # in `datetime.weekday()` order
_WEEKDAY_INDEX = {tok: i for i, tok in enumerate(_WEEKDAY_TOKENS)}

#: Why a rule was refused. A code, never the text that was refused: a person or a model wrote that text.
RULE_ERROR_EMPTY = "empty"
RULE_ERROR_TOO_LONG = "too_long"
RULE_ERROR_KIND = "unknown_kind"
RULE_ERROR_SHAPE = "wrong_shape"             # the right kind with too many parts, or too few
RULE_ERROR_TIME = "bad_time"
RULE_ERROR_WEEKDAY = "bad_weekday"
RULE_ERROR_DAY = "bad_day_of_month"
RULE_ERROR_NO_WINDOW = "window_not_allowed"
RULE_ERROR_WINDOW = "bad_window"
VALID_RULE_ERRORS = (RULE_ERROR_EMPTY, RULE_ERROR_TOO_LONG, RULE_ERROR_KIND, RULE_ERROR_SHAPE,
                     RULE_ERROR_TIME, RULE_ERROR_WEEKDAY, RULE_ERROR_DAY, RULE_ERROR_NO_WINDOW,
                     RULE_ERROR_WINDOW)
_MAX_RULE_CHARS = 200

STATUS_ACTIVE = "active"
STATUS_PAUSED = "paused"            # may be resumed
STATUS_CANCELLED = "cancelled"
STATUS_DONE = "done"                # the flow it drives reached its end
VALID_TASK_STATUS = (STATUS_ACTIVE, STATUS_PAUSED, STATUS_CANCELLED, STATUS_DONE)

TO_SELF = "self"
TO_PERSON = "person"
TO_GROUP = "group"
VALID_TO_KINDS = (TO_SELF, TO_PERSON, TO_GROUP)

#: The action of a task whose content is written at the hour. Any other action runs code of yours.
ACTION_TURN = "turn"


# ── the rule ─────────────────────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class TaskRule:
    """A rule that was read. ``weekdays`` are ``datetime.weekday()`` numbers in order, for a weekly rule;
    ``day_of_month`` is 1 to 31, for a monthly one; ``jitter_min`` is the width of the window in minutes,
    0 for the exact minute."""

    kind: str
    hour: int
    minute: int
    weekdays: "tuple[int, ...]" = ()
    day_of_month: int = 0
    jitter_min: int = 0

    def canonical(self) -> str:
        """The rule as the string a store keeps; :func:`parse_rule` reads it back to an equal rule."""
        middle = ""
        if self.kind == RULE_WEEKLY:
            middle = ",".join(_WEEKDAY_TOKENS[i] for i in self.weekdays) + " "
        elif self.kind == RULE_MONTHLY:
            middle = f"{self.day_of_month} "
        window = f" ~{self.jitter_min}" if self.jitter_min > 0 else ""
        return f"{self.kind} {middle}{self.hour:02d}:{self.minute:02d}{window}"


def _number(token: str) -> "Optional[int]":
    # `"²".isdigit()` is true and `int("²")` raises, so ASCII is asked first. The length is bounded by
    # the rule's own.
    return int(token) if token.isascii() and token.isdigit() else None


def _hour(token: str) -> "Optional[tuple[int, int]]":
    hh, _sep, mm = token.partition(":")
    h, m = _number(hh), _number(mm)
    return (h, m) if h is not None and m is not None and h <= 23 and m <= 59 else None


def parse_rule(raw: object, *, max_jitter_min: int = 0) -> "tuple[Optional[TaskRule], str]":
    """``(rule, "")``, or ``(None, code)`` with one of :data:`VALID_RULE_ERRORS`. Never raises.

    ``max_jitter_min`` is the widest window accepted, in minutes. With the default, 0, a rule that asks
    for a window is REFUSED, not trimmed: whoever takes rules from a conversation keeps it, and a rule
    written by your own code passes its limit."""
    if raw is None or raw == "":
        return None, RULE_ERROR_EMPTY
    if not isinstance(raw, str):
        return None, RULE_ERROR_KIND
    if len(raw) > _MAX_RULE_CHARS:
        return None, RULE_ERROR_TOO_LONG
    parts = raw.lower().split()
    window = 0
    if parts and parts[-1].startswith("~"):
        widest = max_jitter_min if type(max_jitter_min) is int else 0
        if widest <= 0:
            return None, RULE_ERROR_NO_WINDOW
        asked = _number(parts.pop()[1:])
        if asked is None or asked > widest:
            return None, RULE_ERROR_WINDOW
        window = asked
    if not parts:
        return None, RULE_ERROR_EMPTY
    kind = parts[0]
    if kind not in VALID_RULE_KINDS:
        return None, RULE_ERROR_KIND
    if len(parts) != (2 if kind == RULE_DAILY else 3):
        return None, RULE_ERROR_SHAPE
    weekdays: "tuple[int, ...]" = ()
    day: "Optional[int]" = 0
    if kind == RULE_WEEKLY:
        names = [t for t in parts[1].split(",") if t]
        if not names or any(t not in _WEEKDAY_INDEX for t in names):
            return None, RULE_ERROR_WEEKDAY
        weekdays = tuple(sorted({_WEEKDAY_INDEX[t] for t in names}))
    elif kind == RULE_MONTHLY:
        day = _number(parts[1])
        if day is None or not 1 <= day <= 31:
            return None, RULE_ERROR_DAY
    at = _hour(parts[-1])
    if at is None:
        return None, RULE_ERROR_TIME
    return TaskRule(kind, at[0], at[1], weekdays, day or 0, window), ""


def next_occurrence(rule: TaskRule, after: datetime) -> datetime:
    """The first hour of ``rule`` STRICTLY after ``after``, both naive on the same wall clock. Give it the
    current hour, or an occurrence to get the one that follows it."""
    base = after.replace(hour=rule.hour, minute=rule.minute, second=0, microsecond=0)
    if rule.kind == RULE_DAILY:
        return base if base > after else base + timedelta(days=1)
    if rule.kind == RULE_WEEKLY:
        for ahead in range(8):
            there = base + timedelta(days=ahead)
            if there.weekday() in rule.weekdays and there > after:
                return there
        raise ValueError("a weekly rule with no weekday")
    if rule.kind == RULE_MONTHLY:
        year, month = after.year, after.month
        for _ in range(2):          # this month's or the next one's: every month has the day, clamped
            last = calendar.monthrange(year, month)[1]
            there = base.replace(year=year, month=month, day=min(rule.day_of_month, last))
            if there > after:
                return there
            year, month = (year + 1, 1) if month == 12 else (year, month + 1)
        raise ValueError("a monthly rule with no occurrence")   # pragma: no cover — cannot be reached
    raise ValueError("unknown rule kind")


def draw_due(rule: TaskRule, planned: datetime, rng: Any) -> datetime:
    """The minute an occurrence really fires at: ``planned``, or one drawn in the rule's window, both ends
    included. ``rng`` has ``randint`` (``random.SystemRandom()``). Draw when the row is written and keep
    the result in ``due_at``, so a restart does not draw again."""
    if rule.jitter_min <= 0:
        return planned
    return planned + timedelta(minutes=rng.randint(0, rule.jitter_min))


#: After several missed occurrences, how late the last of them may be and still be "at its normal hour".
_SAME_HOUR = timedelta(hours=1)


def hour_to_send(rule: TaskRule, due_at: datetime, now: datetime) -> datetime:
    """A row has been due since ``due_at``, and it is ``now``. The occurrence its task should send: ``due_at``
    itself, a later one that has come due since, or the next one, which is still to come.

    * Nothing else came due since: ``due_at``, however late, while it is nearer than the next one. 08:00 is sent
      at 08:20 and at 15:00, and not at 22:00.
    * One or more did, so the service was down over whole occurrences: the last of them when it came due less
      than an hour ago, and else the next one. The task is back at its normal hour, with ONE message."""
    last, following = due_at, next_occurrence(rule, due_at)
    while following <= now:
        last, following = following, next_occurrence(rule, following)
    late = now - last
    return last if (late < following - now if last == due_at else late < _SAME_HOUR) else following


async def arm_next(reminders: Any, tasks: Any, ended: Reminder, *, now: datetime,
                   after: "Optional[datetime]" = None, every_missed: bool = False,
                   rng: Any = random) -> "Optional[datetime]":
    """An occurrence ended: write the one that follows, if the task still goes on, and answer its hour.

    It is the first hour of the rule after ``now`` or after the hour that ended, whichever is later. With
    ``every_missed=True`` it is always the one after the hour that ended, and a task that was down for a month
    sends thirty in a row.

    A worker with ``tasks=`` calls it. Without that, call it yourself from ``on_sent`` and from the sender's
    ``on_abandoned_row``, and never ``add`` there: an ``add`` brings back a task that was cancelled while its
    message was being sent. ``after`` is the hour that ended (``ended.due_at``). ``None``, and nothing is
    written, when the task is not active, when the next hour is past its ``until``, and when the row was
    cancelled or moved."""
    hour = ended.due_at if after is None else after
    task = await tasks.get(ended.task_id, ended.tenant_id)
    if task is None or task.status != STATUS_ACTIVE:
        return None
    following = draw_due(task.rule, next_occurrence(task.rule, hour if every_missed else max(now, hour)), rng)
    if task.until is not None and following > task.until:
        return None
    return following if await reminders.rearm(ended.reminder_id, ended.tenant_id, hour, following) else None


# ── the ids ──────────────────────────────────────────────────────────────────────────────
_SEPARATOR = "\x1f"


def _stable_id(fields: "tuple[str, ...]", *text: str) -> str:
    # The separator is what keeps ("ab", "c") and ("a", "bc") apart, so no field may contain it: one
    # tenant's id could otherwise be written so as to equal another's. `text` comes last, and may.
    if any(_SEPARATOR in f for f in fields):
        raise ValueError("a field of a task id contains the separator")
    raw = _SEPARATOR.join((*fields, *text))
    return "st_" + hashlib.sha256(raw.encode("utf-8", "surrogatepass")).hexdigest()[:24]


def _tenant(tenant_id: str) -> str:
    if not tenant_id:
        raise ValueError("a task needs a tenant_id")
    return tenant_id


def scheduled_task_id(tenant_id: str, requester_id: str, rule: TaskRule, to_kind: str, target_id: str,
                      instruction: str) -> str:
    """The id of a task a person asked for, from what defines it: asking again for the same task gives the
    same id, and :meth:`ScheduledTaskStore.add` keeps one row. A digest; the instruction is not in it."""
    return _stable_id((_tenant(tenant_id), requester_id, rule.canonical(), to_kind, target_id),
                      (instruction or "").strip())


def action_task_id(tenant_id: str, action: str, key: str) -> str:
    """The id of a task that runs code of yours. ``key`` is what tells two tasks of one action apart."""
    return _stable_id(("action", _tenant(tenant_id), action, key))


def task_reminder_id(task_id: str) -> str:
    """The id of the ONE reminder row of a task. It names the task and not the hour, so arming the next
    occurrence moves the row (or starts it afresh, when the last one has ended), and cancelling the task
    removes it."""
    return "sched_task:" + task_id


# ── the record ───────────────────────────────────────────────────────────────────────────
@dataclass
class ScheduledTask:
    """A repeating task. Who asked, and where it goes, are fixed when it is created; the sender reads them
    again at every hour, and may find that they no longer hold."""

    task_id: str
    tenant_id: str
    requester_id: str
    requester_label: str
    requester_role: str
    rule: TaskRule
    to_kind: str                        # one of VALID_TO_KINDS
    target_id: str                      # a person or a group; "" for TO_SELF
    target_label: str
    instruction: str                    # the requester's words, as approved
    status: str = STATUS_ACTIVE         # one of VALID_TASK_STATUS
    consecutive_failures: int = 0
    until: Optional[datetime] = None    # the last day, a naive wall clock; None: no end
    created_at: Optional[datetime] = None
    #: What an occurrence does, and the state of that flow (its keys are the action's, not read here).
    action: str = ACTION_TURN
    params: dict = field(default_factory=dict)


@dataclass(frozen=True)
class ScheduleTaskResult:
    """What an operation on a task answers: whether it happened, and the sentence for the requester."""

    ok: bool
    message: str


@runtime_checkable
class ScheduledTaskStore(Protocol):
    """Where the tasks live. Every call names the tenant, and none reaches another tenant's row.

    * ``add`` keeps the row that is there (idempotent on ``task_id``) and refuses an id that belongs to
      another tenant.
    * ``by_requester`` (newest first) and ``count_active`` see only :data:`ACTION_TURN` tasks: the others
      have no person behind them.
    * ``set_status`` moves a task that is in one of the ``allowed`` states, belongs to ``requester_id``
      and has this ``action``; else ``None``. The three are ONE condition of ONE write, never a read and
      then a write. ``allowed`` is required: without it, a resume would bring back a cancelled task.
    * ``note_occurrence`` counts an occurrence that sent nothing and, on the ``pause_threshold``-th in a
      row, pauses an active task IN THE SAME WRITE. One that sent sets the count back to 0.
    * ``update_action_fields`` replaces the parameters, the rule, or both, of a task with this
      ``action``. A rule that cannot be read changes NOTHING and answers ``None``.
    """

    async def add(self, task: ScheduledTask) -> None: ...
    async def get(self, task_id: str, tenant_id: str) -> "Optional[ScheduledTask]": ...
    async def by_requester(self, tenant_id: str, requester_id: str, *, status: "Optional[str]" = None,
                           limit: int = 50) -> "list[ScheduledTask]": ...
    async def count_active(self, tenant_id: str) -> int: ...
    async def set_status(self, task_id: str, tenant_id: str, requester_id: str, status: str, *,
                         allowed: "Collection[str]",
                         action: str = ACTION_TURN) -> "Optional[ScheduledTask]": ...
    async def note_occurrence(self, task_id: str, tenant_id: str, *, sent: bool,
                              pause_threshold: int) -> "Optional[ScheduledTask]": ...
    async def update_action_fields(self, task_id: str, tenant_id: str, action: str, *,
                                   params: "Optional[dict]" = None,
                                   rule: "Optional[str]" = None) -> "Optional[ScheduledTask]": ...


class InMemoryScheduledTaskStore:
    """The tasks in a dict, for development and tests. ``max_jitter_min`` is the widest window a rule
    written by :meth:`update_action_fields` may have. It returns the stored objects, not copies."""

    def __init__(self, *, max_jitter_min: int = 0) -> None:
        self._max_jitter_min = count(max_jitter_min, "max_jitter_min", least=0)
        self._rows: "dict[str, ScheduledTask]" = {}

    async def add(self, task: ScheduledTask) -> None:
        _tenant(task.tenant_id)
        if self._rows.setdefault(task.task_id, task).tenant_id != task.tenant_id:
            raise OwnedByAnotherTenant("this task_id belongs to another tenant")

    def _find(self, task_id: str, tenant_id: "Optional[str]") -> "Optional[ScheduledTask]":
        row = self._rows.get(task_id)
        return row if row is not None and tenant_id and row.tenant_id == tenant_id else None

    async def get(self, task_id: str, tenant_id: str) -> "Optional[ScheduledTask]":
        return self._find(task_id, tenant_id)

    async def by_requester(self, tenant_id: str, requester_id: str, *, status: "Optional[str]" = None,
                           limit: int = 50) -> "list[ScheduledTask]":
        rows = [r for r in self._rows.values()
                if r.tenant_id == tenant_id and r.requester_id == requester_id
                and r.action == ACTION_TURN and status in (None, r.status)]
        # a task with no date is the oldest, and is never compared with an aware one
        rows.sort(key=lambda r: (r.created_at is not None, r.created_at or datetime.min), reverse=True)
        return rows[:max(0, limit)]

    async def count_active(self, tenant_id: str) -> int:
        return sum(1 for r in self._rows.values()
                   if r.tenant_id == tenant_id and r.status == STATUS_ACTIVE and r.action == ACTION_TURN)

    async def set_status(self, task_id: str, tenant_id: str, requester_id: str, status: str, *,
                         allowed: "Collection[str]",
                         action: str = ACTION_TURN) -> "Optional[ScheduledTask]":
        if status not in VALID_TASK_STATUS:
            raise ValueError("unknown task status")
        if isinstance(allowed, str):        # `"active" in "inactive"` is true
            raise TypeError("allowed is a collection of states")
        row = self._find(task_id, tenant_id)
        if (row is None or row.requester_id != requester_id or row.status not in allowed
                or row.action != action):
            return None
        row.status = status
        return row

    async def note_occurrence(self, task_id: str, tenant_id: str, *, sent: bool,
                              pause_threshold: int) -> "Optional[ScheduledTask]":
        most = count(pause_threshold, "pause_threshold")
        row = self._find(task_id, tenant_id)
        if row is None:
            return None
        row.consecutive_failures = 0 if sent else row.consecutive_failures + 1
        if row.consecutive_failures >= most and row.status == STATUS_ACTIVE:
            row.status = STATUS_PAUSED
        return row

    async def update_action_fields(self, task_id: str, tenant_id: str, action: str, *,
                                   params: "Optional[dict]" = None,
                                   rule: "Optional[str]" = None) -> "Optional[ScheduledTask]":
        row = self._find(task_id, tenant_id)
        if row is None or row.action != action:
            return None
        if rule is not None:
            parsed, _why = parse_rule(rule, max_jitter_min=self._max_jitter_min)
            if parsed is None:
                return None
            row.rule = parsed
        if params is not None:
            row.params = dict(params)
        return row


class UnguardedScheduledTaskStore(InMemoryScheduledTaskStore):
    """:class:`InMemoryScheduledTaskStore` WITHOUT the guards. **Unsafe outside a test or a one-tenant
    development box**, and each reason is its own:

    * ``get`` takes no tenant and then finds ANY tenant's task by its id;
    * ``add`` keeps quiet about an id that belongs to another tenant, and accepts a task with none;
    * ``set_status`` without ``allowed`` moves a task from any state, a cancelled one included, and
      without ``action`` moves a task of any action;
    * ``update_action_fields`` ignores a rule it cannot read, and still answers with the task.
    """

    async def add(self, task: ScheduledTask) -> None:
        self._rows.setdefault(task.task_id, task)

    def _find(self, task_id: str, tenant_id: "Optional[str]") -> "Optional[ScheduledTask]":
        row = self._rows.get(task_id)
        return row if row is not None and tenant_id in (None, row.tenant_id) else None

    async def get(self, task_id: str, tenant_id: "Optional[str]" = None) -> "Optional[ScheduledTask]":
        return self._find(task_id, tenant_id)

    async def set_status(self, task_id: str, tenant_id: str, requester_id: str, status: str, *,
                         allowed: "Optional[Collection[str]]" = None,
                         action: "Optional[str]" = None) -> "Optional[ScheduledTask]":
        row = self._find(task_id, tenant_id)
        if row is None:
            return None
        return await super().set_status(
            task_id, tenant_id, requester_id, status,
            allowed=VALID_TASK_STATUS if allowed is None else allowed,
            action=row.action if action is None else action)

    async def update_action_fields(self, task_id: str, tenant_id: str, action: str, *,
                                   params: "Optional[dict]" = None,
                                   rule: "Optional[str]" = None) -> "Optional[ScheduledTask]":
        readable = rule is None or parse_rule(rule, max_jitter_min=self._max_jitter_min)[0] is not None
        return await super().update_action_fields(task_id, tenant_id, action, params=params,
                                                  rule=rule if readable else None)
