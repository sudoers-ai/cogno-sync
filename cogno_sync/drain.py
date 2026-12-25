"""The DRAIN mode of one process: refuse new turns, let the running ones finish, then stop.

A process in drain mode answers a new delivery with a refusal (``503`` + ``Retry-After``) instead of
accepting it, so the channel sends it again later and the repeat lands on the process that replaces
this one. The turns already running finish (:mod:`cogno_sync.inflight` counts them), and whoever
stops the process does it once the count is 0, or once its own deadline has passed.

**What this module does NOT do is wait.** The wait, its deadline and the signal that ends the
process belong to the supervisor, which is another program: ``examples/graceful_stop.py`` is one,
in a page. This module answers two questions, "am I draining?" and "do I refuse this one?".

**Who may be refused, and why only them.** Only a channel KNOWN to deliver again after a non-2xx: a
refused delivery on a channel that does not is a LOST message. That list is yours (``refuse``) and it
is empty until you give one: a drain then refuses nobody and only waits. A channel that is not in it
is accepted and processed as always, and it counts in the turns in flight, so the stop waits for it.

**Refuse BEFORE you claim.** If deliveries are de-duplicated (:mod:`cogno_sync.idempotency`), decide
the refusal before the claim. A claim recorded for a delivery that was then refused makes the
channel's repeat look like a duplicate, and the message is lost after all.

**Two ways in, one state.**

* :meth:`Drain.set`, the switch in memory, for an authenticated route of your own. It dies with the
  process.
* The REQUEST FILE, for a script that has no credentials: whoever is about to stop a process writes
  that process's identity into a path both sides know (``path``).

**The request names a process, not "the application".** A file left behind by a stop that died half
way must never drain the process born after it, so a process obeys the file only when the file names
IT. A PID alone names nothing durable, because the kernel uses it again: the identity is the PID and
the START of the process. The file has two lines::

    <pid of the process to drain> start=<its start>
    writer=<pid of whoever wrote this> start=<its start>

``start`` is field 22 of ``/proc/<pid>/stat``, in clock ticks since boot (:func:`process_start`).
A first line without it names nobody and drains nobody. Where there is no ``/proc``, the PID alone
is compared, and a PID used again is NOT detected.

**The undo, for a writer that was killed.** A script removes its request on its way out, but nothing
runs after a ``SIGKILL``, and the process it was going to stop would go on refusing deliveries.
:meth:`Drain.clear_stale_request` removes the file when its WRITER is gone, and leaves it alone when
the writer is alive and the request is for this process: that is a stop in progress, and nobody
should undo it half way.

Nothing here stores anything about who a delivery is from.
"""

from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Optional, Union

log = logging.getLogger(__name__)

#: Seconds a refused channel is asked to wait, when you do not say otherwise.
DEFAULT_RETRY_AFTER_S = 30
#: The field a health payload gains.
DRAINING_KEY = "draining"

_PROC = Path("/proc")
#: No kernel gives a PID of more digits, and a longer run of digits in a file is not parsed.
_MAX_PID_DIGITS = 10


# ── reading the settings ─────────────────────────────────────────────────────────────────

def _channel(name: "Optional[str]") -> str:
    """The one spelling two channel names are compared in."""
    return (name or "").strip().lower()


def parse_channels(raw: "Optional[str]", *, default: "Iterable[str]" = ()) -> "frozenset[str]":
    """A comma-separated list of channel names, folded to lower case. ``None`` (the setting does not
    exist) is ``default``; an EMPTY text is "refuse nobody", which is a choice and not an absence."""
    names = default if raw is None else raw.split(",")
    return frozenset(_channel(n) for n in names if _channel(n))


def parse_retry_after(raw: "Optional[str]", *, default: int = DEFAULT_RETRY_AFTER_S) -> int:
    """Whole seconds; anything that is not a positive whole number is ``default``."""
    text = (raw or "").strip()
    try:
        seconds = int(text) if text.isdecimal() else 0
    except ValueError:                          # more digits than Python agrees to parse
        seconds = 0
    return seconds if seconds > 0 else default


# ── the identity of a process ────────────────────────────────────────────────────────────

def _stat(pid: int) -> "Optional[list[str]]":
    """The fields of ``/proc/<pid>/stat`` from the third one on (the state), or ``None`` when they
    cannot be read. The command name is in parentheses and may hold spaces, so the fields are counted
    after the LAST ``)``."""
    try:
        rest = (_PROC / str(pid) / "stat").read_text(encoding="utf-8").rsplit(")", 1)[1].split()
    except (OSError, IndexError, UnicodeDecodeError):
        return None
    return rest or None


def _start_of(stat: "Optional[list[str]]") -> "Optional[str]":
    if stat is None or stat[0] == "Z" or len(stat) <= 19:
        return None
    return stat[19]


def process_start(pid: int) -> "Optional[str]":
    """Field 22 of ``/proc/<pid>/stat`` (the start time, in clock ticks since boot), or ``None``
    when it cannot be read or the process is a zombie (dead, not reaped yet)."""
    return _start_of(_stat(pid))


def process_is(pid: int, start: "Optional[str]") -> bool:
    """Is ``pid`` still the process that started at ``start``? The PID must exist and, where there
    is a ``/proc``, its start must be the recorded one: a PID used again reads as gone.

    A process this one may NOT signal exists, and a system can hide its ``/proc`` entry from other
    users (``hidepid``). With no start to compare it counts as ALIVE: whoever asks is about to undo
    what that process is doing, and of the two mistakes that is the one that loses work."""
    if pid <= 0:
        return False                            # 0 and below name groups of processes, not one
    somebody_elses = False
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, OverflowError):
        return False
    except PermissionError:
        somebody_elses = True                   # it exists
    if not _PROC.is_dir():
        return True                             # a PID used again is NOT detected here
    if start is None:
        return False
    stat = _stat(pid)
    if stat is None:
        return somebody_elses                   # hidden from us; ours ended between the two reads
    return _start_of(stat) == start


def _fields(parts: "Iterable[str]") -> "dict[str, str]":
    """``key=value`` words → a dict; a word with no ``=`` is ignored."""
    return dict(p.split("=", 1) for p in parts if "=" in p)


def _writer_of(text: str) -> "tuple[Optional[int], Optional[str]]":
    """``writer=<pid> start=<ticks>`` on line 2 → ``(pid, ticks)``; anything else → two ``None``."""
    lines = text.splitlines()
    if len(lines) < 2:
        return None, None
    fields = _fields(lines[1].split())
    pid = fields.get("writer", "")
    if not pid.isdecimal() or len(pid) > _MAX_PID_DIGITS or int(pid) <= 0:
        return None, None
    return int(pid), (fields.get("start") or None)


# ── the mode ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class StaleRequest:
    """What :meth:`Drain.clear_stale_request` found: ``absent`` (there was no file), ``alive`` (a
    stop in progress; the file stays) or ``cleared`` (the writer is gone, the file was removed)."""

    state: str
    writer_pid: "Optional[int]" = None
    age_s: float = 0.0


class Drain:
    """The drain state of THIS process.

    ``path`` is the request file, the same for the process and for whoever stops it; it needs no
    cleaning at start-up. ``refuse`` holds the channels to refuse, compared without case (see
    :func:`parse_channels`). ``retry_after`` is what your refusal puts in ``Retry-After``: long
    enough for the replacement to be up. ``pid``, ``start`` and ``clock`` are for tests.
    """

    def __init__(self, *, path: "Union[str, os.PathLike[str]]", refuse: "Iterable[str]" = (),
                 retry_after: int = DEFAULT_RETRY_AFTER_S, pid: "Optional[int]" = None,
                 start: "Optional[str]" = None,
                 clock: "Optional[Callable[[], float]]" = None) -> None:
        self.path = Path(path)
        self.pid = pid if pid is not None else os.getpid()
        #: Read ONCE: with the PID, it is the identity a request must name.
        self.start = start if start is not None else process_start(self.pid)
        self.refuse = parse_channels(None, default=refuse)
        self.retry_after = retry_after
        self._clock = clock or time.time
        self._switch = False

    def set(self, on: bool) -> None:
        """The switch in memory. It does not touch the request file, in either direction."""
        self._switch = bool(on)

    @property
    def draining(self) -> bool:
        """The switch is on, or the request file names this process. Reads the file every time: a
        stop is seen by the next delivery, with no loop to run."""
        return self._switch or self._file_names_me()

    def refuses(self, channel: str) -> bool:
        """Must a NEW delivery of this channel be refused right now?"""
        return _channel(channel) in self.refuse and self.draining

    def health(self) -> "dict[str, bool]":
        """The field for a health payload, where a script reads back that its request was seen."""
        return {DRAINING_KEY: self.draining}

    def clear_stale_request(self) -> StaleRequest:
        """Remove the request file when its WRITER is gone; never while it is alive.

        A file whose first line does not name this process does not drain it, whoever wrote it, and
        is removed too. A file with no readable writer has nobody behind it and counts as stale. The
        switch is not touched: turn it off with :meth:`set`."""
        try:
            text = self.path.read_text(encoding="utf-8")
            age = max(0.0, self._clock() - self.path.stat().st_mtime)
        except FileNotFoundError:
            return StaleRequest("absent")
        except (OSError, UnicodeDecodeError):
            text, age = "", 0.0
        pid, start = _writer_of(text)
        if pid is not None and self._first_line_names_me(text) and process_is(pid, start):
            return StaleRequest("alive", writer_pid=pid, age_s=age)
        try:
            self.path.unlink()
        except FileNotFoundError:
            return StaleRequest("absent")
        log.warning("event=drain_file_cleared pid=%s age_s=%.0f", pid if pid is not None else "-",
                    age)
        return StaleRequest("cleared", writer_pid=pid, age_s=age)

    def _file_names_me(self) -> bool:
        try:
            return self._first_line_names_me(self.path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError):
            return False

    def _first_line_names_me(self, text: str) -> bool:
        """The first line is ``<pid> start=<ticks>`` and both are this process's. The second line is
        the writer's, and it never drains anybody."""
        lines = text.splitlines()
        parts = lines[0].split() if lines else []
        if not parts or parts[0] != str(self.pid):
            return False
        if self.start is None:
            return not _PROC.is_dir()           # no start to compare: only where nobody has one
        return _fields(parts[1:]).get("start") == self.start


def health_fields(drain: "Optional[Drain]") -> "dict[str, bool]":
    """The health field for whatever the application holds: ``False`` when it holds no
    :class:`Drain`, because then the mode cannot be on."""
    return drain.health() if isinstance(drain, Drain) else {DRAINING_KEY: False}


__all__ = ["DEFAULT_RETRY_AFTER_S", "DRAINING_KEY", "Drain", "StaleRequest", "health_fields",
           "parse_channels", "parse_retry_after", "process_is", "process_start"]
