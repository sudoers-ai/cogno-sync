"""The liveness signal of a process that has no HTTP server.

A web process answers ``GET /health`` because it is a server anyway. A background worker is a
loop and a database connection; standing an HTTP server inside it would exist only to be probed,
and would need a port allocated, firewalled and remembered per worker. So the liveness signal is
a FILE the process rewrites on every beat, plus the log line that carries the same numbers:

    {"worker": "retention", "pid": 4711, "started_at": 1756..., "last_beat": 1756...,
     "uptime_s": 420.0, "passes": 42, "note": "alive"}

:func:`format_status` reads those files and prints staleness — the verification step for an
operator. Anything else that watches processes — systemd, a cron probe, a Prometheus textfile
collector — reads the same file without this package's help.

The file lives in ``$COGNO_WORKER_STATE_DIR`` (default: the system temp directory) and is
**best-effort**: a worker whose heartbeat cannot be written keeps working and says so once. A
liveness probe that can take the process down is worse than no probe.

**A beat proves the process, and a pass can hang inside a process that is well**: a database that accepts
the connection and never answers. Whoever runs the pass puts it under :func:`watched`, with the time it
should never take. A pass over that time is logged, again and again, and until it ends no beat of this
process claims health: ``last_beat`` stays at the last good one and ``note`` is ``stuck``.

A literal temp path is CWE-377 (bandit B108): the filename is predictable
(``cogno-worker-<name>.json``, and the ``.<pid>.tmp`` it is renamed from), so on a shared box
another local user could pre-create either path as a symlink and the beat would follow it. The
directory is READ from the environment rather than hardcoded, so a unit with ``PrivateTmp=yes``
or an exported ``TMPDIR`` writes into that private directory instead of the world-writable one.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import tempfile
import time
from typing import Any, Iterable, Iterator, Optional

from cogno_sync._numbers import seconds

log = logging.getLogger(__name__)

#: Environment variable naming the directory the heartbeat files go in.
STATE_DIR_ENV = "COGNO_WORKER_STATE_DIR"
#: The default directory — the system temp directory, read at import (``TMPDIR`` aware).
DEFAULT_STATE_DIR = tempfile.gettempdir()

#: A beat older than this many seconds means the worker is gone or wedged. Three missed beats at
#: a 30 s cadence: long enough that one slow pass is not an alarm.
STALE_AFTER_S = 90.0

#: The ``note`` of a beat written while a pass of this process is over its time.
NOTE_STUCK = "stuck"
#: The passes of this process that are over their time now.
_STUCK: "set[object]" = set()


@contextlib.contextmanager
def watched(name: str, limit_s: float) -> "Iterator[None]":
    """Put ONE pass of a loop under a time it should never take: ``with watched("sweep", 600): await …``,
    in a running event loop.

    Every ``limit_s`` seconds that it goes on, ``event=worker_pass_stuck`` is logged at ERROR with how many
    times it has been said, and every :class:`Heartbeat` of this process stops claiming health until the
    pass ends. The pass is not cut: what it waits for may already have been done."""
    limit = seconds(limit_s, "limit_s")
    loop, me, times = asyncio.get_running_loop(), object(), 0
    timer: "Optional[asyncio.TimerHandle]" = None

    def late() -> None:
        nonlocal times, timer
        times += 1
        _STUCK.add(me)
        timer = loop.call_later(limit, late)
        log.error("event=worker_pass_stuck name=%s times=%d waited_s=%.0f — this pass has not ended, and "
                  "nothing behind it runs", name, times, times * limit)
    timer = loop.call_later(limit, late)
    try:
        yield
    finally:
        timer.cancel()
        _STUCK.discard(me)


def state_dir() -> str:
    return os.environ.get(STATE_DIR_ENV, "").strip() or DEFAULT_STATE_DIR


def heartbeat_path(name: str) -> str:
    return os.path.join(state_dir(), f"cogno-worker-{name}.json")


def _errno(exc: OSError) -> "Optional[int]":
    """The system's error number, or ``None``: whoever builds an ``OSError`` may put a text there."""
    return exc.errno if type(exc.errno) is int else None


class Heartbeat:
    """Writes one worker's liveness file. Cheap enough to call on every beat."""

    def __init__(self, name: str, *, now: "Optional[Any]" = None) -> None:
        self.name = name
        self._now = now or time.time
        self._started = self._well = self._now()
        self._warned = False

    def write(self, *, passes: int = 0, note: str = "alive") -> "Optional[str]":
        """Rewrite the file and log the same numbers. Returns the path, or ``None`` on failure. While a
        pass is stuck (:func:`watched`) it says so, and ``last_beat`` does not move."""
        now = self._now()
        if _STUCK:
            note = NOTE_STUCK
        else:
            self._well = now
        payload = {
            "worker": self.name, "pid": os.getpid(),
            "started_at": round(self._started, 3), "last_beat": round(self._well, 3),
            "uptime_s": round(now - self._started, 3), "passes": passes, "note": note,
        }
        path = heartbeat_path(self.name)
        try:
            # Written whole then renamed: a reader must never see half a JSON document, and
            # `format_status` is exactly the reader that would be running while this writes.
            tmp = f"{path}.{os.getpid()}.tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(payload, fh)
            os.replace(tmp, path)
        except OSError as exc:
            if not self._warned:      # once — a probe must not become the noisiest line in the log
                self._warned = True
                log.warning("event=worker_heartbeat_unwritable worker=%s path=%s error=%s errno=%s — "
                            "the loop keeps running; status will report this worker as missing",
                            self.name, path, type(exc).__name__, _errno(exc))
            return None
        log.info("event=worker_heartbeat worker=%s pid=%d passes=%d uptime_s=%.0f note=%s",
                 self.name, payload["pid"], passes, payload["uptime_s"], note)
        return path

    def clear(self) -> None:
        """Remove the file on a clean stop, so status says "not running", not "stale"."""
        try:
            os.unlink(heartbeat_path(self.name))
        except OSError:
            pass


def read_heartbeat(name: str) -> "Optional[dict]":
    """The last beat this worker wrote, or ``None`` if there is no readable file."""
    try:
        with open(heartbeat_path(name), encoding="utf-8") as fh:
            got = json.load(fh)
    except (OSError, ValueError):
        return None
    return got if isinstance(got, dict) else None


def is_stale(beat: "Optional[dict]", *, now: "Optional[float]" = None,
             stale_after_s: float = STALE_AFTER_S) -> bool:
    """A missing beat is stale; so is one older than ``stale_after_s``, and one of a pass that is stuck."""
    if not beat or beat.get("note") == NOTE_STUCK:
        return True
    try:
        last = float(beat.get("last_beat", 0.0))
    except (TypeError, ValueError):
        return True
    return ((now if now is not None else time.time()) - last) > stale_after_s


def format_status(names: "Iterable[str]", *, now: "Optional[float]" = None) -> str:
    """A status table: one line per worker, the verdict in the last column."""
    when = now if now is not None else time.time()
    lines = []
    for name in names:
        beat = read_heartbeat(name)
        if beat is None:
            lines.append(f"{name:20s} -        -            not running (no heartbeat file)")
            continue
        age = when - float(beat.get("last_beat", 0.0) or 0.0)
        verdict = ("STUCK" if beat.get("note") == NOTE_STUCK
                   else "STALE" if is_stale(beat, now=when) else "ok")
        lines.append(f"{name:20s} pid={beat.get('pid', '?'):<8} passes={beat.get('passes', 0):<6} "
                     f"last_beat={age:.0f}s ago  {verdict}")
    return "\n".join(lines) or "(no workers)"


__all__ = ["DEFAULT_STATE_DIR", "Heartbeat", "NOTE_STUCK", "STALE_AFTER_S", "STATE_DIR_ENV",
           "format_status", "heartbeat_path", "is_stale", "read_heartbeat", "state_dir", "watched"]
