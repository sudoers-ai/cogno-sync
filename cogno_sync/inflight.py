"""How many turns THIS process is running right now, and how old the oldest one is.

A supervisor that wants to stop a process without cutting work in half has to know when nothing is
running. :class:`InflightTurns` answers that, for a health endpoint or for the process itself. A
"turn" is whatever unit of work you would not want to cut: a message being answered, a request, a
job. :mod:`cogno_sync.drain` is the other half: it stops new work from coming in while this count
falls to 0.

**One structure, not a counter beside a set.** Whatever holds a delivery open, its acceptance or a
turn that is running for it, takes a fresh token (an ``object()``, which carries nothing) and records
under it WHICH delivery it holds and when that delivery was accepted. The count is how many distinct
deliveries are held and the oldest age is ``now`` minus the earliest acceptance. A separate integer
could drift from the tokens on a path that touched one and not the other; here there is nothing to
drift.

**Work that may outlive its turn opens a turn of its own.** A turn counts for as long as its ``with``
lasts, and not for as long as what it started: a ``gather`` raises on the first failure and leaves
the other tasks running, and cancelling an ``asyncio.to_thread`` does not stop its thread. Such a task
opens :meth:`InflightTurns.turn` as its first step. It holds the same delivery with a token of its
own, so the delivery counts until the LAST of them is released, and still counts once. A task that
opens none is not counted: when the turn that started it ends, the process reads 0 with that task
running.

**Released in a ``finally``, exactly once.** A turn that raises, or that is cancelled, gives its token
back on its way out, so the count returns to 0 whatever the turn did. A second release of the same
token does nothing: it can never take another turn's place out of the count. Without the
``finally``, one turn that raised would keep the process "busy" for the rest of its life, and every
stop would wait its whole deadline for a turn that ended long ago.

**Count from the ACCEPTANCE, not from the start of the work.** Between the moment a delivery is
accepted (the ``202`` of a webhook) and the moment its turn starts there may be seconds of work:
de-duplication, a lookup, a lock. A process that reads 0 in that gap is stopped with the delivery in
its hands, and a sender that does not send again has lost it. So:

* :meth:`InflightTurns.begin` in the request, BEFORE the answer goes out and with no ``await``
  between the test of the drain and the count, so nobody can read 0 between "accepted" and
  "counted";
* :meth:`InflightTurns.carried` around the background task, which releases the token on every path;
* :meth:`InflightTurns.turn` around the work itself, wherever it is called from. Inside a delivery
  that is already counted it holds that one, so one delivery is one, not two.

**A token is released only by code that runs.** Whatever ends a request between
:meth:`InflightTurns.begin` and the first line under :meth:`InflightTurns.carried` leaves the token
held, on a process that goes on living, and every later stop waits its whole deadline. In an ASGI
server:

* the route raises after ``begin``, or returns something that is not a valid response;
* a timeout, or anything else, cancels the request before its background tasks start;
* the client leaves before the first byte: a streamed body never starts, or the send raises and the
  background tasks are never reached;
* the request added SEVERAL background tasks: they run one after the other, and the first that
  raises stops the ones behind it;
* the task that would carry the token is never created, or is cancelled before its first step.

So release it where the code is always reached: in the ``finally`` of an ASGI middleware, which runs
when the whole request is over, background tasks included, however it ended. The README has that
middleware, in a few lines. A token that ``carried`` released already is released once, and a turn
that is still running goes on holding its delivery. Only a task that goes on AFTER the request is out
of its reach; :meth:`InflightTurns.begin` says what to do with one.

**One token, one task.** Of two tasks that carry the same token, the first to end releases it, and the
second is not counted until it opens a turn. When a request carries several messages, count the
request: one token, and one task that goes through the messages and catches the error of each.

The count is of ONE process: one event loop, and the worker threads it starts. What it reports is
closed: a non-negative integer and a number of seconds, or ``None``. Nothing about who the turn is
for is stored here.
"""

from __future__ import annotations

import contextlib
import contextvars
import time
from typing import Any, Callable, Iterator, Optional

#: The two keys a health payload gains. Named once: whoever writes the payload and whoever reads it
#: before stopping the process must agree on them.
INFLIGHT_KEY = "inflight"
INFLIGHT_OLDEST_KEY = "inflight_oldest_s"


#: The token of the delivery whose task is running, set by :meth:`InflightTurns.carried`. A
#: :meth:`InflightTurns.turn` made inside it holds that delivery while it is in flight.
_CARRIED: "contextvars.ContextVar[Optional[object]]" = contextvars.ContextVar(
    "cogno_inflight_carried", default=None)


class InflightTurns:
    """The deliveries in flight in this process, by the tokens that hold them."""

    def __init__(self, clock: "Optional[Callable[[], float]]" = None) -> None:
        self._clock = clock or time.monotonic
        #: token -> (the delivery it holds, the instant that delivery was accepted). The name of a
        #: delivery is the token :meth:`begin` gave for it.
        self._held: "dict[object, tuple[object, float]]" = {}

    def begin(self) -> object:
        """Count one delivery from NOW and hand back its token. Synchronous on purpose: called
        right after the test of the drain, with no ``await`` in between, it leaves no instant in
        which the delivery is accepted and not counted.

        A task that nobody waits for needs one too, taken before the task exists: the turn that
        created it may end before the task takes its first step. The work runs under :meth:`carried`,
        and the callback releases the token of a task that was cancelled before it started::

            token = turns.begin()
            task = asyncio.create_task(work(token))
            task.add_done_callback(lambda _: turns.end(token))
        """
        token = object()
        self._held[token] = (token, self._clock())
        return token

    def end(self, token: object) -> None:
        """Release a token from :meth:`begin`. Idempotent, and an unknown token is ignored. A turn
        still running for that delivery goes on holding it."""
        self._held.pop(token, None)

    @contextlib.contextmanager
    def carried(self, token: object) -> Iterator[None]:
        """Run a delivery's task under its token, and release the token on the way out: on a
        return, a refusal, an error and a cancellation alike (the ``finally``). One token is for one
        task: the first ``carried`` to end releases it for every other.

        It also holds around the body of a streamed response. When the client goes away, the server
        closes that generator from another context, where the context variable cannot be set back:
        the token is released first, and that error is not the caller's."""
        reset = _CARRIED.set(token)
        try:
            yield
        finally:
            self.end(token)
            with contextlib.suppress(ValueError):       # closed from another context: see above
                _CARRIED.reset(reset)

    @contextlib.contextmanager
    def turn(self) -> Iterator[None]:
        """Hold one turn for the duration of the ``with``. Always released, even on an exception or
        a cancellation (the ``finally``). Inside a delivery that is still in flight
        (:meth:`carried`) it holds that delivery, which stays one in the count; anywhere else it
        is a delivery of its own.

        It takes the AGE of the delivery it holds. A long task created inside a delivery inherits its
        context, so a turn it opens while the delivery is in flight reads as old as the delivery, and
        not as old as itself. For an age of its own, give the task a token of its own
        (:meth:`begin`)."""
        token = self._join(_CARRIED.get())
        try:
            yield
        finally:
            self.end(token)

    def _join(self, delivery: "Optional[object]") -> object:
        """A new token for ``delivery``, with ITS instant; for a new one when it is not in flight."""
        accepted = next((at for held, at in self._now_held() if held is delivery), None)
        if accepted is None:
            return self.begin()
        token = object()
        self._held[token] = (delivery, accepted)
        return token

    def _now_held(self) -> "tuple[tuple[object, float], ...]":
        # ONE read of the dict, and every answer is made from the copy: a sync health route runs in a
        # thread pool, and a turn may start or end in a worker thread between two reads. The dict is
        # copied BEFORE it is iterated: a garbage collection in the middle of the loop may close an
        # abandoned stream, whose `finally` takes its token out of the dict that is being read.
        return tuple(self._held.copy().values())

    @property
    def count(self) -> int:
        """How many deliveries are in flight, each one once however many turns it has."""
        return len({delivery for delivery, _ in self._now_held()})

    def oldest_s(self) -> Optional[float]:
        """Age in seconds of the oldest delivery in flight, from its ACCEPTANCE; ``None`` when there
        is none."""
        return self._age(self._now_held())

    def _age(self, held: "tuple[tuple[object, float], ...]") -> Optional[float]:
        oldest = min((at for _, at in held), default=None)
        return None if oldest is None else max(0.0, self._clock() - oldest)

    def health(self) -> "dict[str, Any]":
        """The two fields for a health payload."""
        held = self._now_held()
        oldest = self._age(held)
        return {INFLIGHT_KEY: len({delivery for delivery, _ in held}),
                INFLIGHT_OLDEST_KEY: None if oldest is None else round(oldest, 1)}


def health_fields(service: Any) -> "dict[str, Any]":
    """The two health fields for whatever object the application keeps its tracker on (its
    ``inflight`` attribute).

    An object with no tracker (none was built yet, or a test double) reports ``None`` for both. That
    means NOT KNOWN, and it is never a ``0``: a ``0`` would tell whoever is about to stop the
    process that it is idle when nobody counted."""
    tracker = getattr(service, "inflight", None)
    if not isinstance(tracker, InflightTurns):
        return {INFLIGHT_KEY: None, INFLIGHT_OLDEST_KEY: None}
    return tracker.health()


__all__ = ["INFLIGHT_KEY", "INFLIGHT_OLDEST_KEY", "InflightTurns", "health_fields"]
