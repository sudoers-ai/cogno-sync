"""Awaiting code that is not ours: a sender, a hook, a store.

Each call runs in a task of its OWN, for two reasons:

* **whose cancellation it is.** Awaited in place, a ``CancelledError`` that comes out of a sender reads
  as the stop of the loop that called it: the loop ends, and nothing is logged. From a task of its own
  the two are told apart, on every Python this package supports.
* **a limit that ends.** ``asyncio.wait_for`` waits until the cancellation is OBEYED, so code that
  swallows it holds the caller for good. Here it has a moment to clean up, and is then left behind.

A call left behind goes on holding whatever it holds, so each one is said, with how many there are, and
a :func:`hook` that has left :data:`MAX_LEFT` of them is not called again until one ends.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Awaitable, Callable, Coroutine, Optional

log = logging.getLogger(__name__)

#: How long a call that passed its limit has to end after it was cut.
CUT_S = 1.0
#: How many calls to ONE hook may be left behind and running before it is refused.
MAX_LEFT = 8
#: The calls left behind, and what each one called. Held here because asyncio keeps only a weak
#: reference to a task.
_LEFT: "dict[asyncio.Task[Any], Any]" = {}


class CancelledInside(Exception):
    """A call ended as cancelled and nobody here had cancelled it: its failure, and not our stop."""


class TooManyLeft(Exception):
    """This hook was not called: :data:`MAX_LEFT` calls to it ignored their cut and are still running."""


async def apart(limit_s: "Optional[float]", call: "Callable[..., Awaitable[Any]]", *args: Any,
                **kwargs: Any) -> Any:
    """``await call(*args, **kwargs)`` for at most ``limit_s`` seconds (``None``: no limit).

    Raises ``asyncio.TimeoutError`` when it was cut, and :class:`CancelledInside` when it cancelled
    itself. An answer that arrives while it is being cut is still the answer. A cancellation of the
    CALLER cuts the call and is raised at once."""
    async def made() -> Any:
        return await call(*args, **kwargs)
    task = asyncio.ensure_future(made())
    try:
        await asyncio.wait({task}, timeout=limit_s)
        cut = not task.done()
        if cut:
            task.cancel()
            await asyncio.wait({task}, timeout=CUT_S)
    except asyncio.CancelledError:
        task.cancel()
        raise
    finally:
        leave(task, call)
    if cut and not task.done():
        log.warning("event=reminder_call_left_behind same=%d all=%d — it passed its limit and ignored its "
                    "cancellation, and it goes on running", _left_by(call), len(_LEFT))
    if cut and (not task.done() or task.cancelled()):
        raise asyncio.TimeoutError()
    return ended(task)


async def hook(limit_s: "Optional[float]", call: "Callable[..., Awaitable[Any]]", *args: Any,
               **kwargs: Any) -> Any:
    """:func:`apart` for a call that may be done without: it raises :class:`TooManyLeft`, and calls
    nothing, while :data:`MAX_LEFT` earlier calls to the same function are still running behind us."""
    if _left_by(call) >= MAX_LEFT:
        raise TooManyLeft()
    return await apart(limit_s, call, *args, **kwargs)


def _left_by(call: Any) -> int:
    return sum(1 for other in _LEFT.values() if other == call)


async def followed(work: "Coroutine[Any, Any, Any]") -> Any:
    """Await ``work`` to its END. A cancellation of the caller is passed on to it, each time one comes,
    and raised once it has ended; one that comes out of ``work`` is :class:`CancelledInside`."""
    task = asyncio.ensure_future(work)
    stopped = False
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            stopped = True
            task.cancel()
    leave(task)
    if stopped:
        raise asyncio.CancelledError()
    return ended(task)


def ended(task: "asyncio.Task[Any]") -> Any:
    """What a finished task returned or raised, with a cancellation of its own as a plain error."""
    if task.cancelled():
        raise CancelledInside()
    return task.result()


def leave(task: "asyncio.Task[Any]", call: Any = None) -> None:
    """Let go of a task, which ran ``call``. One that is still running is kept until it ends, and its error
    is read, so that asyncio does not report it as lost."""
    if task.done():
        _read(task)
    else:
        _LEFT[task] = call
        task.add_done_callback(_read)


def _read(task: "asyncio.Task[Any]") -> None:
    _LEFT.pop(task, None)
    if not task.cancelled():
        task.exception()
