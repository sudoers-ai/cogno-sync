"""Stop a process without cutting a turn in half: the supervisor's side of `cogno_sync.drain`.

    python examples/graceful_stop.py

The library answers "am I draining?" and "how many turns are running?". The WAIT is here, because it
belongs to whoever stops the process: how long is too long is that program's decision. A real
supervisor reads the three fields over HTTP and signals another process; the demonstration at the
end stands for both in its own process, so that the page runs by itself.
"""

from __future__ import annotations

import asyncio
import signal
import time
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from os import fchmod, fdopen, getpid, replace
from pathlib import Path
from tempfile import TemporaryDirectory, mkstemp
from typing import Any, Awaitable, Callable, Iterator, Mapping

from cogno_sync import drain as drain_mode
from cogno_sync import inflight
from cogno_sync.drain import DRAINING_KEY, Drain, process_start
from cogno_sync.inflight import INFLIGHT_KEY, InflightTurns

CALM, DEADLINE, UNKNOWN = "calm", "deadline", "unknown"


def request_for(pid: int) -> str:
    """The text of the request file: the process to drain, then this one, which wrote it."""
    me = getpid()
    return f"{pid} start={process_start(pid)}\nwriter={me} start={process_start(me)}\n"


def write_request(path: Path, pid: int) -> None:
    """Put the request at ``path`` in ONE step: the process reads all of it or none of it.

    ``os.replace`` takes the place of whatever is at ``path``. If somebody left a symbolic link there,
    the link goes and the file it points at is not touched, which writing into ``path`` would do."""
    fd, name = mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with fdopen(fd, "w", encoding="utf-8") as new:
            new.write(request_for(pid))
            fchmod(new.fileno(), 0o644)         # the process may run as another user; two PIDs only
        replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


@contextmanager
def only_supervisor(path: Path) -> "Iterator[None]":
    """Hold the exclusive ``flock`` on ``<path>.lock``, or raise when another supervisor holds it.

    Two supervisors would share one request file, and the first to finish would take back the request
    of the other. The kernel frees the lock when its holder ends, by a SIGKILL too. The lock file
    stays: if a supervisor removed it, the next two could each lock a file of their own."""
    with open(f"{path}.lock", "a", encoding="utf-8") as lock:
        try:
            flock(lock, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("another supervisor is stopping this process") from None
        yield


@contextmanager
def cancelled_by_a_signal() -> "Iterator[None]":
    """SIGTERM and SIGHUP cancel the current task for as long as the ``with`` lasts.

    By default they end a program on the spot, and no ``finally`` runs. A signal that is being ignored
    stays ignored (``nohup``), and afterwards each one has the handler it had before. For Ctrl-C there
    is nothing to do: ``asyncio.run`` cancels its tasks."""
    loop, task = asyncio.get_running_loop(), asyncio.current_task()
    assert task is not None
    before = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGHUP)}
    taken = {number: handler for number, handler in before.items() if handler != signal.SIG_IGN}
    for number in taken:
        signal.signal(number, lambda *_: loop.call_soon_threadsafe(task.cancel))
    try:
        yield
    finally:
        for number, handler in taken.items():
            signal.signal(number, handler or signal.SIG_DFL)


async def wait_until_calm(read_health: "Callable[[], Mapping[str, Any]]", *, deadline_s: float,
                          poll_s: float = 1.0,
                          clock: "Callable[[], float]" = time.monotonic,
                          sleep: "Callable[[float], Awaitable[None]]" = asyncio.sleep) -> str:
    """Wait until no turn is running: ``calm``, or ``deadline`` when time ran out first.

    A payload with no count is ``unknown`` and not calm: nobody is counting, and waiting would not
    tell. Whether to stop anyway is the caller's decision in both of those cases."""
    give_up = clock() + deadline_s
    while True:
        count = read_health().get(INFLIGHT_KEY)
        if count is None:
            return UNKNOWN
        if count == 0:
            return CALM
        left = give_up - clock()
        if left <= 0:
            return DEADLINE
        await sleep(min(poll_s, left))


async def stop(pid: int, path: Path, read_health: "Callable[[], Mapping[str, Any]]", *,
               terminate: "Callable[[], None]", exited: "Callable[[], Awaitable[None]]",
               deadline_s: float, poll_s: float = 1.0) -> str:
    """Ask, check that it was heard, wait, signal, wait for the exit, and only then take the request
    back. Returns how the wait ended; this supervisor stops the process in every case.

    The request stays until the process is GONE. Taken back before the signal, it leaves an instant in
    which the process takes new work and is then stopped with it in its hands. The ``finally`` is
    for everything else: a supervisor that is interrupted must not leave a process that refuses
    deliveries for good. A SIGTERM or a SIGHUP reaches it as a cancellation. What no ``finally``
    survives is a SIGKILL, and for that the process has ``Drain.clear_stale_request``.

    One supervisor at a time: a second one is refused before it writes anything.

    ``terminate`` is ``lambda: os.kill(pid, signal.SIGTERM)`` in real life, and ``exited`` waits, with
    a limit of its own, until ``process_is(pid, start)`` is false."""
    with only_supervisor(path), cancelled_by_a_signal():
        write_request(path, pid)
        try:
            if not read_health().get(DRAINING_KEY):
                print("not heard: this is a stop with no drain")
            ended = await wait_until_calm(read_health, deadline_s=deadline_s, poll_s=poll_s)
            terminate()
            await exited()
            return ended
        finally:
            path.unlink(missing_ok=True)


async def main() -> None:
    turns = InflightTurns()
    with TemporaryDirectory() as folder:
        drain = Drain(path=Path(folder) / "drain.request", refuse={"redelivers"})

        def health() -> "dict[str, Any]":
            return {**turns.health(), **drain_mode.health_fields(drain)}

        def show(when: str) -> None:
            print(f"{when:8}", health(), "| refuses:", drain.refuses("redelivers"),
                  "| a channel that does not redeliver:", drain.refuses("sends once"))

        async def turn(seconds: float) -> None:
            with turns.turn():
                await asyncio.sleep(seconds)
                show("turn:")

        async def gone() -> None:
            await running

        running = asyncio.create_task(turn(0.3))
        await asyncio.sleep(0)
        show("before:")
        ended = await stop(getpid(), drain.path, health, terminate=lambda: show("signal:"),
                           exited=gone, deadline_s=5, poll_s=0.05)
        print("the wait ended:", ended)
        show("after:")
        print("nobody counts:", inflight.health_fields(None))


if __name__ == "__main__":
    asyncio.run(main())
