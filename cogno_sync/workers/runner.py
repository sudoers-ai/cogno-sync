"""Run a named loop: inside an application, or as a process of its own that can prove it is alone.

A **worker** is a module that declares ``WORKER = WorkerSpec(...)``, and the name of its FILE is the
worker's name. :class:`WorkerRegistry` finds them by scanning the package you give it, so there is no
list to keep and adding a worker is adding a file. Two ways to run one:

* **in the application**: :class:`TaskSpawner` starts each loop, says when one ends that should not, and
  cancels them all at shutdown, in a time that is bounded;
* **alone**: :func:`run_worker` takes the loop's lock (:mod:`cogno_sync.workers.singleton`), writes its
  heartbeat (:mod:`cogno_sync.workers.heartbeat`) and stops on SIGTERM. :func:`main` is the command
  line over it.

**A process that cannot prove it is the only one does not run the loop.** The lock is held by somebody
else, or the database does not answer: in both cases it exits (:data:`EXIT_NOT_ALONE`) before the first
pass. While it runs, the proof is asked for on every beat; when it does not come, in time too, the loop is
cut at once. Only ``singleton=False``, the literal, means "no lock needed": that worker claims each unit
of work in its store, and any number of them share one queue.

If the loops can run in both places, the danger is a loop that runs in NEITHER.
:meth:`WorkerRegistry.orphans` compares what the application skipped with what the package declares, and
:func:`report_orphaned_loops` says it at start-up.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import importlib
import logging
import os
import pkgutil
import signal
import sys
from dataclasses import dataclass, field
from typing import Any, Callable, Collection, Coroutine, Iterable, Optional

from cogno_sync._numbers import seconds
from cogno_sync.workers.heartbeat import Heartbeat, format_status, watched
from cogno_sync.workers.singleton import singleton_lock

log = logging.getLogger(__name__)

#: The exit codes of :func:`run_worker`, for whatever starts the process again.
EXIT_STOPPED = 0        # it was asked to stop, and stopped
EXIT_FAILED = 1         # the loop ended and nobody had asked: it raised, was cancelled, or just returned
EXIT_USAGE = 2          # no such worker
EXIT_NOT_ALONE = 3      # another process has the lock, or the database did not answer: try again later
EXIT_LOCK_LOST = 4      # it was alone and can no longer prove it


# ── settings that arrive as text ─────────────────────────────────────────────────────────
# The same words as `cogno_homeo.vocabulary.switches.OFF`.
_OFF_TOKENS = frozenset({"0", "false", "no", "off"})


def inprocess_enabled(value: "Optional[str]") -> bool:
    """Does the application run the loops itself? ``value`` is the text of your setting.

    Only ``0``, ``false``, ``no`` and ``off`` say no. Unset, blank or misspelt reads as YES: a typing
    mistake must not be why every loop of a deployment stopped."""
    return str(value or "").strip().lower() not in _OFF_TOKENS


def seconds_or(value: "Optional[str]", default: float, *, most: float = 3600.0) -> float:
    """``value``, the text of a setting, as seconds: above 0 and up to ``most``. Anything else is
    ``default``. For a wait that must END, where neither 0 nor "for ever" is what somebody meant."""
    try:
        number = float(str(value or "").strip())
    except ValueError:
        return default
    return number if 0.0 < number <= most else default


# ── in the application ───────────────────────────────────────────────────────────────────
class TaskSpawner:
    """The one door every background loop of an application goes through, and the list that ends them.

    ``spawn(coro, name=…)`` creates the task. With ``enabled`` anything but ``True`` it closes the
    coroutine, writes the name in ``skipped`` and returns ``None``.

    **A loop that ends on its own is SAID**, at the moment it ends: ``event=worker_died`` with the name,
    whether it ``raised``, ``returned`` or was ``cancelled``, and the CLASS of the error. A cancellation
    that :meth:`shutdown` did not ask for is one of the three: it may have come out of what the loop
    awaited. The loop is not started again, for that would hide why it stopped; the line and ``on_exit``
    are what you act on. ``on_start(name, every_s)`` and ``on_exit(name, outcome, error)`` tell the same
    to whatever watches your loops (``error`` is ``None`` unless it raised); ``every_s`` is the loop's
    interval, which is what lets a watcher tell a loop that hangs. Neither can stop a loop by failing.
    """

    def __init__(self, *, enabled: bool, shutdown_timeout_s: float,
                 task_prefix: str = "cogno_sync.workers",
                 on_start: "Optional[Callable[[str, Optional[float]], Any]]" = None,
                 on_exit: "Optional[Callable[[str, str, Optional[BaseException]], Any]]" = None) -> None:
        self.enabled = enabled is True
        self.shutdown_timeout_s = seconds(shutdown_timeout_s, "shutdown_timeout_s")
        self.tasks: "list[asyncio.Task[Any]]" = []
        self.started: "list[str]" = []          # names, in the order of `tasks`
        self.skipped: "list[str]" = []
        self._prefix = task_prefix
        self._on_start = on_start
        self._on_exit = on_exit
        self._asked: "set[asyncio.Task[Any]]" = set()       # what `shutdown` cancelled

    def __call__(self, coro: "Coroutine[Any, Any, Any]", *, name: str,
                 every_s: "Optional[float]" = None) -> "Optional[asyncio.Task[Any]]":
        if not self.enabled:
            coro.close()            # an un-awaited coroutine warns later, from somewhere else
            self.skipped.append(name)
            return None
        task = asyncio.create_task(coro, name=f"{self._prefix}:{name}")
        self.tasks.append(task)
        self.started.append(name)
        if self._on_start is not None:
            with contextlib.suppress(Exception):
                self._on_start(name, every_s)
        task.add_done_callback(functools.partial(self._ended, name))
        return task

    def _ended(self, name: str, task: "asyncio.Task[Any]") -> None:
        if task.cancelled() and task in self._asked:
            return
        exc = None if task.cancelled() else task.exception()
        failed = isinstance(exc, BaseException)
        outcome = "cancelled" if task.cancelled() else "raised" if failed else "returned"
        log.error("event=worker_died name=%s outcome=%s error=%s", name, outcome,
                  type(exc).__name__ if failed else "CancelledError" if task.cancelled() else "-")
        if self._on_exit is not None:
            with contextlib.suppress(Exception):
                self._on_exit(name, outcome, exc)

    async def shutdown(self) -> None:
        """Cancel every task, the newest first, and wait at most ``shutdown_timeout_s`` for each. It always
        ends, and it raises no ``Exception``.

        Newest first, so that a monitor started last does not watch this shutdown end the loops it reads.
        A task that is still alive after its time is logged and LEFT, and the next one is cancelled. The
        wait is ``asyncio.wait``: ``wait_for`` waits for the cancellation to be OBEYED, so a task that
        swallows it would hold the shutdown for good."""
        for name, task in reversed(list(zip(self.started, self.tasks))):
            if not task.done():
                self._asked.add(task)
                task.cancel()
            done, _ = await asyncio.wait({task}, timeout=self.shutdown_timeout_s)
            if not done:
                log.warning("event=worker_shutdown_timeout name=%s", name)
            elif not task.cancelled() and (exc := task.exception()) is not None:
                log.warning("event=worker_shutdown_error name=%s error=%s", name, type(exc).__name__)


# ── the declaration ──────────────────────────────────────────────────────────────────────
@dataclass
class WorkerContext:
    """What a worker's ``run`` receives. A loop that looks at ``stop`` can end after the pass it is in;
    one that does not is cancelled. The ``repr`` leaves the connection string out."""

    name: str
    dsn: str = field(repr=False)
    stop: "asyncio.Event" = field(default_factory=asyncio.Event)


@dataclass(frozen=True)
class WorkerSpec:
    """One worker. ``singleton`` answers "what happens if two of these run at once":

    * ``True``: the pass has nothing it claims per unit (it sweeps a table, it calls a model over what is
      idle), so two do the work twice. One process runs it at a time, by the lock.
    * ``False``: the store hands each unit to one process only, by a claim that expires. Any number may
      run; a lock over it would undo that. Say it only after reading the claim in the store.

    ``beat_s`` is the time between two heartbeats, and between two checks of the lock.
    """

    name: str
    description: str
    run: "Callable[[WorkerContext], Coroutine[Any, Any, None]]"
    singleton: bool = True
    beat_s: float = 30.0

    def __post_init__(self) -> None:
        seconds(self.beat_s, "beat_s")


class WorkerNotFound(LookupError):
    """No module of that name declares a worker."""


class WorkerRegistry:
    """The workers of one package, read from its modules. ``not_workers`` are the modules beside them that
    are not workers; one whose name starts with ``_`` never is."""

    def __init__(self, package: str, *, not_workers: "Collection[str]" = ()) -> None:
        self.package = package
        self._skip = frozenset({not_workers} if isinstance(not_workers, str) else not_workers)

    def available(self) -> "list[str]":
        """The name of every worker module, sorted. Nothing but the package itself is imported."""
        path = importlib.import_module(self.package).__path__
        return sorted(m.name for m in pkgutil.iter_modules(path) if self._may_be(m.name))

    def _may_be(self, name: str) -> bool:
        return name.isidentifier() and not name.startswith("_") and name not in self._skip

    def load(self, name: str) -> WorkerSpec:
        """The declaration of one worker. The name comes from a command line and decides what is
        IMPORTED by a process that holds the database's credentials, so it is checked first: a plain
        identifier, of a module of this package."""
        spec, why = self._look(name)
        if spec is None:
            raise WorkerNotFound(why)
        return spec

    def _look(self, name: str) -> "tuple[Optional[WorkerSpec], str]":
        """The declaration, or why there is none, in words of ours: no text of an exception is read."""
        known = f"; known: {', '.join(self.available())}"
        if not self._may_be(name):
            return None, f"{name!r} is not a worker{known}"
        try:
            module = importlib.import_module(f"{self.package}.{name}")
        except ImportError:
            return None, f"{name!r} is not a worker{known}"
        spec = getattr(module, "WORKER", None)
        if not isinstance(spec, WorkerSpec):
            return None, f"{name!r} declares no WORKER{known}"
        if spec.name != name:
            # Started under one name, locked and beating under another: two identities, two runners.
            return None, f"module {name!r} declares WORKER.name={spec.name!r} — the two must match"
        return spec, ""

    def declared(self) -> "frozenset[str]":
        """The workers that LOAD. One that does not cannot be started either, so it is left out: to count
        it would hide the very loop it was meant to run."""
        names = set()
        for name in self.available():
            with contextlib.suppress(WorkerNotFound):
                names.add(self.load(name).name)
        return frozenset(names)

    def orphans(self, spawned: "Iterable[str]", *, elsewhere: "Collection[str]" = ()) -> "list[str]":
        """The names in ``spawned`` that no worker declares, sorted. ``elsewhere`` names the loops that can
        only live in the application, and are nobody's orphans."""
        return sorted(set(spawned) - self.declared() - set(elsewhere))


def report_orphaned_loops(spawn: TaskSpawner, registry: WorkerRegistry, *, setting: str,
                          elsewhere: "Collection[str]" = ()) -> "list[str]":
    """At start-up, when this process does NOT run its loops: warn about each one no worker can run
    either. Returns the names. ``setting`` is the name of your switch, for the line.

    It never raises, for a diagnosis must not be why an application does not start. If the workers could
    not be read, it says THAT, with every skipped loop: silence would read as "all covered"."""
    if spawn.enabled:
        return []
    try:
        missing = registry.orphans(spawn.skipped, elsewhere=elsewhere)
    except Exception as exc:  # noqa: BLE001 — see the docstring
        unverified = sorted(set(spawn.skipped))
        log.warning("event=inprocess_workers_orphan_check_failed setting=%s error=%s names=%s — any of "
                    "these may run in NO process", setting, type(exc).__name__, ",".join(unverified))
        return unverified
    if missing:
        log.warning("event=inprocess_workers_orphaned setting=%s names=%s — these loops run in NO "
                    "process: this one skipped them, and no worker declares them", setting,
                    ",".join(missing))
    return missing


# ── a process of its own ─────────────────────────────────────────────────────────────────
async def run_worker(spec: WorkerSpec, *, dsn: str, lock_namespace: str, stop_grace_s: float = 5.0,
                     probe_timeout_s: "Optional[float]" = None,
                     lock_lost_code: int = EXIT_LOCK_LOST) -> int:
    """Run one worker until it is told to stop, and return the exit code.

    A loop is meant to go on, so one that RETURNS before anybody asked it to stop has died like one that
    raised: ``event=worker_failed`` and :data:`EXIT_FAILED`, for the supervisor to start it again.

    ``lock_namespace`` is part of the lock's id, and has no default because two processes with different
    ones do not see each other: every process of a deployment, and every version of it, passes the same.

    On SIGTERM or SIGINT the loop has ``stop_grace_s`` seconds to end by itself, after the pass it is in,
    and is then cancelled; 0 cancels it at once. The lock is not checked in that time, so keep it short.
    When the lock is lost, the loop is always cancelled at once.
    ``probe_timeout_s`` is how long the check of the lock may take (the beat, by default): a connection
    that does not answer proves nothing. A database that does not even answer the request for the lock is
    said each time that passes (``event=worker_pass_stuck``), and the process goes on asking.

    The lock is given back only after the loop has ENDED. A loop that swallows its cancellation keeps this
    process, and the lock, until somebody kills it."""
    if not dsn:
        raise ValueError("a worker needs a connection string")
    grace = seconds(stop_grace_s, "stop_grace_s", zero_ok=True)
    probe = spec.beat_s if probe_timeout_s is None else seconds(probe_timeout_s, "probe_timeout_s")
    ctx = WorkerContext(name=spec.name, dsn=dsn)
    _install_signal_handlers(ctx)
    beat = Heartbeat(spec.name)
    alone = spec.singleton is not False
    async with contextlib.AsyncExitStack() as stack:
        with watched(spec.name, probe):
            lock = await stack.enter_async_context(
                singleton_lock(dsn, spec.name, enabled=alone, namespace=lock_namespace))
        if lock.held is not True:
            log.warning("event=worker_stand_down worker=%s lock_key=%s — cannot prove this process is the "
                        "only one; exiting", spec.name, lock.key)
            return EXIT_NOT_ALONE
        if ctx.stop.is_set():       # told to stop while it was asking for the lock
            return EXIT_STOPPED
        log.info("event=worker_started worker=%s pid=%d singleton=%s lock_key=%s beat_s=%s "
                 "description=%s", spec.name, os.getpid(), alone, lock.key if alone else "-", spec.beat_s,
                 spec.description)
        beat.write(passes=0, note="started")
        watch = asyncio.create_task(_supervise(ctx, spec, beat, lock, probe))
        body = asyncio.create_task(spec.run(ctx))
        try:
            await asyncio.wait({body, watch}, return_when=asyncio.FIRST_COMPLETED)
            if not body.done() and grace and _result(watch) is True:
                await asyncio.wait({body}, timeout=grace)
            for task in (body, watch):
                if task.done() and _result(task) is _FAILED:
                    log.error("event=worker_failed worker=%s error=%s outcome=%s", spec.name, _class_of(task),
                              "cancelled" if task.cancelled() else "raised")
                    return EXIT_FAILED
            if watch.done() and _result(watch) is False:
                return lock_lost_code
            if not ctx.stop.is_set():
                log.error("event=worker_failed worker=%s error=- outcome=returned — the loop ended and nobody "
                          "had asked it to", spec.name)
                return EXIT_FAILED
            return EXIT_STOPPED
        finally:
            # `stop` first: a wait that has just finished answers instead of being cancelled, and the
            # watch would then go on beating over a loop that is over.
            ctx.stop.set()
            for task in (body, watch):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            beat.clear()
            log.info("event=worker_stopped worker=%s pid=%d", spec.name, os.getpid())


_FAILED = object()


def _result(task: "asyncio.Task[Any]") -> Any:
    """What a finished task returned, or :data:`_FAILED` when it raised or was cancelled."""
    return _FAILED if task.cancelled() or task.exception() is not None else task.result()


def _class_of(task: "asyncio.Task[Any]") -> str:
    return "CancelledError" if task.cancelled() else type(task.exception()).__name__


async def _supervise(ctx: WorkerContext, spec: WorkerSpec, beat: Heartbeat, lock: Any,
                     probe_s: float) -> bool:
    """The heartbeat and the check of the lock, on one timer. ``True``: it was told to stop. ``False``: the
    lock is gone, or could not be shown to be there."""
    passes = 0
    while True:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(ctx.stop.wait(), timeout=spec.beat_s)
        if ctx.stop.is_set():
            return True
        passes += 1
        held = False
        with contextlib.suppress(asyncio.TimeoutError):
            held = await asyncio.wait_for(lock.still_held(), timeout=probe_s) is True
        if not held:
            log.error("event=worker_lock_lost worker=%s pid=%d — stopping rather than risk a second "
                      "runner", spec.name, os.getpid())
            return False
        beat.write(passes=passes, note="alive")


def _install_signal_handlers(ctx: WorkerContext) -> None:
    """SIGTERM and SIGINT set ``ctx.stop``, where the platform and the thread allow it."""
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError, RuntimeError, ValueError, AttributeError):
            loop.add_signal_handler(sig, ctx.stop.set)


def main(registry: WorkerRegistry, *, dsn_env: str, lock_namespace: str,
         argv: "Optional[list[str]]" = None, configure_logging: "Optional[Callable[[], Any]]" = None,
         note: str = "", stop_grace_s: float = 5.0, lock_lost_code: int = EXIT_LOCK_LOST) -> int:
    """The command line of a package of workers: ``<name>``, ``--list`` or ``--status``. Returns the exit
    code; a ``__main__.py`` passes it to ``sys.exit``.

    ``dsn_env`` is the NAME of the environment variable with the connection string, read here and only to
    run a worker. ``configure_logging`` is called first, so that a worker logs as the application does.
    ``note`` is one more line for the help."""
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("-h", "--help"):
        me = f"python -m {registry.package}"
        print(f"usage: {me} <name>\n       {me} --list\n       {me} --status\n\n"
              f"workers: {', '.join(registry.available()) or '(none)'}" + (f"\n\n{note}" if note else ""))
        return EXIT_STOPPED
    if args[0] == "--list":
        for name in registry.available():
            with contextlib.suppress(WorkerNotFound):
                spec = registry.load(name)
                print(f"{spec.name:20s} singleton={str(spec.singleton):5s} {spec.description}")
        return EXIT_STOPPED
    if args[0] == "--status":
        print(format_status(registry.available()))
        return EXIT_STOPPED
    if configure_logging is not None:
        configure_logging()
    found, why = registry._look(args[0])
    if found is None:
        print(why)
        return EXIT_USAGE
    dsn = os.environ.get(dsn_env, "").strip()
    if not dsn:
        raise SystemExit(f"{dsn_env} is not set")
    return asyncio.run(run_worker(found, dsn=dsn, lock_namespace=lock_namespace,
                                  stop_grace_s=stop_grace_s, lock_lost_code=lock_lost_code))


__all__ = ["EXIT_FAILED", "EXIT_LOCK_LOST", "EXIT_NOT_ALONE", "EXIT_STOPPED", "EXIT_USAGE", "TaskSpawner",
           "WorkerContext", "WorkerNotFound", "WorkerRegistry", "WorkerSpec", "inprocess_enabled", "main",
           "report_orphaned_loops", "run_worker", "seconds_or"]
