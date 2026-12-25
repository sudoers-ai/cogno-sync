"""The runner: loops inside an application, and one loop as a process that can prove it is alone."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
import signal
import sys
import textwrap
from collections import Counter
from types import SimpleNamespace

import pytest

import virtual_time
from cogno_sync.workers import heartbeat as hb
from cogno_sync.workers import runner
from cogno_sync.workers.runner import (TaskSpawner, WorkerContext, WorkerNotFound, WorkerRegistry, WorkerSpec,
                                       inprocess_enabled, main, report_orphaned_loops, run_worker, seconds_or)


@pytest.fixture(autouse=True)
def _state_dir(tmp_path, monkeypatch):
    monkeypatch.setenv(hb.STATE_DIR_ENV, str(tmp_path))


# ── settings ─────────────────────────────────────────────────────────────────────────────

def test_only_a_clear_no_stops_the_loops_and_a_typing_mistake_does_not():
    assert [inprocess_enabled(v) for v in ("0", " FALSE ", "no", "Off")] == [False] * 4
    assert [inprocess_enabled(v) for v in (None, "", "  ", "1", "fasle", "offf")] == [True] * 6


@pytest.mark.parametrize("text, value", [
    ("2.5", 2.5), ("0.5", 0.5), (" 7 ", 7.0), ("60", 60.0), ("60.1", 4.0), ("0", 4.0), ("-3", 4.0), ("nan", 4.0), ("inf", 4.0),
    ("1e308", 4.0), ("soon", 4.0), ("", 4.0), (None, 4.0),
])
def test_a_wait_that_must_end_is_never_zero_or_for_ever(text, value):
    assert seconds_or(text, 4.0, most=60) == value


# ── in the application ───────────────────────────────────────────────────────────────────

async def _forever():
    await asyncio.Event().wait()


async def test_a_spawner_that_is_off_starts_nothing_and_remembers_what_it_skipped(recwarn):
    for off in (False, None, 1, "true"):
        spawn = TaskSpawner(enabled=off, shutdown_timeout_s=1)
        assert spawn(_forever(), name="sweep") is None
        assert (spawn.enabled, spawn.skipped, spawn.started, spawn.tasks) == (False, ["sweep"], [], [])
        await spawn.shutdown()
    assert not [w for w in recwarn if "never awaited" in str(w.message)]


async def test_a_loop_that_ends_on_its_own_is_said_and_a_cancelled_one_is_not(caplog):
    heard = []

    async def breaks():
        raise KeyError("ana-id")

    async def returns():
        return None
    spawn = TaskSpawner(enabled=True, shutdown_timeout_s=1, task_prefix="app",
                        on_start=lambda name, every: heard.append((name, every)),
                        on_exit=lambda name, how, exc: heard.append((name, how, type(exc).__name__)))
    task = spawn(breaks(), name="a:b", every_s=5)
    spawn(returns(), name="short")
    spawn(_forever(), name="long")
    assert task.get_name() == "app:a:b" and spawn.started == ["a:b", "short", "long"]
    await asyncio.sleep(0.01)
    await spawn.shutdown()
    assert heard == [("a:b", 5), ("short", None), ("long", None),
                     ("a:b", "raised", "KeyError"), ("short", "returned", "NoneType")]
    died = [r for r in caplog.records if "event=worker_died" in r.message]
    assert [r.message for r in died] == ["event=worker_died name=a:b outcome=raised error=KeyError",
                                         "event=worker_died name=short outcome=returned error=-"]
    assert {r.levelno for r in died} == {logging.ERROR} and "ana-id" not in caplog.text
    assert "event=worker_shutdown_error name=a:b error=KeyError" in caplog.text
    assert not [r for r in caplog.records if r.name == "asyncio"], "the cancelled one was left in peace"


async def test_a_loop_cancelled_by_nobody_here_is_said_and_is_not_started_again(caplog):
    """A ``CancelledError`` that came out of what the loop awaited: it used to end with no line at all."""
    heard, runs = [], []

    async def cancels_itself():
        runs.append(1)
        await asyncio.sleep(0)
        raise asyncio.CancelledError()
    spawn = TaskSpawner(enabled=True, shutdown_timeout_s=1, on_exit=lambda *how: heard.append(how))
    spawn(cancels_itself(), name="queue")
    spawn(_forever(), name="other")
    await asyncio.sleep(0.01)
    said = "event=worker_died name=queue outcome=cancelled error=CancelledError"
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [(logging.ERROR, said)]
    assert heard == [("queue", "cancelled", None)] and runs == [1]
    await spawn.shutdown()
    assert len(caplog.records) == 1, "what the shutdown cancels is not said"


async def test_a_loop_that_had_just_ended_when_the_shutdown_came_is_still_said(caplog):
    async def cancels_itself():
        raise asyncio.CancelledError()
    spawn = TaskSpawner(enabled=True, shutdown_timeout_s=1)
    task = spawn(cancels_itself(), name="queue")
    await asyncio.sleep(0)
    assert task.done() and not caplog.records, "it has ended, and nobody has been told yet"
    await spawn.shutdown()
    assert "event=worker_died name=queue outcome=cancelled" in caplog.text


async def test_a_watcher_that_fails_does_not_stop_a_loop_from_starting():
    def broken(*args):
        raise RuntimeError()
    spawn = TaskSpawner(enabled=True, shutdown_timeout_s=1, on_start=broken, on_exit=broken)
    task = spawn(asyncio.sleep(0, result=7), name="x")
    assert await task == 7
    await spawn.shutdown()


async def test_the_shutdown_goes_newest_first_and_leaves_behind_what_does_not_end(caplog):
    order, release = [], asyncio.Event()

    async def loop(name):
        try:
            await _forever()
        except asyncio.CancelledError:
            order.append(name)
            if name == "stuck":
                await release.wait()
            raise
    spawn = TaskSpawner(enabled=True, shutdown_timeout_s=0.02)
    for name in ("first", "stuck", "last"):
        spawn(loop(name), name=name)
    await asyncio.sleep(0)
    await asyncio.wait_for(spawn.shutdown(), 2)
    assert order == ["last", "stuck", "first"] and [t.done() for t in spawn.tasks] == [True, False, True]
    assert "event=worker_shutdown_timeout name=stuck" in caplog.text
    release.set()
    await asyncio.sleep(0.01)


@pytest.mark.parametrize("bad", [0, -1, math.inf, math.nan, None], ids=repr)
def test_a_shutdown_with_no_bound_is_refused(bad):
    with pytest.raises(ValueError, match="shutdown_timeout_s"):
        TaskSpawner(enabled=True, shutdown_timeout_s=bad)


# ── the declaration ──────────────────────────────────────────────────────────────────────

PACKAGE = {
    "__init__": "",
    "sweep": "WORKER = WorkerSpec(name='sweep', description='sweeps', run=run)",
    "queue": "WORKER = WorkerSpec(name='queue', description='drains', run=run, singleton=False)",
    "liar": "WORKER = WorkerSpec(name='another', description='', run=run)",
    "hollow": "", "broken": "import a_module_nobody_has", "tools": "raise RuntimeError('imported')",
    "_private": "raise RuntimeError('imported')",
}


@pytest.fixture
def registry(tmp_path, monkeypatch):
    home = tmp_path / "somebodys_workers"
    home.mkdir()
    head = "from cogno_sync.workers.runner import WorkerSpec\nasync def run(ctx): return None\n"
    for name, body in PACKAGE.items():
        (home / f"{name}.py").write_text(head + textwrap.dedent(body))
    monkeypatch.syspath_prepend(str(tmp_path))
    yield WorkerRegistry("somebodys_workers", not_workers={"tools"})
    for name in [m for m in sys.modules if m.startswith("somebodys_workers")]:
        del sys.modules[name]


def test_the_workers_are_the_modules_of_the_package(registry):
    assert registry.available() == ["broken", "hollow", "liar", "queue", "sweep"]
    assert registry.load("sweep").description == "sweeps"
    assert registry.declared() == {"sweep", "queue"}, "one that does not load cannot be started"
    assert "tools" not in WorkerRegistry("somebodys_workers", not_workers="tools").available(), "one name"


@pytest.mark.parametrize("name, why", [
    ("tools", "'tools' is not a worker; known: broken, hollow, liar, queue, sweep"),
    ("_private", "is not a worker"), ("..os", "is not a worker"), ("os.path", "is not a worker"),
    ("", "is not a worker"), ("broken", "is not a worker"), ("nobody", "is not a worker"),
    ("hollow", "declares no WORKER"), ("liar", "the two must match"),
])
def test_only_a_worker_of_this_package_is_loaded(registry, name, why):
    """``tools`` and ``_private`` raise when imported, so this also shows they are not."""
    with pytest.raises(WorkerNotFound, match=why):
        registry.load(name)


@pytest.mark.parametrize("beat", [0, -1, math.inf, math.nan], ids=repr)
def test_a_beat_that_never_comes_is_refused(beat):
    with pytest.raises(ValueError, match="beat_s"):
        WorkerSpec("x", "", _forever, beat_s=beat)


def test_the_context_does_not_show_the_connection_string():
    assert "hunter2" not in repr(WorkerContext("sweep", "postgresql://u:hunter2@db/x"))


# ── the loops that would run nowhere ─────────────────────────────────────────────────────

def _skipping(*names):
    spawn = TaskSpawner(enabled=False, shutdown_timeout_s=1)
    spawn.skipped.extend(names)
    return spawn


def test_a_skipped_loop_no_worker_declares_is_named_at_start_up(registry, caplog):
    spawn = _skipping("sweep", "ghost", "chat_only", "broken", "ghost")
    assert report_orphaned_loops(spawn, registry, setting="RUN_LOOPS", elsewhere={"chat_only"}) == ["broken", "ghost"]
    assert "event=inprocess_workers_orphaned setting=RUN_LOOPS names=broken,ghost" in caplog.text
    caplog.clear()
    assert report_orphaned_loops(_skipping("sweep"), registry, setting="RUN_LOOPS") == []
    assert report_orphaned_loops(TaskSpawner(enabled=True, shutdown_timeout_s=1), None, setting="") == []
    assert not caplog.records


def test_when_the_workers_cannot_be_read_it_says_so_and_does_not_raise(caplog):
    unreadable = WorkerRegistry("a_package_nobody_has")
    assert report_orphaned_loops(_skipping("b", "a", "a"), unreadable, setting="RUN_LOOPS") == ["a", "b"]
    assert "event=inprocess_workers_orphan_check_failed setting=RUN_LOOPS error=ModuleNotFoundError names=a,b" \
        in caplog.text


# ── a process of its own ─────────────────────────────────────────────────────────────────

class Lock:
    key = 42

    def __init__(self, held=True, answers=()):
        self.held, self.answers, self.freed, self.asked, self.checks = held, list(answers), False, None, 0

    async def still_held(self):
        self.checks += 1
        answer = self.answers.pop(0) if self.answers else True
        if isinstance(answer, BaseException):
            raise answer
        return await answer() if callable(answer) else answer


@pytest.fixture
def lock(monkeypatch):
    the = Lock()

    @contextlib.asynccontextmanager
    async def taken(dsn, name, *, enabled, namespace):
        the.asked = (dsn, name, enabled, namespace)
        try:
            yield the
        finally:
            the.freed = True
    monkeypatch.setattr(runner, "singleton_lock", taken)
    return the


def spec(run, **over) -> WorkerSpec:
    return WorkerSpec(**{**dict(name="sweep", description="sweeps", run=run, beat_s=0.01), **over})


async def start(run, *, spec_over=None, **over):
    return await asyncio.wait_for(run_worker(spec(run, **(spec_over or {})),
                                             **{**dict(dsn="db", lock_namespace="acme:"), **over}), 5)


@pytest.mark.parametrize("held", [False, None, 1], ids=repr)
async def test_a_process_that_cannot_prove_it_is_alone_does_not_run_the_loop(lock, held, caplog):
    lock.held, ran = held, []

    async def run(ctx):
        ran.append(ctx)
    assert await start(run) == runner.EXIT_NOT_ALONE == 3
    assert ran == [] and hb.read_heartbeat("sweep") is None
    assert "event=worker_stand_down worker=sweep lock_key=42" in caplog.text


async def test_nor_when_the_database_does_not_answer():
    """The real lock, with nothing listening: the proof fails, and so does the start."""
    ran = []

    async def run(ctx):
        ran.append(ctx)
    assert await start(run, dsn="host=127.0.0.1 port=1 connect_timeout=1") == 3 and ran == []


def test_a_database_that_does_not_even_answer_for_the_lock_is_said(monkeypatch, caplog):
    @contextlib.asynccontextmanager
    async def mute(dsn, name, **kw):
        await asyncio.sleep(3601)
        yield Lock(held=False)
    monkeypatch.setattr(runner, "singleton_lock", mute)
    assert virtual_time.run(run_worker(spec(_forever, beat_s=30), dsn="db", lock_namespace="acme:")) == 3
    assert caplog.text.count("event=worker_pass_stuck name=sweep") == 120


@pytest.mark.parametrize("singleton, asked", [(True, True), (False, False), (None, True), (0, True)], ids=repr)
async def test_only_the_literal_false_runs_without_the_lock(lock, singleton, asked):
    async def run(ctx):
        assert (ctx.name, ctx.dsn) == ("sweep", "db") and not lock.freed
        ctx.stop.set()
    assert await start(run, spec_over={"singleton": singleton}) == 0
    assert lock.asked == ("db", "sweep", asked, "acme:")


async def test_the_loop_runs_beats_and_leaves_nothing_behind(lock, caplog):
    caplog.set_level(logging.INFO)
    beats = []

    async def run(ctx):
        while len(beats) < 3:
            beats.append(hb.read_heartbeat("sweep")["passes"])
            await asyncio.sleep(0.015)
        ctx.stop.set()
    assert await start(run) == 0
    assert beats == sorted(beats) and beats[0] == 0 < beats[-1]
    assert hb.read_heartbeat("sweep") is None and lock.freed
    assert "event=worker_started worker=sweep" in caplog.text and "event=worker_stopped" in caplog.text


async def test_the_lock_is_checked_once_a_beat_and_each_beat_is_one_pass(lock, monkeypatch):
    written = []
    monkeypatch.setattr(runner.Heartbeat, "write", lambda self, *, passes, note: written.append(passes))
    assert await start(lambda ctx: asyncio.sleep(0.2), spec_over={"beat_s": 0.05}) == 1, "it only returned"
    assert written == list(range(len(written))) and 1 <= lock.checks <= 4


@pytest.mark.parametrize("exc", [KeyError("ana-id"), asyncio.CancelledError()], ids=["raised", "cancelled"])
async def test_a_loop_that_raises_exits_one(lock, exc, caplog):
    async def run(ctx):
        raise exc
    assert await start(run) == runner.EXIT_FAILED == 1
    assert f"event=worker_failed worker=sweep error={type(exc).__name__}" in caplog.text
    assert "ana-id" not in caplog.text and lock.freed


async def test_a_loop_that_only_returns_has_died_too(lock, caplog):
    """Nobody asked it to end, and nothing runs it any more: 0 would tell the supervisor that all is well."""
    async def run(ctx):
        return None
    assert await start(run) == runner.EXIT_FAILED
    assert "event=worker_failed worker=sweep error=- outcome=returned" in caplog.text and lock.freed


def test_no_loop_ends_in_silence_whatever_ends_it(lock, caplog):
    """The property over 300 seeded runs: a worker exits 0 only when it was ASKED to stop, and every other
    end has an ERROR line and a code that a supervisor starts again."""
    ends = Counter()
    for seed in range(300):
        r = random.Random(seed)
        how, after = r.choice(["returns", "raises", "cancels itself", "goes on"]), r.uniform(0, 30)
        asked = r.choice([None, r.uniform(0, 30)])
        answers = [r.random() > 0.1 for _ in range(4)]
        lock.answers = list(answers)

        async def one():
            stopped = []

            async def run(ctx):
                if asked is not None:
                    asyncio.get_running_loop().call_later(
                        asked, lambda: (stopped.append(len(errors())), ctx.stop.set()))
                await asyncio.sleep(after)
                if how == "raises":
                    raise KeyError()
                if how == "cancels itself":
                    raise asyncio.CancelledError()
                if how == "goes on":
                    await _forever()
            work = asyncio.ensure_future(run_worker(
                spec(run, beat_s=r.uniform(1, 9)), dsn="db", lock_namespace="acme:", stop_grace_s=r.choice([0, 3])))
            done, _ = await asyncio.wait({work}, timeout=200)
            return (work.result() if done else None), stopped

        def errors():
            return [m for m in caplog.records if m.levelno >= logging.ERROR]
        caplog.clear()
        code, stopped = virtual_time.run(one())
        ends[code] += 1
        if code is None:
            assert how == "goes on" and asked is None and all(answers), seed
        elif code == 0:
            assert stopped == [0] and not errors(), seed
        else:
            assert code in (runner.EXIT_FAILED, runner.EXIT_LOCK_LOST) and len(errors()) == 1, seed
    assert min(ends[c] for c in (0, 1, 4)) > 20, ends


async def _never():
    await asyncio.Event().wait()


@pytest.mark.parametrize("answer", [False, None, 1, _never], ids=["no", "none", "one", "hangs"])
async def test_when_the_proof_does_not_come_the_loop_is_cut_at_once(lock, answer, caplog):
    lock.answers, ended = [True, answer], []

    async def run(ctx):
        try:
            await _forever()
        finally:
            ended.append((ctx.stop.is_set(), lock.freed))
    assert await start(run, stop_grace_s=60) == runner.EXIT_LOCK_LOST == 4
    assert ended == [(True, False)], "the lock is given back only after the loop has ended"
    assert "event=worker_lock_lost worker=sweep" in caplog.text


async def test_a_check_that_breaks_stops_the_worker_too(lock):
    lock.answers = [RuntimeError()]
    assert await start(lambda ctx: _forever()) == 1


async def test_the_code_of_a_lost_lock_and_the_time_of_a_check_can_be_chosen(lock):
    lock.answers = [False]
    assert await start(lambda ctx: _forever(), lock_lost_code=0) == 0

    async def slow():
        await asyncio.sleep(0.05)
        return True
    lock.answers = [slow]

    async def run(ctx):
        await asyncio.sleep(0.1)
        ctx.stop.set()
    assert await start(run, probe_timeout_s=1.0) == 0
    lock.answers = [slow]
    assert await start(run) == 4, "by default a check has the time of one beat"


async def test_told_to_stop_the_loop_finishes_the_pass_it_is_in(lock):
    done = []

    async def run(ctx):
        signal.raise_signal(signal.SIGTERM)
        await ctx.stop.wait()
        await asyncio.sleep(0.03)
        done.append("pass")
    assert await start(run) == 0 and done == ["pass"]
    done.clear()
    assert await start(run, stop_grace_s=0) == 0 and done == []


async def test_a_loop_that_ignores_the_stop_is_cancelled_when_its_time_ends(lock):
    ended = []

    async def run(ctx):
        ctx.stop.set()
        try:
            await _forever()
        finally:
            ended.append(True)
    assert await start(run, stop_grace_s=0.02) == 0 and ended == [True]


async def test_a_loop_that_breaks_while_it_stops_is_still_a_failure(lock):
    async def run(ctx):
        ctx.stop.set()
        await asyncio.sleep(0.01)
        raise KeyError()
    assert await start(run) == 1


async def test_told_to_stop_before_the_lock_came_it_never_starts(lock, monkeypatch):
    monkeypatch.setattr(runner, "_install_signal_handlers", lambda ctx: ctx.stop.set())
    ran = []

    async def run(ctx):
        ran.append(ctx)
    assert await start(run) == 0 and ran == []


async def test_the_process_ends_when_the_loop_ends_in_the_middle_of_a_check(lock):
    """The cancellation of the check may be lost (a wait that has just finished answers instead), and the
    process would then beat for ever over a loop that is over."""
    for _ in range(20):
        checking, answered = asyncio.Event(), asyncio.Event()

        async def check():
            checking.set()
            await answered.wait()
            return True

        async def run(ctx):
            await checking.wait()
            answered.set()
        lock.answers = [check]
        assert await start(run, probe_timeout_s=5) == 1


@pytest.mark.parametrize("over", [{"dsn": ""}, {"stop_grace_s": math.inf}, {"probe_timeout_s": 0}], ids=repr)
async def test_a_setting_that_cannot_be_read_does_not_start_it(lock, over):
    with pytest.raises(ValueError):
        await start(lambda ctx: _forever(), **over)
    assert lock.asked is None


async def test_the_namespace_has_no_default():
    with pytest.raises(TypeError, match="lock_namespace"):
        await run_worker(spec(_forever), dsn="db")


# ── the command line ─────────────────────────────────────────────────────────────────────

def test_the_help_the_list_and_the_status_need_no_database(registry, capsys, monkeypatch):
    monkeypatch.delenv("SOME_DSN", raising=False)
    kw = dict(dsn_env="SOME_DSN", lock_namespace="acme:", note="See the runbook.")
    for argv in ([], ["-h"], ["--help"]):
        assert main(registry, argv=argv, **kw) == 0
        out = capsys.readouterr().out
        assert "usage: python -m somebodys_workers <name>" in out and "workers: broken, hollow" in out
        assert out.endswith("See the runbook.\n")
    assert main(registry, argv=["-h"], dsn_env="SOME_DSN", lock_namespace="acme:") == 0
    assert capsys.readouterr().out.splitlines()[-1].startswith("workers: broken")
    assert main(registry, argv=["--list"], **kw) == 0
    assert capsys.readouterr().out.splitlines() == ["queue                singleton=False drains",
                                                    "sweep                singleton=True  sweeps"]
    hb.Heartbeat("sweep").write(passes=3)
    assert main(registry, argv=["--status"], **kw) == 0
    assert "sweep                pid=" in capsys.readouterr().out


def test_an_unknown_worker_is_two_and_no_database_is_said_by_name(registry, capsys, monkeypatch):
    order = []
    kw = dict(dsn_env="SOME_DSN", lock_namespace="acme:", configure_logging=lambda: order.append("logging"))
    assert main(registry, argv=["nobody"], **kw) == runner.EXIT_USAGE == 2
    assert "'nobody' is not a worker" in capsys.readouterr().out and order == ["logging"]
    monkeypatch.setenv("SOME_DSN", "  ")
    with pytest.raises(SystemExit, match="SOME_DSN is not set"):
        main(registry, argv=["sweep"], **kw)


def test_what_a_broken_worker_says_never_carries_the_text_of_its_import_error(registry, capsys, caplog, tmp_path):
    (tmp_path / "somebodys_workers" / "broken.py").write_text("raise ImportError('password=hunter2')")
    assert main(registry, argv=["broken"], dsn_env="SOME_DSN", lock_namespace="acme:") == runner.EXIT_USAGE
    assert "'broken' is not a worker" in capsys.readouterr().out
    with pytest.raises(WorkerNotFound) as err:
        registry.load("broken")
    assert "hunter2" not in str(err.value) + caplog.text


def test_the_command_runs_the_worker_and_returns_its_code(registry, monkeypatch):
    seen = SimpleNamespace(kw=None)

    async def run(the_spec, **kw):
        seen.kw = (the_spec.name, kw)
        return 3
    monkeypatch.setattr(runner, "run_worker", run)
    monkeypatch.setenv("SOME_DSN", " db ")
    monkeypatch.setattr(sys, "argv", ["x", "queue"])
    assert main(registry, dsn_env="SOME_DSN", lock_namespace="acme:", stop_grace_s=2, lock_lost_code=0) == 3
    assert seen.kw == ("queue", {"dsn": "db", "lock_namespace": "acme:", "stop_grace_s": 2, "lock_lost_code": 0})
