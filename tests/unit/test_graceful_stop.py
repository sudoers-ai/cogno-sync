"""The drain and the count together, from the side of whoever stops the process: the supervisor of
`examples/graceful_stop.py` waits for the turns that are running, gives up at its deadline, keeps its
request in place until the process is gone, and leaves the count true and no request behind if it is
interrupted. Every wait runs on a clock the test moves."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from cogno_sync.drain import Drain, health_fields, process_is, process_start
from cogno_sync.inflight import InflightTurns

_EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "graceful_stop.py"
_spec = importlib.util.spec_from_file_location("graceful_stop_example", _EXAMPLE)
assert _spec is not None and _spec.loader is not None
example = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(example)


class Clock:
    """`sleep` moves the clock at once and lets the other tasks run; `at` schedules what happens
    when the clock reaches an instant."""

    def __init__(self) -> None:
        self.t = 0.0
        self.slept: "list[float]" = []
        self.plan: "list[tuple[float, object]]" = []

    def __call__(self) -> float:
        return self.t

    def at(self, instant: float, action) -> None:
        self.plan.append((instant, action))

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.t += seconds
        for item in [p for p in self.plan if p[0] <= self.t]:
            self.plan.remove(item)
            item[1]()  # type: ignore[operator]
        await _settle()


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def _hold(turns: InflightTurns) -> "tuple[asyncio.Task, asyncio.Event]":
    gate = asyncio.Event()

    async def run() -> None:
        with turns.turn():
            await gate.wait()

    task = asyncio.create_task(run())
    await _settle()
    return task, gate


def _wait(turns, clock, deadline_s):
    return example.wait_until_calm(turns.health, deadline_s=deadline_s, poll_s=1.0, clock=clock,
                                   sleep=clock.sleep)


async def test_an_idle_process_is_calm_at_once():
    clock = Clock()
    assert await _wait(InflightTurns(clock), clock, 180) == "calm"
    assert clock.slept == []


async def test_it_waits_for_every_turn_and_no_longer():
    clock = Clock()
    turns = InflightTurns(clock)
    first, open_first = await _hold(turns)
    second, open_second = await _hold(turns)
    clock.at(2, open_first.set)
    clock.at(5, open_second.set)
    assert await _wait(turns, clock, 180) == "calm"
    assert clock.t == 5.0, "calm before the last turn ended, or long after"
    await asyncio.gather(first, second)


async def test_it_gives_up_at_its_deadline_and_the_turn_still_counts():
    clock = Clock()
    turns = InflightTurns(clock)
    task, gate = await _hold(turns)
    assert await _wait(turns, clock, 10.5) == "deadline"
    assert clock.t == 10.5 and clock.slept[-1] == 0.5, "it never sleeps past its deadline"
    assert turns.health() == {"inflight": 1, "inflight_oldest_s": 10.5}
    gate.set()
    await task
    assert turns.count == 0


async def test_a_turn_that_ends_on_the_deadline_is_calm():
    clock = Clock()
    turns = InflightTurns(clock)
    task, gate = await _hold(turns)
    clock.at(3, gate.set)
    assert await _wait(turns, clock, 3) == "calm"
    await task


async def test_nobody_counting_is_not_calm():
    clock = Clock()
    result = await example.wait_until_calm(lambda: {"inflight": None}, deadline_s=9, clock=clock,
                                           sleep=clock.sleep)
    assert result == "unknown" and clock.slept == []


async def test_a_cancelled_wait_leaves_the_count_true():
    """The supervisor is interrupted while it waits. The turn it waited for is not touched: it still
    counts, and it leaves the count when it ends."""
    turns = InflightTurns()
    task, gate = await _hold(turns)
    waiting = asyncio.create_task(example.wait_until_calm(
        turns.health, deadline_s=1e6, sleep=lambda _s: asyncio.Event().wait()))
    await _settle()
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(waiting, 5)
    assert turns.count == 1 and not task.done()
    gate.set()
    await asyncio.wait_for(task, 5)
    assert turns.count == 0


@pytest.mark.parametrize("ends", ["cancelled", "raises"])
async def test_a_turn_that_dies_during_the_wait_does_not_hold_it(ends):
    clock = Clock()
    turns = InflightTurns(clock)
    gate = asyncio.Event()

    async def run() -> None:
        with turns.carried(turns.begin()):
            with turns.turn():
                await gate.wait()
                raise RuntimeError("boom")

    task = asyncio.create_task(run())
    await _settle()
    clock.at(4, task.cancel if ends == "cancelled" else gate.set)
    assert await _wait(turns, clock, 180) == "calm"
    assert clock.t == 4.0
    with pytest.raises(asyncio.CancelledError if ends == "cancelled" else RuntimeError):
        await task


async def test_a_drain_refuses_the_new_ones_and_lets_the_running_one_finish(tmp_path):
    """The request file the example writes is the one the library reads."""
    clock = Clock()
    turns = InflightTurns(clock)
    drain = Drain(path=tmp_path / "drain.request", refuse={"redelivers"})
    task, gate = await _hold(turns)
    accepted = []

    def deliver(channel: str) -> int:
        if drain.refuses(channel):
            return 503
        accepted.append(turns.begin())
        return 202

    example.write_request(drain.path, os.getpid())
    assert health_fields(drain) == {"draining": True}
    assert drain.clear_stale_request().state == "alive", "the writer is this process, and it lives"
    assert (deliver("redelivers"), deliver("sends_once")) == (503, 202)
    assert turns.count == 2, "accepted during the drain, so the stop waits for it too"

    clock.at(3, gate.set)
    clock.at(6, lambda: turns.end(accepted[0]))
    assert await _wait(turns, clock, 180) == "calm"
    assert clock.t == 6.0
    await task


# ── the request, from the first step to the last ─────────────────────────────────────────

async def test_the_request_stays_until_the_process_is_gone(tmp_path):
    """Taken back before the signal, it leaves an instant in which a delivery is accepted by a process
    that is about to be stopped."""
    drain = Drain(path=tmp_path / "drain.request", refuse={"redelivers"})
    turns, seen = InflightTurns(), []

    def step(name: str) -> None:
        seen.append((name, drain.refuses("redelivers")))

    def health() -> dict:
        step("health")
        return {**turns.health(), **drain.health()}

    async def exited() -> None:
        step("exiting")
        await _settle()
        step("gone")

    ended = await example.stop(os.getpid(), drain.path, health, terminate=lambda: step("signal"),
                               exited=exited, deadline_s=9)
    assert ended == "calm"
    assert seen == [("health", True), ("health", True), ("signal", True), ("exiting", True),
                    ("gone", True)]
    assert not drain.path.exists() and not drain.draining


@pytest.mark.parametrize("when", ["waiting", "signalling", "exiting"])
async def test_an_interrupted_stop_takes_its_request_back(tmp_path, when):
    """Whatever stops the supervisor, the process must not go on refusing deliveries."""
    drain = Drain(path=tmp_path / "drain.request", refuse={"redelivers"})
    turns = InflightTurns()
    if when == "waiting":
        turns.begin()

    def terminate() -> None:
        if when == "signalling":
            raise PermissionError("not ours to signal")

    stopping = asyncio.create_task(example.stop(
        os.getpid(), drain.path, lambda: {**turns.health(), **drain.health()}, terminate=terminate,
        exited=lambda: asyncio.Event().wait(), deadline_s=1e6, poll_s=1e6))
    await _settle()
    if when == "signalling":
        assert stopping.done()
    else:
        assert drain.draining and not stopping.done()
        stopping.cancel()
    with pytest.raises(PermissionError if when == "signalling" else asyncio.CancelledError):
        await asyncio.wait_for(stopping, 5)
    assert not drain.path.exists() and not drain.draining


async def test_a_second_supervisor_is_refused_and_leaves_the_request_of_the_first(tmp_path):
    drain = Drain(path=tmp_path / "drain.request", refuse={"redelivers"})
    turns = InflightTurns()
    running = turns.begin()
    signalled: "list[str]" = []

    def stop(name: str):
        async def exited() -> None: ...

        return example.stop(os.getpid(), drain.path, lambda: {**turns.health(), **drain.health()},
                            terminate=lambda: signalled.append(name), exited=exited, deadline_s=1e6,
                            poll_s=0.001)

    first = asyncio.create_task(stop("first"))
    await _settle()
    written = drain.path.stat().st_ino
    second = asyncio.create_task(stop("second"))
    await _settle()
    assert second.done() and "another supervisor" in str(second.exception())
    assert drain.draining and drain.path.stat().st_ino == written and not first.done()
    turns.end(running)
    assert await asyncio.wait_for(first, 5) == "calm"
    assert signalled == ["first"] and not drain.path.exists()
    assert await asyncio.wait_for(stop("third"), 5) == "calm", "the lock outlived its supervisor"


_SUPERVISOR = """
import asyncio, importlib.util, sys
from pathlib import Path

spec = importlib.util.spec_from_file_location("graceful_stop_example", sys.argv[1])
example = importlib.util.module_from_spec(spec)
spec.loader.exec_module(example)

def health():
    print("reading", flush=True)
    return {"inflight": 1, "draining": True}

asyncio.run(example.stop(int(sys.argv[3]), Path(sys.argv[2]), health, terminate=lambda: None,
                         exited=lambda: asyncio.sleep(60), deadline_s=60, poll_s=60))
"""


@pytest.mark.skipif(not os.path.isdir("/proc/self"), reason="needs a real /proc")
@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGHUP, signal.SIGKILL],
                         ids=["SIGTERM", "SIGHUP", "SIGKILL"])
def test_a_real_supervisor_that_is_signalled_takes_its_request_back(tmp_path, number):
    """Only a SIGKILL leaves the request, and then the process undoes it. The lock is free after any."""
    drain = Drain(path=tmp_path / "drain.request")
    child = subprocess.Popen([sys.executable, "-c", _SUPERVISOR, str(_EXAMPLE), str(drain.path),
                              str(os.getpid())], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        assert child.stdout is not None and child.stdout.readline() == b"reading\n"
        assert drain.draining
        with pytest.raises(RuntimeError, match="another supervisor"):
            with example.only_supervisor(drain.path):
                pass
        child.send_signal(number)
        assert child.wait(timeout=10) != 0
    finally:
        child.kill()
        child.wait(timeout=10)
        child.stdout.close()  # type: ignore[union-attr]
    assert drain.draining == (number == signal.SIGKILL)
    assert drain.clear_stale_request().state == ("cleared" if number == signal.SIGKILL else "absent")
    with example.only_supervisor(drain.path):
        pass


async def test_the_signals_have_their_own_handlers_back_after_a_stop(tmp_path):
    def mine(number, frame) -> None: ...

    def health() -> dict:
        assert signal.getsignal(signal.SIGTERM) is not mine
        return {"inflight": 0, "draining": True}

    async def exited() -> None: ...

    before = signal.signal(signal.SIGTERM, mine)
    try:
        await example.stop(os.getpid(), tmp_path / "drain.request", health, terminate=lambda: None,
                           exited=exited, deadline_s=1)
        assert signal.getsignal(signal.SIGTERM) is mine
    finally:
        signal.signal(signal.SIGTERM, before)


async def test_a_signal_that_was_ignored_stays_ignored(tmp_path):
    """`nohup` is there so that a stop survives the terminal it was typed in."""
    readings = iter([1, 1, 1, 0])

    def health() -> dict:
        os.kill(os.getpid(), signal.SIGHUP)
        return {"inflight": next(readings, 0), "draining": True}

    async def exited() -> None: ...

    before = signal.signal(signal.SIGHUP, signal.SIG_IGN)
    try:
        stopping = asyncio.create_task(example.stop(
            os.getpid(), tmp_path / "drain.request", health, terminate=lambda: None, exited=exited,
            deadline_s=5, poll_s=0.001))
        await asyncio.wait([stopping], timeout=5)
        assert not stopping.cancelled() and stopping.result() == "calm"
        assert signal.getsignal(signal.SIGHUP) == signal.SIG_IGN
    finally:
        signal.signal(signal.SIGHUP, before)


async def test_a_stop_nobody_heard_says_so(tmp_path, capsys):
    async def exited() -> None: ...

    args = dict(terminate=lambda: None, exited=exited, deadline_s=1)
    await example.stop(os.getpid(), tmp_path / "r", lambda: {"inflight": 0, "draining": False}, **args)
    assert "not heard" in capsys.readouterr().out
    await example.stop(os.getpid(), tmp_path / "r", lambda: {"inflight": 0, "draining": True}, **args)
    assert "not heard" not in capsys.readouterr().out


def test_the_request_is_written_beside_a_link_and_never_through_it(tmp_path):
    precious, path = tmp_path / "precious", tmp_path / "drain.request"
    precious.write_text("keep me", encoding="utf-8")
    path.symlink_to(precious)
    example.write_request(path, os.getpid())
    assert precious.read_text(encoding="utf-8") == "keep me"
    assert not path.is_symlink() and Drain(path=path).draining
    assert path.stat().st_mode & 0o777 == 0o644, "a process of another user has to read it"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["drain.request", "precious"]


def test_a_request_that_cannot_be_written_leaves_what_was_there(tmp_path, monkeypatch):
    """A process that reads half a request reads that nobody is stopping it."""
    path = tmp_path / "drain.request"
    path.write_text("the one before", encoding="utf-8")

    def no_space(src, dst):
        assert path.read_text(encoding="utf-8") == "the one before", "written in place"
        raise OSError("no space left")

    monkeypatch.setattr(example, "replace", no_space)
    with pytest.raises(OSError):
        example.write_request(path, os.getpid())
    assert [p.name for p in tmp_path.iterdir()] == ["drain.request"]
    assert path.read_text(encoding="utf-8") == "the one before"


@pytest.mark.skipif(not os.path.isdir("/proc/self"), reason="needs a real /proc")
async def test_a_real_process_is_signalled_and_gone_before_the_request_is(tmp_path):
    child = subprocess.Popen([sys.executable, "-c", "input()"], stdin=subprocess.PIPE)
    path, born = tmp_path / "drain.request", process_start(child.pid)

    async def exited() -> None:
        while process_is(child.pid, born):
            assert path.exists()
            await asyncio.sleep(0.01)

    try:
        ended = await asyncio.wait_for(example.stop(
            child.pid, path, lambda: {"inflight": 0, "draining": True},
            terminate=lambda: os.kill(child.pid, signal.SIGTERM), exited=exited, deadline_s=5), 20)
        assert ended == "calm" and not path.exists()
        assert child.wait(timeout=10) == -signal.SIGTERM
    finally:
        child.kill()
        child.wait(timeout=10)
        child.stdin.close()  # type: ignore[union-attr]


async def test_the_example_runs(capsys):
    await example.main()
    lines = dict(line.split(":", 1) for line in capsys.readouterr().out.splitlines())
    assert "'draining': True} | refuses: True" in lines["signal"]
    assert lines["the wait ended"].strip() == "calm" and "'draining': False" in lines["after"]
