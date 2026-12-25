"""The drain mode decides when a process stops taking work, so the ways it can be wrong are the
expensive ones: a new process that drains itself on a file left behind, a channel refused that never
sends again, a stop in progress undone half way."""

from __future__ import annotations

import logging
import os
import subprocess
import sys

import pytest

from cogno_sync import drain as mod
from cogno_sync.drain import (
    DEFAULT_RETRY_AFTER_S,
    DRAINING_KEY,
    Drain,
    StaleRequest,
    health_fields,
    parse_channels,
    parse_retry_after,
    process_is,
    process_start,
)

ME = os.getpid()


@pytest.fixture
def request_file(tmp_path):
    return tmp_path / "drain.request"


@pytest.fixture
def proc(tmp_path, monkeypatch):
    """A `/proc` of the test's own: `proc(pid, start, …)` writes one process into it, and the PIDs
    in it are the ones that exist."""
    root = tmp_path / "proc"
    root.mkdir()
    monkeypatch.setattr(mod, "_PROC", root)
    alive: "set[int]" = set()

    def kill(pid: int, sig: int) -> None:
        assert sig == 0, "a probe must never send a signal"
        if pid not in alive:
            raise ProcessLookupError

    monkeypatch.setattr(mod.os, "kill", kill)

    def add(pid: int, start: "int | str", *, name: str = "app", state: str = "S") -> None:
        alive.add(pid)
        (root / str(pid)).mkdir(exist_ok=True)
        before = " ".join(["0"] * 18)
        (root / str(pid) / "stat").write_text(f"{pid} ({name}) {state} {before} {start} 4096 7\n")

    add.kill = alive.discard  # type: ignore[attr-defined]
    add.root = root           # type: ignore[attr-defined]
    return add


# ── the settings ─────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("raw, expected", [
    (None, {"chat_a"}),
    ("", set()), ("  ", set()), (" , ,", set()),
    (" Chat_B, chat_c ,", {"chat_b", "chat_c"}),
])
def test_the_channel_list(raw, expected):
    """An empty text says "refuse nobody"; only an absent one takes the default."""
    assert parse_channels(raw, default=("chat_a",)) == frozenset(expected)


def test_with_no_default_nobody_is_refused():
    assert parse_channels(None) == frozenset()


def test_the_default_list_is_read_like_the_setting():
    assert parse_channels(None, default=[" Chat_A", ""]) == frozenset({"chat_a"})


@pytest.mark.parametrize("raw, expected", [
    (None, 30), ("", 30), ("0", 30), ("-1", 30), ("abc", 30), ("2.5", 30), ("inf", 30), ("²", 30),
    ("45", 45), (" 45 ", 45), pytest.param("9" * 5000, 30, id="too long"),
])
def test_the_retry_after(raw, expected):
    assert parse_retry_after(raw) == expected
    assert DEFAULT_RETRY_AFTER_S == 30


def test_the_retry_after_default_is_the_callers():
    assert parse_retry_after("x", default=7) == 7


# ── who is refused ───────────────────────────────────────────────────────────────────────

def test_only_a_listed_channel_is_refused_and_only_while_draining(request_file):
    drain = Drain(path=request_file, refuse={"redelivers"}, retry_after=12)
    assert not drain.refuses("redelivers"), "not draining"
    drain.set(True)
    assert drain.refuses("redelivers") and drain.refuses(" Redelivers ")
    assert not drain.refuses("sends_once"), "a refusal there is a lost message"
    assert not drain.refuses("") and not drain.refuses(None)  # type: ignore[arg-type]
    assert drain.retry_after == 12
    drain.set(False)
    assert not drain.refuses("redelivers")


@pytest.mark.parametrize("listed", ["Chat_A", " CHAT_A ", "chat_a"])
def test_the_case_of_a_channel_does_not_matter_on_either_side(request_file, listed):
    """A list that matches nobody fails in silence: the drain accepts everything and only waits."""
    drain = Drain(path=request_file, refuse=[listed])
    drain.set(True)
    assert drain.refuses("chat_a") and drain.refuses("Chat_A ") and not drain.refuses("chat_b")


def test_without_a_list_the_mode_only_waits(request_file):
    drain = Drain(path=str(request_file))
    drain.set(True)
    assert drain.draining and not drain.refuses("redelivers")


def test_the_switch_dies_with_the_instance(request_file):
    old = Drain(path=request_file)
    old.set(True)
    assert old.draining and not request_file.exists()
    assert not Drain(path=request_file).draining


def test_the_health_field(request_file):
    drain = Drain(path=request_file)
    assert health_fields(drain) == {DRAINING_KEY: False}
    drain.set(True)
    assert health_fields(drain) == drain.health() == {DRAINING_KEY: True}
    assert health_fields(None) == {DRAINING_KEY: False}
    assert health_fields(object()) == {DRAINING_KEY: False}  # type: ignore[arg-type]


# ── the request names ONE process ────────────────────────────────────────────────────────

def test_the_file_drains_only_the_process_it_names(request_file):
    old = Drain(path=request_file, pid=111, start="900")
    new = Drain(path=request_file, pid=222, start="950")
    assert not old.draining and not new.draining
    request_file.write_text("111 start=900\nwriter=222 start=950\n")
    assert old.draining
    assert not new.draining, "neither a file left behind nor the writer's line drains a process"


@pytest.mark.parametrize("text", [
    "111 start=901\n",              # the same PID, used again by a process born later
    "111\n", "111 900\n",           # no start: it names nobody
    "11 start=900\n", "", "\n111 start=900\n", "garbage",
])
def test_anything_else_in_the_file_drains_nobody(request_file, text):
    request_file.write_text(text)
    assert not Drain(path=request_file, pid=111, start="900").draining


def test_a_file_that_cannot_be_read_drains_nobody(tmp_path, request_file):
    request_file.write_bytes(b"\xff\xfe111 start=900")
    assert not Drain(path=request_file, pid=111, start="900").draining
    assert not Drain(path=tmp_path, pid=111, start="900").draining, "a folder is not a request"


def test_this_process_reads_its_own_identity(request_file):
    drain = Drain(path=request_file)
    assert (drain.pid, drain.start) == (ME, process_start(ME))
    request_file.write_text(f"{ME} start={process_start(ME)}\n")
    assert drain.draining


def test_a_process_that_cannot_read_its_own_start(request_file, proc):
    """With a `/proc` where this process has no line, no request can name it. With no `/proc` at
    all, the PID alone has to do."""
    request_file.write_text("111 start=900\n")
    drain = Drain(path=request_file, pid=111)
    assert drain.start is None and not drain.draining
    proc.root.rmdir()
    assert drain.draining
    assert not Drain(path=request_file, pid=112).draining


# ── the identity of a process ────────────────────────────────────────────────────────────

def test_the_start_is_field_22_whatever_the_command_is_called(proc):
    proc(7, 4321)
    proc(8, 4322, name="a (b) c) S 1 2")
    assert (process_start(7), process_start(8)) == ("4321", "4322")


def test_a_process_with_no_readable_start(proc):
    proc(7, 4321, state="Z")
    assert process_start(7) is None, "a zombie is dead"
    assert process_start(404) is None
    (proc.root / "9").mkdir()
    for text in ("", "9 no parenthesis", "9 (app) S 1 2 3"):
        (proc.root / "9" / "stat").write_text(text)
        assert process_start(9) is None
    (proc.root / "9" / "stat").write_bytes(b"9 (\xff) S")
    assert process_start(9) is None


def test_a_process_is_its_pid_and_its_start(proc):
    proc(7, 4321)
    assert process_is(7, "4321")
    assert not process_is(7, "4320"), "a PID used again"
    assert not process_is(7, None)
    assert not process_is(404, "4321")
    proc(8, 1, state="Z")
    assert not process_is(8, "1"), "it ended between the two reads"


def test_a_process_of_another_user_still_exists(proc, monkeypatch):
    proc(7, 4321)

    def denied(pid: int, sig: int) -> None:
        raise PermissionError

    monkeypatch.setattr(mod.os, "kill", denied)
    assert process_is(7, "4321") and not process_is(7, "1")


def test_a_process_of_another_user_that_proc_hides_is_alive(request_file, proc, monkeypatch, caplog):
    """`hidepid`: the PID is there, we may not signal it, and its start cannot be read. Undoing a stop
    in progress is the mistake that loses work, so the doubt goes to the writer."""
    def denied(pid: int, sig: int) -> None:
        raise PermissionError

    monkeypatch.setattr(mod.os, "kill", denied)
    assert process_is(7, "4321") and process_start(7) is None
    assert not process_is(7, None), "a request with no start names nobody, hidden or not"
    request_file.write_text("111 start=900\nwriter=7 start=4321\n")
    drain = _drain(request_file)
    assert drain.clear_stale_request().state == "alive"
    assert request_file.exists() and drain.draining and not caplog.records
    proc(7, 4321, state="Z")
    assert not process_is(7, "4321"), "a zombie that can be read is dead, whoever owns it"


def test_without_proc_only_the_pid_is_compared(proc):
    proc(7, 4321)
    for f in proc.root.rglob("stat"):
        f.unlink()
    (proc.root / "7").rmdir()
    proc.root.rmdir()
    assert process_is(7, "anything") and not process_is(404, None)


@pytest.mark.parametrize("pid", [0, -1, 10 ** 30])
def test_a_number_that_is_no_process_is_nobody(pid):
    """0 and the negatives would probe a whole group; the last one no kernel can hold."""
    assert not process_is(pid, "1")


@pytest.mark.parametrize("pid", [0, -1, -7])
def test_a_group_of_processes_is_never_probed(proc, monkeypatch, pid):
    """`kill(0, 0)` and `kill(-7, 0)` succeed when anybody of the group is alive. Where there is no
    `/proc` to contradict them, a request would be held by a writer that is nobody."""
    probed = []
    monkeypatch.setattr(mod.os, "kill", lambda pid, sig: probed.append(pid))
    proc.root.rmdir()
    assert not process_is(pid, "1") and probed == []


# ── the undo ─────────────────────────────────────────────────────────────────────────────

def _drain(path, *, now: float = 0.0) -> Drain:
    return Drain(path=path, pid=111, start="900", clock=lambda: now)


def test_nothing_to_undo(request_file, caplog):
    assert _drain(request_file).clear_stale_request() == StaleRequest("absent")
    assert not caplog.records


def test_a_request_whose_writer_is_gone_is_removed_and_said(request_file, proc, caplog):
    request_file.write_text("111 start=900\nwriter=7 start=4321\n")
    os.utime(request_file, (1000.0, 1000.0))
    drain = _drain(request_file, now=1090.0)
    assert drain.draining
    with caplog.at_level(logging.WARNING, logger="cogno_sync.drain"):
        assert drain.clear_stale_request() == StaleRequest("cleared", writer_pid=7, age_s=90.0)
    assert not request_file.exists() and not drain.draining
    assert [r.getMessage() for r in caplog.records] == ["event=drain_file_cleared pid=7 age_s=90"]


def test_a_stop_in_progress_is_never_undone(request_file, proc, caplog):
    proc(7, 4321)
    request_file.write_text("111 start=900\nwriter=7 start=4321\n")
    os.utime(request_file, (1000.0, 1000.0))
    drain = _drain(request_file, now=1005.0)
    assert drain.clear_stale_request() == StaleRequest("alive", writer_pid=7, age_s=5.0)
    assert request_file.exists() and drain.draining and not caplog.records
    proc.kill(7)
    assert drain.clear_stale_request().state == "cleared", "and it is once the writer dies"


@pytest.mark.parametrize("text", [
    "111 start=900\nwriter=7 start=1\n",        # the writer's PID, used again
    "111 start=900\nwriter=7\n",
    "111 start=901\nwriter=7 start=4321\n",     # a live writer, and a request for another process
    "111 start=900\n", "",
    "111 start=900\nwriter=x start=4321\n", "111 start=900\nwriter=0 start=4321\n",
    "111 start=900\nwriter=² start=4321\n",
    pytest.param(f"111 start=900\nwriter={'7' * 5000} start=4321\n", id="more digits than Python parses"),
])
def test_a_request_with_nobody_behind_it_is_stale(request_file, proc, text):
    proc(7, 4321)
    request_file.write_text(text, encoding="utf-8")
    assert _drain(request_file).clear_stale_request().state == "cleared"
    assert not request_file.exists()


def test_an_unreadable_request_is_stale_and_its_age_unknown(request_file, caplog):
    request_file.write_bytes(b"\xff\xfe")
    with caplog.at_level(logging.WARNING, logger="cogno_sync.drain"):
        assert _drain(request_file, now=1e12).clear_stale_request() == StaleRequest("cleared")
    assert [r.getMessage() for r in caplog.records] == ["event=drain_file_cleared pid=- age_s=0"]


def test_a_request_from_the_future_is_not_a_negative_age(request_file):
    request_file.write_text("")
    os.utime(request_file, (1000.0, 1000.0))
    assert _drain(request_file, now=10.0).clear_stale_request().age_s == 0.0


def test_a_request_removed_by_its_own_writer_meanwhile_is_absent(request_file, proc, monkeypatch):
    request_file.write_text("111 start=900\nwriter=7 start=4321\n")
    seen = mod._writer_of

    def writer_leaves(text: str):
        request_file.unlink()
        return seen(text)

    monkeypatch.setattr(mod, "_writer_of", writer_leaves)
    assert _drain(request_file).clear_stale_request() == StaleRequest("absent")


def test_the_undo_does_not_touch_the_switch(request_file):
    drain = _drain(request_file)
    drain.set(True)
    request_file.write_text("")
    drain.clear_stale_request()
    assert drain.draining


@pytest.mark.skipif(not os.path.isdir("/proc/self"), reason="needs a real /proc")
def test_with_real_processes(request_file):
    """The same rule against the kernel: a live child, and the same child once it is dead."""
    child = subprocess.Popen([sys.executable, "-c", "input()"], stdin=subprocess.PIPE)
    try:
        born = process_start(child.pid)
        assert born is not None and born.isdecimal() and process_is(child.pid, born)
        drain = Drain(path=request_file)
        request_file.write_text(f"{ME} start={process_start(ME)}\nwriter={child.pid} start={born}\n")
        assert drain.clear_stale_request().state == "alive"
    finally:
        child.kill()
        child.wait(timeout=10)
    assert drain.draining and not process_is(child.pid, born)
    assert drain.clear_stale_request().state == "cleared" and not drain.draining
