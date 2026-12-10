"""The worker heartbeat — the liveness file a loop with no HTTP server writes on every beat."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

import pytest

from cogno_sync.workers import heartbeat as hb


def test_the_state_dir_env_var_name_is_frozen():
    """Operators, systemd units and runbooks set this exact variable; renaming it silently moves
    where the beats are written. A rename must turn this test RED."""
    assert hb.STATE_DIR_ENV == "COGNO_WORKER_STATE_DIR"


def test_heartbeat_round_trips_and_clears(tmp_path, monkeypatch):
    monkeypatch.setenv(hb.STATE_DIR_ENV, str(tmp_path))
    beat = hb.Heartbeat("retention")
    assert beat.write(passes=7) == str(tmp_path / "cogno-worker-retention.json")
    got = hb.read_heartbeat("retention")
    assert got and got["worker"] == "retention" and got["passes"] == 7
    assert got["pid"] == os.getpid()
    beat.clear()
    assert hb.read_heartbeat("retention") is None
    beat.clear()          # idempotent — a second stop must not raise


def test_an_unwritable_state_dir_never_stops_the_worker(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv(hb.STATE_DIR_ENV, str(tmp_path / "does" / "not" / "exist"))
    beat = hb.Heartbeat("retention")
    assert beat.write() is None
    assert beat.write() is None
    assert sum("worker_heartbeat_unwritable" in r.message for r in caplog.records) <= 1


@pytest.mark.parametrize("beat,stale", [
    (None, True), ({}, True), ({"last_beat": "nonsense"}, True),
    ({"last_beat": 1000.0}, True), ({"last_beat": 999_000.0}, False),
])
def test_staleness(beat, stale):
    assert hb.is_stale(beat, now=999_000.0) is stale


def test_status_names_the_worker_and_its_verdict(tmp_path, monkeypatch):
    monkeypatch.setenv(hb.STATE_DIR_ENV, str(tmp_path))
    hb.Heartbeat("retention").write(passes=3)
    line = hb.format_status(["retention", "janitor"])
    assert "retention" in line and "ok" in line
    assert "janitor" in line and "not running" in line
    assert hb.format_status([]) == "(no workers)"


def test_a_truncated_heartbeat_reads_as_absent(tmp_path, monkeypatch):
    monkeypatch.setenv(hb.STATE_DIR_ENV, str(tmp_path))
    (tmp_path / "cogno-worker-retention.json").write_text("{not json")
    assert hb.read_heartbeat("retention") is None


def test_the_default_state_dir_is_read_not_a_hardcoded_tmp(tmp_path):
    """The default follows ``TMPDIR``; a literal temp path is CWE-377 (bandit B108).

    The heartbeat filename is predictable — ``cogno-worker-<name>.json``, and the
    ``.<pid>.tmp`` it is renamed from — so a hardcoded world-writable directory lets another
    local user on a shared box pre-create either path as a symlink and have the beat follow it.
    Reading the environment lets a unit with ``PrivateTmp=yes`` (or any exported ``TMPDIR``) move
    the files somewhere private; with nothing set it is still the system temp directory.

    Measured in a SUBPROCESS on purpose: the constant is evaluated at import and ``tempfile``
    caches its answer, so a subprocess varies the one input that decides the value and nothing
    else.
    """
    probe = "from cogno_sync.workers.heartbeat import DEFAULT_STATE_DIR as d; print(d)"
    out = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True,
        cwd=str(pathlib.Path(__file__).resolve().parents[2]),
        env={**os.environ, "TMPDIR": str(tmp_path)})
    assert out.stdout.strip() == str(tmp_path)
