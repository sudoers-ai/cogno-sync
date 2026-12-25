"""Every test file of this repository runs in the CI of a pull request, and no release skips it.

A workflow that names the folders of `tests/` one by one stays green on the day a new folder arrives
and no job collects it: its tests pass on somebody's machine and run nowhere else. So the paths that
the workflows hand to pytest are read from them, and every versioned test file must sit under one that
runs on a pull request, with no condition on the job or on the step.

The release workflow is read too: nothing is built or published until the tag was compared with the
version in `pyproject.toml` and the suite ran on the tagged commit.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
from pathlib import Path

import pytest
import yaml            # in the [dev] extra, and imported plainly: a guard that skips itself guards nothing

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
#: pytest options that take no value. A bare word after any other option is read as its value, so an
#: option this list does not know leaves a file uncovered: a red test, and never a green one.
_FLAGS = {"-q", "-qq", "-v", "-vv", "-s", "-x", "-ra", "-rs"}


def _paths(run: str) -> "list[list[str]]":
    """The paths of each pytest command in a ``run:`` block."""
    found = []
    for line in run.replace("\\\n", " ").splitlines():
        words = shlex.shlex(line, posix=True, punctuation_chars=True)
        words.whitespace_split = True
        command: "list[str]" = []
        for word in [*words, ";"]:
            if set(word) <= set("();<>|&"):
                if "pytest" in command[:3]:          # `pytest …`, or `python -m pytest …`
                    found.append(_collected(command[command.index("pytest") + 1:]))
                command = []
            else:
                command.append(word)
    return found


def _collected(arguments: "list[str]") -> "list[str]":
    paths, before = [], ""
    for word in arguments:
        a_value = before.startswith("-") and "=" not in before and before not in _FLAGS
        if not word.startswith("-") and not a_value:
            paths.append(word.split("::")[0].removeprefix("./").rstrip("/"))
        before = word
    return paths


def _covers(path: str, file: str) -> bool:
    return path == "." or file == path or file.startswith(f"{path}/")


def _workflow(path: Path) -> dict:
    """The document, with its triggers under ``on``: YAML 1.1 reads that bare word as ``True``."""
    read = yaml.safe_load(path.read_text(encoding="utf-8"))
    return {("on" if key is True else key): value for key, value in read.items()}


def _on_a_pull_request(pytestconfig) -> "list[str]":
    """Every path handed to pytest on every pull request. A pytest with no path collects what
    ``testpaths`` says, which pytest answers itself."""
    found = []
    for path in sorted(WORKFLOWS.glob("*.y*ml")):
        workflow = _workflow(path)
        if "pull_request" not in workflow["on"]:
            continue
        for job in workflow["jobs"].values():
            for step in job["steps"]:
                if "run" in step and "if" not in step and "if" not in job:
                    for paths in _paths(step["run"]):
                        found += paths or pytestconfig.getini("testpaths") or ["."]
    return found


def _test_files() -> "list[str]":
    listed = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, text=True, check=True)
    return [f for f in listed.stdout.split("\0") if re.search(r"(^|/)(test_[^/]*|[^/]*_test)\.py$", f)]


def test_every_test_file_is_under_a_path_that_a_pull_request_runs(pytestconfig):
    paths, files = _on_a_pull_request(pytestconfig), _test_files()
    assert files, "git lists no test file: this guard would pass over nothing"
    assert [f for f in files if not any(_covers(p, f) for p in paths)] == [], (
        f"no job of a pull request collects these; it runs {sorted(set(paths))}")


def test_a_test_file_in_a_folder_nobody_names_would_be_seen(pytestconfig):
    paths = _on_a_pull_request(pytestconfig)
    assert not any(_covers(p, "examples/test_never_run.py") for p in paths)
    assert not any(_covers(p, "tests/another/test_x.py") for p in paths)
    assert not _covers("tests/unit", "tests/unit_more/test_x.py")


@pytest.mark.parametrize("run, paths", [
    ("pytest tests/unit -q --cov=pkg --cov-fail-under=90", [["tests/unit"]]),
    ("python -m pytest ./tests/unit/ -q", [["tests/unit"]]),
    ("pytest tests/integration -q || [ $? -eq 5 ]", [["tests/integration"]]),
    ("pytest -q tests/unit/test_x.py::test_y", [["tests/unit/test_x.py"]]),
    ("pytest --rootdir tests -k tests --cov pkg", [[]]),
    ("ruff check pkg tests examples\npytest -q", [[]]),
    ("pytest tests/unit && pytest \\\n  tests/integration", [["tests/unit"], ["tests/integration"]]),
    ("mypy pkg  # pytest tests", []),
])
def test_a_command_is_read_as_the_shell_would(run, paths):
    assert _paths(run) == paths


# ── the release ───────────────────────────────────────────────────────────────────────────────

def _release() -> dict:
    return _workflow(WORKFLOWS / "release.yml")["jobs"]


def _needs(jobs: dict, job: str) -> "set[str]":
    """What must be green before ``job`` starts: what it needs, and what that needs."""
    waits = {job}
    for _ in jobs:
        needs = [jobs[name].get("needs", []) for name in waits]
        waits |= {name for need in needs for name in ([need] if isinstance(need, str) else need)}
    return waits - {job}


def _past_a_failure(jobs: dict) -> "list[str]":
    """The jobs that a failed verification does not stop: one that does not wait for it, one with a
    condition (``if: always()`` runs whatever became of the jobs it needs), one that calls a failure
    green."""
    return [name for name, job in jobs.items()
            if (name != "test" and "test" not in _needs(jobs, name))
            or any(key in part for part in [job, *job["steps"]] for key in ("if", "continue-on-error"))]


def test_nothing_is_published_before_the_suite_ran():
    jobs = _release()
    assert _needs(jobs, "publish") == {"test", "build"}
    assert _past_a_failure(jobs) == []
    ran = [paths for step in jobs["test"]["steps"] for paths in _paths(step.get("run", ""))]
    assert ran == [["tests/unit"]]


@pytest.mark.parametrize("key, value", [("if", "always()"), ("continue-on-error", True)])
@pytest.mark.parametrize("job", ["test", "build", "publish"])
def test_a_job_that_goes_on_after_a_failure_would_be_seen(job, key, value):
    whole, step = _release(), _release()
    whole[job][key] = value
    step[job]["steps"][-1][key] = value
    assert _past_a_failure(whole) == _past_a_failure(step) == [job]


def test_a_build_that_waits_for_nothing_would_be_seen():
    jobs = _release()
    del jobs["build"]["needs"]
    assert _past_a_failure(jobs) == ["build", "publish"]


@pytest.mark.parametrize("ref, released", [
    ("refs/tags/v{version}", True),
    ("refs/tags/v{version}1", False),
    ("refs/tags/{version}", False),
    ("refs/tags/v", False),
    ("refs/heads/v{version}", False),
    ("refs/heads/main", False),
])
def test_only_the_tag_of_this_version_is_released(ref, released):
    """The step itself runs here, as the workflow has it, on the ref that a run would have."""
    said = re.search(r'^version = "(.+)"$', (ROOT / "pyproject.toml").read_text(encoding="utf-8"), re.M)
    assert said
    (script,) = [step["run"] for step in _release()["test"]["steps"] if "GITHUB_REF" in step.get("run", "")]
    done = subprocess.run(["bash", "-e", "-c", script], cwd=ROOT, capture_output=True,
                          env={"PATH": os.environ["PATH"], "GITHUB_REF": ref.format(version=said[1])})
    assert (done.returncode == 0) is released
