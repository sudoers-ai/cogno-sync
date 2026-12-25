"""What the real-Redis suite prints when it skips, and when a test fails: the address, never the
credentials in it."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("redis", reason="the [redis] extra")

CONFTEST = Path(__file__).parents[1] / "integration" / "conftest.py"
SECRET = "mq4-hollin-77"


@pytest.fixture(scope="module")
def conftest():
    spec = importlib.util.spec_from_file_location("integration_conftest", CONFTEST)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("url, printed", [
    (f"redis://default:{SECRET}@cache.example:6380/4", "redis://cache.example:6380"),
    (f"rediss://:{SECRET}@cache.example/0?password={SECRET}", "rediss://cache.example:6379"),
    ("redis://127.0.0.1:6379/0", "redis://127.0.0.1:6379"),
])
def test_scheme_host_and_port_are_all_of_the_url_that_is_printed(conftest, url, printed):
    assert conftest.where(url) == printed


@pytest.mark.parametrize("url", [
    f"redis://default:12/{SECRET}@cache.example:6379",      # a "/" the password did not escape
    f"redis://:#{SECRET}@cache.example:6379",
    f"default:{SECRET}@cache.example:6379",
    f"{SECRET}://cache.example:6379",
    f"redis://cache.example:{SECRET}",
    f"redis://[{SECRET}",
])
def test_an_address_that_does_not_read_as_one_is_named_and_not_shown(conftest, url):
    assert conftest.where(url) == "the address in COGNO_TEST_REDIS_URL"


def test_the_skip_reason_itself_carries_no_credential(conftest, monkeypatch):
    monkeypatch.setattr(conftest, "REDIS_URL", f"redis://default:{SECRET}@cache.example:6380/4")
    monkeypatch.setattr(conftest, "_reachable", lambda url: False)
    with pytest.raises(pytest.skip.Exception) as skipped:
        conftest.redis_url.__wrapped__()
    assert str(skipped.value) == "no reachable Redis at redis://cache.example:6380"


def test_the_url_a_failed_test_prints_carries_no_credential(conftest, monkeypatch):
    """A failure report writes the ``repr`` of every argument of the test, and the URL is one."""
    url = f"redis://default:{SECRET}@cache.example:6380/4"
    monkeypatch.setattr(conftest, "REDIS_URL", url)
    monkeypatch.setattr(conftest, "_reachable", lambda url: True)
    given = conftest.redis_url.__wrapped__()
    assert given == url, "a client still gets all of it"
    assert repr(given) == "'redis://cache.example:6380'"
