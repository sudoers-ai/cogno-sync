"""When the real-Redis suite skips, and what it prints then and when a test fails: the address, never
the credentials in it."""

from __future__ import annotations

import importlib.util
import types
from pathlib import Path

import pytest

pytest.importorskip("redis", reason="the [redis] extra")
from redis.exceptions import (  # noqa: E402 — after the guard above
    AuthenticationError, ConnectionError as RedisConnectionError, NoPermissionError, ResponseError)

INTEGRATION = Path(__file__).parents[1] / "integration"
SECRET = "mq4-hollin-77"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"integration_{name}", INTEGRATION / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def conftest():
    return _load("conftest")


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


# ── the case that needs a user of its own ─────────────────────────────────────────────────────

class _Server:
    """A Redis as an administrator's client and a limited user's: ``refuses`` answers its ``ACL``."""

    def __init__(self, refuses: "Exception | None" = None):
        self.refuses, self.asked, self.closed = refuses, [], 0
        self.connection_pool = types.SimpleNamespace(connection_kwargs={"host": "h", "port": 6379})

    async def execute_command(self, *command):
        self.asked.append(command[:2])
        if self.refuses:
            raise self.refuses

    async def eval(self, *command):
        raise NoPermissionError("this user has no permissions to run the 'eval' command")

    async def exists(self, key): return 0
    async def delete(self, key): ...

    async def aclose(self):
        self.closed += 1


async def _run_the_limited_user_case(server, monkeypatch, caplog):
    suite = _load("test_redis_locks_and_cap")
    monkeypatch.setattr(suite, "client_from_url", lambda url: server)
    monkeypatch.setattr("redis.asyncio.Redis", lambda **kwargs: server)
    await suite.test_a_user_that_may_not_run_the_script_measures_nothing_and_leaves_no_counter(
        "redis://h", "eval", caplog)


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", [
    ResponseError("unknown command 'ACL'"),                       # a server older than Redis 6
    ResponseError("unknown command `ACL`, with args beginning with: `SETUSER`, "),
    NoPermissionError("this user has no permissions to run the 'acl|setuser' command"),
])
async def test_a_server_that_creates_no_user_skips_the_case(refusal, monkeypatch, caplog):
    server = _Server(refusal)
    with pytest.raises(pytest.skip.Exception) as skipped:
        await _run_the_limited_user_case(server, monkeypatch, caplog)
    assert str(skipped.value) == "this server does not let the test create a user (ACL SETUSER)"
    assert server.asked == [("ACL", "SETUSER")], "there is no user to delete"
    assert server.closed == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", [
    ResponseError("Error in ACL SETUSER modifier '-evall': Unknown command or category name in ACL"),
    ResponseError("Error in ACL SETUSER modifier '~~': Syntax error"),
    ResponseError("unknown subcommand 'SETUSR'. Try ACL HELP."),
    AuthenticationError("Authentication required."),
    RedisConnectionError("Connection closed by server."),
    TimeoutError("slow"),
], ids=["unknown-rule", "rule-syntax", "subcommand", "authentication", "connection", "timeout"])
async def test_any_other_refusal_fails_the_case_and_does_not_skip_it(refusal, monkeypatch, caplog):
    """A mistake in the case's own rules would skip it on every server, and nobody would know."""
    server = _Server(refusal)
    with pytest.raises((type(refusal), pytest.skip.Exception)) as failed:
        await _run_the_limited_user_case(server, monkeypatch, caplog)
    assert failed.value is refusal
    assert server.asked == [("ACL", "SETUSER")] and server.closed == 1


@pytest.mark.asyncio
async def test_a_server_that_creates_one_runs_the_case_and_deletes_the_user(monkeypatch, caplog):
    server = _Server()
    await _run_the_limited_user_case(server, monkeypatch, caplog)
    assert server.asked == [("ACL", "SETUSER"), ("ACL", "DELUSER")]
    assert server.closed == 2
