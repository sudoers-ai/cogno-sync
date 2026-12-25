"""Lock and daily cap against a real server — the owner-only release and the real expiry."""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest

from cogno_sync import RedisDailyCap, RedisLockProvider, client_from_url

LOCK_PREFIX = "cogno:synctest:lock:"
CAP_PREFIX = "cogno:synctest:cap:"


@pytest.mark.asyncio
async def test_two_processes_cannot_hold_the_same_key(redis_url):
    key = uuid.uuid4().hex
    a = RedisLockProvider(url=redis_url, key_prefix=LOCK_PREFIX,
                          retry_interval=0.02, max_wait=5.0)
    b = RedisLockProvider(url=redis_url, key_prefix=LOCK_PREFIX,
                          retry_interval=0.02, max_wait=5.0)
    trace: list[str] = []

    async def hold(provider, tag):
        async with provider.lock(key, ttl=30):
            trace.append(f"enter-{tag}")
            await asyncio.sleep(0.15)
            trace.append(f"exit-{tag}")

    await asyncio.gather(hold(a, "a"), hold(b, "b"))
    assert trace[1].startswith("exit"), f"critical sections overlapped: {trace}"


@pytest.mark.asyncio
async def test_the_release_compares_the_owner_token_INSIDE_redis(redis_url):
    """Our TTL expires mid-work and another worker takes the key; finishing must not delete
    THEIR lock. Proven against the real Lua script, not a stand-in for it."""
    key = uuid.uuid4().hex
    provider = RedisLockProvider(url=redis_url, key_prefix=LOCK_PREFIX)
    client = client_from_url(redis_url)
    try:
        async with provider.lock(key, ttl=30):
            await client.set(f"{LOCK_PREFIX}{key}", "someone-elses-token")
        assert await client.get(f"{LOCK_PREFIX}{key}") == b"someone-elses-token"
        await client.delete(f"{LOCK_PREFIX}{key}")
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_the_cap_counts_across_clients_and_the_server_holds_the_ttl(redis_url):
    key = uuid.uuid4().hex
    a = RedisDailyCap(url=redis_url, key_prefix=CAP_PREFIX, ttl_seconds=90)
    b = RedisDailyCap(url=redis_url, key_prefix=CAP_PREFIX, ttl_seconds=90)
    assert await a.hit(key) == 1
    assert await b.hit(key) == 2, "two workers share one allowance"
    client = client_from_url(redis_url)
    try:
        ttl = await client.ttl(f"{CAP_PREFIX}{key}")
        assert 0 < ttl <= 90
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_a_counter_without_an_expiry_is_given_one_by_the_script(redis_url):
    key = uuid.uuid4().hex
    client = client_from_url(redis_url)
    try:
        await client.set(f"{CAP_PREFIX}{key}", 7)
        assert await RedisDailyCap(client, key_prefix=CAP_PREFIX, ttl_seconds=90).hit(key) == 8
        assert 0 < await client.ttl(f"{CAP_PREFIX}{key}") <= 90
    finally:
        await client.delete(f"{CAP_PREFIX}{key}")
        await client.aclose()


@pytest.mark.asyncio
async def test_clients_that_hit_at_the_same_time_lose_no_hit_and_do_not_move_the_expiry(redis_url):
    """Every hit gets a count of its own, so the sum is exact; and the window the first one opened
    ends when it said, however many follow."""
    key, clients, hits = uuid.uuid4().hex, 8, 25
    reader = client_from_url(redis_url)
    caps = [RedisDailyCap(url=redis_url, key_prefix=CAP_PREFIX, ttl_seconds=90) for _ in range(clients)]
    try:
        assert await caps[0].hit(key) == 1
        await asyncio.sleep(0.05)
        opened = await reader.pttl(f"{CAP_PREFIX}{key}")
        counts = await asyncio.gather(*(cap.hit(key) for cap in caps for _ in range(hits)))
        assert sorted(counts) == list(range(2, clients * hits + 2))
        assert int(await reader.get(f"{CAP_PREFIX}{key}")) == clients * hits + 1
        assert 0 < await reader.pttl(f"{CAP_PREFIX}{key}") <= opened < 90_000
    finally:
        await reader.delete(f"{CAP_PREFIX}{key}")
        await reader.aclose()
        for cap in caps:
            await cap._conn().aclose()


@pytest.mark.asyncio
async def test_a_key_that_holds_no_number_is_not_measured_and_not_touched(redis_url, caplog):
    key = uuid.uuid4().hex
    client = client_from_url(redis_url)
    try:
        await client.set(f"{CAP_PREFIX}{key}", "not a number")
        assert await RedisDailyCap(client, key_prefix=CAP_PREFIX).hit(key) == 0
        assert "event=daily_cap_error" in caplog.text and "error=ResponseError" in caplog.text
        assert await client.get(f"{CAP_PREFIX}{key}") == b"not a number"
        assert await client.ttl(f"{CAP_PREFIX}{key}") == -1
    finally:
        await client.delete(f"{CAP_PREFIX}{key}")
        await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["eval", "pttl"])
async def test_a_user_that_may_not_run_the_script_measures_nothing_and_leaves_no_counter(
        redis_url, command, caplog):
    """The two commands a server's access list may lack. A counter written before the refusal would
    have no expiry, and with the day in its key no later hit would come to give it one."""
    from redis.asyncio import Redis
    from redis.exceptions import NoPermissionError, ResponseError

    key, user, password = uuid.uuid4().hex, f"synctest-{uuid.uuid4().hex}", uuid.uuid4().hex
    admin = client_from_url(redis_url)
    try:
        await admin.execute_command("ACL", "SETUSER", user, "on", f">{password}", "~*", "+@all",
                                    f"-{command}")
    except Exception as exc:
        # Before the ``try`` below, whose ``finally`` deletes the user: a server that cannot create one
        # refuses to delete it too, and that error would take the place of the skip.
        await admin.aclose()
        # Only these two say that the server is not one for this case. Any other refusal is of the rules
        # above, and it fails: "Error in ACL SETUSER modifier '…': Unknown command or category name in ACL".
        if not isinstance(exc, NoPermissionError) and not (
                isinstance(exc, ResponseError) and str(exc).startswith("unknown command")):
            raise
        pytest.skip("this server does not let the test create a user (ACL SETUSER)")
    at = admin.connection_pool.connection_kwargs
    limited = Redis(host=at["host"], port=at["port"], db=at.get("db", 0),
                    username=user, password=password)
    try:
        assert await RedisDailyCap(limited, key_prefix=CAP_PREFIX).hit(key) == 0
        assert "event=daily_cap_error" in caplog.text
        assert await admin.exists(f"{CAP_PREFIX}{key}") == 0
    finally:
        await admin.execute_command("ACL", "DELUSER", user)
        await admin.delete(f"{CAP_PREFIX}{key}")
        await limited.aclose()
        await admin.aclose()


@pytest.mark.asyncio
async def test_a_read_only_replica_is_not_measured(caplog):
    """A replica answers reads and refuses the script's writes, so its ceiling counts nothing."""
    url = os.environ.get("COGNO_TEST_REDIS_REPLICA_URL", "")
    if not url:
        pytest.skip("set COGNO_TEST_REDIS_REPLICA_URL to a read-only replica to run this case")
    client = client_from_url(url)
    try:
        assert await RedisDailyCap(client, key_prefix=CAP_PREFIX).hit(uuid.uuid4().hex) == 0
        assert "event=daily_cap_error" in caplog.text
    finally:
        await client.aclose()
