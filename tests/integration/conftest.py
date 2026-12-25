"""Real-Redis guard: these tests run only when ``COGNO_TEST_REDIS_URL`` points at a server.

They exist for the properties a fake cannot show — that two CLIENTS (two workers) share one
bucket, that a claim survives across connections, that the server really holds the TTL, and that
the release script compares the owner token inside Redis.
"""

from __future__ import annotations

import asyncio
import os
from urllib.parse import urlsplit

import pytest

pytest.importorskip("redis", reason="the [redis] extra")

REDIS_URL = os.environ.get("COGNO_TEST_REDIS_URL", "")


def where(url: str) -> str:
    """``url`` as a skip reason may print it: its scheme, host and port. A reason goes to the
    terminal and to the CI's log, so nothing else of the URL does; one that does not read as a plain
    Redis URL is named, not shown."""
    unread = "the address in COGNO_TEST_REDIS_URL"
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        return unread
    if parts.scheme not in ("redis", "rediss") or not host \
            or "@" in f"{parts.path}{parts.query}{parts.fragment}":
        return unread
    return f"{parts.scheme}://{host}:{port or 6379}"


class Address(str):
    """The URL, whole, for a client. pytest prints the ``repr`` of a failed test's arguments, so that
    is what :func:`where` lets out."""

    def __repr__(self) -> str:
        return repr(where(self))


def _reachable(url: str) -> bool:
    async def ping() -> bool:
        from redis.asyncio import Redis
        client = Redis.from_url(url)
        try:
            await client.ping()
            return True
        except Exception:      # noqa: BLE001 — unreachable is the answer, not an error
            return False
        finally:
            await client.aclose()

    try:
        return asyncio.run(ping())
    except Exception:          # noqa: BLE001
        return False


@pytest.fixture(scope="session")
def redis_url() -> str:
    if not REDIS_URL:
        pytest.skip("set COGNO_TEST_REDIS_URL to run the real-Redis suite")
    if not _reachable(REDIS_URL):
        pytest.skip(f"no reachable Redis at {where(REDIS_URL)}")
    return Address(REDIS_URL)
