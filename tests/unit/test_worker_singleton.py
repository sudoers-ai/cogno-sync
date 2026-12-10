"""The worker singleton lock — the advisory-lock id, and taking/releasing it.

The id is STATEFUL: a worker writes it into Postgres, and a restart must recompute the SAME id or
a second runner slips in while the first still holds the old one. So the id has GOLDEN VECTORS
below: exact integers captured once, that the algorithm must reproduce byte-for-byte forever.

``psycopg`` is faked, so these tests need no database.
"""

from __future__ import annotations

import hashlib

import pytest

from cogno_sync.workers import singleton as sg


# ── the advisory-lock id ──────────────────────────────────────────────────────────────
def test_lock_key_is_deterministic_namespaced_and_fits_a_signed_bigint():
    key = sg.lock_key("retention")
    assert key == sg.lock_key("retention")           # deterministic
    assert -(2 ** 63) <= key < 2 ** 63               # pg_try_advisory_lock takes a SIGNED bigint
    assert key != sg.lock_key("janitor")
    # Namespaced: a bare hash of the name would share one 64-bit space with any other advisory
    # lock a future feature takes.
    bare = int.from_bytes(hashlib.blake2b(b"retention", digest_size=8).digest(), "big",
                          signed=True)
    assert key != bare


def test_the_namespace_changes_every_id():
    assert sg.lock_key("retention", namespace="a:") != sg.lock_key("retention", namespace="b:")


#: GOLDEN VECTORS — the advisory-lock id is written into Postgres, so the algorithm is FROZEN.
#: These exact integers were captured once from ``blake2b(namespace + name, digest_size=8)`` read
#: as a signed big-endian int. If a change to ``lock_key`` moves any of them, a running
#: deployment's restart would compute a different id and fail to find the lock it already holds —
#: so this test must fail until the change is reverted.
GOLDEN_SYNTHETIC_NAMESPACE = "acme.jobs:"
GOLDEN_SYNTHETIC = {
    "nightly-rollup": -5015107674093773710,
    "cache-warm": -529726877362311467,
    "report": -7121156345748970265,
}
#: The same, for this package's own DEFAULT namespace: the ids a caller gets with no override.
GOLDEN_DEFAULT_NAMESPACE = {
    "retention": -8915120170902596540,
    "janitor": 4432538174682099780,
}


@pytest.mark.parametrize("name,expected", sorted(GOLDEN_SYNTHETIC.items()))
def test_golden_vectors_synthetic_namespace(name, expected):
    assert sg.lock_key(name, namespace=GOLDEN_SYNTHETIC_NAMESPACE) == expected


@pytest.mark.parametrize("name,expected", sorted(GOLDEN_DEFAULT_NAMESPACE.items()))
def test_golden_vectors_default_namespace(name, expected):
    assert sg.lock_key(name) == expected
    assert sg.lock_key(name, namespace=sg.DEFAULT_LOCK_NAMESPACE) == expected


def test_an_observed_restart_recomputes_the_same_id():
    """The stateful invariant, as a restart sees it.

    A first process computes the id and 'writes' it (here, into a dict standing in for the
    advisory-lock table). The process is gone; a second process — a RESTART — computes the id
    again from name and namespace alone, with nothing carried over, and must land on the same
    value, or it would take a NEW lock while the id written before is still the one to honour.
    """
    written: dict[str, int] = {}
    # ── process #1 ──
    written["nightly-rollup"] = sg.lock_key("nightly-rollup", namespace=GOLDEN_SYNTHETIC_NAMESPACE)
    # ── process #1 exits; process #2 starts fresh and recomputes ──
    recomputed = sg.lock_key("nightly-rollup", namespace=GOLDEN_SYNTHETIC_NAMESPACE)
    assert recomputed == written["nightly-rollup"] == GOLDEN_SYNTHETIC["nightly-rollup"]


# ── taking and releasing the lock (psycopg faked) ───────────────────────────────────────
@pytest.mark.asyncio
async def test_a_worker_whose_store_already_claims_takes_no_lock():
    """``enabled=False`` is how a worker safe by its own per-row claim reuses it."""
    async with sg.singleton_lock("postgresql://nowhere", "reminder", enabled=False) as lock:
        assert lock.held is True
        assert await lock.still_held() is True       # no connection is not a lost lock


@pytest.mark.asyncio
async def test_a_lock_that_cannot_be_proved_stands_the_worker_down():
    """Unreachable database → ``held=False``, never an exception. Refusing to start is
    recoverable; two sweeps against one store is not."""
    async with sg.singleton_lock("postgresql://127.0.0.1:1/none?connect_timeout=1",
                                 "retention") as lock:
        assert lock.held is False


class _FakeConn:
    """A psycopg-shaped connection whose ``pg_try_advisory_lock`` answers what the test says."""

    def __init__(self, granted: bool) -> None:
        self.granted = granted
        self.sql: list[str] = []
        self.calls: list[tuple] = []          # (sql, params) — params is what went to Postgres
        self.closed = False

    async def execute(self, sql, params=None):
        self.sql.append(sql)
        self.calls.append((sql, params))
        conn = self

        class _Cur:
            async def fetchone(self):
                return (conn.granted,)
        return _Cur()

    async def close(self):
        self.closed = True

    def param_for(self, fragment: str):
        """The params tuple passed with the one SQL statement containing ``fragment``."""
        hits = [params for sql, params in self.calls if fragment in sql]
        assert len(hits) == 1, f"{fragment!r} ran {len(hits)} times, expected once"
        return hits[0]


def _fake_connect(monkeypatch, conn):
    import psycopg

    async def _connect(_dsn, **_kw):
        return conn

    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(_connect))


@pytest.mark.asyncio
async def test_the_winner_takes_the_lock_and_gives_it_back(monkeypatch):
    conn = _FakeConn(granted=True)
    _fake_connect(monkeypatch, conn)
    async with sg.singleton_lock("postgresql://x", "retention") as lock:
        assert lock.held is True
        assert lock.key == sg.lock_key("retention")
        assert await lock.still_held() is True
    assert any("pg_try_advisory_lock" in q for q in conn.sql)
    assert any("pg_advisory_unlock" in q for q in conn.sql)
    assert conn.closed is True          # closing is what releases it if the unlock never ran


@pytest.mark.asyncio
async def test_the_loser_is_told_no_immediately_and_does_not_unlock(monkeypatch):
    """A TRY, not a wait: the second process must not queue behind the first and then sweep."""
    conn = _FakeConn(granted=False)
    _fake_connect(monkeypatch, conn)
    async with sg.singleton_lock("postgresql://x", "retention") as lock:
        assert lock.held is False
    # Unlocking a lock it never took would release the WINNER's.
    assert not any("pg_advisory_unlock" in q for q in conn.sql)
    assert conn.closed is True


@pytest.mark.asyncio
async def test_the_id_sent_to_postgres_is_frozen_under_a_nondefault_namespace(monkeypatch):
    """The stateful guard across a restart: the id Postgres actually locks on
    must be the golden value for the given namespace, at BOTH acquire and release — not a
    default-namespace id a mutation might slip in.

    Two mutations this is written against, each turning RED:
      - acquire: ``pg_try_advisory_lock(%s)`` called with ``lock_key(name)`` (default namespace);
      - release: ``pg_advisory_unlock(%s)`` called with ``lock_key(name)`` (default namespace).
    A restart that recomputed the wrong id would take a NEW lock while the old one still stands.
    """
    conn = _FakeConn(granted=True)
    _fake_connect(monkeypatch, conn)
    expected = (GOLDEN_SYNTHETIC["report"],)           # the signed bigint, as a 1-tuple of params
    assert expected != (sg.lock_key("report"),)        # the default-namespace id is a DIFFERENT id

    async with sg.singleton_lock("postgresql://x", "report", namespace="acme.jobs:") as lock:
        assert lock.key == GOLDEN_SYNTHETIC["report"]
        assert conn.param_for("pg_try_advisory_lock") == expected    # acquire froze the id
    assert conn.param_for("pg_advisory_unlock") == expected          # release froze the SAME id


@pytest.mark.asyncio
async def test_still_held_is_false_once_the_lock_connection_stops_answering():
    class _DeadConn:
        async def execute(self, *_a, **_k):
            raise OSError("connection reset")

    lock = sg.SingletonLock("retention", held=True, conn=_DeadConn())
    assert await lock.still_held() is False


# ── the log never carries a DSN (only the exception CLASS) ──────────────────────────────
_SECRET_DSN = "postgresql://admin:sup3r-s3cret@db.internal:5432/prod"


@pytest.mark.asyncio
async def test_an_unreachable_database_logs_the_class_not_the_dsn(monkeypatch, caplog):
    """`singleton_lock` catches the connect failure and logs `type(exc).__name__`. If it ever
    logged `exc` raw, a psycopg connect error — which echoes the DSN — would leak the password
    into the log. The log carries the class, never the message."""
    class _Boom(Exception):
        def __str__(self) -> str:
            return f"could not connect to {_SECRET_DSN}"

    import psycopg

    async def _connect(_dsn, **_kw):
        raise _Boom()

    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(_connect))
    with caplog.at_level("ERROR"):
        async with sg.singleton_lock(_SECRET_DSN, "retention") as lock:
            assert lock.held is False
    text = " ".join(r.getMessage() for r in caplog.records)
    assert "worker_lock_unavailable" in text and "_Boom" in text
    assert "sup3r-s3cret" not in text and _SECRET_DSN not in text


@pytest.mark.asyncio
async def test_a_dead_probe_logs_the_class_not_the_dsn(caplog):
    """The same rule on `still_held`'s probe: `type(exc).__name__`, never the raw error."""
    class _DeadConn:
        async def execute(self, *_a, **_k):
            raise OSError(f"connection to {_SECRET_DSN} reset")

    lock = sg.SingletonLock("retention", held=True, conn=_DeadConn())
    with caplog.at_level("WARNING"):
        assert await lock.still_held() is False
    text = " ".join(r.getMessage() for r in caplog.records)
    assert "worker_lock_probe_failed" in text and "OSError" in text
    assert "sup3r-s3cret" not in text and _SECRET_DSN not in text
