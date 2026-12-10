"""The worker skeleton: the singleton lock and the heartbeat.

Two small, infra-light primitives for a process that runs a background loop:

* :mod:`cogno_sync.workers.singleton` — one runner per named loop, via a Postgres session
  advisory lock (``lock_key``, ``SingletonLock``, ``singleton_lock``).
* :mod:`cogno_sync.workers.heartbeat` — the liveness file a process with no HTTP server writes
  on every beat (``Heartbeat``, ``read_heartbeat``, ``is_stale``, ``format_status``).

The loop body, its registry and the supervisor that wires the two together are a host concern,
not this package's: the skeleton gives you the lock and the heartbeat; the body is yours.
"""

from __future__ import annotations

from cogno_sync.workers.heartbeat import (
    DEFAULT_STATE_DIR,
    STALE_AFTER_S,
    STATE_DIR_ENV,
    Heartbeat,
    format_status,
    heartbeat_path,
    is_stale,
    read_heartbeat,
    state_dir,
)
from cogno_sync.workers.singleton import (
    DEFAULT_LOCK_NAMESPACE,
    SingletonLock,
    lock_key,
    singleton_lock,
)

__all__ = [
    "DEFAULT_LOCK_NAMESPACE",
    "SingletonLock",
    "lock_key",
    "singleton_lock",
    "DEFAULT_STATE_DIR",
    "STALE_AFTER_S",
    "STATE_DIR_ENV",
    "Heartbeat",
    "format_status",
    "heartbeat_path",
    "is_stale",
    "read_heartbeat",
    "state_dir",
]
