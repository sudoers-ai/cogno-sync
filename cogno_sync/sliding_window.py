"""An exact sliding window over TWO keys: the contact who sends, and the tenant who pays.

A token bucket (:mod:`cogno_sync.ratelimit`) answers "is this caller going too fast?" with a
refill rate. This module answers a different question, "were there already N in the last minute,
or in the last hour?", and it answers it for two keys at once: one **contact** (a person, a
device, a bot) and the **tenant** the contact's traffic is billed to (an account, a workspace).
The two are not interchangeable. A bucket with ``burst=10, rate=10/min`` lets 10 through at once
and then one every 6 s, about 610 an hour, which is not "10 a minute" to whoever counted a
history to choose the number.

**The rule.** A delivery at ``t`` is refused when ``limit`` deliveries were already ADMITTED after
``t - width``, for any configured window. An admitted instant AHEAD of ``t`` counts like any other:
two workers read their clocks and then race to the store, so the earlier instant may land last. A
refused delivery does **not** spend the budget: if it did, a bot that keeps sending would keep the
window full forever, and the brake would turn into a ban. Admission is all-or-nothing over the two
keys.

**One definition, three readers.** :func:`evaluate` is the whole decision and it is PURE: the
instant is an argument, never a clock read. :class:`InMemoryRateStore`, :class:`RedisRateStore`
and :func:`replay` all call it. The last one runs the rule over a recorded history, so limits can
be sized from real traffic with the code that will enforce them, and not with a second one.

**Episodes, so that a refusal can be SAID once.** A run of refusals is one episode, and it ends
when the window that opened it holds no admitted delivery any more. A refusal that comes after a
slot drained, but before the window emptied, belongs to the same episode. :class:`Refusal`
reports the first refusal of an episode (``new_episode``: record it, alert on it) and whether
this contact still has to be told (``notify``). Answering every refused message is how two
automations amplify each other.

**What is yours:** the limits, the two keys, the clock, what a refused contact reads, and what
happens when a store cannot answer. Unlike the adapters that fail open by themselves,
:class:`RedisRateStore` admits nothing and refuses nothing on a failure: it RAISES, and the CALLER
decides. The two things it raises ask for opposite answers. :class:`RateStoreContended` means the
store is up and other deliveries on the same keys keep landing first, which is what a flood looks
like: REFUSE that delivery. Any other error means nothing is being counted, and only the caller
knows whether an uncounted delivery should pass. For a cost guard it should: catch, log, admit.
"""

from __future__ import annotations

import asyncio
import json
import math
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Iterable, Optional, Protocol, Sequence, Union, runtime_checkable

from cogno_sync._redis import _RedisAdapter

MINUTE_S = 60.0
HOUR_S = 3600.0

#: Which key refused: the closed alphabet of :attr:`Refusal.code`.
RATE_LIMITED_CONTACT = "rate_limited_contact"
RATE_LIMITED_TENANT = "rate_limited_tenant"


# ── the limits ───────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class RateLimits:
    """How many ADMITTED deliveries a key may have in each window. ``0`` = that window is off,
    so ``RateLimits()`` is no limit at all."""

    per_minute: int = 0
    per_hour: int = 0

    def windows(self) -> "tuple[tuple[str, float, int], ...]":
        """``(name, width in seconds, limit)`` of each window that is on."""
        out = []
        if self.per_minute > 0:
            out.append(("minute", MINUTE_S, self.per_minute))
        if self.per_hour > 0:
            out.append(("hour", HOUR_S, self.per_hour))
        return tuple(out)

    @property
    def enabled(self) -> bool:
        return bool(self.windows())

    @property
    def horizon_s(self) -> float:
        """The longest window. Nothing older than this can decide anything."""
        return max((width for _, width, _ in self.windows()), default=0.0)


# ── the state of one key, and the decision ───────────────────────────────────────────────

@dataclass(frozen=True)
class Episode:
    """A run of refusals of one key. ``width`` is the window that opened it; the episode ends
    when THAT window holds no admitted delivery any more."""

    opened_at: float
    width: float
    denied: int = 1


@dataclass(frozen=True)
class KeyState:
    """Everything the rule needs to know about one key (a contact, or a tenant).

    ``admitted`` holds the ADMITTED instants inside the horizon, as they landed. Refusals are never
    stored, which also bounds the list by the largest limit. ``told_tenant_episode`` is used on
    a CONTACT key only: the ``opened_at`` of the tenant episode this contact was already told
    about, so each contact is told once per tenant episode without the tenant key having to
    remember every contact.
    """

    admitted: "tuple[float, ...]" = ()
    episode: Optional[Episode] = None
    told_tenant_episode: Optional[float] = None

    @property
    def empty(self) -> bool:
        return not self.admitted and self.episode is None and self.told_tenant_episode is None

    def dumps(self) -> str:
        """The stored form: compact JSON, read back by :meth:`loads`."""
        ep = self.episode
        return json.dumps({"a": list(self.admitted),
                           "e": [ep.opened_at, ep.width, ep.denied] if ep else None,
                           "t": self.told_tenant_episode}, separators=(",", ":"))

    @classmethod
    def loads(cls, raw: "Optional[Union[str, bytes]]") -> "KeyState":
        """A stored state, or a FRESH one for anything unreadable. A corrupt value can only make
        the brake looser for one window, never refuse somebody."""
        if not raw:
            return cls()
        try:
            data = json.loads(raw)
            ep = data.get("e")
            told = data.get("t")
            return cls(admitted=tuple(float(t) for t in data.get("a") or ()),
                       episode=Episode(float(ep[0]), float(ep[1]), int(ep[2])) if ep else None,
                       told_tenant_episode=float(told) if told is not None else None)
        except (ValueError, TypeError, KeyError, IndexError, AttributeError):
            return cls()


@dataclass(frozen=True)
class Refusal:
    """Why a delivery was refused, and what to do about it.

    ``code`` is the key that refused (:data:`RATE_LIMITED_CONTACT`, :data:`RATE_LIMITED_TENANT`)
    and ``window`` is ``"minute"`` or ``"hour"``. ``new_episode`` is the first refusal of that
    key's episode, the one worth a record or an alert. ``notify`` means this CONTACT has not been
    told in this episode.
    """

    code: str
    window: str
    limit: int
    retry_after_s: float
    new_episode: bool
    notify: bool


@dataclass(frozen=True)
class Outcome:
    """The new state of both keys, the refusal (``None`` = admitted), and the episodes that
    were seen to END at this instant (``(code, denied)``, for a log line)."""

    contact: KeyState
    tenant: KeyState
    refusal: Optional[Refusal] = None
    closed: "tuple[tuple[str, int], ...]" = ()

    @property
    def allowed(self) -> bool:
        return self.refusal is None


def _binding_window(admitted: "Sequence[float]", now: float,
                    limits: RateLimits) -> "Optional[tuple[str, float, int, float]]":
    """``(name, width, limit, retry_after_s)`` of the window that refuses a delivery at ``now``,
    or ``None`` if every window admits it. When several refuse, the binding one is the one that
    stays shut longest, since admission needs every window open."""
    worst: "Optional[tuple[str, float, int, float]]" = None
    for name, width, limit in limits.windows():
        inside = sorted(t for t in admitted if t > now - width)
        if len(inside) >= limit:
            # Admission needs at most limit-1 inside; the (n-limit+1)-th oldest must leave.
            retry = max(0.0, inside[len(inside) - limit] + width - now)
            if worst is None or retry > worst[3]:
                worst = (name, width, limit, retry)
    return worst


def _settle(state: KeyState, now: float, limits: RateLimits) -> "tuple[KeyState, Optional[int]]":
    """Forget what is older than the horizon, and close the episode if its window emptied.
    Returns the settled state and, if an episode ended, how many deliveries it refused."""
    horizon = limits.horizon_s
    admitted = tuple(t for t in state.admitted if t > now - horizon) if horizon else ()
    episode: Optional[Episode] = state.episode
    closed: Optional[int] = None
    if episode is not None and not any(t > now - episode.width for t in admitted):
        closed = episode.denied
        episode = None
    return replace(state, admitted=admitted, episode=episode), closed


def _refuse(state: KeyState, now: float, width: float) -> "tuple[KeyState, bool]":
    episode = state.episode
    if episode is None:
        return replace(state, episode=Episode(opened_at=now, width=width)), True
    return replace(state, episode=replace(episode, denied=episode.denied + 1)), False


def evaluate(contact: KeyState, tenant: KeyState, now: float, *,
             contact_limits: RateLimits, tenant_limits: RateLimits) -> Outcome:
    """The whole decision for ONE delivery at ``now`` (epoch seconds). Pure.

    The contact's own limit is decided FIRST: a contact over it is refused with its own code,
    and neither spends nor opens the tenant's episode, so an alert about the tenant is about the
    tenant and not about one contact. Admission is all-or-nothing: a delivery either records on
    BOTH keys or on neither.
    """
    contact, c_closed = _settle(contact, now, contact_limits)
    tenant, t_closed = _settle(tenant, now, tenant_limits)
    closed = tuple((code, n) for code, n in ((RATE_LIMITED_CONTACT, c_closed),
                                             (RATE_LIMITED_TENANT, t_closed)) if n is not None)

    hit = _binding_window(contact.admitted, now, contact_limits)
    if hit is not None:
        name, width, limit, retry = hit
        contact, new = _refuse(contact, now, width)
        return Outcome(contact, tenant, Refusal(RATE_LIMITED_CONTACT, name, limit, retry,
                                                new_episode=new, notify=new), closed)

    hit = _binding_window(tenant.admitted, now, tenant_limits)
    if hit is not None:
        name, width, limit, retry = hit
        tenant, new = _refuse(tenant, now, width)
        opened = tenant.episode.opened_at if tenant.episode else now
        notify = contact.told_tenant_episode != opened
        if notify:
            contact = replace(contact, told_tenant_episode=opened)
        return Outcome(contact, tenant, Refusal(RATE_LIMITED_TENANT, name, limit, retry,
                                                new_episode=new, notify=notify), closed)

    if contact_limits.enabled:
        contact = replace(contact, admitted=contact.admitted + (now,))
    if tenant_limits.enabled:
        tenant = replace(tenant, admitted=tenant.admitted + (now,))
    return Outcome(contact, tenant, None, closed)


# ── the replay ───────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Trip:
    """One delivery the live rule would have refused."""

    sender: str
    at: float
    code: str
    window: str
    new_episode: bool
    notify: bool


def _seconds(instant: "Union[float, int, datetime]") -> float:
    return instant.timestamp() if isinstance(instant, datetime) else float(instant)


def replay(deliveries: "Iterable[tuple[str, Union[float, int, datetime]]]", *,
           contact_limits: RateLimits, tenant_limits: RateLimits = RateLimits()) -> "list[Trip]":
    """Every refusal the live guard would have made over ``(sender, instant)`` deliveries of
    ONE tenant, through the same :func:`evaluate` the stores run.

    Instants are epoch seconds or aware ``datetime``. Deliveries are taken in time order; the
    sort is stable, so ties keep the order given. The sender is the contact key: any string that
    identifies a contact in the source. The tenant's ceiling is off unless it is given.
    """
    contacts: "dict[str, KeyState]" = {}
    tenant = KeyState()
    trips: "list[Trip]" = []
    timeline = sorted(((str(s), _seconds(t)) for s, t in deliveries), key=lambda d: d[1])
    for sender, at in timeline:
        out = evaluate(contacts.get(sender, KeyState()), tenant, at,
                       contact_limits=contact_limits, tenant_limits=tenant_limits)
        contacts[sender], tenant = out.contact, out.tenant
        if out.refusal is not None:
            r = out.refusal
            trips.append(Trip(sender, at, r.code, r.window, r.new_episode, r.notify))
    return trips


# ── the stores ───────────────────────────────────────────────────────────────────────────

@runtime_checkable
class RateStore(Protocol):
    """Runs :func:`evaluate` for one delivery ATOMICALLY over the two keys it touches. The two
    keys share one keyspace, so the caller makes them distinct (``"c:…"`` and ``"t:…"``)."""

    async def evaluate(self, contact_key: str, tenant_key: str, now: float, *,
                       contact_limits: RateLimits, tenant_limits: RateLimits) -> Outcome: ...


class RateStoreContended(RuntimeError):
    """The shared store could not land a decision after its retries. Nothing was counted.

    Other workers kept writing the same two keys, so the store WORKS and the keys are busy.
    REFUSE the delivery: admitting it would let a flood through exactly when it is a flood."""


def _horizon(contact_limits: RateLimits, tenant_limits: RateLimits) -> float:
    return max(contact_limits.horizon_s, tenant_limits.horizon_s)


class InMemoryRateStore:
    """Per-process state: exact for one process, N× looser across N workers.

    Empty states are not kept, and a periodic sweep drops the keys whose own horizon has passed:
    the one of the limits they were last decided with (their windows have emptied by definition).
    One store can therefore serve callers with different limits, and the map is bounded by the
    contacts active inside the longest window.
    """

    def __init__(self, *, sweep_every: int = 512) -> None:
        self._states: "dict[str, tuple[KeyState, float]]" = {}     # key → (state, expires at)
        self._lock = asyncio.Lock()
        self._sweep_every = max(1, sweep_every)
        self._calls = 0

    def keys(self) -> "set[str]":
        return set(self._states)

    async def evaluate(self, contact_key: str, tenant_key: str, now: float, *,
                       contact_limits: RateLimits, tenant_limits: RateLimits) -> Outcome:
        async with self._lock:
            self._calls += 1
            if self._calls % self._sweep_every == 0:
                self._sweep(now)
            contact = self._states.get(contact_key, (KeyState(), now))[0]
            tenant = self._states.get(tenant_key, (KeyState(), now))[0]
            out = evaluate(contact, tenant, now, contact_limits=contact_limits,
                           tenant_limits=tenant_limits)
            expires = now + _horizon(contact_limits, tenant_limits)
            self._put(contact_key, out.contact, expires)
            self._put(tenant_key, out.tenant, expires)
            return out

    def _put(self, key: str, state: KeyState, expires: float) -> None:
        if state.empty:
            self._states.pop(key, None)
        else:
            self._states[key] = (state, expires)

    def _sweep(self, now: float) -> None:
        # By each entry's OWN horizon: the limits of the call that happens to sweep say nothing
        # about how long another contact's window is.
        stale = [k for k, (_, expires) in self._states.items() if expires <= now]
        for key in stale:
            del self._states[key]


class RedisRateStore(_RedisAdapter):
    """Shared state across workers: one JSON value per key, written with ``WATCH``/``MULTI``.

    The rule stays in Python (:func:`evaluate`), not in a Lua copy of it: a second copy is the
    thing :func:`replay` could not see. The transaction only makes the read-decide-write atomic:
    when another worker touched either key in between, ``EXEC`` fails and this one re-reads and
    decides again, up to ``max_attempts``. Keys expire one second past the longest window, so the
    keyspace is bounded by the contacts active inside it.

    The deliveries of ONE process take turns on an ``asyncio.Lock``, so a burst never contends
    with itself and the retries are left for what they are for, another worker. Build one store
    per process and share it. When Redis fails, everybody already waiting for a turn receives that
    same error instead of asking again: a hung Redis costs a queue one timeout, not one each. How
    long that is belongs to the client (its ``socket_timeout`` and its retries).

    ``now`` comes from the caller, so the workers' clocks must agree to within what the windows
    can bear. On a Redis Cluster both keys must hash to one slot (a ``{hash tag}`` in each).

    **Errors PROPAGATE** (see the module docstring): :class:`RateStoreContended` is a delivery to
    refuse; on anything else the caller decides what an uncounted delivery is worth.
    """

    def __init__(self, client: Any = None, *, url: str = "", key_prefix: str = "cogno:inrate:",
                 max_attempts: int = 5) -> None:
        super().__init__(client, url=url, key_prefix=key_prefix)
        self._attempts = max(1, max_attempts)
        self._lock = asyncio.Lock()
        self._failure: Optional[Exception] = None   # the last error of the store, never contention

    async def evaluate(self, contact_key: str, tenant_key: str, now: float, *,
                       contact_limits: RateLimits, tenant_limits: RateLimits) -> Outcome:
        from redis.exceptions import WatchError     # lazy: the [redis] extra
        ck, tk = self._key(contact_key), self._key(tenant_key)
        ttl = int(math.ceil(_horizon(contact_limits, tenant_limits))) + 1
        before = self._failure
        async with self._lock:
            if self._failure is not None and self._failure is not before:
                raise self._failure.with_traceback(None)    # it failed while this one waited
            for _ in range(self._attempts):
                try:
                    async with self._conn().pipeline(transaction=True) as pipe:
                        await pipe.watch(ck, tk)
                        raw_c, raw_t = await pipe.get(ck), await pipe.get(tk)
                        out = evaluate(KeyState.loads(raw_c), KeyState.loads(raw_t), now,
                                       contact_limits=contact_limits, tenant_limits=tenant_limits)
                        pipe.multi()
                        self._put(pipe, ck, raw_c, out.contact, ttl)
                        self._put(pipe, tk, raw_t, out.tenant, ttl)
                        await pipe.execute()
                        return out
                except WatchError:
                    continue
                except Exception as exc:
                    self._failure = exc
                    raise
        raise RateStoreContended(f"no decision landed after {self._attempts} attempts")

    @staticmethod
    def _put(pipe: Any, key: str, raw: Any, state: KeyState, ttl: int) -> None:
        if state.empty:
            if raw:
                pipe.delete(key)
            return
        pipe.set(key, state.dumps(), ex=ttl)


__all__ = [
    "RATE_LIMITED_CONTACT", "RATE_LIMITED_TENANT", "MINUTE_S", "HOUR_S", "RateLimits", "Episode",
    "KeyState", "Refusal", "Outcome", "Trip", "evaluate", "replay", "RateStore",
    "RateStoreContended", "InMemoryRateStore", "RedisRateStore",
]
