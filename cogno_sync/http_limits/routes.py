"""Which limits a path is under, who is calling, and who is not counted.

A path is under EVERY limit one of whose prefixes it begins with, not under the first of a list, so a
loose limit written above a strict one does not hide it. The limits are asked in the order given, and the
first refusal is the answer: put the strict one first.

The two things only the application knows are functions it passes in. ``key`` says who is calling, and
``bypass`` whether a call is not counted at all. This module reads no header: an address that a proxy
forwards is worth what the deployment in front is worth, and only the application knows that.
:func:`cogno_sync.asgi.client_ip_key`, told how many proxies to trust, is a good body for a ``key``.
"""

from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass
from typing import Any, Callable, Optional, Sequence

from cogno_sync.http_limits.limits import Limit, Limiter, LimitResult, Outcome

log = logging.getLogger(__name__)

#: Who is calling, out of a request. An address, a login, whatever one caller cannot change at will.
KeyOf = Callable[[Any], str]


def _function(value: object, name: str) -> None:
    """A plain function, and not the name of a header, a switch, or a coroutine nobody would await."""
    if not callable(value) or inspect.iscoroutinefunction(value):
        raise TypeError(f"{name} must be a plain function that takes the request")


def _prefixes(value: "Sequence[str]", name: str) -> "tuple[str, ...]":
    """``value`` as path prefixes. One text on its own is refused: it would be read letter by letter."""
    prefixes = () if isinstance(value, (str, bytes)) else tuple(value)
    if not prefixes or not all(isinstance(p, str) and p.startswith("/") for p in prefixes):
        raise ValueError(f"{name} must be one or more paths, each from '/'")
    return prefixes


@dataclass(frozen=True)
class RouteLimit:
    """A :class:`~cogno_sync.http_limits.limits.Limit` over the paths that begin with ``prefixes``, one
    bucket for each caller that ``key`` names. All the prefixes of one ``RouteLimit`` share that bucket.

    A prefix is compared letter by letter: ``/login`` covers ``/login`` and ``/login/x``, and ``/logins``
    too. End it with ``/`` when it must not: ``/login/`` covers ``/login`` and ``/login/x``, and not
    ``/logins``.

    ``key`` returns a text that is not empty. When it raises, or returns anything else, the call is
    refused, and an error is not a way around the limit. **What it returns is the limit**: a caller who
    can choose it (a header, a cookie, a token anybody can mint) gets a new bucket whenever they like."""

    limit: Limit
    prefixes: "tuple[str, ...]"
    key: KeyOf

    def __post_init__(self) -> None:
        if not isinstance(self.limit, Limit):
            raise TypeError("limit must be a Limit")
        object.__setattr__(self, "prefixes", _prefixes(self.prefixes, "prefixes"))
        _function(self.key, "key")


class RouteLimiter:
    """The limits of an application's paths, asked before the route runs.

    ``bypass`` takes the request and says whether it is not counted. It is the application's own proof
    (a credential it minted for its own inner calls, say), and the only way around a limit. Only the
    literal ``True`` lets a call by: a function that raises, or answers anything else, lets nobody by, and
    without a function nobody is let by. It is asked only for a path that has a limit."""

    def __init__(self, routes: "Sequence[RouteLimit]", limiter: Limiter, *,
                 bypass: "Optional[Callable[[Any], bool]]" = None) -> None:
        self._routes = tuple(routes)
        if not self._routes or not all(isinstance(route, RouteLimit) for route in self._routes):
            raise ValueError("routes must be one or more RouteLimit")
        if len({route.limit.name for route in self._routes}) != len(self._routes):
            raise ValueError("two limits have the same name: they would share their buckets")
        if not isinstance(limiter, Limiter):
            raise TypeError("limiter must be a Limiter")
        if bypass is not None:
            _function(bypass, "bypass")
        self._limiter, self._bypass = limiter, bypass

    async def check(self, request: Any, *, path: str, root_path: str = "") -> LimitResult:
        """Is this call within the limits of ``path``? ``path`` and ``root_path`` are the ones of the ASGI
        scope: the path as the server decoded it, never one rebuilt from a header."""
        under = [route for route in self._routes if begins(path, root_path, route.prefixes)]
        if not under:
            return LimitResult(Outcome.UNLIMITED)
        if self._lets_by(request):
            return LimitResult(Outcome.BYPASSED, under[0].limit.name)
        return await self._limiter.check_each((route.limit, _caller(route, request)) for route in under)

    def _lets_by(self, request: Any) -> bool:
        if self._bypass is None:
            return False
        try:
            return self._bypass(request) is True
        except Exception as exc:  # noqa: BLE001 — a proof that fails proves nothing
            log.warning("event=http_limit_bypass_failed error=%s", type(exc).__name__)
            return False


def _caller(route: RouteLimit, request: Any) -> str:
    """Who ``key`` says is calling, and nobody when it cannot say: that call is refused."""
    try:
        return route.key(request)
    except Exception as exc:  # noqa: BLE001 — it cannot be named, so it cannot be counted
        log.warning("event=http_limit_key_failed limit=%s error=%s", route.limit.name, type(exc).__name__)
        return ""


def begins(path: str, root_path: str, prefixes: "Sequence[str]", *, whole: bool = False) -> bool:
    """Does ``path`` begin with one of ``prefixes``? With ``whole`` the prefix must end where a part of
    the path ends: ``/admin`` is not ``/administrator``, and ``/admin/`` is the same as ``/admin``.

    ``root_path`` is what a proxy, or a mount, put in front of the application. Servers differ in whether
    ``path`` has it, and people differ in whether they write it, so the prefix may begin at any ``/`` of
    it. A prefix that is written without it is still the prefix of that route. A ``root_path`` that ends
    in ``/`` counts whole: a server puts it before the path as it is, and leaves two slashes.

    A prefix that ends in ``/`` covers the path without it too, because that is the route it names. One
    line feed at the end of ``path`` is not read: the pattern of a route lets it by."""
    root = root_path.rstrip("/")
    full = path if path == root or path.startswith(root + "/") else root + path
    starts = [at for at in range(len(root_path) + 1) if full.startswith("/", at)]
    full = full.removesuffix("\n") + "/"
    asked = [prefix.rstrip("/") + "/" for prefix in prefixes] if whole else prefixes
    return any(full.startswith(prefix, at) for at in starts for prefix in asked)


def signed_in_or(identify: "Callable[[Any], Optional[str]]", otherwise: KeyOf, *,
                 only_under: "Sequence[str]") -> KeyOf:
    """A ``key`` for a route where some callers have proved who they are and the others have not.

    ``identify`` returns the id of the caller whose proof it has VERIFIED, and ``None`` for everybody
    else; an id that was only read out of a token is one that anybody can write. ``otherwise`` names the
    rest, by address as a rule. The two never meet: a login called like an address has a bucket of its own.

    ``only_under`` is where an id counts, and it has no default. Where anybody can open an account, a
    login is not one caller: each new account would be a new bucket. So name the paths whose logins you
    gave out yourself; anywhere else the call is ``otherwise``'s, signed in or not. The paths end where a
    part of the path ends: ``/staff`` and ``/staff/`` both cover ``/staff`` and ``/staff/orders``, and
    not ``/staffing``. ``/`` is every path.

    When ``identify`` raises, the caller is ``otherwise``'s too."""
    _function(identify, "identify")
    _function(otherwise, "otherwise")
    prefixes = _prefixes(only_under, "only_under")

    def key(request: Any) -> str:
        scope = request.scope
        if begins(scope["path"], scope.get("root_path") or "", prefixes, whole=True):
            who = _identified(identify, request)
            if who:
                return f"user:{who}"
        rest = otherwise(request)
        return f"address:{rest}" if isinstance(rest, str) and rest.strip() else ""

    return key


def _identified(identify: "Callable[[Any], Optional[str]]", request: Any) -> str:
    try:
        who = identify(request)
    except Exception as exc:  # noqa: BLE001 — a proof that cannot be checked is no proof
        log.warning("event=http_limit_identify_failed error=%s", type(exc).__name__)
        return ""
    return who if isinstance(who, str) and who.strip() else ""


__all__ = ["KeyOf", "RouteLimit", "RouteLimiter", "signed_in_or", "begins"]
