"""ASGI edge helpers — the rate-limit middleware and the bounded body reads.

This is the only module here that needs a web framework, so it lives apart and behind the
``[asgi]`` extra (Starlette): importing :mod:`cogno_sync` itself never pulls one in. One function
goes further and needs FastAPI, :func:`capped_body_route`; it imports it when it is CALLED (the
``[fastapi]`` extra), so a plain Starlette application uses everything else here without it.

* :class:`RateLimitMiddleware` applies a :class:`~cogno_sync.ratelimit.RateLimiter` to the
  guarded path prefixes and answers ``429`` with a ``Retry-After`` header.
* :func:`read_capped_body` reads a request body incrementally and gives up past a limit,
  instead of buffering an unbounded stream into the worker's heap.
* :func:`read_bounded` is that same read with the refusal already written: ``413`` past the
  limit, and ``408`` when a body does not arrive within a wait the caller sets.
* :func:`capped_body_route` puts it in front of a FastAPI route whose body is a pydantic model,
  which the framework would otherwise read whole before any code of the route runs.
"""

from __future__ import annotations

import asyncio
import logging
import re
from ipaddress import IPv6Address, IPv6Network, ip_address
from typing import TYPE_CHECKING, Any, Callable, Mapping, Optional, Sequence
from urllib.parse import quote

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse

from cogno_sync.ratelimit import RateLimiter

if TYPE_CHECKING:
    from fastapi.routing import APIRoute        # the [fastapi] extra, lazy at runtime

log = logging.getLogger(__name__)

# Every path. Narrow it per deployment: which routes are worth guarding is a property of the
# application, never of this library.
ALL_PATHS: tuple[str, ...] = ("/",)

# A generous ceiling for a machine-to-machine POST (batched webhook events and the like).
DEFAULT_MAX_BODY_BYTES = 2 * 1024 * 1024

# A ceiling for the JSON an interactive application saves (a form, a settings page). A FILE does
# not belong under it: read a file as raw bytes, in a route with a ceiling of its own.
MAX_JSON_BODY_BYTES = 2 * 1024 * 1024

# The ``detail`` of the two refusals below, for a route with no wording of its own.
BODY_TOO_LARGE = "request body too large"
BODY_TOO_SLOW = "the request body did not arrive in time"

# What a path may hold unquoted in a log line, besides letters and digits.
_PATH_CHARACTERS = "/:@!$&'()*+,;=-._~"

# How some proxies write an address: ``[2001:db8::5]``, ``[2001:db8::5]:4711``, ``192.0.2.7:4711``.
_DRESSED = re.compile(r"\[([^\]]+)\](?::\d+)?|([\d.]+):\d+")


def client_ip_key(request: Request, *, trusted_proxy_hops: int = 1) -> str:
    """The caller's IP, resolved against the number of TRUSTED reverse proxies in front.

    The real client is the entry the OUTERMOST trusted proxy recorded — the N-th from the RIGHT
    of ``X-Forwarded-For``, since each proxy appends the address it received the connection
    from. Taking the leftmost hop is spoofable: a caller sets ``X-Forwarded-For: <anything>``
    and lands at position 0 with a fresh budget on every request.

    ``trusted_proxy_hops=0`` ignores the header entirely (the app is directly exposed). A chain
    shorter than the hop count — a direct hit, or a misconfigured deployment — falls back to the
    peer address, never to a client-controlled value. ``anon`` when there is no peer either: a
    limiter must not crash on a missing client.

    A header that arrived in several lines is one chain, in the order of the lines: a proxy may add
    a line of its own instead of adding to the caller's.

    **An IPv6 caller is the /64 of its address**, ``2001:db8:1:2::/64``: whoever has one connection
    has all of it, and may write from a new address each time. An IPv4 caller is its address, also when
    the socket or the proxy wrote it as IPv6. A port is not part of who is calling.
    """
    peer = request.client.host if request.client else "anon"
    if trusted_proxy_hops <= 0:
        return _one_caller(peer)
    chain = ",".join(request.headers.getlist("x-forwarded-for"))
    hops = [h.strip() for h in chain.split(",") if h.strip()]
    if len(hops) >= trusted_proxy_hops:
        return _one_caller(hops[-trusted_proxy_hops])
    return _one_caller(peer)


def _one_caller(written: str) -> str:
    """What of an address one caller cannot change at will. What is not an address comes back as it is."""
    dressed = _DRESSED.fullmatch(written)
    try:
        address = ip_address((dressed[1] or dressed[2]) if dressed else written)
    except ValueError:
        return written
    if not isinstance(address, IPv6Address):
        return str(address)
    if address.ipv4_mapped is not None:
        return str(address.ipv4_mapped)
    return str(IPv6Network((int(address) >> 64 << 64, 64)))


class RateLimitMiddleware(BaseHTTPMiddleware):
    """429s a request whose key is over budget — but only on the guarded ``prefixes``;
    everything else (a health probe, static assets) passes straight through. The path is the one the
    server decoded, and never the one of ``request.url``, which is made with the ``Host`` header.

    ``key_fn`` decides what is being limited; the default is the caller's IP resolved with
    ``trusted_proxy_hops``. That number is a **constructor argument on purpose**: read from the
    environment at import time it would be fixed for the whole process, invisible to a test, and
    impossible to differ between two apps in one runtime.
    """

    def __init__(self, app: Any, *, limiter: RateLimiter,
                 prefixes: Sequence[str] = ALL_PATHS,
                 key_fn: Optional[Callable[[Request], str]] = None,
                 trusted_proxy_hops: int = 1) -> None:
        super().__init__(app)
        self._limiter = limiter
        self._prefixes = tuple(prefixes)
        self._hops = trusted_proxy_hops
        self._key_fn = key_fn or (lambda r: client_ip_key(r, trusted_proxy_hops=self._hops))

    async def dispatch(self, request: Request, call_next):   # noqa: ANN001,ANN201 — Starlette shape
        path: str = request.scope["path"]
        if path.startswith(self._prefixes):
            key = self._key_fn(request)
            decision = await self._limiter.check(key)
            if not decision.allowed:
                log.warning("event=rate_limited key=%s path=%s", key,
                            quote(path, safe=_PATH_CHARACTERS, errors="replace"))
                return JSONResponse(
                    {"detail": "rate limit exceeded"}, status_code=429,
                    headers={"Retry-After": str(max(1, int(decision.retry_after) + 1))})
        return await call_next(request)


class BodyTooLarge(Exception):
    """Raised when the request body exceeds the cap. Callers answer ``413``."""


async def read_capped_body(request: Request, limit: int = DEFAULT_MAX_BODY_BYTES) -> bytes:
    """Return the body, or raise :class:`BodyTooLarge` without ever buffering past ``limit``.

    Unauthenticated routes are the reason this exists: a signature can only be verified AFTER
    the payload is read, and such routes are usually exempt from an IP limiter too (a provider's
    shared egress addresses would collapse onto one key). ``await request.body()`` buffers the
    whole stream into the worker's heap, so a handful of concurrent multi-GB POSTs is enough to
    OOM-kill the process and take every caller down with it.

    ``Content-Length`` is advisory — simply absent on a ``Transfer-Encoding: chunked`` request —
    so it is a fast pre-check here, never the guard: the running total is.
    """
    declared: Optional[str] = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > limit:
        raise BodyTooLarge()
    parts: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > limit:
            raise BodyTooLarge()
        parts.append(chunk)
    return b"".join(parts)



async def read_bounded(request: Request, *, limit: int, door: str,
                       detail: str = BODY_TOO_LARGE,
                       headers: Optional[Mapping[str, str]] = None,
                       wait_s: Optional[float] = None) -> "tuple[bytes, Optional[JSONResponse]]":
    """``(body, None)``, or ``(b"", <413>)`` when the body passes ``limit`` bytes.

    :func:`read_capped_body` for a route that reads its own body and wants the answer, not the
    exception: a declared ``Content-Length`` over the limit is refused with nothing read, an
    undeclared one at the chunk that crosses the limit. ``detail`` and ``headers`` shape the
    refusal.

    ``door`` names the route for the log line (``event=request_body_too_large``), which carries
    nothing of the request. It must be the CALLER's literal, never a value a client can choose.

    ``wait_s`` bounds the WHOLE read, so a client that trickles bytes, or sends none, does not
    hold the connection: a body that has not arrived by then is a ``408``
    (``event=request_body_timeout``). A client that leaves in the middle gets the same answer,
    which nobody reads, instead of an error in the log. Without ``wait_s`` there is no wait to
    bound, and Starlette's ``ClientDisconnect`` propagates as it does from ``request.body()``."""

    def refusal(status: int, said: str) -> "tuple[bytes, Optional[JSONResponse]]":
        return b"", JSONResponse({"detail": said}, status_code=status,
                                 headers=dict(headers) if headers else None)

    try:
        reading = read_capped_body(request, limit=limit)
        return (await reading if wait_s is None
                else await asyncio.wait_for(reading, timeout=wait_s)), None
    except (asyncio.TimeoutError, ClientDisconnect) as exc:
        if wait_s is None:                       # no wait was asked for: not ours to answer
            raise
        log.info("event=request_body_timeout door=%s left=%s", door,
                 isinstance(exc, ClientDisconnect))
        return refusal(408, BODY_TOO_SLOW)
    except BodyTooLarge:
        log.warning("event=request_body_too_large door=%s limit=%d", door, limit)
        return refusal(413, detail)


def capped_body_route(limit: int, *, door: str) -> "type[APIRoute]":
    """The FastAPI ``route_class`` whose routes answer ``413`` to a body over ``limit`` bytes.

    ``APIRouter(route_class=capped_body_route(64 * 1024, door="signup"))``. FastAPI reads the
    WHOLE body of a route that declares a model before it validates it, and before the route's
    own code or its auth dependency runs. A login in front therefore does not bound anything: a
    stranger's body is buffered in full on its way to the ``401``.

    The body read under the ceiling is handed back to FastAPI through a replaying ``receive``, so
    a request within the limit is parsed, validated and answered exactly as without it.

    The ceiling is on SIZE only: a route of this class has **no deadline of its own**. A body that
    never finishes holds its connection until the server, or the proxy in front, gives up on it.
    A route that needs a deadline reads its own body with ``read_bounded(wait_s=…)``. A client
    that LEAVES in the middle is a ``408`` (``event=request_body_timeout``), which nobody reads,
    and never an error in the log.

    A route that declares no body is left alone: FastAPI reads nothing for it. What counts is the
    body the route declares itself, or through its own or its router's dependencies: declare it
    there. If the route's own code reads the request (a file), bound it there with
    :func:`read_bounded`.

    Needs FastAPI (the ``[fastapi]`` extra), imported here, when the class is built."""
    from fastapi.routing import APIRoute        # lazy: the [fastapi] extra

    class CappedBodyRoute(APIRoute):
        def get_route_handler(self) -> Callable[[Request], Any]:
            handler = super().get_route_handler()
            if self.body_field is None:
                return handler

            async def bounded(request: Request) -> Any:
                try:
                    body, refused = await read_bounded(request, limit=limit, door=door)
                except ClientDisconnect:        # raised out of here it would be a 500
                    log.info("event=request_body_timeout door=%s left=%s", door, True)
                    return JSONResponse({"detail": BODY_TOO_SLOW}, status_code=408)
                if refused is not None:
                    return refused
                pending = True

                async def replay() -> Any:
                    nonlocal pending
                    if pending:
                        pending = False
                        return {"type": "http.request", "body": body, "more_body": False}
                    return await request.receive()      # what follows a body: the disconnect

                return await handler(Request(request.scope, replay))

            return bounded

    return CappedBodyRoute


__all__ = ["RateLimitMiddleware", "client_ip_key", "read_capped_body", "BodyTooLarge",
           "read_bounded", "capped_body_route", "BODY_TOO_LARGE", "BODY_TOO_SLOW",
           "MAX_JSON_BODY_BYTES", "DEFAULT_MAX_BODY_BYTES", "ALL_PATHS"]
