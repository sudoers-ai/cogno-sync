"""The middleware that asks a :class:`~cogno_sync.http_limits.routes.RouteLimiter` before a route runs.

It needs Starlette (the ``[asgi]`` extra). It is a plain ASGI application around yours, so a stream passes
through it untouched, and it decides before anything of the body is read.
"""

from __future__ import annotations

from typing import Any, Callable, Optional

from starlette.requests import HTTPConnection, Request
from starlette.responses import JSONResponse, Response
from starlette.websockets import WebSocketClose

from cogno_sync.http_limits.limits import LimitResult, Outcome
from cogno_sync.http_limits.routes import RouteLimiter

#: Where the answer is left in the ASGI scope: ``request.scope[RESULT]``. A route that has to know whether
#: its call was really counted finds an ``Outcome.UNCOUNTED`` there.
RESULT = "cogno_sync.http_limits"

#: The ``detail`` of the two refusals below.
OVER_LIMIT = "rate limit exceeded"
CANNOT_SERVE = "temporarily unavailable"
#: The code a refused WebSocket is closed with: "try again later".
_TRY_AGAIN_LATER = 1013


def refusal(result: LimitResult) -> Response:
    """``429`` with ``Retry-After`` for a caller over the limit, and ``503`` for a call that could not be
    counted. Neither says which limit it was."""
    if result.outcome is Outcome.OVER:
        return JSONResponse({"detail": OVER_LIMIT}, status_code=429,
                            headers={"Retry-After": str(int(result.retry_after) + 1)})
    return JSONResponse({"detail": CANNOT_SERVE}, status_code=503)


class HttpLimitMiddleware:
    """Refuses a call that is over one of ``routes``' limits, or that a protected one could not count.

    ``answer`` takes the request and the result, and returns the refusal in your own words; without one it
    is :func:`refusal`. It is also the place for a log line of your own about who was refused. Like the
    functions of ``routes``, it gets the request without its body: reading it there is an error, and the
    route finds it whole.

    A WebSocket's handshake is counted like any other call, and closed before it is accepted when it is
    refused. ``key`` and ``bypass`` get a ``starlette.requests.HTTPConnection`` for it: the headers, the
    client and the path, with no method.

    Mount it OUTSIDE whatever is expensive to reach. What it lets through is in the scope, under
    :data:`RESULT`."""

    def __init__(self, app: Any, *, routes: RouteLimiter,
                 answer: "Optional[Callable[[Request, LimitResult], Response]]" = None) -> None:
        if not isinstance(routes, RouteLimiter):
            raise TypeError("routes must be a RouteLimiter")
        self.app = app
        self._routes, self._answer = routes, answer

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        kind = scope["type"]
        if kind not in ("http", "websocket"):            # the application's own start and stop
            await self.app(scope, receive, send)
            return
        request: HTTPConnection = Request(scope) if kind == "http" else HTTPConnection(scope)
        result = await self._routes.check(request, path=scope["path"],
                                          root_path=scope.get("root_path") or "")
        if result.allowed:
            scope[RESULT] = result
            await self.app(scope, receive, send)
        elif not isinstance(request, Request):
            await WebSocketClose(code=_TRY_AGAIN_LATER)(scope, receive, send)
        else:
            answer = refusal(result) if self._answer is None else self._answer(request, result)
            await answer(scope, receive, send)


__all__ = ["HttpLimitMiddleware", "refusal", "RESULT", "OVER_LIMIT", "CANNOT_SERVE"]
