"""The middleware, through a real application: what is refused, how, and what the route is told."""

from __future__ import annotations

import logging

import pytest
from starlette.applications import Starlette
from starlette.datastructures import URL
from starlette.requests import HTTPConnection
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route, WebSocketRoute
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from cogno_sync.http_limits.asgi import RESULT, HttpLimitMiddleware, refusal
from cogno_sync.http_limits.buckets import ProcessBuckets
from cogno_sync.http_limits.limits import Allowance, Limit, Limiter, LimitResult, Outcome
from cogno_sync.http_limits.routes import RouteLimit, RouteLimiter

TWO = Allowance(burst=2, rate_per_sec=0.1)


class Down:
    async def take(self, limit, caller, allowance):
        raise ConnectionError("redis://user:secret@example.com")


async def _echo(request):
    body = await request.body()
    return JSONResponse({"read": len(body), "result": request.scope[RESULT].outcome.value})


async def _socket(websocket):
    await websocket.accept()
    await websocket.send_text(websocket.scope[RESULT].outcome.value)
    await websocket.close()


def _app(store=None, *, protected=True, answer=None, bypass=None, key=None, prefixes=("/door",)):
    routes = RouteLimiter(
        [RouteLimit(Limit("door", TWO, protected), prefixes,
                    key or (lambda request: request.headers.get("x-badge", "")))],
        Limiter(store or ProcessBuckets(clock=lambda: 9.0)), bypass=bypass)
    app = Starlette(routes=[Route("/door/{token}", _echo, methods=["GET", "POST"]), Route("/open", _echo),
                            WebSocketRoute("/door/{token}/live", _socket),
                            Mount("/inside", routes=[Route("/door", _echo)])])
    app.add_middleware(HttpLimitMiddleware, routes=routes, answer=answer)
    return TestClient(app)


NORA = {"x-badge": "nora"}


def test_over_the_limit_it_is_a_429_that_says_how_long():
    client = _app()
    assert [client.get("/door/1", headers=NORA).status_code for _ in range(2)] == [200, 200]
    refused = client.get("/door/2", headers=NORA)
    assert refused.status_code == 429 and refused.headers["retry-after"] == "11"
    assert refused.json() == {"detail": "rate limit exceeded"}
    assert client.get("/door/1", headers={"x-badge": "otto"}).status_code == 200
    assert client.get("/open", headers=NORA).json()["result"] == "unlimited"


def test_the_route_finds_the_whole_body():
    answer = _app().post("/door/1", headers=NORA, content=b"x" * 70_000)
    assert answer.json() == {"read": 70_000, "result": "allowed"}


def test_a_protected_route_is_shut_while_nothing_can_count(caplog):
    with caplog.at_level(logging.INFO):
        refused = _app(Down()).get("/door/aeb90210", headers=NORA)
    assert refused.status_code == 503 and refused.json() == {"detail": "temporarily unavailable"}
    assert "retry-after" not in refused.headers
    said = [r for r in caplog.records if r.name.startswith("cogno_sync")]
    assert [r.getMessage() for r in said] == ["event=http_limit_closed limit=door error=ConnectionError"]


def test_the_other_routes_go_on_and_are_told_that_nobody_counted():
    client = _app(Down(), protected=False)
    assert [client.get("/door/1", headers=NORA).json()["result"] for _ in range(5)] == ["uncounted"] * 5


def test_nothing_about_the_caller_reaches_a_log_or_the_answer(caplog):
    """The path holds a one-time token, the header a badge, and the store's error a password."""
    with caplog.at_level(logging.DEBUG):
        texts = []
        for client in (_app(), _app(Down()), _app(Down(), protected=False)):
            for _ in range(3):
                texts.append(client.get("/door/aeb90210", headers={"x-badge": "badge-3141"}).text)
        texts.append(_app().get("/door/aeb90210").text)                 # nobody named
    said = [r for r in caplog.records if r.name.startswith("cogno_sync")]
    assert len(said) == 8
    everything = "".join(texts) + "".join(f"{r.getMessage()}{vars(r)}" for r in said)
    for private in ("aeb90210", "badge-3141", "secret", "example.com", "testclient"):
        assert private not in everything


def test_a_caller_the_key_does_not_name_is_refused():
    assert _app(protected=False).get("/door/1").status_code == 503


def test_a_key_that_reads_the_body_is_an_error_and_not_a_way_in():
    def key(request):
        request.stream().__anext__().send(None)
        return "nora"

    assert _app(key=key).post("/door/1", content=b"nora").status_code == 503


def test_who_the_application_lets_by_goes_on():
    client = _app(Down(), bypass=lambda request: request.headers.get("x-badge") == "inner")
    assert client.get("/door/1", headers={"x-badge": "inner"}).json()["result"] == "bypassed"
    assert client.get("/door/1", headers=NORA).status_code == 503


def test_the_refusal_can_be_in_your_own_words():
    seen = []

    def answer(request, result):
        seen.append((request.url.path, result))
        return PlainTextResponse("one moment", status_code=418)

    client = _app(answer=answer)
    texts = [client.get("/door/1", headers=NORA).status_code for _ in range(3)]
    assert texts == [200, 200, 418]
    assert seen == [("/door/1", LimitResult(Outcome.OVER, "door", retry_after=10.0))]


def test_the_path_is_the_one_the_server_decoded_and_not_the_one_of_the_url(monkeypatch):
    """``request.url`` is put together with the ``Host`` header, which the caller writes, and in some
    versions of Starlette ``Host: shop.example/x`` moves its path. Here the URL says a path with no limit
    whatever the version does."""
    monkeypatch.setattr(HTTPConnection, "url", property(lambda request: URL("http://shop.example/x/door/1")))
    client = _app()
    assert [client.get("/door/1", headers=NORA).status_code for _ in range(4)] == [200, 200, 429, 429]
    assert client.get("/%64oor/1", headers=NORA).status_code == 429
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/door/1/live", headers=NORA):
            raise AssertionError("it was accepted")


@pytest.mark.parametrize("host", ["shop.example/x", "shop.example?x=", "shop.example#", "a@b/c"])
def test_no_host_header_moves_a_call_out_of_its_limit(host):
    client = _app()
    codes = [client.get("/door/1", headers={**NORA, "host": host}).status_code for _ in range(4)]
    assert codes == [200, 200, 429, 429]


@pytest.mark.parametrize("prefix", ["/door", "/inside/door", "/front/inside/door"])
def test_a_limit_is_found_behind_a_proxy_and_inside_a_mount(prefix):
    """The server sends the path with what the proxy put in front of it."""
    client = _app(prefixes=(prefix,))
    client = TestClient(client.app, root_path="/front")
    path = "/front/inside/door" if "inside" in prefix else "/front/door/1"
    assert [client.get(path, headers=NORA).status_code for _ in range(3)] == [200, 200, 429]


@pytest.mark.parametrize("prefix", ["/open", "/open/"])
@pytest.mark.parametrize("path", ["/open", "/open%0A"], ids=["as it is", "with a line feed"])
def test_both_forms_of_a_prefix_limit_every_path_that_reaches_the_route(prefix, path):
    """Some versions of the router run ``/open`` for ``/open%0A`` (a pattern takes one line feed at
    the end) and others answer 404. Either way the call is counted: the limit never depends on it."""
    client = _app(prefixes=(prefix,))
    codes = [client.get(path, headers=NORA).status_code for _ in range(7)]
    assert 429 not in codes[:2] and codes[2:] == [429] * 5
    assert codes[0] == codes[1] and (path != "/open" or codes[0] == 200)


@pytest.mark.parametrize("front", ["/front", "/front/", "/", ""], ids=["a front", "with its slash", "a slash", "none"])
def test_a_front_that_ends_with_a_slash_takes_no_limit_away(front):
    """The server puts it before the path as it is, so there are two slashes, and the route still runs."""
    client, url = TestClient(_app().app, root_path=front), f"http://testserver{front}/door/1"
    assert [client.get(url, headers=NORA).status_code for _ in range(8)] == [200] * 2 + [429] * 6


@pytest.mark.parametrize("scope", [{}, {"root_path": None}, {"root_path": ""}],
                         ids=["not there", "none", "empty"])
async def test_a_server_that_says_nothing_of_what_is_in_front(scope):
    async def app(scope, receive, send):
        assert scope["cogno_sync.http_limits"] == LimitResult(Outcome.ALLOWED, "door")
        reached.append(scope["path"])

    async def send(message):
        sent.append(message)

    reached, sent = [], []
    routes = RouteLimiter([RouteLimit(Limit("door", TWO), ("/door",), lambda request: request.method)],
                          Limiter(ProcessBuckets(clock=lambda: 9.0)))
    for _ in range(3):
        await HttpLimitMiddleware(app, routes=routes)(
            {"type": "http", "method": "GET", "path": "/door", "headers": [], **scope}, None, send)
    assert reached == ["/door"] * 2 and sent[0]["status"] == 429


# ── a WebSocket, and what is not a call ──────────────────────────────────────────────

def test_the_handshake_of_a_websocket_is_counted_and_closed_before_it_is_accepted():
    client = _app()
    for _ in range(2):
        with client.websocket_connect("/door/1/live", headers=NORA) as socket:
            assert socket.receive_text() == "allowed"
    with pytest.raises(WebSocketDisconnect) as refused:
        with client.websocket_connect("/door/1/live", headers=NORA):
            raise AssertionError("it was accepted")
    assert refused.value.code == 1013
    assert client.get("/door/1", headers=NORA).status_code == 429        # the same bucket


def test_the_functions_get_a_connection_for_a_websocket_and_a_request_for_the_rest():
    seen = []
    client = _app(key=lambda request: seen.append((type(request).__name__, request.url.path)) or "nora")
    client.get("/door/1")
    with client.websocket_connect("/door/1/live"):
        pass
    assert seen == [("Request", "/door/1"), ("HTTPConnection", "/door/1/live")]


def test_the_applications_own_start_and_stop_go_through():
    ran = []

    async def app(scope, receive, send):
        ran.append(scope["type"])
        await send({"type": f"{scope['type']}.startup.complete"})
        await receive()
        await send({"type": f"{scope['type']}.shutdown.complete"})

    routes = RouteLimiter([RouteLimit(Limit("door", TWO), ("/",), lambda request: "a")], Limiter(Down()))
    with TestClient(HttpLimitMiddleware(app, routes=routes)):
        pass
    assert ran == ["lifespan"]


def test_it_takes_routes_and_nothing_else():
    with pytest.raises(TypeError, match="RouteLimiter"):
        HttpLimitMiddleware(None, routes=[("/door", 5)])


@pytest.mark.parametrize("retry_after, header", [(0.0, "1"), (0.2, "1"), (1.0, "2"), (59.99, "60")])
def test_the_wait_is_never_told_shorter_than_it_is(retry_after, header):
    result = LimitResult(Outcome.OVER, "door", retry_after=retry_after)
    assert refusal(result).headers["retry-after"] == header
