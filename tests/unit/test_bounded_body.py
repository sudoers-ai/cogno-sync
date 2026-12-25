"""The bounded reads that answer for themselves: ``read_bounded`` and ``capped_body_route``.

Each route is driven as RAW ASGI, with the body sent in chunks and, unless a test says so, no
``Content-Length`` — the shape a declared-length check never sees. What is measured is how many
bytes the application TOOK before it answered: a status alone would not tell, because a route that
buffers 8 MB and then says 413 has already spent the heap the ceiling protects.
"""

from __future__ import annotations

import asyncio
import json
import logging
import subprocess
import sys

import pytest
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from pydantic import BaseModel
from starlette.requests import ClientDisconnect

from cogno_sync.asgi import (
    BODY_TOO_LARGE,
    BODY_TOO_SLOW,
    MAX_JSON_BODY_BYTES,
    capped_body_route,
    read_bounded,
)

LIMIT = 32 * 1024
CHUNK = 4096
SENT = 8 * 1024 * 1024


async def _drive(app, path="/w", chunks=(), *, end="done", declared=None):
    """``(status, headers, json body, bytes taken)``. After ``chunks`` the client is ``done``,
    ``hang``s without closing, or ``leave``s."""
    left, sent, taken = list(chunks), [], 0

    async def receive():
        nonlocal taken
        if left:
            chunk = left.pop(0)
            taken += len(chunk)
            return {"type": "http.request", "body": chunk, "more_body": bool(left) or end != "done"}
        if end == "hang":
            await asyncio.sleep(60)
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    headers = [(b"content-type", b"application/json")]
    if declared is not None:
        headers.append((b"content-length", str(declared).encode()))
    await app({"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST",
               "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "",
               "scheme": "http", "headers": headers, "client": ("192.0.2.7", 1),
               "server": ("test", 80)}, receive, send)
    body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    return sent[0]["status"], dict(sent[0]["headers"]), json.loads(body), taken


def _big():
    return [b"a" * CHUNK] * (SENT // CHUNK)


# ── read_bounded ─────────────────────────────────────────────────────────────────────
def _reader(got=None, **kw) -> FastAPI:
    app = FastAPI()

    @app.post("/w")
    async def w(request: Request):
        body, refused = await read_bounded(request, limit=LIMIT, door="upload", **kw)
        if refused is not None:
            assert body == b""
            return refused
        if got is not None:
            got.append(body)
        return {"len": len(body)}

    return app


async def test_a_body_within_the_limit_comes_back_whole():
    got: "list[bytes]" = []
    status, _, said, _ = await _drive(_reader(got), chunks=[b"ab", b"cd"])
    assert (status, said, got) == (200, {"len": 4}, [b"abcd"])


async def test_a_chunked_body_over_the_limit_is_a_413_and_mostly_unread():
    """Mutation: read with ``request.body()`` and check the length after — the status is still
    413 and only the bytes taken say that the heap was spent."""
    status, _, said, taken = await _drive(_reader(), chunks=_big())
    assert (status, said) == (413, {"detail": BODY_TOO_LARGE})
    assert taken <= LIMIT + CHUNK


async def test_a_declared_length_over_the_limit_is_refused_with_NOTHING_read():
    status, _, _, taken = await _drive(_reader(), chunks=_big(), declared=SENT)
    assert (status, taken) == (413, 0)


async def test_a_route_with_a_wording_and_headers_of_its_own_keeps_them():
    app = _reader(detail="that note is too long", headers={"Cache-Control": "no-store"})
    status, headers, said, _ = await _drive(app, chunks=_big())
    assert (status, said) == (413, {"detail": "that note is too long"})
    assert headers[b"cache-control"] == b"no-store"


async def test_the_refusal_is_logged_with_the_door_and_nothing_of_the_request(caplog):
    with caplog.at_level(logging.INFO, logger="cogno_sync.asgi"):
        await _drive(_reader(), chunks=_big())
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("WARNING", f"event=request_body_too_large door=upload limit={LIMIT}")]


@pytest.mark.parametrize("end,left", [("hang", "False"), ("leave", "True")])
async def test_a_body_that_never_arrives_is_a_408_and_logs_no_error(end, left, caplog):
    with caplog.at_level(logging.INFO, logger="cogno_sync.asgi"):
        status, _, said, _ = await _drive(_reader(wait_s=0.05), chunks=[b"{"], end=end)
    assert (status, said) == (408, {"detail": BODY_TOO_SLOW})
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("INFO", f"event=request_body_timeout door=upload left={left}")]


async def test_the_wait_bounds_the_WHOLE_read_not_the_gap_between_chunks():
    """A client that trickles a byte at a time never lets a per-chunk timer expire."""
    app, sent = _reader(wait_s=0.1), []

    async def receive():
        await asyncio.sleep(0.02)
        return {"type": "http.request", "body": b"x", "more_body": True}

    async def send(message):
        sent.append(message)

    await asyncio.wait_for(app({"type": "http", "method": "POST", "path": "/w", "headers": [],
                                "query_string": b"", "root_path": "", "scheme": "http",
                                "http_version": "1.1", "server": ("test", 80)}, receive, send), 5)
    assert sent[0]["status"] == 408


async def test_without_a_wait_a_client_that_leaves_is_not_ours_to_answer():
    async def receive():
        return {"type": "http.disconnect"}

    request = Request({"type": "http", "method": "POST", "headers": []}, receive)
    with pytest.raises(ClientDisconnect):
        await read_bounded(request, limit=LIMIT, door="upload")


# ── capped_body_route ────────────────────────────────────────────────────────────────
class Note(BaseModel):
    text: str


def _capped(asked=None) -> FastAPI:
    app = FastAPI()
    router = APIRouter(route_class=capped_body_route(LIMIT, door="notes"))

    async def login(request: Request):
        if asked is not None:
            asked.append(request.url.path)
        if request.headers.get("authorization") != "Bearer ok":
            raise HTTPException(401, "who are you?")

    @router.post("/w")
    async def w(note: Note, request: Request):
        if asked is not None:
            asked.append(request.url.path)
        return {"text": note.text}

    @router.post("/guarded", dependencies=[Depends(login)])
    async def guarded(note: Note):
        return {"text": note.text}

    @router.post("/raw")
    async def raw(request: Request):
        return {"len": len(await request.body())}

    app.include_router(router)
    return app


async def test_a_model_route_stops_reading_at_the_ceiling():
    status, _, said, taken = await _drive(_capped(), chunks=_big())
    assert (status, said) == (413, {"detail": BODY_TOO_LARGE}) and taken <= LIMIT + CHUNK


@pytest.mark.parametrize("path", ["/w", "/guarded"])
@pytest.mark.parametrize("sent", [[], [b'{"text": "hal'], [b'{"text": "all of it"}']],
                         ids=["at_once", "in_the_middle", "before_the_end_was_said"])
async def test_a_client_that_leaves_a_model_route_is_a_408_and_not_an_error(sent, path, caplog):
    """Nobody reads the answer. What matters is that the application does not raise: a client that
    walked away would otherwise be a traceback in the server's log and a 500 in its metrics. And
    that nothing RAN for it: not the route, not the login in front, even when the bytes that did
    arrive would have parsed."""
    ran: "list[str]" = []
    app = _capped(ran)
    with caplog.at_level(logging.INFO, logger="cogno_sync.asgi"):
        status, _, said, _ = await _drive(app, path, chunks=sent, end="leave")
    assert (status, said, ran) == (408, {"detail": BODY_TOO_SLOW}, [])
    await _drive(app, path, chunks=[b'{"text": "all of it"}'])
    assert ran == [path], "else the line above proves nothing"
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("INFO", "event=request_body_timeout door=notes left=True")]


async def test_CONTROL_the_same_route_without_the_class_reads_all_of_it():
    """What the class is for. Without it the framework takes the whole 8 MB, and only then
    refuses it for its shape."""
    app = FastAPI()

    @app.post("/w")
    async def w(note: Note):  # pragma: no cover — the body never validates
        return {}

    status, _, _, taken = await _drive(app, chunks=_big())
    assert (status, taken) == (422, SENT)


async def test_a_login_in_front_does_not_have_to_bound_the_body():
    """The framework reads the body BEFORE it asks the auth dependency, so a stranger's body is
    read in full on its way to a 401 — unless the ceiling comes first."""
    asked: "list[str]" = []
    status, _, _, taken = await _drive(_capped(asked), "/guarded", chunks=_big())
    assert (status, taken <= LIMIT + CHUNK, asked) == (413, True, [])


def test_CONTROL_a_body_within_the_ceiling_is_parsed_and_validated_as_before():
    client = TestClient(_capped())
    assert client.post("/w", json={"text": "a naïve note"}).json() == {"text": "a naïve note"}
    assert client.post("/w", json={"nope": 1}).status_code == 422
    assert client.post("/w", content=b"{nope",
                       headers={"content-type": "application/json"}).status_code == 422
    assert client.post("/guarded", json={"text": "x"}).status_code == 401
    ok = client.post("/guarded", json={"text": "x"}, headers={"authorization": "Bearer ok"})
    assert ok.status_code == 200


async def test_a_route_that_declares_no_body_is_left_alone():
    """It reads the request itself, after whatever checks it wants, under a ceiling of its own."""
    status, _, said, _ = await _drive(_capped(), "/raw", chunks=[b"x" * CHUNK] * 16)
    assert (status, said) == (200, {"len": 16 * CHUNK}) and 16 * CHUNK > LIMIT


def test_each_call_builds_its_own_route_class():
    one, two = capped_body_route(1, door="a"), capped_body_route(2, door="b")
    assert one is not two and issubclass(one, APIRoute) and issubclass(two, APIRoute)


# ── the edges of the module ──────────────────────────────────────────────────────────
def test_the_fixed_texts_and_the_json_ceiling():
    assert BODY_TOO_LARGE == "request body too large"
    assert BODY_TOO_SLOW == "the request body did not arrive in time"
    assert MAX_JSON_BODY_BYTES == 2 * 1024 * 1024


def test_importing_the_module_does_not_import_fastapi():
    """FastAPI is its own extra: a plain Starlette application uses this module without it."""
    code = "import sys, cogno_sync.asgi; sys.exit('fastapi' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
