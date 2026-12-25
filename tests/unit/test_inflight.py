"""The count of the turns in flight has to be TRUE in the ways a counter lies: it rises while a turn
runs, it counts turns that overlap, it never reads 0 while one is still running, and it comes back to
0 after a turn that raised, was cancelled or was abandoned. A 0 too early cuts a turn in half; a count
stuck at 1 makes every later stop wait its whole deadline for nothing.

A "turn" here waits on an event the test holds, so "in flight" is a state and not a race."""

from __future__ import annotations

import asyncio
import contextvars
import gc
import random
import re
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.applications import Starlette
from starlette.background import BackgroundTask, BackgroundTasks
from starlette.responses import Response, StreamingResponse
from starlette.routing import Route

from cogno_sync.inflight import INFLIGHT_KEY, INFLIGHT_OLDEST_KEY, InflightTurns, health_fields


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


def _health(count, oldest):
    return {INFLIGHT_KEY: count, INFLIGHT_OLDEST_KEY: oldest}


async def _settle() -> None:
    """Let every task that can run reach its next wait."""
    for _ in range(5):
        await asyncio.sleep(0)


def test_the_count_and_the_age_of_the_oldest():
    clock = Clock()
    turns = InflightTurns(clock=clock)
    assert turns.health() == _health(0, None)
    with turns.turn():
        clock.t += 7.25
        with turns.turn():
            clock.t += 1.0
            assert turns.health() == _health(2, 8.2)
            assert turns.oldest_s() == 8.25, "only the payload is rounded"
        assert turns.health() == _health(1, 8.2)
    assert turns.health() == _health(0, None)


def test_the_age_is_of_the_oldest_still_running():
    clock = Clock()
    turns = InflightTurns(clock=clock)
    first = turns.begin()
    clock.t += 10
    second = turns.begin()
    clock.t += 1
    assert turns.oldest_s() == 11.0
    turns.end(first)
    assert turns.oldest_s() == 1.0
    turns.end(second)
    assert turns.oldest_s() is None


def test_a_clock_that_goes_back_never_gives_a_negative_age():
    clock = Clock()
    turns = InflightTurns(clock=clock)
    turns.begin()
    clock.t -= 5
    assert turns.health() == _health(1, 0.0)


def test_without_a_clock_the_age_is_real_time():
    turns = InflightTurns()
    turns.begin()
    age = turns.oldest_s()
    assert age is not None and 0.0 <= age < 60.0


def test_a_turn_that_raises_leaves_the_count():
    turns = InflightTurns()
    with pytest.raises(ValueError):
        with turns.turn():
            assert turns.count == 1
            raise ValueError("x")
    assert turns.count == 0


def test_a_failed_unit_is_released_exactly_once():
    """A second release of the same token must not take ANOTHER turn out of the count."""
    turns = InflightTurns()
    other = turns.begin()
    failed = turns.begin()
    with pytest.raises(RuntimeError):
        with turns.carried(failed):
            turns.end(failed)               # an error path that already released it
            raise RuntimeError("boom")
    assert turns.count == 1
    turns.end(failed)
    turns.end(object())
    assert turns.count == 1, "the turn that is still running was dropped"
    turns.end(other)
    assert turns.count == 0


def test_an_accepted_delivery_counts_before_its_task_runs_and_only_once():
    clock = Clock()
    turns = InflightTurns(clock=clock)
    token = turns.begin()
    clock.t += 4
    assert turns.health() == _health(1, 4.0), "accepted and not started yet"
    with turns.carried(token):
        with turns.turn():
            assert turns.count == 1, "the work inside a counted delivery counted again"
            with turns.turn():
                assert turns.count == 1
    assert turns.count == 0


def test_a_turn_inside_a_delivery_that_was_already_released_counts_itself():
    turns = InflightTurns()
    token = turns.begin()
    with turns.carried(token):
        turns.end(token)
        with turns.turn():
            assert turns.count == 1
        assert turns.count == 0


def test_the_health_payload_counts_deliveries_and_not_their_turns():
    turns = InflightTurns()
    with turns.carried(turns.begin()):
        with turns.turn(), turns.turn():
            assert turns.health()[INFLIGHT_KEY] == 1, "one delivery, held by three tokens"
            other = turns.begin()
            assert turns.health()[INFLIGHT_KEY] == 2
            turns.end(other)


def test_the_delivery_of_a_context_is_forgotten_when_its_task_ends():
    """What `carried` set is set back. Otherwise a later turn holds the delivery that came before it,
    and two of them count as one."""
    turns = InflightTurns()
    with turns.carried(turns.begin()):
        with turns.carried(turns.begin()):
            assert turns.count == 2
        with turns.turn():
            assert turns.count == 1, "the turn is of the delivery outside, which is current again"
        left_running = turns.turn()
        left_running.__enter__()
    with turns.turn():
        assert turns.count == 2, "a new turn joined a delivery whose task is over"
    left_running.__exit__(None, None, None)
    assert turns.count == 0


def test_a_garbage_collection_in_the_middle_of_a_read_does_not_break_it():
    """The collector closes an abandoned stream wherever it happens to run, and that stream's `finally`
    takes its token out of the dict. Here it runs at every step of a loop over the live values."""
    class Collects(dict):
        def values(self):
            for value in super().values():
                gc.collect()
                yield value

    turns = InflightTurns()
    turns._held = Collects()

    def body(token: object):
        with turns.carried(token):
            yield

    def abandon() -> None:
        stream = body(turns.begin())
        next(stream)
        cycle: "list[object]" = [stream]
        cycle.append(cycle)                 # only the collector can close it

    enabled = gc.isenabled()
    gc.disable()                            # not before the read
    try:
        running = turns.begin()
        contextvars.copy_context().run(abandon)
        with turns.turn():
            assert turns.health()[INFLIGHT_KEY] == 3, "the stream was closed before the read"
        gc.collect()
        assert turns.count == 1, "the collector did not close the stream, so this proved nothing"
        turns.end(running)
    finally:
        if enabled:
            gc.enable()


def test_the_token_of_one_tracker_hides_nothing_in_another():
    a, b = InflightTurns(), InflightTurns()
    with a.carried(a.begin()):
        with b.turn():
            assert (a.count, b.count) == (1, 1)
    assert (a.count, b.count) == (0, 0)


async def test_two_deliveries_at_once_do_not_see_each_others_token():
    turns = InflightTurns()
    gate = asyncio.Event()

    async def deliver(token: object) -> None:
        with turns.carried(token):
            with turns.turn():
                await gate.wait()

    first = asyncio.create_task(deliver(turns.begin()))
    second = asyncio.create_task(deliver(turns.begin()))
    await _settle()
    assert turns.count == 2
    with turns.turn():                      # a turn of neither delivery
        assert turns.count == 3
    gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 5)
    assert turns.count == 0


async def test_work_a_delivery_leaves_running_counts_from_its_own_start():
    """A task created inside a delivery inherits its context. Once the delivery is over, a turn that
    the task starts is not hidden behind the token that was released."""
    turns = InflightTurns()
    after, gate = asyncio.Event(), asyncio.Event()

    async def leftover() -> None:
        await after.wait()
        with turns.turn():
            await gate.wait()

    with turns.carried(turns.begin()):
        task = asyncio.create_task(leftover())
        await _settle()
    assert turns.count == 0
    after.set()
    await _settle()
    assert turns.count == 1
    gate.set()
    await asyncio.wait_for(task, 5)
    assert turns.count == 0


# ── a turn that outlives the delivery that opened it ─────────────────────────────────────

async def test_a_turn_left_running_by_a_failed_sibling_still_counts():
    """`gather` raises on the first failure and leaves the other tasks running. The delivery is over
    and its token released; the work it started is not."""
    clock = Clock()
    turns = InflightTurns(clock)
    entered, gate = asyncio.Event(), asyncio.Event()
    left: "list[asyncio.Task]" = []

    async def slow() -> None:
        left.append(asyncio.current_task())  # type: ignore[arg-type]
        with turns.turn():
            entered.set()
            await gate.wait()

    async def fails() -> None:
        await entered.wait()
        raise RuntimeError("boom")

    token = turns.begin()
    clock.t += 7
    with pytest.raises(RuntimeError):
        with turns.carried(token):
            with turns.turn():
                await asyncio.wait_for(asyncio.gather(slow(), fails()), 5)
    assert not left[0].done()
    assert turns.health() == _health(1, 7.0), "a stop now would cut the turn that is running"
    gate.set()
    await asyncio.wait_for(left[0], 5)
    assert turns.health() == _health(0, None)


async def test_a_worker_thread_whose_delivery_was_cancelled_still_counts():
    """Cancelling an `asyncio.to_thread` ends the wait, never the thread."""
    turns = InflightTurns()
    loop = asyncio.get_running_loop()
    entered, left = asyncio.Event(), asyncio.Event()
    gate = threading.Event()

    def work() -> None:
        try:
            with turns.turn():
                loop.call_soon_threadsafe(entered.set)
                assert gate.wait(5)
        finally:
            loop.call_soon_threadsafe(left.set)

    async def deliver(token: object) -> None:
        with turns.carried(token):
            await asyncio.to_thread(work)

    task = asyncio.create_task(deliver(turns.begin()))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert turns.count == 1, "the thread's turn is the delivery's"
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert turns.count == 1, "a stop now would cut the thread that is running"
    finally:
        gate.set()
    await asyncio.wait_for(left.wait(), 5)
    assert turns.count == 0


async def test_a_delivery_is_one_until_the_last_of_its_turns_ends():
    turns = InflightTurns()
    gates = [asyncio.Event() for _ in range(3)]

    async def part(gate: asyncio.Event) -> None:
        with turns.turn():
            await gate.wait()

    with turns.carried(turns.begin()):
        parts = [asyncio.create_task(part(g)) for g in gates]
        await _settle()
        assert turns.count == 1
    for gate, task in zip(gates, parts):
        assert turns.count == 1, "one delivery, however many of its turns are left"
        gate.set()
        await asyncio.wait_for(task, 5)
    assert turns.count == 0


@pytest.mark.parametrize("ends", ["returns", "cancelled before its first step"])
async def test_a_task_nobody_waits_for_has_a_token_of_its_own(ends):
    """The three lines in the docstring of `begin`: no instant at 0 between the delivery and the task,
    an age of its own, and nothing left when the task never ran."""
    clock = Clock()
    turns = InflightTurns(clock)
    gate = asyncio.Event()

    async def work(token: object) -> None:
        with turns.carried(token):
            with turns.turn():
                await gate.wait()

    with turns.carried(turns.begin()):
        clock.t += 60
        token = turns.begin()
        task = asyncio.create_task(work(token))
        task.add_done_callback(lambda _: turns.end(token))
        assert turns.health() == _health(2, 60.0)
    assert turns.health() == _health(1, 0.0), "the task did not start yet, and it counts"
    if ends == "returns":
        await _settle()
        assert turns.health() == _health(1, 0.0)
        gate.set()
    else:
        task.cancel()
    await asyncio.wait([task], timeout=5)
    await _settle()
    assert task.cancelled() == (ends != "returns") and turns.count == 0


# ── a delivery that is abandoned ─────────────────────────────────────────────────────────

async def test_a_streamed_response_the_client_abandons_comes_back_to_zero():
    """The server reads the body in the request's task and closes it from another one, whose context
    is not the one the delivery was opened in."""
    turns = InflightTurns()

    async def body(token: object):
        with turns.carried(token):
            with turns.turn():
                yield b"first"
                yield b"second"

    stream = body(turns.begin())
    first = await asyncio.create_task(stream.__anext__())
    assert (first, turns.count) == (b"first", 1)
    await asyncio.create_task(stream.aclose())
    assert turns.count == 0
    with turns.turn():
        assert turns.count == 1
    assert turns.count == 0


def test_a_body_read_in_one_context_and_closed_in_another():
    """The same by hand, with no loop: a generator read to its end from a new context at each step,
    as a thread pool reads a plain generator, and one closed half way. In the context that keeps the
    variable of a delivery that is over, a new turn counts itself."""
    turns = InflightTurns()

    def body(token: object):
        with turns.carried(token):
            yield 1

    stream, opened = body(turns.begin()), contextvars.copy_context()
    assert opened.run(next, stream) == 1 and turns.count == 1
    assert contextvars.copy_context().run(next, stream, "the end") == "the end"
    assert turns.count == 0

    stream = body(turns.begin())
    assert opened.run(next, stream) == 1 and turns.count == 1
    stream.close()
    assert turns.count == 0

    def later() -> int:
        with turns.turn():
            return turns.count

    assert opened.run(later) == 1 and turns.count == 0


async def test_one_token_per_request_whatever_happens_to_its_messages():
    """The recipe of the README, over the background tasks of a real server: one message fails, the
    ones behind it are answered, and nothing is left in the count."""
    turns = InflightTurns()
    answered: "list[str]" = []

    async def answer(message: str) -> None:
        with turns.turn():
            assert turns.count == 1
            if message == "bad":
                raise RuntimeError("boom")
            answered.append(message)

    async def deliver(token: object, messages: "list[str]") -> None:
        with turns.carried(token):
            for message in messages:
                try:
                    await answer(message)
                except Exception:   # noqa: BLE001 — one message's failure is not the others'
                    pass

    background = BackgroundTasks()
    background.add_task(deliver, turns.begin(), ["bad", "two", "three"])
    assert turns.count == 1
    await background()
    assert (answered, turns.count) == (["two", "three"], 0)


async def test_a_background_task_that_raises_strands_the_tokens_behind_it():
    """Why the recipe is not a task per message. This is the server's rule, and the reason the module
    says that a token whose task never runs is never released: if it changes, so does the text."""
    turns = InflightTurns()

    async def deliver(token: object) -> None:
        with turns.carried(token):
            raise RuntimeError("boom")

    background = BackgroundTasks()
    for _ in range(3):
        background.add_task(deliver, turns.begin())
    with pytest.raises(RuntimeError):
        await background()
    assert turns.count == 2


# ── the middleware of the README ─────────────────────────────────────────────────────────

def _add_the_readme_middleware(app: Starlette, turns: InflightTurns) -> None:
    """Runs the block of the README as it is written there."""
    readme = Path(__file__).resolve().parents[2] / "README.md"
    blocks = re.findall(r"^```python\n(.*?)^```", readme.read_text(encoding="utf-8"), re.S | re.M)
    block, = [b for b in blocks if "class ReleaseTokens" in b]
    exec(block, {"app": app, "turns": turns})


async def _request(app: Starlette, send) -> None:
    async def receive() -> dict:
        return {"type": "http.request", "body": b"", "more_body": False}

    await app({"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}, "method": "GET",
               "path": "/", "raw_path": b"/", "root_path": "", "scheme": "http", "query_string": b"",
               "headers": [], "server": ("test", 80), "client": None}, receive, send)


@pytest.mark.parametrize("protected", [False, True], ids=["without", "with"])
@pytest.mark.parametrize("ends", ["the route raises", "invalid response", "timeout", "gone before a body",
                                  "gone before a stream", "a task raises"])
async def test_a_request_that_ends_before_its_task_starts(ends, protected):
    """Every way the module lists. Without the middleware the token stays held: that is what the list
    says, and if a server changes, so does the text."""
    turns = InflightTurns()

    async def deliver(token: object) -> None:
        with turns.carried(token):
            raise RuntimeError("boom")

    async def body(token: object):
        with turns.carried(token):
            yield b"first"

    async def route(request):
        token = turns.begin()
        request.scope.get("inflight_tokens", []).append(token)
        if ends == "the route raises":
            raise RuntimeError("boom")
        if ends == "invalid response":
            return None
        if ends == "timeout":
            await asyncio.Event().wait()
        if ends == "gone before a stream":
            return StreamingResponse(body(token))
        tasks = BackgroundTasks()
        if ends == "a task raises":
            tasks.add_task(deliver, turns.begin())
        tasks.add_task(deliver, token)
        return Response(status_code=202, background=tasks)

    async def send(message: dict) -> None:
        if ends.startswith("gone"):
            raise OSError("the client is gone")

    app = Starlette(routes=[Route("/", route)])
    if protected:
        _add_the_readme_middleware(app, turns)
    request = asyncio.create_task(_request(app, send))
    await _settle()
    if ends == "timeout":
        assert turns.count == 1 and not request.done()
        request.cancel()
    await asyncio.wait([request], timeout=5)
    assert request.cancelled() or request.exception() is not None
    assert turns.count == (0 if protected else 1)


async def test_the_middleware_releases_after_the_background_task_and_not_with_the_answer():
    turns = InflightTurns()
    gate, sent = asyncio.Event(), []

    async def deliver(token: object) -> None:
        with turns.carried(token):
            with turns.turn():
                await gate.wait()

    async def route(request):
        assert turns.count == 0, "a request that accepted nothing is not a delivery"
        token = turns.begin()
        request.scope["inflight_tokens"].append(token)
        return Response(status_code=202, background=BackgroundTask(deliver, token))

    async def send(message: dict) -> None:
        sent.append(message["type"])

    app = Starlette(routes=[Route("/", route)])
    _add_the_readme_middleware(app, turns)
    request = asyncio.create_task(_request(app, send))
    await _settle()
    assert sent == ["http.response.start", "http.response.body"] and turns.count == 1
    gate.set()
    await asyncio.wait_for(request, 5)
    assert turns.count == 0


@pytest.mark.parametrize("how", ["cancelled", "raises"])
@pytest.mark.parametrize("carried", [True, False])
async def test_a_turn_that_does_not_finish_comes_back_to_zero(how, carried):
    turns = InflightTurns()
    gate = asyncio.Event()

    async def work() -> None:
        await gate.wait()
        raise RuntimeError("boom")

    async def run() -> None:
        if carried:
            with turns.carried(turns.begin()):
                await work()
        else:
            with turns.turn():
                await work()

    task = asyncio.create_task(run())
    await _settle()
    assert turns.count == 1
    if how == "cancelled":
        task.cancel()
    else:
        gate.set()
    with pytest.raises(asyncio.CancelledError if how == "cancelled" else RuntimeError):
        await asyncio.wait_for(task, 5)
    assert turns.count == 0


async def test_the_count_is_right_at_every_step_of_overlapping_turns():
    """Many tasks that start, nest, return, raise and are cancelled in a random order. After every
    step the count is the number of units the test knows to be open."""
    rnd = random.Random(7)
    turns = InflightTurns()
    running: "dict[asyncio.Task, asyncio.Event]" = {}

    async def unit(gate: asyncio.Event, token: "object | None", fails: bool) -> None:
        with turns.carried(token) if token is not None else turns.turn():
            await gate.wait()
            if token is not None:
                with turns.turn():
                    await asyncio.sleep(0)
            if fails:
                raise RuntimeError("boom")

    peak = 0
    for _ in range(400):
        if running and rnd.random() < 0.5:
            task = rnd.choice(list(running))
            gate = running.pop(task)
            task.cancel() if rnd.random() < 0.3 else gate.set()
            await asyncio.wait([task], timeout=5)
            assert task.done()
            if not task.cancelled():
                task.exception()            # retrieved, so the loop does not complain
        else:
            gate = asyncio.Event()
            token = turns.begin() if rnd.random() < 0.5 else None
            running[asyncio.create_task(unit(gate, token, rnd.random() < 0.3))] = gate
            await _settle()
        assert turns.count == len(running)
        peak = max(peak, turns.count)
    assert peak > 3, "the run never overlapped, so it proved nothing"
    for task in running:
        task.cancel()
    await asyncio.gather(*running, return_exceptions=True)
    assert turns.health() == _health(0, None)


def test_the_health_fields_of_an_object_with_a_tracker():
    clock = Clock()
    turns = InflightTurns(clock=clock)
    turns.begin()
    clock.t += 3
    assert health_fields(SimpleNamespace(inflight=turns)) == _health(1, 3.0)


@pytest.mark.parametrize("service", [None, SimpleNamespace(), SimpleNamespace(inflight=3)])
def test_without_a_tracker_the_fields_are_none_and_never_zero(service):
    assert health_fields(service) == _health(None, None)
