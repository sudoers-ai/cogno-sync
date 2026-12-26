# cogno-sync

**Distributed coordination primitives for the [Cogno](https://github.com/sudoers-ai/cogno-anima) stack** — an async lock, a token-bucket rate limiter, a claim-once idempotency store and a rolling daily cap. Each is a `Protocol` port with a zero-infra in-process default and a Redis adapter that shares the state across workers.

> Status: **alpha** — extracted from a production host, with its suite.

## What this library owns

Four things, the first of them the oldest:

1. **Coordination between processes**: the four ports in the table below, a lock that fails
   closed, a sliding window, and the skeleton of a background worker.
2. **The life of one process**: a queue of scheduled jobs and the pass that drains it
   (`cogno_sync.cron`); how many turns the process is running right now
   (`cogno_sync.inflight`), which is what a graceful stop waits on; and the drain mode in which it
   refuses new ones meanwhile (`cogno_sync.drain`).
3. **What is due to a person**: reminders and repeating tasks, from the hour they are written for to
   how their sending ended (`cogno_sync.jobs`).
4. **Which HTTP call goes on**: a limit per route and caller, refused when it cannot be counted
   (`cogno_sync.http_limits`).

The second part is what a supervisor reads before it stops a process, so its limit matters: the
library counts and refuses, and it never waits, signals or kills. The deadline is the supervisor's.

What a job does, which keys and limits apply, and what a person reads are yours.

## The problem this is for

Everything here exists because **one process is not the deployment**. The in-process versions of
these four things are five lines each and they are all correct — until a second worker starts.
Then the lock guards nothing, the limiter hands out N× the budget, the same delivery is handled
twice, and each worker gives every caller its own daily allowance.

| Port | In-process default | Redis adapter | What the adapter buys |
| --- | --- | --- | --- |
| `LockProvider` | `InProcessLockProvider` | `RedisLockProvider` | mutual exclusion **across** processes (`SET NX EX` + owner-only Lua release) |
| `RateLimiter` | `InMemoryTokenBucketLimiter` | `RedisTokenBucketLimiter` | one shared bucket, refilled atomically under the **server's** clock |
| `IdempotencyStore` | `InMemoryIdempotencyStore` | `RedisIdempotencyStore` | a claim two workers cannot both win (`SET NX`) |
| `DailyCap` | `InMemoryDailyCap` | `RedisDailyCap` | one allowance per caller, not one per worker |

## Everything fails OPEN

A Redis outage, a lock that cannot be acquired within `max_wait`, a counter that will not
answer: the work runs anyway, with a `WARNING`. These are guards against a rare double-run and
against cost — never correctness barriers. Refusing to serve a legitimate caller because a cache
blipped is the worse failure, and it is the one that takes the product down with the cache.

If you need the opposite (a strict guard that must refuse when it cannot verify), do not
configure your way there — wrap the port and decide it in your own code, where the trade-off is
visible.

Three pieces of this library are not in that list, and say so where they are described: the room
lock, which fails CLOSED, the Redis store of the sliding window, which raises, and the HTTP limits,
which refuse unless you say otherwise for a route.

## One client, one pool

Every `Redis*` adapter here takes the **same** constructor:

```python
Adapter(client=None, *, url="", key_prefix="cogno:…:")
```

Build one client in your process and inject it everywhere:

```python
from cogno_sync import (client_from_url, RedisLockProvider, RedisTokenBucketLimiter,
                        RedisIdempotencyStore, RedisDailyCap)

redis = client_from_url(os.environ["REDIS_URL"], decode_responses=True)

locks   = RedisLockProvider(redis)
limiter = RedisTokenBucketLimiter(redis, rate_per_sec=10, burst=20)
claims  = RedisIdempotencyStore(redis)
cap     = RedisDailyCap(redis)
```

That uniformity is the feature. The code this was extracted from had **three** constructor
conventions across five adapters and a copy of `Redis.from_url` in each one, so a worker held
one connection pool per adapter — and a URL passed in the client slot failed on the first
command, where fail-open swallowed it and the coordination was silently off for months.

Passing `url=` instead builds the client lazily, on first use: handy for a one-adapter script,
and it keeps start-up independent of whether the server is up yet.

## Using them

```python
# serialize a critical section by key (across workers)
async with locks.lock(f"session:{session_id}"):
    ...

# spend one unit of budget
decision = await limiter.check(client_ip)
if not decision.allowed:
    return too_many_requests(retry_after=decision.retry_after)

# handle a delivery once (claim BEFORE the work, release if nothing happened)
if await claims.seen_before(key):
    return
try:
    ...
except NothingHappenedYet:
    await claims.forget(key)

# a rolling daily ceiling (the caller owns the key, including the day stamp)
from cogno_sync import utc_day
used = await cap.hit(f"demo:{utc_day()}:{client_ip}")     # starts at 1; 0 = not measured
if used > DAILY_LIMIT:
    return politely_closed()
```

The **key is always yours to compose**. This library never invents one: what makes two deliveries
distinct, or two callers separate, is a property of your system — and getting it wrong is
silent (one caller's budget spent by another, one message dropped as a duplicate of a different
one).

## ASGI extra

```bash
pip install "cogno-sync[asgi]"
```

```python
from cogno_sync.asgi import RateLimitMiddleware, read_capped_body, BodyTooLarge

app.add_middleware(RateLimitMiddleware, limiter=limiter,
                   prefixes=("/api", "/chat"),   # default: every path
                   trusted_proxy_hops=1)         # how many proxies you trust in front
```

`trusted_proxy_hops` decides which `X-Forwarded-For` entry is the real caller — the N-th from
the **right**, because each proxy appends the address it saw. Reading the leftmost hop is
spoofable: a caller sets the header and gets a fresh budget on every request. It is a
constructor argument, never an environment read at import time, so a test can set it and two
apps in one runtime can differ. A header that arrives in several lines is read as one chain, and an
IPv6 caller is counted by the /64 of its address, because one connection has all of it.

`read_capped_body` reads a request body incrementally and raises `BodyTooLarge` past the limit —
for the unauthenticated routes where the signature can only be verified *after* the payload is
read, and where `await request.body()` would buffer an unbounded stream into the worker's heap.

Two more shapes of the same read, for when the route wants the answer already written:

```python
from cogno_sync.asgi import read_bounded, capped_body_route

# a route that reads its own body: 413 past the limit, 408 when it takes too long to arrive
body, refused = await read_bounded(request, limit=64 * 1024, door="upload", wait_s=10)
if refused is not None:
    return refused

# a FastAPI router whose routes take a pydantic model: the framework reads the WHOLE body before
# it validates it, and before the auth dependency runs, so the ceiling goes in front of both
router = APIRouter(route_class=capped_body_route(64 * 1024, door="signup"))
```

`door` is your own literal, for the log line. `capped_body_route` needs FastAPI
(`pip install "cogno-sync[fastapi]"`), imported only when it is called; everything else in the
module needs Starlette alone.

## Limits per route, that refuse when they cannot count

`RateLimitMiddleware` lets everybody through while Redis is down, and its answer does not say so. That
is right for a page and wrong for a login. `cogno_sync.http_limits` decides per route:

```python
import os

from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route

from cogno_sync import client_from_url
from cogno_sync.asgi import client_ip_key
from cogno_sync.http_limits.asgi import HttpLimitMiddleware
from cogno_sync.http_limits.buckets import buckets_for
from cogno_sync.http_limits.limits import Allowance, Limit, Limiter
from cogno_sync.http_limits.routes import RouteLimit, RouteLimiter


def address(request):                       # who is calling is YOURS to say: how many proxies are in front?
    return client_ip_key(request, trusted_proxy_hops=0)


url = os.environ.get("REDIS_URL")
store = buckets_for(client_from_url(url) if url else None,
                    per_process_without_client=True)    # without this, no client is an error

routes = RouteLimiter([
    RouteLimit(Limit("login", Allowance.one_every(30, burst=5)), ("/login",), address),
    RouteLimit(Limit("site", Allowance(burst=40, rate_per_sec=10), protected=False), ("/",), address),
], Limiter(store))


async def page(request):
    return PlainTextResponse("hello")


app = Starlette(routes=[Route("/login", page), Route("/menu", page)])
app.add_middleware(HttpLimitMiddleware, routes=routes)
```

- **Protected is the default.** When the store fails, or takes longer than `store_wait_s`, `/login` answers
  `503`. Only a limit built with `protected=False` goes on, and then the route finds
  `Outcome.UNCOUNTED` in `request.scope["cogno_sync.http_limits"]`.
- **A path is under every limit it matches**, asked in the order you wrote them; the first refusal is the
  answer. Put the strict one first. `/login` covers `/login`, `/login/x` and `/logins`; `/login/` covers the
  first two.
- **Who is calling** is what your `key` returns. The library reads no header. A `key` that raises, or returns
  nothing, refuses the call. `signed_in_or(identify, otherwise, only_under=…)` counts by login where you
  gave the logins out, and by address everywhere else.
- **Who is not counted** is what your `bypass` answers with a literal `True`. Without one, nobody.
- **Per process only by name.** `ProcessBuckets` allows N workers N times the limit. It holds at most
  `max_callers` buckets for each limit; when they are all taken, whoever is new shares one more.
- **What goes to a mailbox** has a limit of its own, `SendLimiter`: so many per caller, so many per recipient,
  and so many a day for everybody together:

```python
from cogno_sync import InMemoryDailyCap         # RedisDailyCap(redis) with more than one worker
from cogno_sync.http_limits.sends import SendLimiter

codes = SendLimiter(Limiter(store), day=InMemoryDailyCap(), day_name="codes", per_day=500,
                    per_recipient=Limit("code", Allowance.one_every(900, burst=3)),
                    per_caller=Limit("code-asked", Allowance.one_every(3600, burst=10)))


async def send_code(request, email):
    result = await codes.check(email.strip().lower(), caller=address(request))
    if result.allowed:
        ...                                     # and give the same answer when it was not
```

## An exact window, over two keys

A token bucket with `burst=10, rate=10/min` lets 10 through at once and then one every 6 s: about
610 an hour. When the limit you mean is "10 in any minute **and** 100 in any hour, per contact, and
a ceiling for the account they all belong to", that is `cogno_sync.sliding_window`:

```python
from cogno_sync.sliding_window import InMemoryRateStore, RateLimits, RedisRateStore, replay

store = RedisRateStore(redis) if redis else InMemoryRateStore()
# the contact's key carries the account: one person writing to two accounts is two budgets
out = await store.evaluate(f"c:{account_id}:{contact_id}", f"t:{account_id}", time.time(),
                           contact_limits=RateLimits(per_minute=10, per_hour=100),
                           tenant_limits=RateLimits(per_minute=200))   # RateLimits() = off
if not out.allowed:
    if out.refusal.notify:              # this contact has not been told in this episode
        await say(out.refusal.code)     # rate_limited_contact | rate_limited_tenant
    return
```

- **Refusals do not spend the budget**, and admission is all-or-nothing over the two keys.
- **A run of refusals is one episode**, which ends when its window empties. `new_episode` marks
  the refusal worth recording or alerting on, `notify` the one worth answering, so a bot sending
  100 a minute hears one notice and two automations do not amplify each other.
- **The rule is one pure function**, `evaluate`, and `replay` runs it over a recorded history of
  `(sender, instant)` pairs: size the limits from real traffic, with the code that will apply
  them, before you turn them on.
- **`RedisRateStore` raises, and you decide**: on a failure it admits nothing and refuses nothing.
  `RateStoreContended` means the store is up and other workers keep landing on the same keys
  first: **refuse** that delivery. Any other error means nothing is being counted: for a cost
  guard, catch it, log it, and **admit**. Build one store per process and share it: its own
  deliveries take turns, so a burst in one process is counted and not contended, and a Redis that
  hangs costs the whole queue one timeout of your client, not one per delivery.

## A lock that fails CLOSED

The four ports above fail open — the right trade on a request path. For a shared resource that
only one holder may touch at a time (a chat "room" where two concurrent turns would both
read-then-write the same budget), the opposite trade is needed, and that is `group_lock`:

```python
from cogno_sync import room_lock_for

room_lock = room_lock_for(redis)        # InProcessRoomLock when redis is None

async with room_lock.hold(f"room:{room_id}", ttl=180) as held:
    if not held:
        return   # busy, or the backend could not answer — stay silent, do NOT run the turn
    ...
```

A caller that cannot take the lock within `wait_s`, or that hits a backend error, is told `False`
and runs nothing. A plain timeout is silent (the room is simply busy); only a backend error on
the way to that `False` is logged, `event=group_room_lock_failed`. Release is an owner-only Lua
compare-and-delete, so a holder that outlived its TTL can never free the next holder's lock.

## The worker skeleton

For a process that is a background loop rather than a web server, `cogno_sync.workers` has two
primitives:

```python
from cogno_sync.workers import singleton_lock, Heartbeat

async with singleton_lock(dsn, "retention") as lock:
    if not lock.held:
        return 3                        # another process owns this loop — stand down
    beat = Heartbeat("retention")
    while running:
        ...
        if not await lock.still_held(): # the session lock dies with its connection
            break
        beat.write(passes=n)
```

`singleton_lock` is a Postgres `pg_try_advisory_lock` — a TRY (the loser is told no at once, not
queued), session-scoped (released when the connection dies, including `kill -9`). `lock_key`'s
id is a deterministic signed 64-bit integer, frozen by golden vectors so a restart recomputes the
same id. `Heartbeat` writes a liveness file (under `$COGNO_WORKER_STATE_DIR`) for a status probe.
The loop body is yours. `cogno_sync.workers.runner` is the supervisor: it takes the lock, beats, checks
the lock on every beat and stops the loop.

A worker is a module of your package that declares `WORKER`:

```python
# app/workers/sweep.py
import asyncio
import contextlib

from cogno_sync.workers.heartbeat import watched
from cogno_sync.workers.runner import WorkerSpec


async def run(ctx):
    while not ctx.stop.is_set():
        with watched("sweep", 600):         # a pass that takes longer is said, and the heartbeat is not "ok"
            ...                             # one pass, with a pool made from ctx.dsn
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(ctx.stop.wait(), timeout=60)     # the rest, cut short by a stop


WORKER = WorkerSpec(name="sweep", description="deletes what expired", run=run)
```

```python
# app/workers/__main__.py       ->  python -m app.workers sweep | --list | --status
import sys

from cogno_sync.workers.runner import WorkerRegistry, main

sys.exit(main(WorkerRegistry("app.workers"), dsn_env="APP_PG_DSN", lock_namespace="app.workers:"))
```

| Exit | Means |
| --- | --- |
| 0 | told to stop, and stopped |
| 1 | the loop ended and nobody had asked it to: it raised, was cancelled, or just returned |
| 2 | no such worker |
| 3 | it cannot prove it is the only one: another copy holds the lock, or the database did not answer |
| 4 | it could prove it, and can no longer |

A `singleton=False` worker takes no lock: only for a loop whose own store claims its rows. To run the
same loops inside an application instead, `TaskSpawner(enabled=…, shutdown_timeout_s=…)` starts, watches
and stops them, and `report_orphaned_loops` warns when the application runs none and no worker declares one.

## Scheduled jobs

`cogno_sync.cron` is a queue of jobs that become due at an instant, and the pass that drains it:

```python
from cogno_sync.cron import CronJob, CronWorker, InMemoryCronStore, UnknownCronAction

async def handler(job: CronJob) -> bool:
    if job.action != "REMIND":
        raise UnknownCronAction(job.action)     # never return True for work you did not do
    await remind(job.identity_id, job.payload)
    return True

store = InMemoryCronStore()                     # yours: a durable CronStore over your database
await store.enqueue(CronJob("acme", "REMIND", next_run_at=time.time() + 60, interval_seconds=3600))
worker = CronWorker(store, handler)
while running:
    await worker.tick()                         # acquires what is due, runs it, records the result
    await asyncio.sleep(15)
```

- **How a job ends**: `True` → `COMPLETED`, and a recurring job is enqueued again; `False` or an
  exception → `FAILED`; `UnknownCronAction` → `ORPHANED`, with a warning that names the action.
  Neither of the last two is enqueued again.
- **An interval is elapsed seconds, counted from the end of a run, and not a wall clock.** A daily job
  drifts by the time its runs take, and after a daylight-saving change it runs an hour earlier or
  later on the local clock. For "every day at 09:00 here", compute each `next_run_at` in that time
  zone yourself.
- **The durable store is yours**, behind the `CronStore` port. It must acquire atomically, and its
  claims must expire: nothing here recovers a job whose process died while running it.

## Reminders and repeating tasks

`cogno_sync.jobs` sends each reminder when it is due, on a store and a sender you bring:

```python
import asyncio
from datetime import timedelta

from cogno_sync.jobs.recurring import next_occurrence, parse_rule
from cogno_sync.jobs.reminders import InMemoryReminderStore, Reminder, WallClock
from cogno_sync.jobs.worker import ReminderWorker

clock = WallClock("America/New_York")       # the clock every hour below is written in


class PrintSender:
    async def send(self, reminder):
        print(f"to {reminder.recipient}: {reminder.summary}")
        return True


async def main():
    store = InMemoryReminderStore()         # yours, in production: it must survive a restart
    await store.add(Reminder(reminder_id="acme:r1", tenant_id="acme", recipient="ana",
                             due_at=clock.now() - timedelta(minutes=1), summary="The kettle is on."))
    worker = ReminderWorker(store, PrintSender(), now_fn=clock.now, max_attempts=5, max_send_s=20)
    print(await worker.tick(), "sent;", await worker.tick(), "left")     # or: worker.run(interval_s=30)

    rule, why = parse_rule("weekly mon,thu 08:00")
    print(rule.canonical(), "->", next_occurrence(rule, clock.now()))


asyncio.run(main())
```

- **At least once.** The message leaves, then the row is settled. `due` claims what it returns for a
  lease, so two workers do not send the same row; a send is bounded by `max_send_s`, and none
  starts that the claim could not outlast. A message may still arrive twice, in the six ways that
  section 9 of `docs/HOST_INTEGRATION.md` lists.
- **What was cancelled does not go out.** Each row is read again right before its send. One that was
  cancelled, moved or changed since it was claimed is not sent as it was. Once the send has begun it is too
  late, and the guide says what happens then.
- **One bad row stops nobody else.** A sender that raises, hangs or cancels itself has failed that
  reminder, a hook has `hook_timeout_s` seconds, and only a cancellation of the loop ends the loop.
- **An hour has one form**: a `datetime` with no time zone, on the declared clock. `add` raises for any
  other; `clock.to_wall(instant)` makes one.
- **A task goes on by itself** when the worker is given `tasks=`: you `add` the first occurrence, and it
  writes each next one, unless the task was cancelled meanwhile.
- **One tenant per row.** `get` and `cancel` ask for the tenant, `add` refuses an id that belongs to
  another, and a channel registered for another tenant is never used.
- **Rehearsal.** `rehearsal_tenants=` names the tenants nothing leaves for. Their rows end as
  `rehearsed`, not as `delivered`.
- **A rule is a closed form**, never a cron line: `daily`, `weekly` or `monthly`, and a time. What is
  outside it is refused with a code. The 31st is the last day of a shorter month.

## What this process is running right now

A supervisor that stops a process in the middle of a turn cuts it in half. `cogno_sync.inflight`
is the number it waits on:

```python
from cogno_sync.inflight import InflightTurns, health_fields

turns = InflightTurns()

# in the request that accepts a delivery: counted BEFORE the 202 goes out, ONE token per request
token = turns.begin()
request.scope["inflight_tokens"].append(token)      # the middleware below releases it in any case
background.add_task(deliver, token, messages)

async def deliver(token, messages):
    with turns.carried(token):              # released on a return, an error, a cancellation
        for message in messages:            # one request may carry several
            try:
                await answer(message)
            except Exception as exc:        # an error in one message does not stop the others
                log.error("event=answer_failed error=%s", type(exc).__name__)
            # a CancelledError is not an Exception: it ends the loop, wherever it came from, and the
            # messages behind it are not answered

async def answer(message):
    with turns.turn():                      # counts by itself when nobody counted it already
        ...

# in the health payload: {"inflight": 1, "inflight_oldest_s": 4.2}
health = {"status": "ok", **health_fields(app.state)}      # reads app.state.inflight
```

A token is released only by code that runs, and a request can end before `deliver` starts. This
middleware releases it when the request is over, background tasks included, however it ended:

```python
class ReleaseTokens:
    def __init__(self, app, turns):
        self.app, self.turns = app, turns

    async def __call__(self, scope, receive, send):
        tokens = scope["inflight_tokens"] = []
        try:
            await self.app(scope, receive, send)
        finally:
            for token in tokens:
                self.turns.end(token)       # does nothing when `carried` released it already

app.add_middleware(ReleaseTokens, turns=turns)
```

- **Without it a token stays held, on a process that goes on living**, when the route raises after
  `begin()` or returns an invalid response; when a timeout cancels the request; when the client leaves
  before the first byte; and when a request added several background tasks and one that raised stopped
  the ones behind it. Every later stop would then wait its whole deadline.
- **Work that may outlive its turn opens a `turn()` of its own**, as its first step. A turn counts for
  as long as its `with` lasts: a `gather` that raises leaves the other tasks running, and cancelling
  an `asyncio.to_thread` does not stop its thread. With a turn of their own the delivery still counts,
  and still once; without one the process reads 0 while they run.
- **A task that nobody waits for takes a token of its own**, with `begin()` before the task is created,
  and gives it back in the task's done callback; the docstring of `begin` has the three lines.
- **A turn that raises, is cancelled or is abandoned leaves the count**, and only once. `carried` also
  holds around the body of a streamed response that the client stops reading.
- **One token, one task.** Of two tasks that carry the same token, the first to end releases it, and
  the second is not counted until it opens a turn. For several messages, use one task, as above.
- **`inflight_oldest_s` is the age of a delivery**, from its acceptance. A turn that a long task opens
  while the delivery that created it is in flight has that delivery's age, not its own.
- **`None` in both fields means that nobody is counting**, and it is never written as a `0`: a `0` tells
  the supervisor that it may stop the process.
- **The count is of one process**; add the processes up yourself if you run several.

## Stopping without cutting a turn in half

`cogno_sync.drain` is the mode a process enters before it stops: it refuses new deliveries, the
channel sends them again later, and they land on the process that replaces it.

```python
from cogno_sync import drain as drain_mode

drain = drain_mode.Drain(path="/run/app/drain.request",      # the supervisor writes this file
                         refuse={"chat_a"},                  # ONLY channels that send again
                         retry_after=30)

# in the route: after the signature is verified, BEFORE the idempotency claim and the count
if drain.refuses(channel):
    return Response(status_code=503, headers={"Retry-After": str(drain.retry_after)})
token = turns.begin()               # no `await` since the question; then as in the section above

health = {"status": "ok", **inflight.health_fields(app.state), **drain_mode.health_fields(drain)}
```

- **`refuse` is empty by default.** A refused delivery on a channel that does not send it again is a
  lost message, so list only the channels you have seen do it. The others are accepted during the
  drain, and the stop waits for them.
- **The request names one process**, by PID and start time. A file left behind by a stop that died
  half way never drains the next process, even if it is born with the same PID.
- **A stop that was killed can be undone**: `drain.clear_stale_request()` removes the file when its
  writer is gone, and answers `alive` without touching it when a stop is in progress.
- **Waiting is the supervisor's.** [`examples/graceful_stop.py`](examples/graceful_stop.py) writes
  the request in one step, reads `draining` back, waits for `inflight` to reach 0 or for its
  deadline, and treats a missing count as "unknown", never as "idle". It signals the process and takes
  the request back only when the process is gone.
- **A supervisor that is interrupted takes its request back too.** SIGTERM and SIGHUP end a program
  without running any `finally`, so the example handles both and cancels its own wait. Only a SIGKILL
  leaves the request behind.
- **One supervisor at a time.** It holds an exclusive `flock` on `<request file>.lock` from before it
  writes the request until it has removed it, and a second one is refused. Without the lock, the first
  of two to finish would take back the request of the other. Every program that writes the request
  must take the same lock; the kernel frees it when its holder ends, and the lock file stays.

## Install

```bash
pip install cogno-sync                # zero hard dependencies
pip install "cogno-sync[redis]"       # the cross-worker adapters
pip install "cogno-sync[asgi]"        # the middleware + body cap
pip install "cogno-sync[fastapi]"     # the capped route class (brings Starlette with it)
pip install "cogno-sync[postgres]"    # the worker singleton lock (psycopg)
pip install -e ".[dev]"               # tests + lint + type-check
```

## The Cogno ecosystem

`cogno-sync` is one organ of **[Cogno](https://github.com/sudoers-ai)** — a family of
small, composable, Apache-2.0 libraries that together form a complete
conversational-agent platform. Each library owns a single concern and stays
infra-agnostic; a **host** assembles them into a running agent:

![The Cogno ecosystem](docs/assets/cogno-ecosystem.svg)

The open-source libraries are the organs; the **host is the body** that joins
them. Our reference host — `cogno-host`, with its `cogno-ui` dashboard — is the
private product layer, but it holds no special powers: everything it does rides
on the public seams documented in each library's `docs/HOST_INTEGRATION.md`, so
you can assemble a body of your own.

## Test

```bash
pytest tests/unit -q                                    # no server needed
COGNO_TEST_REDIS_URL=redis://127.0.0.1:6379/0 pytest tests/integration -q
```

The unit suite drives the Redis adapters against fakes; the integration suite proves the parts
only a server can show — two clients sharing one bucket, a claim that survives across
connections, the TTL Redis itself holds, the release script comparing the owner token inside Redis,
and a daily count that is exact when several clients hit at once. One case needs a read-only replica
and runs when `COGNO_TEST_REDIS_REPLICA_URL` names one.
