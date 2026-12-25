# Integrating cogno-sync into a host

The library ships ports and adapters. **Everything policy-shaped stays with you**: the keys, the
rates, the route map, the limits, and what to do when a guard says no.

## 1. One client per process

```python
from cogno_sync import client_from_url

redis = client_from_url(os.environ["REDIS_URL"], decode_responses=True) if url else None
```

Build it once at start-up and inject it into every adapter. Nothing connects until the first
command, so this is safe before the server is up. `decode_responses` is yours to choose — no
adapter here compares a returned value against a literal, so both settings work; pick what the
rest of your code needs from the same client.

Without a URL, use the in-process defaults. They are correct for exactly one worker, and saying
so loudly at boot (`log.warning("...per-process only; set REDIS_URL for a multi-worker deploy")`)
is worth more than a comment: the failure is invisible until traffic arrives.

## 2. The keys are yours

None of these primitives composes a key. Compose one that carries everything that makes two
things distinct in your system — the account, the source, the sender, the provider's own id —
because the failure modes are silent in both directions:

- **too coarse** → two different deliveries look like one, and the second is dropped for the
  whole TTL; two callers share one budget.
- **too fine** → nothing is ever deduplicated, and every caller gets a fresh allowance.

Keep the key-building function in ONE place in your code, with tests, and pass the result in.

## 3. Wiring the ASGI pieces

```python
from cogno_sync.asgi import RateLimitMiddleware, read_capped_body, BodyTooLarge

app.add_middleware(RateLimitMiddleware, limiter=limiter,
                   prefixes=MY_GUARDED_PREFIXES,   # default: every path
                   key_fn=my_key_fn,               # default: caller IP
                   trusted_proxy_hops=int(os.environ.get("TRUSTED_PROXY_HOPS", "1")))
```

Which routes are guarded is an application decision, so the library ships no route map — only
the safe default (guard everything). Two notes from operating this:

- A route that takes **no credential** and whose signature is verified only after the payload is
  read (webhooks) is usually the one you must NOT put behind an IP limiter: a provider's shared
  egress addresses collapse onto one key and real messages get 429s the sender may never retry.
  Bound those with `read_capped_body` and your own per-account budget instead.
- A **login does not bound a body.** FastAPI reads the whole body of a route that declares a
  model before it runs the auth dependency, so a stranger's body is buffered in full on its way to
  the 401. Give such a router `route_class=capped_body_route(limit, door=…)`; a route that reads
  the request itself calls `read_bounded` with a limit of its own. The limits are yours: size each
  from what the route is for.
- `trusted_proxy_hops` must match your real topology. Too low and a caller can forge a fresh
  identity per request; too high and everyone collapses onto the proxy's address.

## 4. Read the fail-open signals

Every WARNING in `LOGGING.md` means *a guard you configured is not running right now*. Alert on
them.

`DailyCap.hit` returning `0` is the same statement in a return value. A count starts at `1`, because
each hit is included in the number it returns, so `0` is never a count: it means the hit could not be
measured, and it comes with a WARNING (`event=daily_cap_error`). Any failure of `RedisDailyCap` gives
it: Redis is away, the key holds something that is not a number, the user may not run the script, the
server is a read-only replica. Treat it as *not measured*, let the caller through and count the
warning. Never read it, or show it, as "no use yet".

The Redis user of `RedisDailyCap` needs `EVAL`, `INCR`, `PTTL` and `EXPIRE` on its keys. Without one
of them the ceiling measures nothing and says so in that line, on every hit.

Two lines of `cogno_sync.asgi` are not in that class: `event=rate_limited` and
`event=request_body_too_large` say that a guard RAN and refused a request.

One exception: `event=group_room_lock_failed` (`group_lock`, below) means the opposite — the
protected work was SKIPPED, not that it ran unguarded. See section 5.

## 5. The fail-CLOSED room lock and the worker skeleton

Two public surfaces trade the other way from the four fail-open primitives:

- **`cogno_sync.group_lock`** — `room_lock_for(redis)` gives a `RoomLock` whose `hold(key,
  ttl=…)` yields `True` while the lock is held and `False` when it was not free in time or the
  backend could not answer. It fails **CLOSED**: on `False` you run nothing. Use it for a shared
  resource only one holder may touch at a time (a chat "room" where two concurrent turns would
  both read-then-write the same budget). The key is yours to compose, as in section 2.
- **`cogno_sync.workers`** — the skeleton for a process that is a background loop, not a server:
  `singleton_lock(dsn, name)` (one runner per named loop, via a Postgres `pg_try_advisory_lock`
  — a TRY, so the loser stands down at once) and `Heartbeat` (a liveness file under
  `$COGNO_WORKER_STATE_DIR`, for a status probe). `lock_key`'s id is deterministic and
  namespaced; pass `namespace=` to keep a deployment's ids stable across a rename. The loop body
  and the supervisor that ties the lock to the heartbeat are yours to write.

## 6. The sliding window

`cogno_sync.sliding_window` counts deliveries per contact and per tenant, exactly. What a host
brings to it:

- **The two keys**, distinct in one keyspace (`"c:…"`, `"t:…"`), with the account inside the
  contact's key too, so one person writing to two accounts has two budgets. And **the instant** —
  one clock source for all workers, in epoch seconds.
- **The limits**, sized with `replay` over your own history. A limit nobody measured refuses real
  people; leave a ceiling off (`RateLimits()`) until there is a number for it.
- **The place of the call**: after de-duplication (a provider's re-delivery is the same
  delivery) and before anything that costs money.
- **What a failure means.** `RedisRateStore` raises and decides nothing; the decision is yours, and
  there are two cases. `RateStoreContended` is not an outage: the store works and other deliveries
  on the same keys keep landing first, so refuse this one. A store ERROR means nothing is being
  limited, and a brake on cost should never be the reason a real message was dropped: catch, log
  it, admit. Catch the first before the second. One store per process, shared: its lock is what
  keeps a burst from contending with itself.
- **How long a failure takes.** Set the Redis client's `socket_timeout` (older `redis` releases have
  none by default): without one, a server that hangs holds the turn, and everybody behind it, for
  as long as it hangs. With one, whoever was waiting receives the error of the delivery in front,
  so a queue waits for one failure of the client, its retries included, and not for one each.
- **What is said, and when.** `refusal.notify` is once per contact per episode;
  `refusal.new_episode` is once per episode of the key that refused, for the record or the alert.
  Two texts, not one: a contact refused by the tenant's ceiling may have sent a single message.

## 7. Scheduled jobs

`cogno_sync.cron` decides when a job runs and how its end is recorded. What a host brings to it:

- **A durable `CronStore`.** `acquire_due` marks the due rows `RUNNING` in the statement that reads
  them (`FOR UPDATE SKIP LOCKED`), and it also takes a `RUNNING` row whose claim is older than a
  lease you choose. Without the lease, a process killed in the middle of a job strands that job:
  no retry and no sweep here will find it. The lease must be longer than your slowest job, or a
  second worker runs it beside the first.
- **A handler that says `True` only for work it did.** Raise `UnknownCronAction` for an action it
  does not know. A job that must not run twice needs its own idempotency key: a lease that expired
  is a second run.
- **The loop.** One runner per deployment (`workers.singleton_lock`) or several over an atomic
  store; both are correct. Catch and log inside the handler: a `FAILED` job is a status, not a line.
- **The wall clock**, when you promise one. An interval is elapsed seconds, from the end of a run.
- **A look at start-up for the jobs that must never stop.** The end of a run and the next one are two
  writes; a process stopped between them leaves no next run. Enqueue one when there is none pending.

## 8. Stopping a process: the count and the drain

`cogno_sync.inflight` counts the turns a process is running and `cogno_sync.drain` refuses new ones
while they finish. What a host brings to them:

- **One tracker and one `Drain` per process**, built at start-up. The order in the route that accepts
  a delivery is: verify it, ask `drain.refuses(channel)`, count it with `turns.begin()`, answer, and
  only then, in the background task, claim it for idempotency. With an `await` between the
  question and the count, a supervisor can read 0 while a delivery is being accepted. With the
  claim before the refusal, the repeat is dropped as a duplicate.
- **An ASGI middleware that releases the tokens of a request when it is over.** The README has it. A
  route that raises after `begin()`, an invalid response, a timeout, a client that leaves before the
  first byte: in each the background task never starts, and its token would be held until the process
  ends, with every stop waiting its whole deadline.
- **One token per request, not per message.** The background tasks of one request run in order, and one
  that raises stops the ones behind it, so those messages would never be answered. One task goes
  through the messages and catches the error of each. Two tasks never carry the same token.
- **Every path that runs a turn**, under `turns.turn()` or `turns.carried(token)`: the web chat and
  the scheduled jobs too, not only the webhooks. Work that may outlive its turn (a task of a `gather`,
  a worker thread) opens a `turn()` of its own. What is not counted is cut.
- **The list of channels to refuse**, from a measurement: answer one delivery with `503` and see
  whether the provider sends it again. Leave a channel out until you have seen it.
- **The path of the request file**, derived the same way by both sides from something both can see:
  a fixed directory, or the checkout and the port. An environment variable that exists in the
  service and not in the shell that restarts it gives two paths, and a drain nobody hears.
- **The supervisor.** It writes the request (into a temporary file beside it, then a rename: a
  request read half way names nobody, and a rename does not follow a link somebody left there), reads
  `draining` back from the health payload (a request that was not heard is a stop with no drain, and
  it should say so), waits for `inflight` to be 0 up to a deadline, signals the process, waits until
  it is gone, and only then removes the file. Removed before the signal, it lets the process take
  one more delivery and die with it. The removal also runs when the supervisor is interrupted: a
  `finally`, which SIGTERM and SIGHUP skip unless the program handles them; in a shell,
  `trap 'rm -f "$request"' EXIT` with `trap 'exit 1' HUP INT TERM`. In a shell, a start time is
  `sed 's/.*) //' /proc/$pid/stat | cut -d' ' -f20`; `examples/graceful_stop.py` does it in Python.
- **One supervisor at a time**, by an exclusive `flock` on `<request file>.lock`, taken before the
  request is written (and before the `trap` that removes it) and held until it is gone. In a shell:
  `exec 9>>"$request.lock"; flock -n 9 || exit 1`. The first of two supervisors to finish would
  otherwise take back the request of the other. The lock file is never removed. A process that the
  script starts inherits the descriptor, and the lock with it: start the replacement with `9>&-`, or
  the next stop is refused for as long as that process lives.
- **The server's own grace period** after the signal, for the turns the deadline left running. The
  lock a turn holds must outlive the deadline and that period together.
- **A door to undo it**, for an operator: `drain.set(False)`, then `drain.clear_stale_request()`.
  When it answers `alive`, a stop is in progress; say so and change nothing.

Where there is no `/proc` (not Linux), a request is matched by PID alone, and a PID that was used
again is not detected.

## 9. What stays out of the library

Rates, ceilings, route prefixes, key formats, the message shown to a refused caller, and any
escalation (a retry, a queue, a human). The primitives answer *may this proceed* and *has this
been done*; every consequence is yours.
