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
- `trusted_proxy_hops` must match your real topology. Too high and the entry it reads is one the caller
  wrote, a fresh identity per request; too low and everyone collapses onto the address of a proxy. With no
  proxy in front it is `0`: the default, `1`, then trusts a header that only the caller writes.
- `client_ip_key` answers the /64 of an IPv6 caller (`2001:db8:1:2::/64`), and an IPv4 address with no port. If
  you store or compare that key, expect those forms.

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

`cogno_sync.http_limits` says both: `event=http_limit_uncounted` is a guard that is not running, and
`event=http_limit_closed` (ERROR) is a protected route that refuses everybody until its store answers.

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
  namespaced; pass `namespace=` to keep a deployment's ids stable across a rename.
  The loop body is yours; `cogno_sync.workers.runner` ties the lock to the heartbeat. What a host brings
  to it:
  - **The package** whose modules declare `WORKER`, and the names in it that are not workers.
  - **`lock_namespace`**, part of the lock's id. Two processes with different ones do not see each other:
    never change it between two versions that may run at the same time.
  - **`dsn_env`**, the NAME of the variable with the connection string, and `configure_logging`.
  - **The service unit.** Restart on 1, 3 and 4. Exit 3 is a second copy, and also a database that did not
    answer at start-up: a unit that never restarts on 3 leaves the loop stopped after an outage. The
    unit's stop timeout is longer than `stop_grace_s`.
  - **A loop that looks at `ctx.stop` between passes.** It has `stop_grace_s` seconds to finish the pass it
    is in, and is then cancelled. When the lock is lost it is cancelled at once.
  - **What a loop that ended means.** `TaskSpawner` does not start it again. `event=worker_died` and
    `on_exit` say it, also when it ended as cancelled and `shutdown()` had not asked for it: alert on
    the line, and restart the process. A worker in a process of its own exits 1, also when its loop only
    returned (`event=worker_failed outcome=returned`), and the unit starts it again.
  - **`watched(name, limit_s)`** around each pass, with a time the pass should never take. A beat proves
    the process, and not that its loop goes on: a pass over its time is said at ERROR, and the heartbeat
    claims no health until it ends. `ReminderWorker` puts its own passes under it.
  - **`beat_s`** is also the time a check of the lock may take, and so how long two copies could overlap.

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

## 9. Reminders and repeating tasks

`cogno_sync.jobs` decides what is due, sends it once per claim and records how it ended.

### Before it runs in production

Each line is a MUST, and each has its reason below. With one of them missing, what the library promises (a
reminder is not lost, not early, not another company's, and not sent after it was cancelled) is not true.

- [ ] **The store asks for the tenant everywhere**: `get` and `cancel` find nothing without it, and an `add` over
      an id of another tenant raises.
- [ ] **`add`, `rearm` and every settle are ONE conditional statement**, as written below. Never a read and then a
      write, and never a delete and then an insert.
- [ ] **`get` reads the primary**, not a replica and not a cache.
- [ ] **`lease_s=300`** in the store, and **`max_send_s=200`** in the worker: longer than the channel's own timeout.
- [ ] **What stops the loop waits 15 seconds**: the `shutdown_timeout_s` of the `TaskSpawner`, or the stop
      timeout of the service unit. The worker takes up to 7 (`stop_grace_s` 5 and `settle_grace_s` 2), and
      `run_worker` up to 12, because it first gives the loop 5 of its own to end by itself.
- [ ] **The database driver has a query timeout and a connection timeout**, both far below `lease_s`.
- [ ] **A repeating task is one `add`**, when it is created, and `tasks=` in the worker; plus a sweep, at
      start-up and every hour, for the active tasks that have no pending row, counted from the hour that ended.
- [ ] **The supervisor starts the process again on exit codes 1, 3 and 4.**
- [ ] **Somebody is told of every ERROR line** of `cogno_sync.jobs` and `cogno_sync.workers`, and of a heartbeat
      that is stale or stuck.

### What a host brings

- **A durable `ReminderStore`.** `due` claims in the statement that reads (`FOR UPDATE SKIP LOCKED`), and
  `lease_s` says for how long; the worker refuses a store without it. Every settle (`mark_sent`,
  `mark_abandoned`, `mark_rehearsed`, `bump_attempt`, `note_doubt`) compares `due_at`, so a row that was
  moved while it was being sent keeps its new hour.
- **A `get` that reads what is there now.** The worker asks it right before EACH send, by id and tenant, and
  that answer is why a reminder that was cancelled or changed while the batch ran does not go out. It reads
  the primary, never a replica that may be behind or a cache, and fills the same fields as `due`. When the
  text or the recipient changed, the worker calls `release(reminder_id, due_at)`: the claim ends, no attempt
  is spent, and the next `due` hands out the row as it is now. A row that `add` moves to another hour is not
  claimed any more: clear the stamp in that write.
- **An `add` that never changes the tenant of a row.** An id that exists and belongs to another tenant is
  an ERROR (`OwnedByAnotherTenant`), and nothing is written:
  `ON CONFLICT (reminder_id) DO UPDATE SET … WHERE reminders.tenant_id = EXCLUDED.tenant_id`. When no row
  comes back, raise. An upsert that writes `tenant_id = EXCLUDED.tenant_id` hands one company's row to
  another.
- **An id that has the company in it**: `reminder_id=f"{tenant_id}:{visit_id}"`, and the same for a `task_id` you
  make yourself (`scheduled_task_id` and `action_task_id` have it already). Two companies may both have a visit
  number 1. With the bare number the `add` of the second one raises, and ITS reminder is the one that never
  goes out.
- **An `add` that knows the next occurrence.** A row that ended is not revived, and `add` logs that it
  ignored the call, with one exception (`is_next_occurrence`): a later hour of the same repeating task
  starts its row afresh, pending, with no attempts, no error and no doubt.
- **The clock, and one form for an hour.** `due_at` is a wall-clock hour with NO time zone. `add` raises
  for one that has a zone, and for `None`: a single such row would break the pass of every tenant. Your
  store asks `wall_hour(due_at)` before it writes, and `clock.to_wall(instant)` turns an instant into one.
  `WallClock(name)` is the zone, and an unknown one raises; `fallback=` keeps running in another, with a
  warning, and then every hour is wrong by the difference.
- **What a row that cannot be written means.** The worker says which one it is
  (`event=reminder_store_failed id=`), sends the others and leaves that one for last. It does not repair it:
  a message that left and whose row cannot be settled stays pending, and this worker alone knows not to send
  it again. Alert on the line. After three such rows in a row the pass ends: that is the database.
- **A sender.** `send_outcome` answers with a class of error, never its text. `permanent=True` gives up at
  once; `self_settled=True` says the sender wrote the end of the row itself. `RoutingReminderSender` sends
  on the channel your directory records for the person, and sends nothing when no channel is known.
  The mailer of `EmailReminderSender` says `permanent=True` when the server may have taken the message and
  its answer was lost: the reminder is then not sent again, **and it may never have arrived**. (When the store
  cannot write that it was given up on, this worker remembers it; another one, or this one after a restart,
  sends it again.) Any other failure is tried again. Leave `permanent` out when the connection was lost BEFORE
  the message was handed over: giving up there loses the mail. And do not leave the library to guess: a mailer
  that raises, that answers something with no `ok`, or that is cut at `max_send_s` is tried again, and the mail
  may arrive twice. One that catches the cancellation has a second to answer.
- **A tenant that is switched off.** No sender of this library knows that it is: yours asks before it sends, and
  answers `SendOutcome(False, "tenant_disabled", permanent=True)`. The row ends as abandoned with that reason,
  and nothing was tried. `on_abandoned` counts every reason under its own name and leaves none out, so an alert
  about your channels must leave this one out. A repeating task goes on to its next occurrence, as after any
  other end.
- **`on_abandoned_row(reminder, reason)`, a method you add to the sender**, tells whoever asked for a reminder
  that was given up on. No sender of this library has it: without yours that person is told nothing, and what is
  left is `event=reminder_abandoned` and the counts of `on_abandoned`.
- **Where a delivery is counted**: `on_sent`, after the row is settled. When it raises, or passes
  `hook_timeout_s`, it is logged and the message is not sent again. Check at start-up that your meter
  exists. A hook must end when it is cancelled: one that swallows the cancellation goes on running behind
  the worker (`event=reminder_call_left_behind`, with how many), and with EIGHT of them still running it is
  not called at all until one ends (`error=TooManyLeft`). A sender that does the same is counted and said,
  and never refused.
- **`digest=`**, when the log should tell recipients apart. Without it no line does.

### The options that make it safe, in the order to turn them on

A new host starts with all of them. A host that already has a table and a loop may arrive in steps, and
this is the order: the first two change nothing in the store.

| | Set | Start with | Without it |
| --- | --- | --- | --- |
| 1 | `stop_grace_s`, `settle_grace_s`, `unsettled_memory` | 5, 2, 1000 | a restart in the middle of a send, or a store that fails right after one, sends the message again |
| 2 | `max_send_s` | 200 | one send that hangs holds the queue of every tenant |
| 3 | the claim: `due` claims what it returns, and the store says `lease_s` | 300 | two processes send every row (`unclaimed_store=True` is what accepts that; take it out here) |
| 4 | `mark_rehearsed`, last | a status of its own | a rehearsal reads as a delivery (`rehearsal_as_delivered=True`; take it out here). Whatever reads the table must know the new status first |

- **`max_send_s` is longer than your channel's own timeout and shorter than `lease_s`.** A send starts only
  when that much of the claim is left: with 200 and 300, during the first 100 seconds of a pass. The rest
  of the batch waits for the next claim (`event=reminder_claim_expired`), so bound how many rows `due`
  returns.
- **Whatever stops the loop waits longer than `stop_grace_s + settle_grace_s`**: the `shutdown_timeout_s` of
  a `TaskSpawner`, the stop timeout of the service unit. Over `run_worker`, add the `stop_grace_s` of its own.
- **The worker always needs `get(reminder_id, tenant_id)`**, from the first step; `release` comes with the claim,
  and `rearm` with `tasks=`.
- **A store call has no limit here.** Give your database driver two: one for a query (`statement_timeout`)
  and one for a connection (`connect_timeout`). Without them a database that accepts the connection and
  never answers stops every reminder. The worker says so at ERROR each time twice the `lease_s` has passed
  (`event=worker_pass_stuck`), and the heartbeat of the process claims no health until the pass ends:
  alert on both.

### When somebody cancels or changes a reminder that is due

Each row is read again right before its send. An act that lands BEFORE that read is obeyed, however long the
row had been claimed (`event=reminder_withdrawn`). One that lands after it comes too late, because the
message is on its way; that window is the send itself, up to `max_send_s`:

| During the send, somebody | The person receives | And then |
| --- | --- | --- |
| cancels it | the message | nothing: there is no row to settle, and a repeating task does not go on |
| moves it to another hour | the message | the message again, at the new hour |
| changes the text or the recipient, same hour | the message as it was | nothing: the row ends as delivered, and the new text does not go out (a repeating task has it from the next occurrence on) |

So answer "cancelled" when `cancel` said `True`, and do not promise that nothing arrives in that minute.

### After an outage

Nothing has a window after which it is dropped, and nothing is replayed in a row:

- **A reminder that is not a task is sent, once, however late.** `reminder.late_s` says by how many seconds
  when the sender is called: the library's senders take `text=`, a function of the reminder, so that your words
  can say "this was for Tuesday". `event=reminder_sent` and `on_sent` have it too. When a late one is worth
  nothing (a visit that has passed), the sender refuses it by its age, and for good. The row ends as abandoned,
  and `on_abandoned_row` has the reason, to tell whoever asked for it:

  ```python
  from cogno_sync.jobs.senders import RoutingReminderSender, SendOutcome


  class InTime(RoutingReminderSender):
      async def send_outcome(self, reminder):
          if reminder.late_s > 86400:
              return SendOutcome(False, "other", permanent=True, reason="too_late")
          return await super().send_outcome(reminder)
  ```

- **A repeating task fires once, at its normal hour** (`hour_to_send`, with `tasks=`). Down over ONE occurrence,
  that one is sent late while it is nearer than the next: the message of 08:00 goes out at 08:20 and at 15:00,
  and at 22:00 the task waits for the morning. Down over several, a month of them, the last one goes out only
  if it came due less than an hour ago, and else the task waits for its next hour. What is not sent is said
  (`event=reminder_occurrence_missed`), and the next hour is always taken from now.
- **`every_missed=True`** sends every one of them, one after the other: thirty-one messages for a month of a
  daily task. Ask for it only when each occurrence is a thing of its own.
- With no `tasks=` the worker does not know the rule: the row that waited is sent when it is found, at whatever
  hour that is, and `arm_next(..., now=clock.now())` in your hooks then takes the next hour from now.

### The two nights on which the clock changes

`due_at` is an hour on a wall clock, and once a year one hour happens twice. The row does not say which of the
two it means, so it goes out in the FIRST: a reminder asked for an instant in the second one leaves up to one
hour early. It is the only way in which one leaves early. In spring, an hour that does not exist goes out as
soon as the clock has jumped over it. A repeating task fires once on each of those days. For "in 40 minutes",
add to an instant with a zone and convert the result, `clock.to_wall(instant + timedelta(minutes=40))`: added
to a wall-clock hour, the 40 minutes are another number on those two nights.

### The six ways a message may still arrive twice

Delivery is at least once. None goes out early (but for the night above), and each one is delivered or given up
on with a line that says so (`event=reminder_abandoned`). One may be repeated when

1. **the process dies** (`kill -9`, power) between the send and the settle;
2. **the answer is lost**: the channel delivered, and the sender failed or was cut at `max_send_s`;
3. **a stop cuts the send**: it took longer than `stop_grace_s`, and the message arrived anyway;
4. **the settle fails and another process claims the row**, or this one after a restart. The worker that
   sent it remembers that it did, and only marks it; nobody else knows (`event=reminder_unsettled`);
5. **the settle is late**: `mark_sent` lands after the claim has ended, and another worker already has the
   row;
6. **a failed try is written late**: `bump_attempt` (or `release`) gives the row back to the queue. When it
   lands after the claim has ended, and another worker is sending the row by then, it ends THAT worker's claim:
   a third pass is handed the row, and both send it. Your store can close this one: `due` writes who claimed
   (`claimed_by`, one id per process), and the two calls end a claim only if it is their own.

If a second message would do harm, give your channel an idempotency key made of `reminder_id` and `due_at`.

### A repeating task

- **The rule**: `next_occurrence` is strictly after the instant you give, on the same wall clock, and
  `draw_due` draws a minute inside a window you allowed with `max_jitter_min`.
- **One `add`, when the task is created**, with the id of its row (`task_reminder_id`),
  `kind=KIND_SCHEDULED_TASK`, the `task_id` and the first hour (`next_occurrence(rule, clock.now())`). Never a delete and then an insert.
- **The worker does the rest**: `ReminderWorker(..., tasks=your_task_store)`. When an occurrence ends, sent,
  given up on or rehearsed, it writes the next one with `rearm(reminder_id, tenant_id, after, due_at)`, which
  your store does in ONE statement:
  `UPDATE reminders SET due_at = :due_at, … WHERE reminder_id = :id AND tenant_id = :tenant AND due_at = :after`.
  It also puts the state back (pending, no attempts, no error, no doubt, no claim) and touches nothing a
  person wrote, so a text that was changed during the send is the one of the next day. No row back means that
  the task was cancelled or moved while the message was on its way, and nothing is written. An `add` there
  would bring the task back, every day. A sender that arms the next one itself calls `arm_next`, never `add`.
- **To cancel or pause it, two writes in this order**: the record of the task (`set_status`), then its row
  (`cancel`). Before each occurrence the worker reads the record too, so a row that was left behind is closed
  (`event=reminder_withdrawn reason=task_ended`, status `abandoned`) and not sent. To resume it, the record
  and then an `add` with the next hour.
- **To change its rule, two writes in this order too**: the record, then an `add` with the next hour of the NEW
  rule, which moves the row that waits. Without the `add`, the task fires once more at the old hour. Done the
  other way round, an occurrence that ends between the two writes takes the old rule again.

  ```python
  import random

  from cogno_sync.jobs.recurring import draw_due, next_occurrence


  async def change_rule(tasks, reminders, task, rule, now, row_of):
      changed = await tasks.update_action_fields(task.task_id, task.tenant_id, task.action, rule=rule)
      if changed is not None and changed.status == "active":
          due_at = draw_due(changed.rule, next_occurrence(changed.rule, now), random)
          await reminders.add(row_of(changed, due_at))    # yours: the Reminder of this task at that hour
      return changed                                      # None: nothing was changed
  ```

- **A sweep at start-up and every hour.** A process that stops between the end of one occurrence and the next
  write ends the series. For each active task whose row is not there or has ended, `add` the next hour; over a
  pending row it would move an occurrence that is due. Count it from the hour that ENDED, not from now: a
  process that is back at 08:18 would otherwise skip the 08:00 of that day, and no line would say so. The worker
  then decides whether that hour is still worth sending. Nothing is added past the `until` of the task. An hour
  past it, whoever wrote it, is closed by the worker and not sent (`reason=task_ended`).

  ```python
  import random

  from cogno_sync.jobs.recurring import draw_due, next_occurrence, task_reminder_id


  async def sweep(active_tasks, reminders, now, row_of):
      for task in active_tasks:
          there = await reminders.get(task_reminder_id(task.task_id), task.tenant_id)
          if there is not None and not there.sent:
              continue
          ended = now if there is None else there.due_at
          due_at = draw_due(task.rule, next_occurrence(task.rule, ended), random)
          if task.until is None or due_at <= task.until:
              await reminders.add(row_of(task, due_at))
  ```

### Moving a table and a loop you already have

1. **The store.** `add` as written above, with its two conditions. `release` and `rearm` are new: write them. `get`
   reads the primary: a replica that is behind still has the row somebody cancelled, and it is SENT; one that
   does not have the row yet makes the worker take it for cancelled, and it waits for another claim.
2. **`tasks=` in the worker**, and in the same release the code that deleted a row and inserted the next one goes
   away. With both, a task that was cancelled comes back.
3. **The sweep, the age and the limits.** The sweep above, counted from the hour that ended; the sender that refuses
   what is too late, before the first pass over a table with old rows in it; the query and connection timeouts of
   the driver.

Then, against a real database (the tests of this library run on a store in memory and on one in a file, and
cannot see what yours does):

- **Cancel from another connection**, committed right before the worker's `get`: nothing is sent. And again after
  the message left, right before the `rearm`: the row does not come back.
- **Two processes** over one table with some hundred due rows: each row is sent once.
- **`due_at` comes back identical**, to the microsecond and with no time zone: what `add` wrote, `due` and `get`
  answer, and `WHERE due_at = …` finds. If `due` and `get` read it differently, the row looks moved each time and
  never leaves; if the `WHERE` does not find it, no settle matches, and the message is sent again at every claim.

## 10. Limits per HTTP route

`cogno_sync.http_limits` refuses what it cannot count. What a host brings to it:

- **The paths and the numbers.** `RouteLimit(Limit(name, Allowance(…)), prefixes, key)`. A prefix is compared
  letter by letter: `/login` covers `/login`, `/login/x` and `/logins`, and `/login/` covers the first two. It is
  found with or without what a proxy or a mount puts in front, whether `root_path` ends in `/` or not. A path
  no limit covers is not limited: write one over `("/",)` if everything should be.
- **Which routes may go on uncounted.** `protected=False` is for a route where a limit bounds a cost. Leave
  it out for a login, a code, the creation of a key or an account: there, whoever can make the store fail
  would guess without a limit.
- **`key`: who is calling.** It must be something one caller cannot change at will. By address: count the
  proxies in front, and give `client_ip_key` that number (`0` when there are none, and the header is
  ignored). It cuts an IPv6 address to its /64; a `key` of your own has to do that too. By login: only
  where you gave the logins out, which is what `signed_in_or(…, only_under=…)` asks you to name.
- **`bypass`: who is not counted.** A plain function with a proof in it, for example a credential your
  process minted for its own inner calls. Never "it comes from this machine": behind a proxy everybody does.
- **One store per process**, on the client you already have: `buckets_for(redis)`. The Redis user needs `EVAL`,
  `TIME`, `HMGET`, `HSET` and `EXPIRE`. Keys are `<key_prefix><limit>:<digest>` and expire. A digest keeps an
  address out of a listing of keys, and not from somebody who tries every address.
- **`store_wait_s`** (2 s) is what a request waits for the store at most. Give the client a shorter timeout.
- **What a refused caller reads.** `answer=` of the middleware takes the request and the result, and returns
  the response. It is also where you log who was refused, if you must know: the library's own line has only
  the name of the limit. A WebSocket is closed with `1013` before it is accepted.
- **The order of the middlewares.** This one goes outside whatever is expensive to reach, and inside the one
  that adds your CORS headers, or a browser does not see the refusal.
- **What goes to a mailbox**: `SendLimiter`. Fold the recipient before you pass it, and say the same thing to
  the caller for every refusal: `retry_after` is one number for all of them, so it gives nothing away.
  - **`per_caller` is required**, and so is `caller=` in each `check`, by address as a rule. Without it one
    caller who invents recipients uses up the day, and nobody else gets a code until tomorrow. All that it
    allows in a day must stay under `per_day`; give it a small part.
  - `one_caller_may_close_the_day=True` is for an application that has a limit by address on the route already.

## 11. What stays out of the library

Rates, ceilings, route prefixes, key formats, the message shown to a refused caller, and any
escalation (a retry, a queue, a human). The primitives answer *may this proceed* and *has this
been done*; every consequence is yours.
