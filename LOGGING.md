# Logging in cogno-sync

This library follows the Cogno house rule: **libraries emit, the host configures.**

- Each module does `logger = logging.getLogger(__name__)` and emits lazy `key=value`
  messages. The library installs **no** handlers/formatters and never calls `basicConfig`.
- The host attaches its handler and sets the level per package, e.g.
  `logging.getLogger("cogno_sync").setLevel(logging.INFO)`.

## Level policy

- **ERROR** — something that should run does not, or was refused, until somebody acts.
  `event=worker_lock_unavailable` (`workers.singleton`): the advisory-lock database cannot be
  reached and the worker stands DOWN rather than risk a second runner. In `cogno_sync.jobs`:
  `event=reminder_tick_failed` (a whole pass broke), `event=reminder_store_failed` (one row the store cannot read or
  write), `event=reminder_refused` and
  `event=reminder_channel_refused` (a row or a channel that must not be used was handed over). In
  `cogno_sync.workers.runner`: `event=worker_died`, `event=worker_failed` and
  `event=worker_lock_lost`, a loop that is not running any more. `event=worker_pass_stuck`
  (`workers.heartbeat`): a loop that is running and does nothing, because one pass does not end. In
  `cogno_sync.http_limits`: `event=http_limit_closed`, a protected route that refuses everybody because
  nothing can count its calls.
- **WARNING** — the fail-open paths, and they are the ones worth alerting on: the guard you
  configured is not running right now. Anything genuinely fatal elsewhere propagates as an
  exception instead of being logged.
- **INFO/DEBUG** — not used on the hot-path primitives (lock, limiter, idempotency, daily cap):
  one line per request would drown the log it was meant to help.

`cogno_sync.asgi` emits `event=request_body_timeout` at **INFO**: a body that never arrived is the
client's network far more often than a fault, and it is one line per abandoned request, not one per
request.

**Two exceptions, both from the worker and room-lock pieces — which sit OFF the per-request hot
path, so the hot-path reasoning above does not reach them:**

- `cogno_sync.workers.heartbeat` emits `event=worker_heartbeat` at **INFO**. It is one beat per
  loop cycle (seconds to minutes apart), the liveness signal of a process that has no HTTP server
  — a rare, cheap marker, not a per-request line. While a pass is stuck its `note=` is `stuck`, and the
  `last_beat` in the file stays at the last good one.
- `cogno_sync.group_lock` fails **CLOSED**, not fail-open: in every busy case (a plain timeout
  included) the caller runs **nothing** — the opposite of the fail-open guards above, which run
  the body anyway. A plain timeout is silent; only a Redis error on the way to that decision is
  logged, `event=group_room_lock_failed` at WARNING, and it means the protected work was SKIPPED,
  not that it ran unguarded.

`cogno_sync.cron` has one event, `event=cron_job_orphaned` at WARNING: a job was due and no handler
knows its action, so it did not run and will not be enqueued again. A handler's own exception is NOT
logged here (the job is `FAILED` in the store); log it in the handler, which knows what it was doing.

`cogno_sync.drain` has one event, `event=drain_file_cleared` at WARNING: an operator undid a drain
request whose writer was gone. Entering the mode and refusing a delivery are NOT logged here; the
route that answers `503` is yours, and so is its line.

`cogno_sync.jobs` logs what happened to each reminder, one line per outcome. **No line carries the
text of a reminder, nor its recipient**: `to_sha=` is what the `digest` you pass makes of the
recipient, and `-` without one. An exception is logged by its class, never by its message, which
often holds an address or a token. `error=CancelledInside` is a sender, a hook or a store call that
ended as cancelled while nobody was stopping the worker; it counts as a failure of that call.
`cogno_sync.jobs.recurring` logs nothing.

`cogno_sync.workers.runner` logs the life of a loop, and an exception only by its class. A worker
that loses its lock is ERROR here (`worker_lock_lost`) as well as WARNING in `workers.singleton`
(`worker_lock_probe_failed`), which is only the check that failed.

`cogno_sync.http_limits` logs one line per refused call, and **no line says who was calling, nor the
path**: only the name you gave the limit. To log more about a refusal, do it in the middleware's
`answer=`, which gets the request and the result.

`cogno_sync.inflight` logs nothing: it is a number to read, in your health payload.

`cogno_sync.sliding_window` logs nothing. Its stores return the decision, and its Redis store
raises instead of failing open, so the line that says "not limiting right now" is the caller's.

## An error is named, never quoted

`error=` is the exception's CLASS (`error=ConnectionError`), in every line of this library. Its text
is not logged and is not in any argument of the record: a client's error can quote the address it
dialled, the credentials in it or the command it was sending. `worker_heartbeat_unwritable` adds the
system's error number (`errno=13`), and `errno=None` when what the exception holds there is not a
number. `tests/unit/test_no_foreign_text_in_logs.py` holds the rule for
every log call and every `raise` of the package.

## What gets logged

| Logger | Event | Means |
| --- | --- | --- |
| `cogno_sync.locks` | `event=lock_error` | Redis unreachable — the body ran WITHOUT the lock |
| | `event=lock_timeout` | not acquired within `max_wait` — the body ran anyway |
| | `event=lock_release_failed` | the lock will be freed by its TTL instead |
| | `event=lock_renew_failed` | one heartbeat could not reach Redis — the next beat tries again; the body is not affected |
| | `event=lock_lost` | the key holds another owner's token (our TTL lapsed): the heartbeat stops and never renews it |
| `cogno_sync.ratelimit` | `event=ratelimit_error` | the limiter is not limiting right now |
| `cogno_sync.idempotency` | `event=claim_store_unavailable` | duplicates are not being caught right now |
| | `event=claim_release_failed` | a claim will expire by TTL rather than be released |
| `cogno_sync.daily_cap` | `event=daily_cap_error` | the ceiling is not counting right now: this hit was not measured, and `hit` returned 0 |
| `cogno_sync.asgi` | `event=rate_limited` | a request was answered 429, `path=` percent-encoded (INFO-shaped, kept at WARNING so it is visible without turning INFO on for the hot path) |
| | `event=request_body_too_large` | `read_bounded` / `capped_body_route` answered 413: the body passed the ceiling of that `door` (`limit` in bytes) |
| | `event=request_body_timeout` | INFO — `read_bounded` answered 408: the body did not arrive within `wait_s`, or the client left (`left=True`). From `capped_body_route`, which has no deadline, only the second |
| `cogno_sync.group_lock` | `event=group_room_lock_failed` | a Redis error while taking or releasing the room lock — fail CLOSED: the caller is told the room is busy and runs NOTHING (a plain timeout is silent, not this event) |
| `cogno_sync.workers.singleton` | `event=worker_lock_unavailable` | ERROR — the advisory-lock database could not be reached; the worker stands down rather than risk a second runner |
| | `event=worker_lock_probe_failed` | the lock connection stopped answering — the lock is treated as lost and the worker stops |
| `cogno_sync.workers.heartbeat` | `event=worker_heartbeat` | one liveness beat (INFO) — the worker is alive; carries its pass count and uptime |
| | `event=worker_pass_stuck` | ERROR — a pass under `watched` (`name=reminders`: the one of `ReminderWorker`) has not ended in its time, and nothing behind it runs. `times=` is how often it was said, `waited_s=` how long it has been. It is said again until the pass ends, and meanwhile the heartbeat claims no health. Most often a database that accepts a connection and never answers: give the driver a query timeout |
| | `event=worker_heartbeat_unwritable` | the heartbeat file could not be written — the loop keeps running; a status probe will report this worker as missing. Carries the `path`, the error's class and its `errno` |
| `cogno_sync.workers.runner` | `event=worker_started` / `event=worker_stopped` | INFO — a worker process took its lock and runs / has ended |
| | `event=worker_stand_down` | the process cannot prove it is the only one, and exits 3 without running. Normal for a second copy; for the only one, see `worker_lock_unavailable` |
| | `event=worker_lock_lost` | ERROR — the lock could not be shown to be held any more; the loop was cancelled, exit 4 |
| | `event=worker_failed` | ERROR — the loop, or its supervision, ended and nobody had asked it to stop: `outcome=raised`, `cancelled`, or `returned` (with `error=-`); exit 1 |
| | `event=worker_died` | ERROR — a loop inside the application ended on its own (`outcome=raised`, `returned` or `cancelled`: a cancellation the shutdown did not ask for); it runs nowhere until a restart |
| | `event=worker_shutdown_timeout` | a loop did not end in `shutdown_timeout_s` and was left behind |
| | `event=worker_shutdown_error` | a loop ended with an exception, seen at shutdown |
| | `event=inprocess_workers_orphaned` | the application does not run its loops, and no worker declares these: they run in NO process |
| | `event=inprocess_workers_orphan_check_failed` | the same check could not read the workers: any of these may run in no process |
| `cogno_sync.cron` | `event=cron_job_orphaned` | the handler has no code for this `action` — the job did not run and will not be enqueued again |
| `cogno_sync.jobs.reminders` | `event=reminder_tz_invalid` | the declared time zone is unknown and the `fallback` you named is in use: hours are read in ANOTHER zone until it is fixed |
| | `event=reminder_add_ignored` | a reminder was scheduled over a row that has already ended (`status=` says how): nothing will be sent for it. The next occurrence of a repeating task is not this case |
| `cogno_sync.jobs._calls` | `event=reminder_call_left_behind` | a sender or a hook passed its limit, ignored its cancellation and goes on running: `same=` calls to that one and `all=` together are still behind the worker. With 8 of one hook it is not called again until one of them ends, and its own line then says `error=TooManyLeft` |
| `cogno_sync.jobs.senders` | `event=reminder_no_recipient` | the row has nobody to send to |
| | `event=reminder_no_channel` | no channel is known for this person in this tenant — nothing was sent |
| | `event=reminder_identity_error` | the directory could not say which channel the person is on |
| | `event=reminder_channel_unavailable` | the person's channel is not registered for the tenant |
| | `event=reminder_channel_refused` | ERROR — the registry answered with a channel of ANOTHER tenant; nothing was sent |
| | `event=reminder_said_outside_failed` | the message left, and the note of it to the conversation did not |
| | `event=reminder_would_send` | INFO — `LoggingReminderSender`: nothing left |
| `cogno_sync.jobs.worker` | `event=reminder_sent` | INFO — delivered and settled; `counted=` is what `on_sent` answered, `late_s=` how long after its hour the pass that sent it began |
| | `event=reminder_sunk` | INFO — the tenant is rehearsing: nothing left |
| | `event=reminder_withdrawn` | INFO — the row was read again right before its send and is not what was claimed, so nothing was sent: `reason=cancelled`, `ended` (somebody else settled it), `moved` (it waits for its new hour), `task_ended` (the task of this occurrence is not active any more, or its last day passed: the row is closed) or `changed` (it goes out at the next claim, as it is now). `changed` for EVERY row is a store whose `due` and `get` do not read the same fields: each goes out one claim late |
| | `event=reminder_occurrence_missed` | an outage passed over this occurrence of a repeating task (`due_at=`): it is too late to be sent, and the task goes on at `next=` |
| | `event=reminder_send_failed` | the sender raised, or did not answer within `max_send_s` (`error=TimeoutError`); the row is tried again |
| | `event=reminder_abandoned` | given up on: `error=` is its class (`tenant_disabled` is a tenant that was switched off, and not a fault of a channel), `permanent=True` when the sender said so, `settled=False` when the row had moved and stays queued |
| | `event=reminder_unsettled` | the message left and `mark_sent` failed, or was cut by a stop. This worker will only mark it; another one, or this one after a restart, would send it again |
| | `event=reminder_settle_refused` | the row was moved while it was being sent; it stays queued for its new hour |
| | `event=reminder_claim_expired` | the batch was slower than its claim: `left=` rows wait for the next one. Frequent: a smaller batch, or a longer lease |
| | `event=reminder_refused` | ERROR — the store handed over a row with no tenant, one already terminal, or the same one twice (`reason=`); it was not sent |
| | `event=reminder_on_sent_failed` | the message left and is settled, and your `on_sent` raised, or did not end within `hook_timeout_s` (`error=TimeoutError`): it may not be counted |
| | `event=reminder_abandon_notice_row_failed` | the sender's own notice about an abandoned row raised, or did not end within `hook_timeout_s` |
| | `event=reminder_abandon_notice_failed` | your `on_abandoned` raised for this tenant, or did not end within `hook_timeout_s` |
| | `event=reminder_store_failed` | ERROR — the store failed on this row (`error=` is the class). The rows behind it go on, and it goes last from now on. The same `id=` in every pass is a row somebody must look at: nothing it needs written is written |
| | `event=reminder_tick_failed` | ERROR — the store failed on a row, on three in a row (it ended the pass), or on the claim itself; or something else of the pass raised. The loop goes on |
| | `event=reminder_tick_hook_failed` | your `on_tick` raised; the loop goes on |
| `cogno_sync.http_limits.limits` | `event=http_limit_refused` | a call over its limit was refused |
| | `event=http_limit_closed` | ERROR — the store could not be read (`error=` is the class) and the limit is protected: the call was refused, and so is every other until the store answers |
| | `event=http_limit_uncounted` | the store could not be read and the limit is `protected=False`: the call went through and nothing counted it. This limit is not limiting right now |
| | `event=http_limit_no_caller` | your `key` named nobody (nothing, or not a text): the call was refused |
| `cogno_sync.http_limits.buckets` | `event=http_limit_crowded` | in this process, every place of the limit is taken (`callers=`): whoever is new shares one bucket until places are free. Said once, and again only after the table was half empty |
| | `event=http_limit_per_process` | at start-up: there is no shared store and you asked to count per process, so N workers allow N times the limit |
| `cogno_sync.http_limits.routes` | `event=http_limit_key_failed` | your `key` raised: the call is refused, and `http_limit_no_caller` follows |
| | `event=http_limit_bypass_failed` | your `bypass` raised: the call was counted like any other |
| | `event=http_limit_identify_failed` | the `identify` you gave `signed_in_or` raised: the caller was counted by `otherwise`, like one who has not signed in |
| `cogno_sync.http_limits.sends` | `event=send_day_ceiling` | everybody together reached `per_day=` sends of the day: nobody is sent another until the next one |
| `cogno_sync.drain` | `event=drain_file_cleared` | a request file with no live writer was removed, and this process takes work again; carries the writer's `pid` (`-` when unreadable) and the file's `age_s` |

The two `request_body_*` lines carry the `door=` the caller named and nothing of the request. The
`cron` line carries the job's `action`, `job_id` and `tenant`, never its payload, and the `drain`
line a PID and an age. Every other message of the coordination ports carries the `key=` it acted on.
**Keys are composed by the caller**, so a key can carry identifying data: if that is true in your
system, filter or hash it in your handler — this library logs what it was given.
