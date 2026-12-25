# Logging in cogno-sync

This library follows the Cogno house rule: **libraries emit, the host configures.**

- Each module does `logger = logging.getLogger(__name__)` and emits lazy `key=value`
  messages. The library installs **no** handlers/formatters and never calls `basicConfig`.
- The host attaches its handler and sets the level per package, e.g.
  `logging.getLogger("cogno_sync").setLevel(logging.INFO)`.

## Level policy

- **ERROR** — one case only: `event=worker_lock_unavailable` (`workers.singleton`), when the
  advisory-lock database cannot be reached and the worker stands DOWN rather than risk a second
  runner. It is ERROR because the loop does not run at all until it is fixed.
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
  — a rare, cheap marker, not a per-request line.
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
| `cogno_sync.asgi` | `event=rate_limited` | a request was answered 429 (INFO-shaped, kept at WARNING so it is visible without turning INFO on for the hot path) |
| | `event=request_body_too_large` | `read_bounded` / `capped_body_route` answered 413: the body passed the ceiling of that `door` (`limit` in bytes) |
| | `event=request_body_timeout` | INFO — `read_bounded` answered 408: the body did not arrive within `wait_s`, or the client left (`left=True`). From `capped_body_route`, which has no deadline, only the second |
| `cogno_sync.group_lock` | `event=group_room_lock_failed` | a Redis error while taking or releasing the room lock — fail CLOSED: the caller is told the room is busy and runs NOTHING (a plain timeout is silent, not this event) |
| `cogno_sync.workers.singleton` | `event=worker_lock_unavailable` | ERROR — the advisory-lock database could not be reached; the worker stands down rather than risk a second runner |
| | `event=worker_lock_probe_failed` | the lock connection stopped answering — the lock is treated as lost and the worker stops |
| `cogno_sync.workers.heartbeat` | `event=worker_heartbeat` | one liveness beat (INFO) — the worker is alive; carries its pass count and uptime |
| | `event=worker_heartbeat_unwritable` | the heartbeat file could not be written — the loop keeps running; a status probe will report this worker as missing. Carries the `path`, the error's class and its `errno` |
| `cogno_sync.cron` | `event=cron_job_orphaned` | the handler has no code for this `action` — the job did not run and will not be enqueued again |
| `cogno_sync.drain` | `event=drain_file_cleared` | a request file with no live writer was removed, and this process takes work again; carries the writer's `pid` (`-` when unreadable) and the file's `age_s` |

The two `request_body_*` lines carry the `door=` the caller named and nothing of the request. The
`cron` line carries the job's `action`, `job_id` and `tenant`, never its payload, and the `drain`
line a PID and an age. Every other message of the coordination ports carries the `key=` it acted on.
**Keys are composed by the caller**, so a key can carry identifying data: if that is true in your
system, filter or hash it in your handler — this library logs what it was given.
