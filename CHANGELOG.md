# Changelog

## Unreleased

### Security

- **A log line names an error by its class, never by its text.** `lock_error`, `lock_release_failed`,
  `ratelimit_error` and `worker_heartbeat_unwritable` carried the text of the exception they caught,
  which is written by the client library and can hold a connection's credentials. `error=` is now the
  exception's class name, as it already was in the other lines; `worker_heartbeat_unwritable` adds
  `errno=`, a number or `None`. `cron_job_orphaned` takes `action=` from the job, not from the exception the handler
  raised. A test reads every log call and every `raise` of the package from its source. It follows an
  exception into a helper that logs its argument, and knows a logger by its other names.
- **`client_ip_key` gives a caller no key of the caller's own choice.** `RateLimitMiddleware` uses it
  unless you pass a `key_fn`.
  - An `X-Forwarded-For` that arrives in several lines is one chain. Only the first line was read, and
    behind a proxy that adds a line of its own that is the one the caller wrote: a new key for each request.
  - An IPv6 caller is the /64 of its address (`2001:db8:1:2::/64`), because one connection has all of it. An
    IPv4 address written as IPv6 (`::ffff:192.0.2.7`) is that IPv4 address, and a port is left out.
  - On the upgrade each IPv6 caller begins with a full bucket, once. A stand-in for the request in a test
    of yours needs Starlette's `Headers`: a `dict` has no `getlist`.
- **`RateLimitMiddleware` reads the path the server decoded**, and not the one of `request.url`, which is put
  together with the `Host` header. In some versions of Starlette `Host: shop.example/x` moved that path, and
  a guarded prefix had no limit. `path=` in `event=rate_limited` is now percent-encoded.
- The real-Redis suite's skip reason prints the scheme, host and port of `COGNO_TEST_REDIS_URL`, and
  nothing else of it.

### Fixed

- **`RedisDailyCap` writes the count and the key's expiry in one atomic script.** They were two
  commands, so a connection lost between them left a counter that never expired and never started
  again. A counter found without an expiry is given one by its next hit. The adapter now calls `eval`
  on the client, as the lock and the limiter do, and no longer `incr` and `expire`: a test double of
  the client needs that method.
  - **The Redis user of a host must be allowed `EVAL` and `PTTL`**, beside the `INCR` and `EXPIRE` it
    already ran. A user without one of the first two gets `0` and `event=daily_cap_error` on every
    hit, and no counter is written.
  - A key that the two commands left without an expiry is repaired by its first hit after the
    upgrade. A key that nobody hits again (yesterday's, when the day is in the key) stays until you
    delete it.
- **`RedisDailyCap` refuses a `ttl_seconds` below 1, or above 2147483647, with a `ValueError`.** A
  fraction such as `0.5` became `EXPIRE key 0`, which deletes the key: every hit was counted as the
  first and nothing said so.
- The real-Redis suite skips the case that needs a user of its own on a server that cannot create one
  (no `ACL` before Redis 6, or a client without the right to it). It failed there: deleting the user
  that was never created raised in place of the skip.
- **A reminder by e-mail that the server may have taken is not sent again when your mailer says so.**
  `EmailReminderSender` kept `ok` and `error` of what the mailer answered and dropped the rest, so a mail
  whose answer was lost went out up to `max_attempts` times. `permanent`, `reason` and `rehearsed` now reach
  the worker. `self_settled` does not, because a mailer does not touch the store. A rehearsal is not a
  delivery, even with `ok=True`. An answer with no `ok` is a failure that is tried again, and no longer raises,
  so `event=reminder_send_failed` does not name it. `outcome_of` (new) is that reading, and the worker's too.
- **A message given up on for good is not sent again by the same worker when that could not be written.**
  `ReminderWorker` remembered a delivery the store failed to settle, and not a `permanent=True`: each claim sent
  the message again until the store took the write. It is remembered in the same place (`unsettled_memory`), and
  the next claim only writes it.

### Added

- `http_limits` — how often a caller may reach an HTTP route, and what happens when nobody can count.
  `http_limits.limits` has the checked numbers (`Allowance`), the named `Limit` and the typed
  `LimitResult`; `http_limits.routes` says which limits a path is under, and takes two functions of yours:
  who is calling, and who is not counted (`bypass`; without one nobody is let by, and one that raises lets
  nobody by); `http_limits.asgi` is the middleware (`429` over the limit, `503` when a protected limit
  cannot count), for WebSocket handshakes too; `http_limits.sends` limits what goes to a person's mailbox,
  per caller, per recipient and per UTC day for everybody together. **A limit is protected unless it says
  `protected=False`: when its store fails, or does not answer in time, it REFUSES.** One that is not
  protected lets the call through as `Outcome.UNCOUNTED`, never as a counted one. A `SendLimiter` that one
  caller could use up for everybody is not built, unless it says `one_caller_may_close_the_day=True`.
  `RedisBuckets` shares the script of `RedisTokenBucketLimiter` and raises where that one lets through.
  `ProcessBuckets`, which counts in one process only, is used by its name and holds at most `max_callers`
  buckets for each limit. No header is read, and no log line, store key or error carries the caller or the
  path. **This widens what the library owns**: it now also decides which HTTP call goes on.
- `cron` — a queue of scheduled jobs and the pass that drains it: `CronJob`, the `CronStore` port,
  `InMemoryCronStore` and `CronWorker`. A recurring job is enqueued again only after a success, and
  `UnknownCronAction` ends a job the handler has no code for as `ORPHANED`, with a warning that
  names the action (`event=cron_job_orphaned`). An interval is elapsed seconds from the end of a run,
  never a wall clock. The durable store is the caller's; the port says what it must guarantee.
- `inflight` — how many turns this process is running and how old the oldest is: `InflightTurns`
  (`begin`/`end`, `carried`, `turn`) and `health_fields`. A delivery counts once, from its acceptance
  until the last of its turns ends, also when the task that opened a turn ended first; work that may
  outlive its turn opens one of its own. A turn that raises, is cancelled or belongs to a stream the
  client abandoned is released exactly once, and the README has the ASGI middleware that releases the
  token of a request whose task never started. "Nobody counts" is `None`, never `0`. **This widens
  what the library owns**: until now it coordinated processes; it now also owns the count that a
  graceful stop of ONE process waits on.
- `drain` — the mode a process enters before it stops: `Drain` refuses new deliveries of the channels
  you list (none by default) while the running turns finish. It is turned on by a switch in memory
  or by a request file that names the process by PID and start time, so a file left behind never
  drains the next one. `clear_stale_request` undoes a request whose writer was killed, and logs
  `event=drain_file_cleared`; a writer that this process may not signal, and cannot see, counts as
  alive. Channel names compare without case. The path, the channels and the `Retry-After` are
  parameters. The library never waits and never signals: `examples/graceful_stop.py` is the
  supervisor's side. It holds an exclusive `flock`, so there is one supervisor at a time, and it takes
  its request back when a SIGTERM or a SIGHUP interrupts it.
- `asgi` — a bounded body read for an ASGI application, behind the `[fastapi]` extra:
  `read_bounded` reads a request body under a byte ceiling and an optional deadline and answers
  the refusal itself (`BODY_TOO_LARGE`, `BODY_TOO_SLOW`); `capped_body_route` is a route class that
  applies the ceiling to every route of a router. A client that leaves mid-body is answered 408.
  The route class has no deadline of its own. `import cogno_sync` still works without FastAPI.
- `sliding_window` — an exact sliding window over two keys, as one pure rule with two stores
  (memory and Redis). A contended write is decided again under a per-instance lock, and whoever
  waited behind a Redis error receives that error instead of a timeout of its own. The Redis store
  never decides on a failure: it **raises**, and the caller does. `RateStoreContended` is a delivery
  to refuse; on any other error the caller says what an uncounted delivery is worth. An admitted
  instant ahead of the one being decided counts, so two workers admit the limit and not one more.
  Entries expire by their own horizon.
- `jobs` — reminders and repeating tasks. `jobs.reminders` has the row, its states, the wall clock its
  hours are written in, the `ReminderStore` port and `InMemoryReminderStore`; `jobs.worker` the pass
  that claims what is due, sends it and settles it; `jobs.senders` the sender port and three senders
  over parts you inject (e-mail, one channel, the channel each person is on), plus one that only
  rehearses; `jobs.recurring` the closed rule of a repeating task (`daily 08:00`, `weekly mon,wed 08:00`,
  `monthly 31 08:00`), its next occurrence and the record of the task. Delivery is at least once:
  `due` claims with a lease, a store that does not say so is refused, each send is bounded, a restart
  lets the message in course finish, and one that left and could not be settled is not sent again by
  the same worker. Each row is read again right before its send, so one that was cancelled, moved or changed
  while it waited is not sent as it was (`event=reminder_withdrawn`). A row the store cannot write is said,
  goes last and holds nobody else (`event=reminder_store_failed`). A row belongs to one tenant: the tenant is required wherever a row is named, and a
  channel that answers for another tenant is refused. A rehearsal is a state of its own, never a
  delivery. Each protection has one named option that removes it. A sender or a hook that raises, hangs
  or cancels itself, and a store that fails, fail their own call and never the loop: the hooks have
  `hook_timeout_s`, and at a stop what was sent has `settle_grace_s` of its own to be settled. A hook
  that ignores its cut is counted and said, and is not called again with eight of them still running. A task
  goes on by itself when the worker has `tasks=`: the next occurrence is one conditional write, so a task that
  was cancelled during its send does not come back, and it is taken from the current hour, so an outage of a
  month is one message and not thirty-one (`every_missed=True` sends them all). A reminder that is late is
  still sent, and `Reminder.late_s` says by how much. An occurrence past the `until` of its task is closed and
  never sent, whoever wrote its row. An `add` over a row that ended is ignored and said
  (`event=reminder_add_ignored`), but for the next occurrence of its task. `due_at` has one form, a naive hour, and `add`
  raises for any other. What a deployment MUST have, the six ways a message may still arrive twice,
  what happens after an outage, and how to move a table and a loop that already exist are in section 9 of `docs/HOST_INTEGRATION.md`. **This widens
  what the library owns**: it now also decides when a message to a person is due, and how its sending
  ended.
- `jobs.reminders.ERROR_TENANT_DISABLED` (`tenant_disabled`) — a reminder can be closed because its tenant was
  switched off at its hour: nothing was tried, and it is not a channel fault. It is the last value of
  `VALID_REMINDER_ERRORS`, and the others keep their place. Your sender answers it with `permanent=True`. If
  your database has its own list of reasons (a `CHECK` on the column), add this one there first.
- `LOGGING.md` is compared with the code by a test, in both directions.
- `workers.heartbeat.watched` — one pass of a loop under a time it should never take. A pass over it is said
  at ERROR, again and again (`event=worker_pass_stuck`), and until it ends the heartbeats of the process claim
  no health: `last_beat` stops, `note` is `stuck`, and `--status` prints `STUCK`. `ReminderWorker` puts its
  passes under twice the lease of its store.
- `workers.runner` — what runs the loops. `TaskSpawner` starts them inside an application, says when one
  ends on its own (it raised, returned, or was cancelled by nobody here), does not start it again, and
  stops them in reverse order with a bound; `WorkerRegistry` finds the workers a package declares, and
  imports a module only after its name is found in the package; `run_worker` runs one of them as a
  process of its own, under the singleton lock and with a heartbeat; `main` is the command line (`<name>`,
  `--list`, `--status`). A process that cannot prove it is the only one does not run (exit 3), and one
  that can no longer prove it stops (exit 4). A loop that ends with nobody asking, one that only returned
  included, is an ERROR and exit 1. `report_orphaned_loops` names the loops that would run in
  no process. The package to scan, the logging configuration, the lock namespace and the name of the
  variable with the connection string are parameters.

## 0.2.0 — 2026-12-10

- `group_lock` — a per-key turn lock that **fails CLOSED**, the counterpart to `locks` (which
  fails open). `RoomLock` port, `InProcessRoomLock` (one `asyncio.Lock` per key), `RedisRoomLock`
  (`SET NX EX` retried up to `wait_s`, owner-only Lua compare-and-delete release), and
  `room_lock_for`. For a shared resource only one holder may touch at a time: a caller that
  cannot take the lock in time, or that hits a backend error, is told `False` and runs nothing,
  rather than proceeding without it. A plain timeout is silent; a backend error on the way to
  that `False` is logged `event=group_room_lock_failed`.
- `workers` — the worker skeleton for a process that runs a background loop:
  - `workers.singleton` — one runner per named loop via a Postgres session advisory lock. `TRY`,
    not a wait: the loser stands down immediately. `lock_key(name, *, namespace=…)` is a
    deterministic signed 64-bit id (frozen by golden vectors — a restart recomputes the same id);
    `SingletonLock`, `singleton_lock`. `psycopg` is lazy-imported.
  - `workers.heartbeat` — the liveness file a process with no HTTP server rewrites each beat.
    `Heartbeat`, `read_heartbeat`, `is_stale`, `format_status`; best-effort, and the state
    directory is read from `$COGNO_WORKER_STATE_DIR` rather than a hardcoded temp path.
- Still zero hard dependencies; `psycopg` is only needed to actually take a singleton lock.

## 0.1.1 — 2026-11-04

- `locks.RedisLockProvider` RENEWS the TTL while the body runs. A heartbeat, every `ttl / 3`,
  extends the key with an owner-only Lua compare-and-expire, so a body slower than the TTL keeps
  its lock and the next acquirer waits instead of taking an expired key and running beside it
  (measured on the reference host: a turn's p99 of 126 s against the 120 s default). The
  heartbeat stops when the body ends or is cancelled (it is cancelled and awaited with a bound
  before the release, so no beat can renew a key being freed), stops for good when the key holds
  another owner's token (`event=lock_lost`), and treats a Redis error as one missed beat
  (`event=lock_renew_failed`): the body never waits on it. `renew=False` keeps 0.1.0's behaviour;
  `sleep=` makes the clock injectable. `lock()`'s signature does not change.

## 0.1.0 — 2026-08-26

First release. Extracted from the reference host, where the four primitives had grown apart:
three different constructor conventions, a copy of `Redis.from_url` in each adapter (one
connection pool per adapter, per worker), and the daily counter's Redis adapter with no test at
all.

- `locks` — `LockProvider` port, `InProcessLockProvider`, `RedisLockProvider`
  (`SET NX EX` + owner-only Lua compare-and-delete release).
- `ratelimit` — `RateLimiter` port, `RateLimitDecision`, `InMemoryTokenBucketLimiter`,
  `RedisTokenBucketLimiter` (atomic refill under the Redis server clock).
- `idempotency` — `IdempotencyStore` port, `InMemoryIdempotencyStore`,
  `RedisIdempotencyStore` (claim-once via `SET NX`).
- `daily_cap` — `DailyCap` port, `InMemoryDailyCap`, `RedisDailyCap`, `utc_day`.
- `asgi` — `RateLimitMiddleware` (with `trusted_proxy_hops` as a **constructor argument**),
  `client_ip_key`, `read_capped_body` / `BodyTooLarge`.
- `client_from_url` — one lazy client factory; every `Redis*` adapter takes the same
  `(client=None, *, url="", key_prefix=…)`.
- Zero hard dependencies; `redis` and `starlette` behind the `[redis]` / `[asgi]` extras.
- Everything async, everything fail-open.
