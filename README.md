# jobqueue

A durable background job queue built with the Node standard library. SQLite stores jobs and attempt history, an HTTP API exposes queue state, and a worker pool retries failures with deterministic exponential backoff. No external packages, no broker, no Docker.

## Problem

Background work needs to survive process restarts and be auditable when it fails. A single in-memory array is not enough. `jobqueue` provides a small, inspectable alternative to Redis/BullMQ for local tools and single-node services:

- Jobs are persisted in SQLite before execution.
- Retries and dead letters are explicit database state.
- Every execution is recorded in `job_attempts` with timing, status, and error details.
- API, CLI, and worker all use the same `DB_PATH`.

## Features

- SQLite schema for jobs, attempt history, and dead letters.
- HTTP API: enqueue, inspect, list/filter, stats, retry, and health.
- Worker pool with configurable concurrency and poll interval.
- Handlers: `echo`, `fail_once` (fails the first attempt, then succeeds), and `always_fail` (dead-letter demo).
- Deterministic exponential backoff (no jitter), configurable base/cap; max attempts per job.
- Graceful `SIGINT`/`SIGTERM`: stop claiming new work, wait for in-flight handlers, then close cleanly.
- Lease timestamps (`locked_until`) so a crashed worker's running jobs can be reclaimed.
- `drain` command: process the work that was due when the command started, then exit (useful for tests and cron).
- Built-in monitoring page at `/` with queue stats and recent jobs (vanilla JS).
- Pure backoff/validation/transition/lease logic in `src/logic.js`, unit tested separately.

## Stack

- Node.js 22+ (`node:sqlite` `DatabaseSync`, `node:http`, `node:crypto`, `node:test`).
- Zero external dependencies.
- Runtime data lives under gitignored `data/`.

## Quickstart

From this project directory:

```sh
# Run the test suite.
npm test

# Enqueue, drain, and inspect using one shared SQLite file.
DB_PATH=./data/quickstart.db node src/cli.js enqueue echo --payload '{"message":"hello"}'
DB_PATH=./data/quickstart.db node src/cli.js drain
DB_PATH=./data/quickstart.db node src/cli.js stats
DB_PATH=./data/quickstart.db node src/cli.js list --status completed

# Start the API + monitoring page (terminal 1).
DB_PATH=./data/quickstart.db PORT=4000 node src/server.js

# Start a worker pool (terminal 2).
DB_PATH=./data/quickstart.db WORKER_CONCURRENCY=4 node src/worker.js

# Visit http://127.0.0.1:4000/ for the monitoring page.
# Enqueue another job while the worker is running:
DB_PATH=./data/quickstart.db node src/cli.js enqueue echo --payload '{"message":"from another process"}'
```

Example generated output from the quickstart commands:

```text
$ DB_PATH=./data/readme.db node src/cli.js drain
{
  "processed": 1,
  "completed": 1,
  "failed": 0
}

$ DB_PATH=./data/readme.db node src/cli.js stats
{
  "total": 1,
  "pending": 0,
  "running": 0,
  "completed": 1,
  "dead": 0,
  "failed": 0,
  "due": 0,
  "expiredLeases": 0,
  "deadLetters": 0,
  "attempts": 1,
  "generatedAt": 1796291238309
}
```

Enqueue response shape:

```json
{
  "job": {
    "id": "9171166e-6c6e-4439-a2d9-8accd1c1b9ac",
    "type": "echo",
    "payload": { "message": "hello" },
    "status": "pending",
    "attempts": 0,
    "maxAttempts": 3,
    "runAt": 1796291237434,
    "createdAt": 1796291237434,
    "updatedAt": 1796291237434,
    "lastError": null,
    "lockedUntil": null
  }
}
```

## Architecture / file map

```text
jobqueue/
  package.json
  README.md
  .gitignore
  src/
    db.js          # DB_PATH resolution, schema, pragmas
    logic.js       # pure validation, backoff, transitions, claim/lease helpers
    handlers.js    # echo, fail_once, always_fail + handler registry
    repo.js        # SQLite repository/transactions; row <-> API object mapping
    worker.js      # job processor, worker pool, drain, SIGINT/SIGTERM handling
    server.js      # node:http API and static monitoring page
    cli.js         # enqueue, stats, list, retry, drain
  public/
    index.html     # vanilla-JS monitoring dashboard
  tests/
    logic.test.js       # pure logic
    api.test.js         # HTTP smoke on temp DB + ephemeral PORT
    integration.test.js # drain success, fail_once, dead letter, graceful stop
  data/                 # gitignored runtime SQLite files
```

Execution flow:

1. `POST /api/jobs` (or CLI `enqueue`) validates input and writes a `pending` job with `run_at`.
2. A worker claims the oldest due job inside `BEGIN IMMEDIATE`, increments `attempts`, sets `status = running`, takes a lease, and inserts a `job_attempts` row.
3. The handler runs. Success sets `completed`; failure sets `pending` with `run_at = now + backoff`, or `dead` after `max_attempts` and inserts a `dead_letters` row.
4. `retry` resets a dead/failed job to `pending` with `attempts = 0`; old attempt history remains for audit.

## CLI reference

```text
node src/cli.js enqueue <type> [--payload JSON] [--run-at MS|ISO] [--max-attempts N]
node src/cli.js stats
node src/cli.js list [--status STATUS] [--limit N]
node src/cli.js retry <job-id>
node src/cli.js drain [--concurrency N] [--base-delay-ms N] [--max-delay-ms N]
```

- `DB_PATH`: SQLite file. Default `./data/jobqueue.db`. Parent directories are created automatically.
- `enqueue`: payload defaults to `{}`; `runAt` defaults to now; `maxAttempts` defaults to 3.
- `list`: status one of `pending running completed dead failed`; `limit` 1–200, default 50.
- `drain`: claims jobs that are due at invocation (plus expired leases), processes them with the built-in handlers, and exits. Retries scheduled later require another drain or a live worker.
- Exit codes: `0` success, `1` not-found/conflict/runtime, `2` usage/validation.

## HTTP API reference

Default host/port: `127.0.0.1:4000`. Override with `HOST` and `PORT`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/health` | Liveness + DB query check |
| `POST` | `/api/jobs` | Enqueue `{type, payload?, runAt?, maxAttempts?}` |
| `GET` | `/api/jobs/:id` | Job + attempt history |
| `GET` | `/api/jobs?status=pending&limit=20` | Filtered recent jobs |
| `GET` | `/api/stats` | Counts, due work, expired leases, dead letters, attempts |
| `POST` | `/api/jobs/:id/retry` | Retry a `dead`/`failed` job |
| `GET` | `/` | Monitoring page |

Validation errors return `400` with `{error, field}`. Missing jobs return `404`; invalid retry state returns `409`. Enqueue returns `201`.

Example:

```sh
curl -s -X POST http://127.0.0.1:4000/api/jobs \
  -H 'content-type: application/json' \
  -d '{"type":"echo","payload":{"message":"hello"},"maxAttempts":3}'
```

## Backoff and retry semantics

`computeBackoff(attempt, {baseDelayMs, maxDelayMs})` returns:

```text
min(maxDelayMs, baseDelayMs * 2^(attempt - 1))
```

With defaults (`1000ms`, `60000ms`): attempt 1 → 1s, attempt 2 → 2s, attempt 3 → 4s. There is no jitter, which makes integration tests and cron behavior deterministic.

`fail_once` fails with attempt `1`, then succeeds on attempt `2`. `always_fail` is intended for exercising max-attempt/dead-letter behavior:

```sh
DB_PATH=./data/demo.db node src/cli.js enqueue always_fail --max-attempts 2
DB_PATH=./data/demo.db BASE_DELAY_MS=10 node src/cli.js drain
sleep 0.05
DB_PATH=./data/demo.db BASE_DELAY_MS=10 node src/cli.js drain
DB_PATH=./data/demo.db node src/cli.js list --status dead
DB_PATH=./data/demo.db node src/cli.js retry <job-id>
```

## Tests

```sh
npm test
# equivalently:
node --test tests/*.test.js
```

The suite uses temporary SQLite files, a PORT set to `0` (ephemeral/distinct), and real local HTTP requests. It covers:

- Deterministic backoff, validation, state transitions, and claim/lease purity.
- API health, enqueue, detail, list, stats, retry conflict, validation, and static page.
- `enqueue -> drain -> completed` with attempt audit.
- `fail_once` retry after backoff.
- `always_fail` dead-lettering and retry.
- Graceful stop waiting for an in-flight handler.

## Known limitations / next steps

1. **Single-node only.** SQLite and the in-process worker pool are deliberately local. A Postgres/Redis adapter would be needed for multi-node deployment.
2. **No cron/recurring jobs.** `runAt` supports delayed one-shot work; adding cron scheduling or a repeat interval is a natural next step.
3. **Handlers are in-process modules.** The registry is simple and intentionally not a sandbox. For untrusted job types, run handlers in a separate process or add a plugin allowlist.
4. **Lease reclaim is best-effort.** Expired leases are re-claimable, but long-running handlers can overlap if they exceed `WORKER_LEASE_MS`; add heartbeats/attempt-id fencing for strict exactly-once-adjacent semantics.
5. **No metrics endpoint/auth.** The HTTP API is for trusted local networks. Add authentication, structured logs, and Prometheus-style metrics before exposing it broadly.
