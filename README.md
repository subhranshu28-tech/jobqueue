# jobqueue

**A durable SQLite-backed job queue for Node — retries, exponential backoff, leases, dead letters, a worker pool, an HTTP API, and a CLI.**

![Node](https://img.shields.io/badge/node-%3E%3D22-339933?logo=node.js&logoColor=white)
![Runtime dependencies](https://img.shields.io/badge/runtime%20deps-0-2ea44f)
![Tests](https://img.shields.io/badge/tests-node%20--test-4c1)

Most "job queue" demos keep state in memory and lose it on restart. jobqueue writes every job, attempt, and dead letter to SQLite, claims work with time-bounded leases, and backs off exponentially between retries. It is intentionally small enough to read end to end, but it models the parts that matter in production: at-least-once delivery, idempotent claiming, attempt history, and a dead-letter path.

## Highlights

- Durable jobs in SQLite (`node:sqlite`) — survives process restarts
- Worker pool with configurable concurrency, poll interval, and lease duration
- Retry policy with exponential backoff and a maximum attempt count
- Dead-letter records for jobs that exhaust their attempts
- Per-job attempt history, including errors and results
- Scheduled jobs via `runAt` (epoch ms or ISO date)
- HTTP API, CLI, and a tiny read-only dashboard at `/`
- Built-in demo handlers: `echo`, `fail_once`, and `always_fail`

## Quick start

Requires **Node.js 22.5+** (for the built-in `node:sqlite` module).

```bash
# Terminal 1 — HTTP API + dashboard
npm start            # http://127.0.0.1:4000

# Terminal 2 — background worker
npm run worker

# Terminal 3 — enqueue work
npm run cli -- enqueue echo --payload '{"hello":"world"}'
```

No `npm install` is required. Run the tests with:

```bash
npm test
```

## CLI

```text
node src/cli.js enqueue <type> [--payload JSON] [--run-at MS|ISO] [--max-attempts N]
node src/cli.js stats
node src/cli.js list [--status STATUS] [--limit N]
node src/cli.js retry <job-id>
node src/cli.js drain [--concurrency N] [--base-delay-ms N] [--max-delay-ms N]
```

`drain` runs one bounded pass with the built-in handler map, which makes it handy for cron-style processing and local experiments.

```bash
npm run cli -- enqueue fail_once --max-attempts 3
npm run cli -- list --status pending
npm run cli -- stats
```

## HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/` | Read-only dashboard |
| `GET` | `/api/health` | Health check |
| `GET` | `/api/stats` | Counts by status |
| `GET` | `/api/jobs?status=&limit=` | List jobs |
| `POST` | `/api/jobs` | Enqueue a job |
| `GET` | `/api/jobs/:id` | Job detail with attempts |
| `POST` | `/api/jobs/:id/retry` | Move a dead/failed job back to pending |

```bash
curl -X POST http://127.0.0.1:4000/api/jobs \
  -H 'content-type: application/json' \
  -d '{"type":"echo","payload":{"hello":"world"},"maxAttempts":5}'
```

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `4000` | HTTP port |
| `HOST` | `127.0.0.1` | Bind address |
| `DB_PATH` | `./data/jobqueue.db` | SQLite database file |
| `WORKER_CONCURRENCY` | `4` | Parallel jobs per worker process |
| `WORKER_POLL_MS` | `250` | Idle poll interval |
| `WORKER_LEASE_MS` | `30000` | Claim lease duration |
| `BASE_DELAY_MS` | `1000` | Backoff base for the worker |
| `MAX_DELAY_MS` | `60000` | Backoff cap |

## Job lifecycle

```
pending ──claim──▶ running ──success──▶ completed
   ▲                  │
   │                  ├──failure, attempts left──▶ pending (runAt = now + backoff)
   │                  │
   └──retry───────────┴──failure, attempts exhausted──▶ dead
```

A claim sets `locked_until`; if a worker dies mid-job, the lease expires and the job becomes claimable again. Handlers receive the normalized job including its 1-based `attempt`, so they can implement their own idempotency.

## Project layout

```
jobqueue/
├── src/
│   ├── server.js    # HTTP API and dashboard
│   ├── worker.js    # Worker pool, leases, backoff loop
│   ├── handlers.js  # Built-in demo handlers
│   ├── repo.js      # Claim, retry, dead-letter, queries
│   ├── logic.js     # Pure validation and backoff helpers
│   ├── db.js        # Schema and connection setup
│   └── cli.js       # Command-line interface
├── public/          # Static dashboard
└── tests/           # logic, API, and integration suites
```

## Notes and limitations

- Delivery is **at-least-once**; handlers should tolerate a repeat after a lease expiry.
- SQLite is the coordination point, so this is designed for a single host. There is no Postgres/Redis adapter.
- The built-in handlers are demonstration jobs. Register your own through `createApp`/`Worker` in code.

---

Part of [@subhranshu28-tech](https://github.com/subhranshu28-tech)'s project collection.
