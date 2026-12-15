<div align="center">

# **Qren**

### **A self-hosted distributed task queue and fault-tolerant worker engine, written in Go**

![CI](https://github.com/xenkrypt/qren/actions/workflows/ci.yml/badge.svg)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8.svg?logo=go&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D.svg?logo=redis&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-pure_Go-003B57.svg?logo=sqlite&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-compose-2496ED.svg?logo=docker&logoColor=white)

<br>

<img src="docs/dashboard.gif" alt="Qren dashboard: enqueueing a job, a 250-job burst draining, and the dead-letter queue" width="900">

</div>

## About

Sending an email or calling a webhook should never make an API request wait, and a crashed worker should never lose the job it was holding. Qren is my take on solving both: the HTTP API accepts a job in milliseconds, and a pool of workers processes it in the background with retries, backoff and a dead-letter queue.

It ships as a single Go binary with an embedded dashboard. Redis holds the queues, SQLite keeps durable job state, and there is no CGO, no framework and no external service beyond Redis.

## Features

- **Idempotent ingestion:** reusing an `idempotency_key` returns the original job (`200`) instead of creating a duplicate (`202`).
- **Crash-safe leasing:** workers claim a job and stamp its lease in a single Lua script, so a job is never in flight without a lease, and a reaper re-queues any job whose worker died mid-run.
- **Exponential backoff:** failed jobs wait in a sorted set for 2s, 4s, 8s... before a scheduler puts them back on the queue.
- **Dead-letter queue and replay:** jobs that use up their attempts are isolated and can be replayed from the API or the dashboard.
- **Graceful shutdown:** on SIGINT/SIGTERM the server drains HTTP requests and lets in-flight jobs finish.
- **Operational dashboard:** live queue metrics, a job console, a traffic-burst simulator and a dead-letter inspector, served from the same binary.
- **Observability:** a Prometheus `/metrics` endpoint exposes throughput, outcomes, handler latency histogram, queue depth and lease reclaims.
- **Benchmark CLI:** measures p50/p95/p99 ingestion latency and end-to-end drain rate, and verifies idempotency under concurrency.

## How it works

```mermaid
flowchart LR
    Client(["Client / Dashboard"]) -->|"POST /jobs"| API
    API -->|"insert, dedupe by key"| DB[("SQLite<br/>job state")]
    API -->|"LPUSH"| Pending

    subgraph Redis
        Pending["qren:pending"]
        Processing["qren:processing"]
        Leases["qren:leases"]
        Delayed["qren:delayed (sorted set)"]
        DLQ["qren:dlq"]
    end

    Pending -->|"Lua: LMOVE + lease"| Processing
    Processing --> Workers["Worker pool"]
    Workers -->|"success: ack"| Done(["COMPLETED"])
    Workers -->|"failure, attempts left"| Delayed
    Workers -->|"attempts exhausted"| DLQ
    Delayed -->|"Scheduler, when due"| Pending
    Reaper["Lease reaper"] -.->|"lease expired: re-queue"| Pending
    Reaper -.-> Leases
    DLQ -->|"POST /jobs/:id/retry"| Pending
```

Every job moves through a small set of states, all of which are persisted in SQLite:

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /jobs
    PENDING --> PROCESSING: worker leases the job
    PROCESSING --> COMPLETED: handler succeeds
    PROCESSING --> RETRYING: fails, attempts left
    RETRYING --> PENDING: backoff elapsed
    PROCESSING --> DEAD_LETTER: attempts exhausted
    PROCESSING --> PENDING: lease expired, worker crashed
    DEAD_LETTER --> PENDING: manual retry
    COMPLETED --> [*]
```

## Tech stack

| Layer | Choice | Why |
| --- | --- | --- |
| Language | Go 1.26 | Goroutines and `context` make the worker pool and shutdown simple |
| HTTP | `net/http` `ServeMux` | Go 1.22 method and path routing, so no web framework is needed |
| Queue | Redis 7 via `go-redis/v9` | Lua scripts for atomic lease, sorted sets for delays, Lua for race-free hand-offs |
| Storage | SQLite via `modernc.org/sqlite` | Pure Go with no CGO, WAL mode, durable job history |
| Frontend | HTML, vanilla JS, Tailwind CDN | One embedded file, no build step |
| Testing | `testing`, `httptest`, `miniredis` | Deterministic tests with no real Redis required |
| Packaging | Multi-stage Docker, Compose | Static binary on `alpine`, Redis health-checked |

## Project structure

```text
cmd/
  server/        entrypoint: config, wiring, graceful shutdown
  bench/         load-test CLI (latency percentiles, drain rate, idempotency check)
internal/
  api/           routes and handlers
  model/         Job, statuses, request and response types
  queue/         Redis queue, delayed scheduler, lease reaper
  metrics/       dependency-free Prometheus exporter
  store/         SQLite schema and queries
  worker/        worker pool, backoff and job handlers
web/             embedded dashboard
docs/            dashboard GIF
```

## Getting started

**Docker Compose** (Qren and Redis 7, with SQLite stored in a named volume):

```sh
docker compose up --build -d
```

**Local Go** (needs a Redis 6.2+ on `localhost:6379`):

```sh
go run ./cmd/server
```

Then open <http://localhost:8080>, or enqueue a job directly:

```sh
curl -X POST localhost:8080/jobs \
  -d '{"type":"send_email","payload":{"to":"ops@example.com"},"idempotency_key":"welcome-1"}'
```

`make run`, `make test`, `make bench`, `make docker-up` and `make docker-down` wrap the same commands.

### Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8080` | HTTP port |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `DB_PATH` | `qren.db` | SQLite file |
| `WORKER_COUNT` | `4` | Concurrent workers |
| `LEASE_TIMEOUT_SEC` | `15` | How long a worker holds a job before the reaper reclaims it |

Built-in job types: `send_email` (~30ms), `webhook_delivery` (~50ms) and `flaky_task` (fails about 30% of attempts, handy for watching retries).

## API

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/jobs` | Enqueue a job: `type`, `payload`, `max_attempts` (default 3), `idempotency_key`. Returns `202`, or `200` for a duplicate key |
| `GET` | `/jobs` | List jobs, newest first. Query: `status`, `limit` (default 50, max 500) |
| `GET` | `/jobs/{id}` | Fetch one job |
| `POST` | `/jobs/{id}/retry` | Replay a `DEAD_LETTER` job. Returns `409` if it is in any other state |
| `GET` | `/stats` | Counts by status, Redis queue lengths, worker count, uptime |
| `GET` | `/metrics` | Prometheus text format: counters, handler-duration histogram, queue depth, jobs by status |
| `GET` | `/` | Dashboard |

## Benchmark

```sh
docker compose up --build -d
go run ./cmd/bench -jobs 2000 -concurrency 50
```

Measured on a Windows machine with Docker Desktop, 8 workers and `send_email` jobs. Your numbers will differ.

| Metric | Result |
| --- | --- |
| Ingestion throughput | ~2,500 req/s |
| Ingestion latency p50 / p95 / p99 | 12.7 / 57.1 / 98.0 ms |
| Worker drain throughput | ~227 jobs/s (8 workers at ~30ms per job is a ceiling of roughly 265) |
| Idempotency check (20 concurrent duplicates) | 1 created, 19 deduplicated |

Load testing found a real bug along the way: concurrent writers hit `SQLITE_BUSY`. Routing writes through one connection with `synchronous=NORMAL` took p95 latency from over a second to 57 ms.

## Design notes

- **Delivery is at-least-once.** A job can run twice if a worker finishes just as its lease expires, so handlers should be idempotent.
- **Hand-offs are atomic.** Leasing, reaping and scheduling each move jobs between Redis structures inside one Lua script, so two instances can never claim or enqueue the same job twice.
- **Leasing was a two-step bug, now one step.** The first version used `BLMOVE` then `HSET`: a crash between them left a job in `qren:processing` with no lease, invisible to the reaper. Redis runs a Lua script without interleaving, so `LMOVE` plus the lease write now happen together. The trade-off: scripts cannot block, so idle workers poll every 50ms instead of blocking on `BLMOVE`.
- **Metrics are sampled, not stored.** Counters live in process; queue depth and per-status counts are read from Redis and SQLite at scrape time so they cannot drift. Counters reset on restart, which is normal for Prometheus `rate()`.
- **SQLite is a single writer.** That is plenty for this workload, but it is the first thing to replace if ingestion needs to scale across several servers.

## Testing

```sh
go vet ./... && go test -race ./...
```

Covers store idempotency, the API (dedup, replay, `409` handling), queue leasing under a 16-worker race, the reaper, the scheduler, backoff, the worker pool and the metrics exporter. CI runs the same commands on every push and pull request.
