# Distributed Task Queue

A production-grade distributed task queue system built from scratch in Go. Features a worker pool with goroutine-based concurrency, priority queues backed by Redis, persistent state in PostgreSQL, workflow orchestration (DAG), cron scheduling, rate limiting with a token bucket algorithm, and a real-time React dashboard.

This is **not** a wrapper around Celery, Sidekiq, or BullMQ. It is a standalone service that implements the core primitives of a task queue from first principles.

---

## Table of Contents

- [Architecture](#architecture)
- [System Design Decisions](#system-design-decisions)
- [Core Concepts](#core-concepts)
  - [Job Lifecycle](#job-lifecycle)
  - [Priority Queues](#priority-queues)
  - [Retry with Exponential Backoff](#retry-with-exponential-backoff)
  - [Dead Letter Queue](#dead-letter-queue)
  - [Job Timeout and Heartbeat](#job-timeout-and-heartbeat)
  - [Rate Limiting (Token Bucket)](#rate-limiting-token-bucket)
  - [Callbacks / Webhooks](#callbacks--webhooks)
  - [Workflow Orchestration (DAG)](#workflow-orchestration-dag)
  - [Cron / Recurring Jobs](#cron--recurring-jobs)
  - [Middleware System](#middleware-system)
  - [Batch Processing](#batch-processing)
  - [Real-Time WebSocket](#real-time-websocket)
- [Project Structure](#project-structure)
- [Database Schema](#database-schema)
- [API Reference](#api-reference)
- [Concurrency Patterns Used](#concurrency-patterns-used)
- [Design Patterns Used](#design-patterns-used)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Dashboard](#dashboard)

---

## Architecture

```
                                 ┌──────────────────────────────────┐
                                 │          React Dashboard         │
                                 │   (Vite + Tailwind + Recharts)   │
                                 └──────────────┬───────────────────┘
                                                │ WebSocket + REST
                                                ▼
┌──────────┐   REST API    ┌─────────────────────────────────────────────┐
│  Client   │─────────────▶│              Go HTTP Server (Chi)           │
│ (curl/UI) │              │                                             │
└──────────┘              │  ┌─────────┐  ┌──────────┐  ┌───────────┐  │
                           │  │  Jobs   │  │ Batches  │  │ Workflows │  │
                           │  │  CRUD   │  │  CRUD    │  │   CRUD    │  │
                           │  └────┬────┘  └────┬─────┘  └─────┬─────┘  │
                           │       │            │              │        │
                           │       ▼            ▼              ▼        │
                           │  ┌──────────────────────────────────────┐  │
                           │  │           PostgreSQL Store           │  │
                           │  │   (Jobs, Batches, Workflows, Cron)  │  │
                           │  └──────────────────────────────────────┘  │
                           │       │                                    │
                           │       ▼                                    │
                           │  ┌──────────────────────────────────────┐  │
                           │  │      Redis Queue (LPUSH / BRPOP)     │  │
                           │  │  ┌──────┐ ┌────────┐ ┌──────┐       │  │
                           │  │  │ High │ │ Normal │ │ Low  │       │  │
                           │  │  └──────┘ └────────┘ └──────┘       │  │
                           │  │  ┌──────────────┐ ┌──────────────┐  │  │
                           │  │  │ Delayed (ZSET)│ │Processing SET│  │  │
                           │  │  └──────────────┘ └──────────────┘  │  │
                           │  └──────────────┬───────────────────────┘  │
                           └─────────────────┼──────────────────────────┘
                                             │
                        ┌────────────────────┼────────────────────┐
                        ▼                    ▼                    ▼
                  ┌──────────┐        ┌──────────┐        ┌──────────┐
                  │ Worker 0 │        │ Worker 1 │        │ Worker 2 │
                  │(goroutine)│       │(goroutine)│       │(goroutine)│
                  └─────┬────┘        └─────┬────┘        └─────┬────┘
                        │                   │                   │
                        ▼                   ▼                   ▼
                  ┌───────────────────────────────────────────────────┐
                  │              Middleware Chain                      │
                  │   Recovery → Logging → Metrics → Handler          │
                  └───────────────────────────────────────────────────┘
                        │
             ┌──────────┼──────────┬──────────────┐
             ▼          ▼          ▼              ▼
        ┌─────────┐ ┌────────┐ ┌───────┐  ┌───────────┐
        │  Email  │ │Webhook │ │ Delay │  │ Fail Test │
        │ Handler │ │Handler │ │Handler│  │  Handler  │
        └─────────┘ └────────┘ └───────┘  └───────────┘

        On completion:
        ├── Fire callback webhook (if callback_url set)
        ├── Update batch progress (if part of batch)
        ├── Trigger next workflow step (if part of workflow)
        └── Broadcast via WebSocket (real-time dashboard)

        ┌──────────────────────────┐
        │     Cron Scheduler       │    (separate goroutine)
        │  Polls every 30s, fires  │───▶ Creates Job ──▶ Redis Queue
        │  due cron_jobs records   │    (distributed lock via SETNX)
        └──────────────────────────┘

        ┌──────────────────────────┐
        │  Delayed Job Processor   │    (separate goroutine)
        │  Polls every 1s, moves   │───▶ Atomic Lua: ZREM + LPUSH
        │  ready delayed jobs      │    (no double-promotion)
        └──────────────────────────┘

        ┌──────────────────────────┐
        │  Redis Pub/Sub Bridge    │    WebSocket events published to Redis,
        │  taskqueue:ws-events     │───▶ each instance subscribes + forwards
        └──────────────────────────┘    to local WebSocket clients
```

---

## System Design Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| Language | Go | Goroutines give lightweight concurrency for the worker pool. Channels and `select` enable clean timeout and shutdown semantics. |
| Message Broker | Redis (Lists + Sorted Sets) | Simpler operational overhead than Kafka/RabbitMQ for a task queue. `BRPOP` gives blocking pop, `ZADD`/`ZRANGEBYSCORE` gives delayed scheduling. |
| State Store | PostgreSQL | Jobs need durable, queryable state. JSONB for flexible payloads. Transactions for DLQ moves. |
| Router | Chi | Lightweight, idiomatic Go HTTP router. Composable middleware. |
| Rate Limiter | Redis Lua Script (Token Bucket) | Atomic check-and-consume in a single Redis round-trip. Distributed-safe across multiple instances. |
| Dashboard | React + Vite + Tailwind | Same stack separation as production apps. Served as static files from the Go binary. |
| Workflow Engine | In-process DAG resolver | Steps stored as JSONB. On each step completion, the worker resolves which dependent steps are now unblocked (row-locked via `SELECT FOR UPDATE`). |
| Horizontal Scaling | Distributed locks + Lua scripts + Pub/Sub | Cron uses Redis SETNX lock, delayed jobs use atomic Lua, workflow uses row locking, WebSocket uses Redis Pub/Sub, rate limit configs stored in Redis. All safe for multi-instance deployment. |

---

## Core Concepts

### Job Lifecycle

Every job follows a deterministic state machine:

```
                    ┌──────────────────────────────────────────┐
                    │                                          │
  POST /api/jobs    ▼                                          │
  ──────────────▶ QUEUED ──▶ PROCESSING ──▶ COMPLETED          │
                    │              │                            │
                    │              │ (error)                    │
                    │              ▼                            │
                    │           FAILED ──────┐                 │
                    │              │         │ (retry, backoff) │
                    │              │         └─────────────────┘
                    │              │
                    │              │ (max retries exhausted)
                    │              ▼
                    │            DEAD  ──▶  Dead Letter Queue
                    │
                    └── CANCELLED (user DELETE)
```

**States:**
- `queued` — Job is in Redis, waiting for a worker
- `processing` — A worker has picked it up, heartbeat is active
- `completed` — Handler returned success, result stored
- `failed` — Handler returned error, may be retried
- `dead` — Max retries exhausted, moved to Dead Letter Queue

### Priority Queues

Three Redis lists serve as priority lanes:

| Queue | Redis Key | Behavior |
|-------|-----------|----------|
| High | `taskqueue:jobs:high` | Drained first by `BRPOP` |
| Normal | `taskqueue:jobs` | Drained second |
| Low | `taskqueue:jobs:low` | Drained last |

Workers call `BRPOP` with the keys in order `[high, normal, low]`. Redis guarantees the first non-empty list is popped. This means a high-priority job will always be processed before a normal one if both are waiting, without starvation logic.

```go
// Worker pops from highest priority first
result, err := client.BRPop(ctx, timeout, HighQueue, MainQueue, LowQueue).Result()
```

### Retry with Exponential Backoff

When a job fails:

1. Attempt counter is incremented in PostgreSQL
2. If `attempts < max_retries`, the job is re-queued to the **delayed queue** (Redis sorted set) with a backoff delay
3. If `attempts >= max_retries`, the job is moved to the Dead Letter Queue

**Backoff formula:**

```
delay = min(2^attempts seconds, 5 minutes)
```

| Attempt | Delay |
|---------|-------|
| 1 | 2s |
| 2 | 4s |
| 3 | 8s |
| 4 | 16s |
| 5 | 32s |
| ... | max 5min |

The delayed queue is a Redis Sorted Set (`ZADD` with score = Unix timestamp when job should run). A background goroutine polls every 1 second and atomically promotes ready jobs back to the main queue using a Lua script (preventing double-promotion when multiple instances run).

### Dead Letter Queue

Jobs that exhaust all retries are atomically moved to the DLQ within a PostgreSQL transaction:

1. `UPDATE jobs SET status = 'dead'`
2. `INSERT INTO dead_letter_queue (job_id, reason)`

Both operations run inside `BEGIN ... COMMIT`. Dead jobs can be inspected, debugged, and manually retried via `POST /api/jobs/{id}/retry`.

### Job Timeout and Heartbeat

**Timeout:** Each job has a configurable `timeout_secs` (default 30s). The worker wraps handler execution with `context.WithTimeout`. If the handler doesn't return before the deadline, `ctx.Done()` fires and the job is marked as failed.

```go
ctx, cancel := context.WithTimeout(bgCtx, timeout)
defer cancel()

resultCh := make(chan handlerResult, 1)
go func() {
    data, err := wrapped.Handle(ctx, job.Payload)
    resultCh <- handlerResult{data, err}
}()

select {
case res := <-resultCh:   // handler finished
case <-ctx.Done():        // timeout fired — mark failed, retry
}
```

All handlers receive the context and must respect cancellation. For example, the `delay` handler uses `select` with `ctx.Done()` instead of `time.Sleep()`.

**Heartbeat:** When a worker starts processing a job, it sets a Redis key with a 60-second TTL:

```
taskqueue:heartbeat:{job_id} = timestamp  (TTL 60s)
```

If the worker crashes, the key expires and external monitors can detect orphaned jobs.

### Rate Limiting (Token Bucket)

The rate limiter uses the **Token Bucket** algorithm implemented as an atomic Redis Lua script:

```
Bucket per task type:  ratelimit:{task_type}
  - tokens:      current available tokens
  - last_refill: timestamp of last refill

On each Allow() call:
  1. Calculate elapsed time since last refill
  2. Add (elapsed * refill_rate) tokens, capped at max_tokens
  3. If tokens >= 1: consume one, return ALLOWED
  4. Else: return DENIED
```

The entire operation runs in a single Lua script for atomicity — no race conditions even with multiple workers.

**Why Lua?** Redis executes Lua scripts atomically. Without it, a check-then-set across two Redis commands would have a TOCTOU race condition.

When a worker pops a job and the rate limit is exceeded, the job is re-queued with a 1-second delay instead of being processed. The rate limiter **fails open** — if Redis is unreachable, jobs are allowed through to prevent total stall.

**Multi-instance safe:** Rate limit configurations are stored in a Redis hash (`taskqueue:ratelimit:configs`), not in-memory. Setting a limit on one instance is immediately visible to all others.

Configuration:
```
send_email:  5/sec  (burst capacity: 10)
webhook:    10/sec  (burst capacity: 20)
```

### Callbacks / Webhooks

Jobs can specify a `callback_url`. After the job completes or fails, the worker POSTs the result to the URL in a background goroutine:

```json
POST {callback_url}
Content-Type: application/json

{
  "job_id": "abc-123",
  "type": "send_email",
  "status": "completed",
  "result": { "message_id": "msg_123", "sent_to": "user@example.com" }
}
```

The callback is fire-and-forget with a 10-second timeout. Failures are logged but don't affect job status.

### Workflow Orchestration (DAG)

Workflows define a **Directed Acyclic Graph** of steps where each step can depend on the completion of earlier steps.

```json
POST /api/workflows
{
  "name": "onboarding",
  "steps": [
    { "type": "send_email",  "payload": {...} },
    { "type": "delay",       "payload": {...}, "depends_on": [0] },
    { "type": "send_email",  "payload": {...}, "depends_on": [1] }
  ]
}
```

**Execution flow:**

1. On creation, all steps with no `depends_on` are immediately submitted as jobs
2. When a job completes, the worker calls `triggerNextWorkflowStep()`:
   - Marks the completed step in the workflow
   - Scans all remaining `queued` steps
   - For each step, checks if **all** its dependencies are `completed`
   - If yes, creates and enqueues a new job for that step
3. When all steps are complete, the workflow status is set to `completed`

Steps and their state are stored as JSONB in the `workflows` table. Step resolution uses `SELECT ... FOR UPDATE` to lock the workflow row inside a transaction, preventing lost updates when parallel steps complete simultaneously on different instances.

### Cron / Recurring Jobs

A background scheduler goroutine polls the `cron_jobs` table every 30 seconds:

1. Acquire a distributed lock via Redis `SETNX` (prevents multiple instances from double-firing)
2. Fetch all enabled cron jobs where `next_run_at <= NOW()`
3. For each due job: create a regular `Job`, push to Redis queue
4. Compute the next run time using the cron expression parser (`robfig/cron/v3`)
5. Update `last_run_at` and `next_run_at` in PostgreSQL
6. Release the lock

Cron expressions follow the standard 5-field format: `minute hour dom month dow`

```
*/5 * * * *    every 5 minutes
0 * * * *      every hour
0 0 * * *      daily at midnight
0 9 * * 1      every Monday at 9 AM
```

### Middleware System

The middleware system uses the **Chain of Responsibility** pattern. Each middleware wraps the next handler, forming a pipeline:

```
Recovery → Logging → Metrics → Actual Handler
```

**Type definition:**
```go
type Middleware func(handlers.Handler) handlers.Handler
```

**Built-in middlewares:**

| Middleware | Purpose |
|-----------|---------|
| `Recovery` | Catches panics, prevents worker crashes |
| `Logging` | Logs start time, duration, and success/failure |
| `Metrics` | Tracks execution duration (mutex-protected for concurrent workers) |

Middlewares are applied by the worker pool before each job execution. They are composable — you can add custom middlewares by calling `workerPool.Use(myMiddleware)`.

### Batch Processing

Submit multiple jobs as a single batch and track their collective progress:

```json
POST /api/batch
{
  "jobs": [
    { "type": "send_email", "payload": {...} },
    { "type": "send_email", "payload": {...} },
    { "type": "send_email", "payload": {...} }
  ]
}

GET /api/batch/{id}
{
  "id": "batch-uuid",
  "total": 3,
  "completed": 2,
  "failed": 0,
  "status": "processing",
  "progress": 66.7
}
```

Each job in the batch has a `batch_id` foreign key. On completion/failure, the worker atomically increments the batch's `completed`/`failed` counter. When `completed + failed >= total`, the batch status is finalized.

### Real-Time WebSocket

The server maintains a WebSocket hub at `/ws`. Events are broadcast on:

- `job_created` — when a new job is submitted via the API
- `job_completed` — when a worker finishes a job
- `job_failed` — when a worker's handler returns an error
- `job_timeout` — when a job exceeds its timeout

**Multi-instance safe:** Events are published to a Redis Pub/Sub channel (`taskqueue:ws-events`). Each instance subscribes on startup and forwards received messages to its locally connected WebSocket clients. A user connected to Instance A sees events from Instance B.

The React dashboard connects to this WebSocket for live updates without polling.

---

## Project Structure

```
TaskQueue/
├── cmd/
│   └── server/
│       └── main.go                 # Entry point — wires all components
├── internal/
│   ├── api/
│   │   ├── handler.go              # HTTP handlers (Jobs, Batch, Workflow, Cron, Rate Limits)
│   │   └── routes.go               # Chi router setup, static dashboard serving
│   ├── config/
│   │   └── config.go               # Environment variable loading
│   ├── handlers/
│   │   ├── registry.go             # Handler interface, Registry, Validator interface
│   │   ├── email.go                # send_email task handler
│   │   ├── webhook.go              # webhook task handler
│   │   └── delay.go                # delay + fail_test handlers
│   ├── jobmiddleware/
│   │   └── middleware.go           # Logging, Recovery, Metrics middlewares
│   ├── models/
│   │   └── job.go                  # All domain types (Job, Workflow, Batch, CronJob)
│   ├── queue/
│   │   └── redis.go                # Redis queue (Push/Pop/Delayed/Heartbeat)
│   ├── ratelimit/
│   │   └── limiter.go              # Token bucket rate limiter with Redis Lua
│   ├── scheduler/
│   │   └── cron.go                 # Cron job scheduler goroutine
│   ├── store/
│   │   └── postgres.go             # PostgreSQL CRUD (Jobs, Batches, Workflows, Cron)
│   ├── worker/
│   │   └── pool.go                 # Worker pool, job processing, timeout, retry, callbacks
│   └── ws/
│       └── hub.go                  # WebSocket hub for real-time broadcasts
├── scripts/
│   ├── init.sql                    # Full database schema
│   ├── migrate_v2.sql              # Incremental migration for existing databases
│   ├── create_db.go                # Database creation script
│   └── apply_migration.go          # Migration runner
├── web/                            # React Dashboard
│   ├── src/
│   │   ├── main.tsx                # React entry point
│   │   ├── App.tsx                 # Router with all pages
│   │   ├── api.ts                  # API client + TypeScript types
│   │   ├── index.css               # Tailwind CSS import
│   │   ├── hooks/
│   │   │   └── useWebSocket.ts     # WebSocket hook with auto-reconnect
│   │   ├── components/
│   │   │   ├── Layout.tsx          # App shell with nav + WS indicator
│   │   │   └── StatusBadge.tsx     # Color-coded status pills
│   │   └── pages/
│   │       ├── Dashboard.tsx       # Stats cards + bar chart + recent jobs
│   │       ├── Jobs.tsx            # Filterable job table with retry/cancel
│   │       ├── JobDetail.tsx       # Full job detail with timeline
│   │       ├── SubmitJob.tsx       # Job submission form
│   │       ├── Workflows.tsx       # Workflow list + create + step expansion
│   │       ├── CronJobs.tsx        # Cron management (create/toggle/delete)
│   │       └── Batches.tsx         # Batch submission + progress tracker
│   ├── vite.config.ts
│   ├── tsconfig.json
│   └── package.json
├── docker-compose.yml              # Redis + PostgreSQL + API containers
├── Dockerfile                      # Multi-stage Go build
├── Makefile
├── go.mod
└── go.sum
```

---

## Database Schema

### `jobs` — Core job table

| Column | Type | Description |
|--------|------|-------------|
| `id` | UUID (PK) | Unique job identifier |
| `type` | VARCHAR(100) | Task type (e.g., `send_email`, `webhook`) |
| `status` | VARCHAR(20) | `queued`, `processing`, `completed`, `failed`, `dead` |
| `priority` | VARCHAR(10) | `high`, `normal`, `low` |
| `payload` | JSONB | Arbitrary JSON input for the handler |
| `result` | JSONB | Handler output on success |
| `error` | TEXT | Error message on failure |
| `attempts` | INT | Number of execution attempts |
| `max_retries` | INT | Max allowed retries (default 3) |
| `timeout_secs` | INT | Per-job timeout in seconds (default 30) |
| `callback_url` | TEXT | URL to POST result on completion |
| `batch_id` | UUID (FK) | Link to parent batch |
| `workflow_id` | UUID (FK) | Link to parent workflow |
| `parent_job_id` | UUID | Link to preceding workflow step |
| `created_at` | TIMESTAMPTZ | Job creation time |
| `updated_at` | TIMESTAMPTZ | Last modification (auto-trigger) |
| `started_at` | TIMESTAMPTZ | When worker picked it up |
| `completed_at` | TIMESTAMPTZ | When handler finished |

**Indexes:** `status`, `type`, `created_at`, `batch_id`, `workflow_id`

### `dead_letter_queue` — Failed job graveyard

| Column | Type | Description |
|--------|------|-------------|
| `id` | UUID (PK) | DLQ entry ID |
| `job_id` | UUID (FK → jobs) | Reference to the dead job |
| `reason` | TEXT | Why the job was moved here |
| `moved_at` | TIMESTAMPTZ | When it was moved to DLQ |

### `batches` — Batch job groups

| Column | Type | Description |
|--------|------|-------------|
| `id` | UUID (PK) | Batch identifier |
| `total` | INT | Total jobs in batch |
| `completed` | INT | Successfully completed count |
| `failed` | INT | Failed/dead count |
| `status` | VARCHAR(20) | `processing`, `completed`, `completed_with_errors` |
| `created_at` | TIMESTAMPTZ | Batch creation time |

### `workflows` — DAG workflow definitions

| Column | Type | Description |
|--------|------|-------------|
| `id` | UUID (PK) | Workflow identifier |
| `name` | VARCHAR(200) | Human-readable name |
| `status` | VARCHAR(20) | Overall workflow status |
| `steps` | JSONB | Array of step objects with dependencies and status |
| `created_at` | TIMESTAMPTZ | Creation time |
| `updated_at` | TIMESTAMPTZ | Last step completion time |

### `cron_jobs` — Recurring job schedules

| Column | Type | Description |
|--------|------|-------------|
| `id` | UUID (PK) | Cron job identifier |
| `name` | VARCHAR(200) | Human-readable name |
| `schedule` | VARCHAR(100) | Cron expression (5-field) |
| `job_type` | VARCHAR(100) | Which task type to create |
| `payload` | JSONB | Payload passed to the created job |
| `enabled` | BOOLEAN | Whether the cron is active |
| `last_run_at` | TIMESTAMPTZ | Last time it fired |
| `next_run_at` | TIMESTAMPTZ | Precomputed next fire time |
| `created_at` | TIMESTAMPTZ | Record creation time |

---

## API Reference

### Jobs

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/jobs` | Submit a new job |
| `GET` | `/api/jobs` | List jobs (filter: `?status=queued&limit=50`) |
| `GET` | `/api/jobs/{id}` | Get job detail with payload, result, timeline |
| `POST` | `/api/jobs/{id}/retry` | Retry a failed or dead job |
| `DELETE` | `/api/jobs/{id}` | Cancel a queued job |

**Create job request:**
```json
{
  "type": "send_email",
  "payload": { "to": "user@example.com", "subject": "Hello", "body": "World" },
  "priority": "high",
  "max_retries": 5,
  "timeout_secs": 60,
  "callback_url": "https://myapp.com/webhook"
}
```

### Batch

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/batch` | Submit a batch of jobs |
| `GET` | `/api/batch/{id}` | Get batch progress (total/completed/failed/%) |

### Workflows

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/workflows` | Create a multi-step workflow (DAG) |
| `GET` | `/api/workflows` | List all workflows |
| `GET` | `/api/workflows/{id}` | Get workflow with step statuses |

**Create workflow request:**
```json
{
  "name": "onboarding",
  "steps": [
    { "type": "send_email", "payload": { "to": "new@user.com", "subject": "Welcome" } },
    { "type": "delay", "payload": { "seconds": 5 }, "depends_on": [0] },
    { "type": "send_email", "payload": { "to": "new@user.com", "subject": "Setup done" }, "depends_on": [1] }
  ]
}
```

### Cron

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/cron` | Create a recurring cron job |
| `GET` | `/api/cron` | List all cron jobs |
| `GET` | `/api/cron/{id}` | Get cron job detail |
| `POST` | `/api/cron/{id}/toggle` | Enable/disable a cron job |
| `DELETE` | `/api/cron/{id}` | Delete a cron job |

### Rate Limits

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/rate-limits` | Set rate limit for a task type |
| `GET` | `/api/rate-limits` | Get all configured rate limits |

### System

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/health` | Health check (Redis + Postgres status) |
| `GET` | `/api/stats` | Queue statistics (queued/processing/completed/failed/dead) |
| `GET` | `/api/task-types` | List registered task handler types |
| `WS` | `/ws` | WebSocket for real-time job events |

---

## Concurrency Patterns Used

### 1. Worker Pool (Fan-Out)
N goroutines run in parallel, each blocking on `BRPOP` from Redis. The `sync.WaitGroup` tracks all goroutines for graceful shutdown.

### 2. Graceful Shutdown via Channel Signal
A `stopCh chan struct{}` is closed on SIGINT/SIGTERM. Every goroutine `select`s on `stopCh` alongside its main work, enabling clean drain.

### 3. Atomic Counters
`sync/atomic.AddInt32` tracks active worker count without mutex contention. Used for the `/api/stats` endpoint.

### 4. Context-Based Timeout
`context.WithTimeout` wraps handler execution. The handler runs in a child goroutine; the parent `select`s between the result channel and `ctx.Done()`.

### 5. Background Goroutines
Three persistent goroutines run alongside the worker pool:
- **Delayed job processor** (1s ticker) — atomically promotes scheduled jobs via Lua script
- **Cron scheduler** (30s ticker) — fires due cron jobs (distributed lock prevents double-fire)
- **WebSocket hub** — per-connection read loop goroutine + Redis Pub/Sub subscriber

### 6. Producer-Consumer
The API server (producer) pushes jobs to Redis. Workers (consumers) pop and process them. Redis `BRPOP` provides the blocking synchronization.

### 7. Distributed Locks (Horizontal Scaling)
Redis `SETNX` with TTL is used to ensure only one instance runs singleton operations (cron scheduler). The lock auto-expires if the instance crashes.

### 8. Row-Level Locking (Workflow Safety)
PostgreSQL `SELECT ... FOR UPDATE` locks the workflow row during step resolution, preventing lost updates when parallel steps complete simultaneously on different instances.

### 9. Redis Pub/Sub (Cross-Instance Broadcast)
WebSocket events are published to a Redis Pub/Sub channel. Each instance subscribes and forwards messages to its local clients, ensuring all connected browsers see events regardless of which instance processed the job.

### 10. Atomic Lua Scripts (Multi-Instance Safety)
Both the token bucket rate limiter and the delayed job promoter use Redis Lua scripts. Lua executes atomically in Redis — no interleaving between read and write, making them safe for concurrent access from multiple instances.

---

## Design Patterns Used

| Pattern | Where | Purpose |
|---------|-------|---------|
| **Strategy** | `handlers.Handler` interface | Each task type is a pluggable strategy. New types are added by implementing `Handle(ctx, payload)` and registering. |
| **Chain of Responsibility** | `jobmiddleware` package | Middlewares wrap handlers in a chain. Each decides whether to pass through, modify, or short-circuit. |
| **Registry** | `handlers.Registry` | Central map of task type → handler. Thread-safe with `sync.RWMutex`. |
| **Observer** | `ws.Hub` (WebSocket broadcast via Redis Pub/Sub) | Workers publish events to Redis; all instances subscribe and forward to local WebSocket clients. |
| **Template Method** | Worker's `processJob()` | Fixed algorithm: rate limit check → heartbeat → middleware chain → timeout wrapper → callback → batch/workflow update. Handlers only define the variable part. |
| **Builder** | `worker.Pool` with `Use()`, `SetRateLimiter()`, `SetBroadcaster()` | Pool is incrementally configured before `Start()` is called. |
| **Repository** | `store.PostgresStore` | Abstracts all database operations behind method calls. The worker and API never write raw SQL. |

---

## Tech Stack

### Backend
| Component | Technology | Purpose |
|-----------|-----------|---------|
| Language | Go 1.21 | Goroutine-based concurrency, strong stdlib |
| HTTP Router | chi/v5 | Lightweight, composable middleware |
| Message Queue | Redis 7 | `BRPOP` for blocking pop, `ZADD`/`ZRANGEBYSCORE` for delayed jobs, Lua scripts for rate limiting |
| State Store | PostgreSQL 15 | Durable job state, JSONB payloads, transactional DLQ |
| WebSocket | gorilla/websocket | Real-time event streaming |
| Cron Parser | robfig/cron/v3 | Standard 5-field cron expression parsing |
| UUID | google/uuid | Job and workflow ID generation |
| Config | joho/godotenv | `.env` file loading |
| DB Driver | jackc/pgx/v5 | PostgreSQL connection pool |

### Frontend (Dashboard)
| Component | Technology |
|-----------|-----------|
| Framework | React 19 |
| Build Tool | Vite 7 |
| Styling | Tailwind CSS 4 |
| Charts | Recharts |
| Routing | React Router 7 |
| Language | TypeScript |

---

## Getting Started

### Prerequisites

- Go 1.21+
- Redis (running on `localhost:6379`)
- PostgreSQL (running on `localhost:5432`)
- Node.js 18+ (for dashboard)

### Option 1: Docker Compose (recommended)

```bash
docker-compose up -d
```

This starts Redis, PostgreSQL (with schema auto-applied), and the API server on port 8080.

### Option 2: Local Development

```bash
# 1. Create database and apply schema
go run scripts/create_db.go

# 2. Build and run the dashboard
cd web && npm install && npm run build && cd ..

# 3. Start the server
go run cmd/server/main.go
```

The server starts on `http://localhost:8080`.

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `8080` | HTTP server port |
| `REDIS_ADDR` | `localhost:6379` | Redis connection address |
| `REDIS_PASSWORD` | (empty) | Redis auth password |
| `REDIS_DB` | `0` | Redis database index |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/taskqueue?sslmode=disable` | PostgreSQL connection string |
| `NUM_WORKERS` | `3` | Number of worker goroutines |
| `MAX_RETRIES` | `3` | Default max retries per job |

### Quick Test

```bash
# Submit a job
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"send_email","payload":{"to":"test@example.com","subject":"Hello","body":"World"}}'

# Check job status
curl http://localhost:8080/api/jobs/{job_id}

# View queue stats
curl http://localhost:8080/api/stats

# Submit a workflow
curl -X POST http://localhost:8080/api/workflows \
  -H "Content-Type: application/json" \
  -d '{"name":"test","steps":[{"type":"delay","payload":{"seconds":2}},{"type":"send_email","payload":{"to":"a@b.com","subject":"Done","body":"ok"},"depends_on":[0]}]}'

# Create a cron job (every 5 minutes)
curl -X POST http://localhost:8080/api/cron \
  -H "Content-Type: application/json" \
  -d '{"name":"health_check","schedule":"*/5 * * * *","job_type":"webhook","payload":{"url":"https://httpbin.org/post"}}'
```

---

## Dashboard

The React dashboard is served at `http://localhost:8080/dashboard` and provides:

- **Dashboard** — Real-time stat cards (Queued, Processing, Completed, Failed, Dead, Active Workers) + bar chart + recent jobs table
- **Jobs** — Filterable job list by status, with retry and cancel actions
- **Job Detail** — Full payload/result inspection, execution timeline, error display
- **Submit** — Form to submit new jobs with task type selector, priority, timeout, and callback URL
- **Workflows** — Create DAG workflows and expand to see step-by-step status with dependency chains
- **Cron** — Create, enable/disable, and delete recurring jobs with cron expression input
- **Batches** — Submit bulk jobs and track progress with a percentage bar

The dashboard connects via WebSocket for live event updates. A green "Live" indicator in the navbar shows connection status.
