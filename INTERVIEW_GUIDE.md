# Task Queue — Interview Q&A Guide

A curated set of questions an interviewer is likely to ask about this project, organized by topic. Each answer references the actual implementation in this codebase. Follow-up questions are included to show the depth you can go to.

---

## Table of Contents

1. [High-Level / "Tell me about this project"](#1-high-level)
2. [System Design](#2-system-design)
3. [Concurrency & Go Internals](#3-concurrency--go-internals)
4. [Redis Deep-Dive](#4-redis-deep-dive)
5. [PostgreSQL & Data Modeling](#5-postgresql--data-modeling)
6. [Retry & Failure Handling](#6-retry--failure-handling)
7. [Rate Limiting](#7-rate-limiting)
8. [Workflow / DAG Orchestration](#8-workflow--dag-orchestration)
9. [Observability & Production Readiness](#9-observability--production-readiness)
10. [Tradeoffs & What You Would Change](#10-tradeoffs--what-you-would-change)
11. [Real-World Justification & Business Value](#11-real-world-justification--business-value)
12. [Challenges Faced During Development](#12-challenges-faced-during-development)
13. [Behavioral / Soft-Skill Questions](#13-behavioral--soft-skill-questions-about-the-project)
14. [Frontend & Full-Stack Questions](#14-frontend--full-stack-questions)
15. [Horizontal Scaling & Multi-Instance Safety](#15-horizontal-scaling--multi-instance-safety)

---

## 1. High-Level

### Q: Walk me through what this project does.

It's a distributed task queue — a service that accepts jobs via a REST API, queues them in Redis, and processes them asynchronously using a pool of Go worker goroutines. Think of it like a simplified Celery or Sidekiq, but built as a standalone service in Go rather than a library.

It supports priority queues (high/normal/low), retry with exponential backoff, a dead letter queue for permanently failed jobs, per-job timeouts, webhook callbacks on completion, rate limiting per task type using a token bucket algorithm, multi-step workflow orchestration (DAG), cron scheduling for recurring jobs, batch processing with progress tracking, and a real-time React dashboard connected via WebSocket.

### Q: Why did you build this instead of using Celery, BullMQ, or Sidekiq?

Those are libraries — you import them into your application. This is a standalone service with its own REST API. The goal was to demonstrate that I understand the internal mechanics of a task queue: the producer-consumer pattern, how priority queues work, how to implement retry logic with backoff, how to design a rate limiter from scratch, and how workflow DAG resolution works. Knowing how to *use* Celery doesn't prove you understand *why* it works.

### Follow-up: How is this different from just using Kafka?

Kafka is a distributed log — it excels at high-throughput event streaming where consumers read at their own pace and messages are retained. A task queue is about executing work: you submit a job, a worker picks it up, runs it, and reports a result. Task queues need features Kafka doesn't natively provide: per-job retries, timeouts, priority ordering, dead letter queues with manual retry, and result storage. You could build a task queue on top of Kafka, but Redis lists with BRPOP give you a simpler, lower-latency foundation for this use case.

---

## 2. System Design

### Q: Why Redis + PostgreSQL instead of just one of them?

They serve different roles. Redis is the **hot path** — it's the message broker. Workers block on `BRPOP`, which gives sub-millisecond latency for job dispatch. But Redis is volatile; if it restarts, queued jobs could be lost (even with AOF, there's a window). PostgreSQL is the **source of truth** — every job's state, result, and history is durably stored. If Redis goes down, no data is lost; you can replay queued jobs from PostgreSQL.

### Follow-up: If Redis crashes, what happens to in-flight jobs?

Jobs that were already popped by a worker and are currently processing will complete normally — they're in the worker's memory. Jobs still in the Redis list are lost if AOF/RDB didn't flush. But since every job is first written to PostgreSQL with status `queued` before being pushed to Redis, you can recover by querying `SELECT * FROM jobs WHERE status = 'queued'` and re-pushing them. The heartbeat mechanism also helps: each in-flight job has a Redis key with a 60-second TTL. If a worker crashes, the key expires, and a recovery process can detect orphaned `processing` jobs and re-queue them.

### Follow-up: How would you scale this to handle 10,000 jobs per second?

Three dimensions:
1. **Horizontal workers** — Run multiple instances of the service. Redis `BRPOP` is safe for concurrent consumers; each job is popped by exactly one worker.
2. **Redis Cluster** — Shard the queue keys across nodes for higher throughput.
3. **PostgreSQL write optimization** — Batch inserts instead of one-by-one. Or use a write-ahead buffer in Redis and periodically flush to PostgreSQL.
4. **Partition by task type** — Different task types go to different Redis queues, each with its own worker pool scaled independently.

### Q: Why Chi over Gin or the standard library?

Chi is closer to the standard library — it uses `net/http` handler signatures directly. Gin has its own `gin.Context` which couples your handlers to the framework. Chi's middleware is composable and it supports route grouping with `r.Route()`. For a project meant to demonstrate Go fundamentals, Chi keeps things idiomatic.

---

## 3. Concurrency & Go Internals

### Q: Explain how your worker pool works.

The pool spawns N goroutines (configurable via `NUM_WORKERS`). Each goroutine runs an infinite loop: it calls `BRPOP` on the Redis queue with a 5-second timeout. If a job is returned, it processes it. If not, it loops and checks the `stopCh` channel for a shutdown signal.

```go
for {
    select {
    case <-p.stopCh:
        return  // graceful shutdown
    default:
        job, err := p.queue.Pop(ctx, 5*time.Second)
        if job != nil {
            p.processJob(id, job)
        }
    }
}
```

Active worker count is tracked with `sync/atomic.AddInt32` — lock-free increment/decrement around `processJob`.

### Follow-up: Why `select` with `default` instead of a dedicated stop-check?

The `select` with `default` is non-blocking — it checks `stopCh` without waiting. If `stopCh` isn't closed, execution falls through to the `default` branch immediately and calls `Pop()`, which blocks for up to 5 seconds. This means the maximum shutdown latency is 5 seconds (the `BRPOP` timeout). If I used `select` with both `stopCh` and a job channel, I'd need an intermediary goroutine to bridge Redis and Go channels, adding complexity.

### Q: How do you handle graceful shutdown?

On SIGINT/SIGTERM:
1. `close(stopCh)` — signals all goroutines to stop
2. `p.wg.Wait()` — blocks until all workers, the delayed job processor, and the cron scheduler have finished their current work and exited
3. `defer redisQueue.Close()` and `defer pgStore.Close()` clean up connections

In-flight jobs complete before the process exits. Jobs in the queue but not yet popped remain in Redis for the next startup.

### Follow-up: What if a job takes 10 minutes and you send SIGTERM?

The worker goroutine won't check `stopCh` until after `processJob` returns. But the job has a timeout (`context.WithTimeout`), so it'll be cancelled after `timeout_secs`. If the timeout is very long, the shutdown will block on `wg.Wait()`. In production, you'd add a hard deadline — e.g., `os.Exit(1)` after 30 seconds of waiting.

### Q: Why `sync/atomic` instead of a mutex for active worker count?

The active worker count is only an integer that gets incremented and decremented. `atomic.AddInt32` is a single CPU instruction (lock-free CAS), while a mutex requires a syscall if contended. Since every job processing cycle touches this counter, avoiding mutex overhead matters at high throughput.

### Q: How does the timeout work at the code level?

```go
ctx, cancel := context.WithTimeout(bgCtx, timeout)
defer cancel()

resultCh := make(chan handlerResult, 1)
go func() {
    result, err := handler.Handle(ctx, payload)
    resultCh <- handlerResult{result, err}
}()

select {
case res := <-resultCh:  // handler returned before timeout
case <-ctx.Done():       // timeout expired
}
```

The handler runs in a child goroutine. The parent selects between the result and the context deadline. If the timeout fires, `ctx.Done()` is selected, and the handler's context is cancelled. The handler must respect this — for example, the `delay` handler uses `select` with `ctx.Done()` instead of `time.Sleep()`, and the `webhook` handler passes the context to `http.NewRequestWithContext()`.

### Follow-up: What happens to the child goroutine if the timeout fires?

It keeps running until the handler returns — Go doesn't have preemptive goroutine cancellation. But the cancelled context causes any blocking call (HTTP request, sleep via select, database query) to return immediately with `context.Canceled` or `context.DeadlineExceeded`. The result is sent to the buffered channel and garbage collected. This is a known Go pattern; the buffered channel prevents a goroutine leak.

---

## 4. Redis Deep-Dive

### Q: Explain how you implemented priority queues in Redis.

Three separate Redis lists: `taskqueue:jobs:high`, `taskqueue:jobs` (normal), `taskqueue:jobs:low`. When a job is submitted, it's `LPUSH`ed to the list matching its priority. Workers call `BRPOP` with all three keys in priority order:

```go
client.BRPop(ctx, timeout, "taskqueue:jobs:high", "taskqueue:jobs", "taskqueue:jobs:low")
```

Redis `BRPOP` tries the first key, then the second, then the third. If `high` has a job, it's returned immediately even if `normal` has been waiting longer. This gives strict priority ordering.

### Follow-up: Doesn't this starve low-priority jobs?

Yes, strict priority can starve low-priority jobs if high-priority jobs arrive continuously. In production, you'd mitigate this with weighted fair queuing — e.g., pop from `high` 70% of the time, `normal` 25%, and `low` 5%. Or use a single sorted set with a composite score: `score = priority_weight * 1e12 + timestamp`, so within the same priority, FIFO order is preserved, and across priorities, higher ones are processed first.

### Q: How does delayed scheduling work?

Delayed jobs use a Redis Sorted Set (`ZADD`) where the score is the Unix timestamp when the job should become eligible. A background goroutine runs every second:

```go
// Get all members with score <= now
jobs := client.ZRangeByScore(ctx, "taskqueue:jobs:delayed", &redis.ZRangeBy{
    Min: "-inf",
    Max: fmt.Sprintf("%f", float64(time.Now().Unix())),
})

for _, job := range jobs {
    queue.Push(ctx, job)         // move to main queue
    client.ZRem(ctx, key, job)   // remove from delayed set
}
```

This is the same pattern Redis documentation recommends for delayed queues. The 1-second polling granularity means jobs fire within 1 second of their scheduled time.

### Follow-up: Is the ZRangeByScore + ZRem atomic?

It is now. Initially I had a non-atomic three-step approach (`ZRangeByScore` → `Push` → `ZRem`) which had a TOCTOU race — two instances could both read and double-promote the same job. I replaced it with a **Lua script** that atomically does `ZRANGEBYSCORE` + `ZREM` + `LPUSH` in a single Redis evaluation. No other command can interleave, so multiple instances running the delayed processor simultaneously is safe.

---

## 5. PostgreSQL & Data Modeling

### Q: Why JSONB for the payload instead of separate columns?

Jobs are generic — different task types have completely different payloads (email needs `to/subject/body`, webhook needs `url/method/headers`). JSONB lets each handler define its own schema without altering the table. PostgreSQL can still index and query inside JSONB if needed (`payload->>'to'`), and it's more efficient than TEXT because it's stored in a decomposed binary format.

### Q: How do you handle the DLQ atomically?

```go
tx, err := pool.Begin(ctx)
tx.Exec(ctx, "UPDATE jobs SET status = 'dead' WHERE id = $1", id)
tx.Exec(ctx, "INSERT INTO dead_letter_queue (id, job_id, reason) VALUES (...)", ...)
tx.Commit(ctx)
```

Both the status update and DLQ insert happen in a single transaction. If either fails, both roll back. The `defer tx.Rollback(ctx)` is a safety net — it's a no-op if the transaction already committed.

### Follow-up: What isolation level?

PostgreSQL defaults to Read Committed. That's fine here because the DLQ move is the only writer for a given job at that point (the worker has exclusive ownership). If multiple workers could touch the same job (which they can't due to Redis `BRPOP` semantics), you'd need Serializable or optimistic locking with a version column.

### Q: Why `updated_at` trigger instead of application-level updates?

The trigger guarantees `updated_at` is always accurate regardless of which code path updates the row. Without it, every `UPDATE` query would need to include `updated_at = NOW()`, and forgetting one creates silent data bugs. The trigger is defensive by design.

---

## 6. Retry & Failure Handling

### Q: Walk me through what happens when a job fails.

1. The handler returns an error
2. Worker calls `handleFailure()`:
   - Increments `attempts` in PostgreSQL (returns the new count)
   - Updates job status to `failed` with the error message
3. If `attempts >= max_retries`:
   - Moves to DLQ (transactional: update status to `dead` + insert into `dead_letter_queue`)
   - Removes from Redis processing set
   - If part of a batch, increments `batch.failed`
4. If `attempts < max_retries`:
   - Calculates backoff: `min(2^attempts seconds, 5 minutes)`
   - Pushes to the delayed queue (Redis sorted set) with the computed delay
   - Updates status back to `queued`
   - Removes from Redis processing set

### Follow-up: Why exponential backoff and not fixed delay?

If a downstream service is overloaded, hammering it every 5 seconds makes things worse. Exponential backoff spreads retries out: 2s, 4s, 8s, 16s, 32s. This gives the failing service time to recover. The 5-minute cap prevents absurdly long waits. In production, you'd add jitter (`backoff * (0.5 + rand(0.5))`) to prevent thundering herd when many jobs fail simultaneously.

### Follow-up: What if the database is down when `IncrementAttempts` is called?

The code handles this:
```go
attempts, err := p.store.IncrementAttempts(ctx, job.ID)
if err != nil {
    attempts = job.Attempts + 1  // fallback to in-memory count
}
```

The job still gets retried using the in-memory count. The PostgreSQL state may be slightly behind, but the job isn't lost. This is a deliberate "best effort" design — availability over strict consistency for the retry path.

---

## 7. Rate Limiting

### Q: Explain the token bucket algorithm you implemented.

Each task type has a bucket with a maximum capacity and a refill rate. When a worker wants to process a job:

1. Calculate how many tokens to add based on elapsed time since last refill: `new_tokens = elapsed_seconds * refill_rate`
2. Add them to the bucket, capped at `max_tokens` (prevents unlimited burst)
3. If `tokens >= 1`, consume one and allow the job
4. If `tokens < 1`, deny — the worker re-queues the job with a 1-second delay

For `send_email` at 5/sec: the bucket holds 10 tokens (2x burst), refills at 5 tokens/second. A burst of 10 emails goes through instantly, then it settles to 5/sec steady state.

### Q: Why a Lua script instead of two Redis commands?

Without Lua, you'd do:
1. `HMGET` to read tokens + last_refill
2. Calculate new tokens
3. `HMSET` to write back

Between steps 1 and 3, another worker could read the same token count and both consume the same token — a classic TOCTOU (Time-of-check to Time-of-use) race. The Lua script executes atomically in a single Redis evaluation — no other command runs between the read and write.

### Follow-up: Why does it "fail open"?

```go
if err != nil {
    return true, err  // allow the job through
}
```

If Redis is down, blocking all jobs would be worse than allowing some extra throughput. Rate limiting is a protective measure, not a correctness guarantee. The job will still be processed correctly; you just temporarily lose the throughput cap. This is a standard practice — AWS API Gateway, Stripe, and Cloudflare all fail open on rate limiter errors.

### Follow-up: How would you implement a sliding window rate limiter instead?

Use a Redis sorted set per task type. On each request:
1. `ZREMRANGEBYSCORE` to remove entries older than the window (e.g., 1 second ago)
2. `ZCARD` to count remaining entries
3. If count < limit, `ZADD` the current timestamp
4. All wrapped in a Lua script for atomicity

Token bucket is generally preferred because it allows controlled bursting, while sliding window enforces a hard per-second cap.

---

## 8. Workflow / DAG Orchestration

### Q: How does the workflow engine resolve dependencies?

When a job that belongs to a workflow completes:

1. The worker begins a PostgreSQL transaction and locks the workflow row with `SELECT ... FOR UPDATE`
2. Finds the completed step by matching `step.JobID == completedJob.ID`
3. Marks that step as `completed`
4. Iterates all remaining `queued` steps:
   - For each step, checks if **every** index in `depends_on` has status `completed`
   - If all dependencies are met, creates a new Job and pushes it to the Redis queue
5. Saves the updated steps and commits the transaction (releasing the row lock)
6. If all steps are done, marks the workflow as `completed`

The `FOR UPDATE` lock is critical for horizontal scaling: if two parallel steps complete simultaneously on different instances, the second worker blocks until the first commits, then reads the correct state. Without it, you'd get a lost update where one step's completion overwrites the other's.

This is a simple topological execution — no full DAG library needed. Each completion event resolves exactly the steps that become unblocked.

### Follow-up: Can you have parallel steps?

Yes. If steps 1 and 2 both depend only on step 0, they'll both be triggered simultaneously when step 0 completes. They run in parallel on different workers. If step 3 depends on `[1, 2]`, it waits until both are done.

```json
{ "type": "validate", "payload": {...} },                        // step 0
{ "type": "charge",   "payload": {...}, "depends_on": [0] },     // step 1 (parallel)
{ "type": "ship",     "payload": {...}, "depends_on": [0] },     // step 2 (parallel)
{ "type": "notify",   "payload": {...}, "depends_on": [1, 2] }   // step 3 (waits for both)
```

### Follow-up: What if a workflow step fails?

Currently, the failed step follows the normal retry path (exponential backoff, eventually DLQ). The downstream steps remain in `queued` state forever. In production, you'd add a workflow-level timeout and a failure policy — e.g., cancel all remaining steps on first failure, or allow partial completion.

### Follow-up: How would you detect cycles in the DAG?

On workflow creation, run a topological sort on the `depends_on` graph. If the sort doesn't include all steps, there's a cycle. Currently the API doesn't validate this — adding it would be a Kahn's algorithm check before persisting the workflow.

---

## 9. Observability & Production Readiness

### Q: How would you add distributed tracing?

Propagate a trace ID through the job lifecycle:
1. Generate a trace ID when the job is created
2. Store it in the job payload or a dedicated column
3. Pass it through context in the worker
4. Emit spans for: API receive → Redis push → Worker pop → Handler execute → Callback fire
5. Use OpenTelemetry SDK to export to Jaeger or Datadog

### Q: How would you monitor this in production?

1. **Prometheus metrics** — expose `/metrics` endpoint with: jobs_queued_total, jobs_completed_total, jobs_failed_total, job_duration_histogram, queue_depth_gauge, worker_active_gauge
2. **Alerting** — alert on: DLQ growth rate, queue depth exceeding threshold, worker count dropping to 0, job duration P99 exceeding timeout
3. **Structured logging** — replace `log.Printf` with `slog` or `zerolog`, emit JSON logs with job_id, type, worker_id, duration fields for ELK/Loki ingestion
4. **Health check** — the `/api/health` endpoint already checks Redis and PostgreSQL connectivity

### Q: What's missing for production?

- **Authentication/Authorization** — JWT or API key middleware on the API routes
- **TLS** — HTTPS termination (usually at the load balancer)
- **Idempotency** — if a job is pushed to Redis twice (API retry), it could be processed twice. Add an idempotency key or check if the job ID already exists in the processing set
- **Poison pill protection** — a job that always panics could be retried forever. The recovery middleware catches panics, but you'd also want a circuit breaker per task type
- **Multi-tenancy** — namespace queues and rate limits per tenant
- **Persistence guarantees** — use Redis streams instead of lists for at-least-once delivery with consumer groups

---

## 10. Tradeoffs & What You Would Change

### Q: What are the biggest limitations of your current design?

1. **Polling-based cron** — the scheduler polls every 30 seconds. This means cron jobs can fire up to 30 seconds late. A more precise approach would use a time-wheel or Redis keyspace notifications.

2. **No exactly-once processing** — if a worker crashes after completing a job but before updating PostgreSQL, the job might be reprocessed. Exactly-once requires idempotent handlers or a transactional outbox pattern.

3. **Per-instance metrics** — the `Metrics` middleware is now thread-safe (mutex-protected), but durations are still stored in a Go slice per-instance. This is lost on restart and not aggregatable across instances. Should be exported to Prometheus.

4. **Workflow steps are JSON** — stored as JSONB in a single row. Large workflows (100+ steps) could cause contention on that row even with `SELECT FOR UPDATE`. A normalized `workflow_steps` table with one row per step would scale better.

5. **No automated Redis recovery sweep** — if Redis loses data, queued jobs need to be re-pushed from PostgreSQL. This recovery is manual; a background goroutine should automate it.

### Q: If you could redesign one thing, what would it be?

I'd replace the Redis lists with **Redis Streams** (XADD/XREADGROUP). Streams give you:
- Consumer groups with acknowledgment (no processing set needed)
- Message persistence (surviving Redis restarts)
- Built-in pending entry list (replaces heartbeat TTL for stuck job detection)
- Exactly-once semantics with XACK

The tradeoff is more complexity in the consumer code, but the delivery guarantees are significantly stronger.

### Q: Why Go over Java for this project?

For a task queue, Go's concurrency model is a natural fit. Goroutines are ~2KB stack (vs ~1MB for Java threads), so spinning up 1000 workers is trivial. Channels and `select` give clean timeout semantics without `CompletableFuture` chaining. The compiled binary is ~15MB with zero dependencies, compared to a JVM + Spring Boot JAR. That said, Java with virtual threads (Project Loom, Java 21) closes the gap significantly. I chose Go because my resume already has strong Java/Spring Boot experience, and this project demonstrates breadth.

---

## Rapid-Fire Questions

**Q: What's `BRPOP`?**
Blocking right-pop from a Redis list. Blocks for up to `timeout` seconds until an element is available. Returns immediately if the list is non-empty. Atomically pops the rightmost element.

**Q: What's a Dead Letter Queue?**
A holding area for messages/jobs that couldn't be processed after all retries. Allows manual inspection, debugging, and re-processing without losing the failed work.

**Q: Difference between `LPUSH` + `BRPOP` vs Redis Pub/Sub for a task queue?**
Pub/Sub is fire-and-forget — if no subscriber is listening, the message is lost. Lists are persistent — `LPUSH` stores the message until a consumer `BRPOP`s it. Task queues need durability; Pub/Sub is for real-time broadcasting (like our WebSocket use case).

**Q: What's the CAP theorem tradeoff here?**
The system prioritizes **AP** (Availability + Partition tolerance). If PostgreSQL is temporarily down, jobs still flow through Redis. The rate limiter fails open. Consistency is eventual — the PostgreSQL state catches up when connectivity is restored.

**Q: How does `context.Context` propagate cancellation?**
`context.WithTimeout` returns a derived context with an internal timer. When the timer fires, the `Done()` channel is closed. Any goroutine doing `select { case <-ctx.Done() }` unblocks immediately. Child contexts derived from a cancelled parent are also cancelled.

**Q: What's the difference between a mutex and an atomic operation?**
A mutex (`sync.Mutex`) is a kernel-level lock — acquiring it may involve a syscall and goroutine parking. Atomic operations (`sync/atomic`) use CPU-level compare-and-swap instructions — no syscall, no goroutine scheduling, lock-free. Use atomics for simple counters; use mutexes for protecting multi-step critical sections.

**Q: Why `json.RawMessage` instead of `interface{}` for payloads?**
`json.RawMessage` is `[]byte` — it delays JSON parsing. The API handler stores the raw bytes without interpreting them. Only the specific task handler unmarshals into its own struct. This avoids double serialization and keeps the generic layer payload-agnostic.

**Q: What happens if two workers pop the same job?**
They can't. Redis `BRPOP` is atomic — exactly one consumer gets the element. It's removed from the list in the same operation that returns it. This is the fundamental guarantee that makes Redis lists viable as a message queue.

---

## 11. Real-World Justification & Business Value

These are the questions interviewers use to test if you actually *understand* the problem space — or just followed a tutorial. They're probing for practical thinking, not textbook definitions.

---

### Q: What real-world problem does this solve?

Every non-trivial application has work that shouldn't block the user. When a user signs up and you need to send a welcome email, resize their avatar, sync to a CRM, and trigger an analytics event — you don't do all of that before returning the HTTP response. You offload it.

Without a task queue, teams end up with:
- `go func()` fire-and-forget goroutines scattered everywhere — no retry, no visibility, jobs vanish on crash
- Database polling loops (`SELECT * FROM jobs WHERE status = 'pending' LIMIT 10`) — terrible latency, constant DB load, no priority support
- A growing list of cron jobs that step on each other and can't scale horizontally

This service replaces all of that with a single, centralized system. Any service in the company pushes a job via REST API. The queue handles priority, retry, timeout, rate limiting, and gives you a dashboard to see what's happening.

**Concrete scenarios it solves:**
- **E-commerce**: Order placed → charge payment → reserve inventory → send confirmation → notify warehouse. Each step can fail independently. The workflow engine chains them with retry at each stage.
- **SaaS onboarding**: New tenant → provision database → seed data → send welcome email → schedule follow-up. Batch processing groups all tenant-setup tasks and tracks collective progress.
- **Data pipelines**: Ingest CSV → validate rows → transform → load into warehouse. Priority queues ensure VIP customer data is processed before free-tier.
- **Notification systems**: Don't blast 50,000 push notifications at once — rate limiting at 500/sec prevents your push provider from throttling you.

### Follow-up: Why not just use AWS SQS or Google Cloud Tasks?

You absolutely could — and in many companies you should. But:
1. **Vendor lock-in** — SQS is AWS-only. This runs on any infrastructure with Redis and PostgreSQL.
2. **Feature gaps** — SQS doesn't have priority queues, workflow orchestration, or a built-in dashboard. You'd need SQS + Step Functions + CloudWatch + a custom UI, which is 4 services to manage.
3. **Cost at scale** — SQS charges per request. At 10M jobs/day, that's $4,000/month just for queue operations. Self-hosted Redis on a $50/month server handles that easily.
4. **Latency** — SQS has ~10-50ms delivery latency. Redis BRPOP is sub-millisecond.

That said, SQS wins on durability and zero-ops. The right answer depends on the team's constraints.

### Follow-up: Who is the target user of this service?

Backend engineering teams in mid-size companies (50-500 engineers) who:
- Run multiple microservices that all need async processing
- Don't want every team reinventing retry logic and dead-letter handling
- Need visibility into what's queued, what's failing, and why
- Want one operational dependency (this service) instead of each team choosing Celery, BullMQ, or Sidekiq independently

It's infrastructure — like an internal platform team would build.

---

### Q: Why would anyone use your service over Sidekiq, Celery, or BullMQ?

Those are **libraries** — you import them into your application. They're tightly coupled to a language and runtime:
- Sidekiq = Ruby only
- Celery = Python only
- BullMQ = Node.js only

If your company has Go services, Java services, and Python services, you need three different queue libraries with three different dashboards, three different retry semantics, and three different ways to monitor. This project is a **standalone HTTP service** — any language can submit a job with `curl`. That's the difference between a library and a platform.

### Follow-up: What if the company is all-Go?

Then the advantage shifts to features: built-in workflow orchestration (most queue libraries don't have DAG execution), per-type rate limiting (Sidekiq Enterprise charges $180/month for this), batch progress tracking, and a real-time dashboard. You get Temporal-lite without the operational complexity of running Temporal.

---

## 12. Challenges Faced During Development

These are behavioral questions — the interviewer wants to hear about real problems, not rehearsed answers. Reference specific code when possible.

---

### Q: What was the hardest technical challenge you faced?

**The workflow engine's job ID generation.** When a workflow step completed and triggered the next step, I was generating the new job ID by concatenating the workflow ID with the step index: `fmt.Sprintf("%s-step-%d", workflow.ID, i)`. This produced strings like `6ee75e3c-...-step-1`, which PostgreSQL rejected because the `jobs.id` column is type `UUID` and that string isn't a valid UUID.

The tricky part was that this didn't fail at workflow *creation* — it only failed when the first step *completed* and tried to trigger step 2. So the error surfaced deep in the async processing path, not in the API handler where it would be obvious.

**How I fixed it:** Replaced the concatenation with `uuid.New().String()` to generate proper UUIDs for each workflow step's job. The step-to-job mapping is maintained through the `workflow_id` and `parent_job_id` fields on the job, not through the ID itself.

**What I learned:** Never encode semantic meaning into primary keys. IDs should be opaque identifiers. If you need to link a job to a workflow step, use a foreign key — don't embed the relationship in the ID format.

---

### Q: What was a design decision you struggled with?

**Where to put the job state — Redis or PostgreSQL?**

The naive approach: store everything in Redis (fast) or everything in PostgreSQL (durable). Both are wrong.

- Redis-only: Jobs vanish on restart. You can't query "show me all failed jobs from last week." No ACID for status transitions.
- PostgreSQL-only: Polling `SELECT ... WHERE status = 'queued' FOR UPDATE SKIP LOCKED` works but adds 10-50ms latency per job, burns CPU on constant queries, and doesn't support blocking waits.

I landed on a dual-write model: PostgreSQL is the source of truth (every state change is persisted there), Redis is the dispatch mechanism (workers block on `BRPOP`, which is essentially free when the queue is empty). This means there's a brief inconsistency window — a job exists in PostgreSQL before it appears in Redis — but that's acceptable because the API returns the job ID immediately and the client doesn't need to know it's been dispatched yet.

**The tradeoff I accepted:** If Redis loses data, I need a recovery sweep (query PostgreSQL for `status = 'queued'` jobs and re-push them). I haven't automated that sweep yet — it's a known gap.

---

### Q: Did you face any concurrency bugs?

**The delayed job processor had a race condition.** The initial version ran every second, called `ZRANGEBYSCORE` to find due jobs, then `ZREM` to remove them. These were separate Redis commands — not atomic. If two instances of the service ran simultaneously, both could read the same delayed job, both push it to the main queue, and the job would be processed twice.

I caught this while thinking through horizontal scaling, not in production. I replaced the three-step approach with a **Lua script** that atomically does `ZRANGEBYSCORE` + `ZREM` + `LPUSH` in a single Redis evaluation. The same "what if two of me run?" analysis led me to add distributed locks for the cron scheduler, `SELECT FOR UPDATE` for workflow resolution, and Redis Pub/Sub for WebSocket cross-instance broadcast.

The lesson: for every background process, assume multiple instances will run simultaneously. If the operation isn't atomic, it will break.

---

### Q: What was a challenge with the React dashboard integration?

Serving a React SPA from a Go binary sounds simple — just embed the `dist` folder and serve static files. But two things broke:

1. **Asset paths** — Vite generates assets with absolute paths (`/assets/main.js`). But the dashboard is served at `/dashboard/`, not `/`. So the browser requested `/assets/main.js` which hit the Go API router and returned 404. Fix: set `base: '/dashboard/'` in `vite.config.ts` so assets are referenced as `/dashboard/assets/main.js`.

2. **Client-side routing** — When the user navigates to `/dashboard/jobs/abc123` and refreshes, the browser sends that URL to the Go server, which has no route for it and returns 404. Fix: the Go file server has a fallback — if the requested file doesn't exist on disk, serve `index.html` and let React Router handle the path. This is the standard SPA fallback pattern.

---

### Q: What surprised you during development?

**Go's `//go:build ignore` tag.** I had two utility scripts in the `scripts/` folder — `create_db.go` and `apply_migration.go` — both with `package main` and a `main()` function. Running `go build ./...` from the project root failed with `main redeclared in this block` because Go tried to compile them alongside the actual server binary.

The fix was adding `//go:build ignore` at the top of both scripts. This tells the Go toolchain to skip these files during normal builds. You run them explicitly with `go run scripts/create_db.go`. It's a small thing, but it's the kind of detail that trips people up in real projects and never comes up in tutorials.

---

## 13. Behavioral / Soft-Skill Questions About the Project

---

### Q: If you had one more week, what would you add?

1. **Distributed tracing with OpenTelemetry** — propagate trace IDs from API to worker to callback so you can visualize the full job lifecycle in Jaeger.
2. **Automated Redis recovery sweep** — a background goroutine that periodically checks PostgreSQL for orphaned `queued`/`processing` jobs and re-pushes them to Redis.
3. **Admin API for DLQ management** — bulk retry, bulk delete, filter by error pattern.
4. **Prometheus metrics export** — the `Metrics` middleware already tracks durations in memory (mutex-protected); wiring to Prometheus counters/histograms would make it aggregatable across instances.

### Q: How did you test this?

- **API-level testing** — used `curl` and `Invoke-RestMethod` to test every endpoint: job creation, batch progress, workflow chaining, cron scheduling, rate limit configuration.
- **Failure scenario testing** — submitted jobs with intentionally broken payloads to verify retry → backoff → DLQ flow.
- **Timeout testing** — submitted a job with `timeout_secs: 2` to a handler that sleeps for 10 seconds, verified the job was killed and retried.
- **Workflow testing** — created multi-step workflows with parallel branches and verified correct DAG resolution by checking step completion order in logs.
- **WebSocket testing** — opened the React dashboard and observed real-time job events appearing without page refresh.
- **Load testing** — submitted 100 jobs rapidly to verify worker pool stability, priority ordering, and rate limiting behavior.

In production, I'd add: unit tests for each handler, integration tests with test containers (Testcontainers-go for Redis/PostgreSQL), and end-to-end tests for the full job lifecycle.

### Q: How do you explain this project to a non-technical person?

"Imagine a restaurant kitchen. When you place an order, the waiter doesn't cook it — they write it on a ticket and put it on the order rack. The cooks pick up tickets in priority order (VIP tables first), and if a dish fails (burned), they remake it up to 3 times before telling the manager. My project is that order rack, but for software tasks. Any application can submit work, and my system makes sure it gets done — in the right order, with retries if something goes wrong, and with a live screen showing what's cooking."

### Q: What would you do differently if you started over?

1. **Start with Redis Streams instead of Lists** — Streams give you consumer groups, acknowledgment, and message persistence out of the box. I'd avoid building the processing set and heartbeat mechanism manually.
2. **Use `sqlc` or `pgx` batch queries** — I wrote raw SQL for every store method. `sqlc` generates type-safe Go code from SQL, catching errors at compile time instead of runtime.
3. **Design the workflow engine as a separate package** — the step resolution logic is now transactional (`SELECT FOR UPDATE`), but it's still called from the worker pool. A clean interface boundary would make it testable and replaceable independently.
4. **Add structured logging from day one** — retrofitting `slog` into `log.Printf` calls across 15 files is tedious. Starting with structured logging would have saved time.
5. **Export metrics to Prometheus from the start** — the Metrics middleware is now thread-safe (mutex-protected), but it's still per-instance in-memory. Wiring to Prometheus counters and histograms from day one would make multi-instance observability trivial.

### Q: How does this project demonstrate you're ready for a senior role?

It shows I can:
- **Design systems, not just write code** — dual-store architecture, priority queues, rate limiting algorithms, DAG orchestration
- **Handle failure gracefully** — retry with backoff, dead letter queues, timeout cancellation, panic recovery middleware
- **Think about operations** — health checks, real-time dashboard, graceful shutdown, heartbeat-based liveness detection
- **Make and articulate tradeoffs** — Redis vs PostgreSQL, fail-open rate limiting, eventual consistency, polling granularity
- **Think about horizontal scaling** — distributed locks for singletons, row-level locking for concurrent writes, Pub/Sub for cross-instance events, Redis-backed configs for shared state
- **Build end-to-end** — from database schema to REST API to worker pool to WebSocket to React dashboard, in a single cohesive system

---

## 14. Frontend & Full-Stack Questions

These come up when the interviewer sees React on your resume and wants to gauge your depth. The goal isn't to prove you're a frontend expert — it's to show you understand the integration layer and made intentional choices.

---

### Q: Why did you build a frontend at all?

A task queue without visibility is useless in production. When 500 jobs are queued and 12 are failing, someone needs to see that without SSH-ing into a server and tailing logs. The dashboard is an **operational tool** — it shows job states, workflow progress, batch completion, and real-time events via WebSocket. It's not a frontend project; it's the observability layer of a backend system.

### Q: Why React and not Go templates (html/template)?

Server-rendered templates would couple the UI to the Go binary's render cycle. Every UI change would require recompiling and redeploying the Go service. A static SPA served from `/dashboard` is:
- **Independently deployable** — a frontend engineer can iterate without touching Go code
- **CDN-cacheable** — the entire `dist/` folder is static assets
- **Decoupled** — communicates via the same REST API and WebSocket that any other client would use

If I used Go templates, the dashboard would be a monolith feature, not a separate concern.

### Q: How does the Go server serve the React SPA?

The React app is built with `vite build` into a `web/dist` directory. The Go server serves this as a static file system:

1. Any request to `/dashboard/assets/*` serves the corresponding file from disk (JS, CSS, images)
2. Any other request under `/dashboard/*` that doesn't match a real file serves `index.html` — this is the **SPA fallback pattern**
3. React Router takes over from there and renders the correct page client-side

The key detail: Vite is configured with `base: '/dashboard/'` so all asset references in the generated HTML are prefixed correctly. Without this, the browser would request `/assets/main.js` instead of `/dashboard/assets/main.js` and get a 404 from the API router.

### Follow-up: What's the SPA fallback and why is it needed?

When a user navigates to `/dashboard/jobs/abc123` inside the app, React Router handles it client-side — no server request. But if they **refresh the page**, the browser sends `GET /dashboard/jobs/abc123` to the Go server. The Go server has no route for that — the file `jobs/abc123` doesn't exist on disk. Without the fallback, you get a 404.

The fallback says: "If the path isn't a real file, serve `index.html` anyway." React Router reads the URL, matches it to a route, and renders the correct component. This is standard for every SPA deployment (Nginx `try_files`, Netlify `_redirects`, Vercel `rewrites`).

### Q: How does the WebSocket connection work?

This is a **backend question**, not a frontend one.

**Go side (the important part):**
1. Client sends an HTTP GET to `/ws` with `Upgrade: websocket` header
2. The `gorilla/websocket` upgrader validates the request and upgrades the connection
3. The connection is added to a `Hub` struct (a `map[*websocket.Conn]bool` protected by a mutex)
4. A read goroutine runs per client — it blocks on `conn.ReadMessage()`. When the client disconnects, the read returns an error, and the connection is removed from the hub
5. When any job event happens (created, completed, failed), the worker calls `hub.Broadcast()`, which iterates all connections and writes JSON

**React side (trivial):**
```javascript
const ws = new WebSocket('ws://localhost:8080/ws');
ws.onmessage = (event) => {
  const data = JSON.parse(event.data);
  // update state
};
```

That's it. The complexity is entirely in the Go hub management, not the JavaScript consumer.

### Q: How does CORS work and why do you need it?

During development, the React dev server runs on `localhost:5173` and the Go API runs on `localhost:8080`. The browser enforces the **Same-Origin Policy** — JavaScript on port 5173 can't make requests to port 8080 unless the server explicitly allows it.

The Go server responds to preflight `OPTIONS` requests with:
- `Access-Control-Allow-Origin: http://localhost:5173`
- `Access-Control-Allow-Methods: GET, POST, PUT, DELETE`
- `Access-Control-Allow-Headers: Content-Type, Authorization`

In production (where the SPA is served from the same Go binary), CORS isn't needed because both the HTML and the API share the same origin.

### Q: How does the JWT flow work between the frontend and backend?

**URL Shortener project (which has auth):**
1. User submits credentials to `POST /api/auth/login`
2. Server validates, generates a JWT with the username as the subject, returns it in the response body
3. React stores the token in memory (AuthContext state) — not localStorage, not cookies
4. Every subsequent API call includes `Authorization: Bearer <token>` header
5. The `JwtAuthenticationFilter` on the server extracts, validates, and sets the `SecurityContext`
6. On logout, the token is added to a blacklist (Redis or in-memory set) and the frontend clears its state

### Follow-up: Why not store the JWT in localStorage?

localStorage is accessible to any JavaScript running on the page. A single XSS vulnerability (injected script) can steal every token in localStorage. In-memory storage (React state) is lost on page refresh but is immune to XSS exfiltration. For a production app, you'd use **HttpOnly cookies** — the browser sends them automatically, and JavaScript can't access them at all.

### Q: How comfortable are you with frontend development?

> *"I can build functional dashboards and internal tools with React and Tailwind — enough to make my backend systems observable and testable. I've handled SPA routing, WebSocket integration, auth flows, and real-time data visualization. My depth is in the backend: API design, data flow, concurrency, distributed state. For production-grade frontend work, I'd collaborate with a frontend specialist."*

This is the right answer. It's honest, it shows self-awareness (a senior trait), and it positions the frontend as a tool you use rather than a skill you're overselling.

### Q: What's the Vite proxy and why does it matter?

During local development, the React dev server (`localhost:5173`) needs to reach the Go API (`localhost:8080`). Instead of hardcoding `http://localhost:8080` in every `fetch()` call (which would break in production), Vite's config proxies `/api` requests:

```javascript
// vite.config.ts
server: {
  proxy: {
    '/api': 'http://localhost:8080',
    '/ws':  { target: 'ws://localhost:8080', ws: true }
  }
}
```

The React code just calls `/api/jobs` — in dev, Vite forwards it to Go; in production, it goes to the same origin. This is a standard pattern, not specific to this project.

---

## 15. Horizontal Scaling & Multi-Instance Safety

These questions test whether you've thought beyond a single-process deployment.

---

### Q: Can you run multiple instances of this behind a load balancer?

Yes — the system is designed for it. The core job dispatch pipeline (submit → queue → pop → process) works out of the box because Redis `BRPOP` is atomic — each job goes to exactly one worker regardless of how many instances are running.

The trickier parts — cron scheduling, delayed job promotion, workflow orchestration, WebSocket, and rate limiting — each required a specific fix:

| Component | Problem | Fix |
|---|---|---|
| **Cron scheduler** | Two instances both fire the same cron job | **Distributed lock** — Redis `SETNX` with 25s TTL. Only the instance that acquires the lock runs `tick()`. |
| **Delayed job processor** | Two instances both promote the same delayed job | **Atomic Lua script** — `ZRANGEBYSCORE` + `ZREM` + `LPUSH` in one Redis eval. |
| **Workflow step resolution** | Two workers completing parallel steps overwrite each other | **Row-level locking** — `SELECT ... FOR UPDATE` in a PostgreSQL transaction. Second worker blocks until first commits. |
| **Rate limit configs** | Configs stored in memory, only visible to one instance | **Redis hash** — configs stored in `taskqueue:ratelimit:configs`, read on every `Allow()`. |
| **WebSocket hub** | Events only reach clients connected to the instance that processed the job | **Redis Pub/Sub** — events published to `taskqueue:ws-events`. Every instance subscribes and forwards to local clients. |
| **Metrics collector** | Concurrent `append` to a shared slice = data race | **`sync.Mutex`** — protects the durations slice for thread safety within a single instance. |

### Follow-up: What's the difference between a distributed lock and a row-level lock?

A **distributed lock** (Redis `SETNX`) is for coordinating processes across machines that don't share memory. It's optimistic — you try to acquire it, and if you fail, you skip the work. It has a TTL so a crashed holder doesn't block everyone forever. Used here for the cron scheduler.

A **row-level lock** (PostgreSQL `SELECT FOR UPDATE`) is for coordinating concurrent transactions on the same database row. It's pessimistic — the second transaction blocks until the first commits or rolls back. No TTL needed because PostgreSQL releases locks on commit/rollback/disconnect. Used here for workflow step resolution.

### Follow-up: Why not use distributed locks for everything?

Redis locks are approximate — they rely on TTL expiry, which is time-based. If the lock holder is slow but not dead, the TTL expires and another instance grabs the lock, leading to two holders (the "fencing" problem). PostgreSQL row locks are exact — they release only when the transaction ends, guaranteed by ACID.

For workflows, correctness matters (a lost update means steps never trigger). So PostgreSQL `FOR UPDATE` is the right choice. For cron scheduling, occasional double-fire is annoying but not catastrophic, so a Redis lock with TTL is sufficient.

### Q: What happens to the Redis distributed lock if the instance crashes?

The lock key was set with a 25-second TTL. If the instance crashes, the key expires after 25 seconds. The next tick (30 seconds later) on another instance will successfully acquire the lock and take over. During the gap, cron jobs may be delayed by up to one tick interval.

### Q: How does the WebSocket Pub/Sub bridge work?

1. When a job event happens on any instance, `hub.Broadcast(data)` is called
2. `Broadcast` publishes the JSON message to Redis channel `taskqueue:ws-events`
3. Every instance has a background goroutine running `redis.Subscribe("taskqueue:ws-events")`
4. When a message arrives via Pub/Sub, it's forwarded to all locally connected WebSocket clients via `broadcastLocal()`
5. Result: a user connected to Instance A sees events from Instance B, C, etc.

If Redis Pub/Sub is temporarily unavailable, the code falls back to local-only broadcast (degraded but not broken).

### Q: What's still NOT safe for multi-instance?

1. **Metrics** — still per-instance in-memory. You'd need Prometheus or a shared time-series store to aggregate across instances.
2. **No automated Redis recovery** — if Redis restarts, orphaned `queued` jobs in PostgreSQL aren't automatically re-pushed. A recovery sweep goroutine would fix this.
3. **Batch finalization** — `IncrementBatchCompleted` uses atomic SQL (`completed = completed + 1`), but `finalizeBatchIfDone` reads then writes without a transaction. Two instances could both see `completed + failed = total` and both try to finalize. Low probability, no data corruption, but the status update runs twice.
