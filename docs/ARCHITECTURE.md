# Architecture

```
                         ┌─────────────────────┐
                         │   Web Dashboard      │
                         │ (static HTML/JS,     │
                         │  polls every 4s)     │
                         └──────────┬───────────┘
                                    │ REST (JWT auth)
                                    ▼
                         ┌─────────────────────┐
                         │    API Server        │
                         │ (Express)             │
                         │ - auth / RBAC          │
                         │ - projects/queues CRUD │
                         │ - job submission       │
                         │ - job explorer,        │
                         │   stats, DLQ, health   │
                         └──────────┬───────────┘
                                    │ SQL
                                    ▼
                         ┌─────────────────────┐
                         │     Database         │
                         │ (SQLite demo /        │
                         │  Postgres in prod)     │
                         └──────────┬───────────┘
                                    │ SQL (atomic claim)
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
             ┌────────────┐  ┌────────────┐  ┌────────────┐
             │  Worker 1  │  │  Worker 2  │  │  Worker N  │
             │ poll/claim │  │ poll/claim │  │ poll/claim │
             │ execute    │  │ execute    │  │ execute    │
             │ heartbeat  │  │ heartbeat  │  │ heartbeat  │
             └────────────┘  └────────────┘  └────────────┘

             ┌─────────────────────┐
             │  Scheduler process   │  (cron ticker: promotes recurring
             │  (single instance)   │   scheduled_jobs templates into
             └─────────────────────┘   concrete job rows when due)
```

## Why API and Workers are separate services
The API server owns writes that come from users (creating queues/jobs) and
reads for the dashboard. Workers are a completely independent, horizontally
scalable pool that only talks to the database (in this demo, through the
same process's DB handle for simplicity; in a real deployment each worker
would be its own process/container hitting the API or DB directly). This
separation is what makes the system "distributed": you scale workers up or
down based on queue depth without touching the API tier at all, and a
worker crashing never takes down job submission.

## Job lifecycle
```
queued/scheduled → claimed → running → completed
                                  │
                                  └──(failure)──► scheduled (retry, backoff)
                                                       │
                                                       └──(exhausted)──► dead_letter
```

A separate **reaper** (in `worker.js`, `reapStuckJobs`) reclaims jobs whose
worker's heartbeat has gone stale, requeuing them — this is what prevents a
crashed worker from permanently stranding a job in `claimed`/`running`.

## Concurrency model
- Each **queue** has a `concurrency_limit`: the claim query counts jobs
  currently `claimed`/`running` for that queue and refuses to hand out more.
- Each **worker** has its own local `concurrency` (max simultaneous
  in-process executions), enforced in the poll loop.
- Atomicity of claiming is enforced at the database layer (see
  `docs/DESIGN_DECISIONS.md` for the exact mechanism and the Postgres
  production equivalent using `SELECT ... FOR UPDATE SKIP LOCKED`).

## Observability
- Structured JSON request logs (method/path/status/latency) on every API call.
- `job_logs` gives per-attempt, timestamped execution history.
- `/api/health/summary` and per-queue `/stats` endpoints back the dashboard's
  throughput and health widgets.
