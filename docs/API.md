# API Documentation

Base URL: `http://localhost:4000/api`
Auth: `Authorization: Bearer <jwt>` on every route except `/auth/register` and `/auth/login`.
All error responses: `{ "error": "message" }` with an appropriate HTTP status (400/401/403/404/409/500).

## Auth
| Method | Path | Body | Notes |
|---|---|---|---|
| POST | `/auth/register` | `{ email, password, orgName? }` | Creates user + org, user becomes org admin |
| POST | `/auth/login` | `{ email, password }` | Returns `{ token }` |

## Projects & Queues
| Method | Path | Body / Query | Notes |
|---|---|---|---|
| POST | `/projects` | `{ org_id, name }` | |
| GET | `/projects` | `?org_id=` | |
| POST | `/queues` | `{ project_id, name, priority?, concurrency_limit?, retry_policy_id? }` | |
| GET | `/queues` | `?project_id=` | |
| PATCH | `/queues/:id` | `{ is_paused?, concurrency_limit?, priority? }` | Pause/resume, live-tune concurrency |
| GET | `/queues/:id/stats` | | Status counts, completed-last-hour, avg duration |

## Retry Policies
| Method | Path | Body |
|---|---|---|
| POST | `/retry-policies` | `{ name, strategy: fixed|linear|exponential, base_delay_ms, max_retries, max_delay_ms }` |
| GET | `/retry-policies` | |

## Jobs
| Method | Path | Body / Query | Notes |
|---|---|---|---|
| POST | `/jobs` | `{ queue_id, type, payload, priority?, run_at?, cron_expr?, idempotency_key?, retry_policy_id?, max_attempts? }` | Immediate (`run_at` omitted), delayed (`run_at` in future), or recurring template (`cron_expr`) |
| POST | `/jobs/batch` | `{ queue_id, jobs: [...] }` | Creates N jobs sharing one `batch_id` |
| GET | `/jobs` | `?queue_id=&status=&type=&page=&limit=` | Paginated job explorer. Returns `{ data, page, limit, total, total_pages }` |
| GET | `/jobs/:id` | | Job + full execution history + logs |
| POST | `/jobs/:id/cancel` | | Only if still `queued`/`scheduled` |

## Worker-facing (called by the worker process, not the dashboard)
| Method | Path | Body | Notes |
|---|---|---|---|
| POST | `/workers/register` | `{ hostname, concurrency }` | |
| POST | `/workers/:id/heartbeat` | `{ active_job_count }` | |
| POST | `/workers/:id/drain` | | Marks worker draining (graceful shutdown) |
| GET | `/workers` | | List all workers + status |
| POST | `/queues/:id/claim` | `{ worker_id }` | **Atomic claim** — returns `{ job: null }` if nothing available |
| POST | `/jobs/:id/start` | `{ worker_id }` | Creates execution record, returns `execution_id` |
| POST | `/jobs/:id/complete` | `{ execution_id, result }` | |
| POST | `/jobs/:id/fail` | `{ execution_id, error }` | Applies retry policy or moves to DLQ |

## Dead Letter Queue
| Method | Path | Query |
|---|---|---|
| GET | `/dead-letter` | `?queue_id=` |
| POST | `/dead-letter/:id/retry` | Requeues the original job with `attempt_count` reset |

## System Health
| Method | Path |
|---|---|
| GET | `/health/summary` | Jobs by status, online worker count, DLQ count |

## Example: create a delayed job with exponential backoff
```bash
curl -X POST localhost:4000/api/jobs \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{
    "queue_id": "...", "type": "send_email",
    "payload": {"to": "user@example.com"},
    "run_at": "2026-07-05T09:00:00Z",
    "retry_policy_id": "...", "max_attempts": 5
  }'
```
