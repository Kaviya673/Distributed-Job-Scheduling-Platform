# Entity-Relationship Diagram

```mermaid
erDiagram
    USERS ||--o{ ORG_MEMBERS : has
    ORGANIZATIONS ||--o{ ORG_MEMBERS : has
    ORGANIZATIONS ||--o{ PROJECTS : owns
    PROJECTS ||--o{ QUEUES : owns
    RETRY_POLICIES ||--o{ QUEUES : "default for"
    RETRY_POLICIES ||--o{ JOBS : "assigned to"
    QUEUES ||--o{ JOBS : contains
    QUEUES ||--o{ SCHEDULED_JOBS : templates
    JOBS ||--o{ JOB_EXECUTIONS : "attempted via"
    JOBS ||--o{ JOB_LOGS : "logged in"
    JOBS ||--o{ DEAD_LETTER_JOBS : "escalates to"
    JOBS ||--o{ JOBS : "parent of (workflow deps)"
    WORKERS ||--o{ JOB_EXECUTIONS : executes
    WORKERS ||--o{ WORKER_HEARTBEATS : emits
    JOB_EXECUTIONS ||--o{ JOB_LOGS : "logged in"

    USERS {
        text id PK
        text email UK
        text password_hash
    }
    ORGANIZATIONS {
        text id PK
        text name
    }
    ORG_MEMBERS {
        text org_id FK
        text user_id FK
        text role "admin/member/viewer"
    }
    PROJECTS {
        text id PK
        text org_id FK
        text name
    }
    RETRY_POLICIES {
        text id PK
        text strategy "fixed/linear/exponential"
        int base_delay_ms
        int max_retries
        int max_delay_ms
    }
    QUEUES {
        text id PK
        text project_id FK
        text name
        int priority
        int concurrency_limit
        text retry_policy_id FK
        bool is_paused
    }
    JOBS {
        text id PK
        text queue_id FK
        text type
        text payload "JSON"
        text status
        int priority
        text run_at
        text cron_expr
        text parent_job_id FK "self-ref, workflow deps"
        text batch_id
        text idempotency_key
        text retry_policy_id FK
        int attempt_count
        int max_attempts
        text claimed_by
    }
    SCHEDULED_JOBS {
        text id PK
        text queue_id FK
        text job_template "JSON"
        text cron_expr
        text next_run_at
    }
    WORKERS {
        text id PK
        text hostname
        text status
        int concurrency
        text last_heartbeat_at
    }
    WORKER_HEARTBEATS {
        text id PK
        text worker_id FK
        int active_job_count
        text timestamp
    }
    JOB_EXECUTIONS {
        text id PK
        text job_id FK
        text worker_id FK
        int attempt_number
        text status
        int duration_ms
        text error_message
        text result "JSON"
    }
    JOB_LOGS {
        text id PK
        text job_id FK
        text execution_id FK
        text level
        text message
    }
    DEAD_LETTER_JOBS {
        text id PK
        text original_job_id FK
        text queue_id FK
        text payload_snapshot
        text final_error
        int attempt_count
        bool reprocessed
    }
```

## Design rationale

**Primary keys**: UUIDs (`TEXT`) everywhere instead of auto-increment ints.
This matters for a distributed system — IDs can be generated client-side or
by any worker without a round-trip to get a sequence value, and they don't
leak row-count information.

**Jobs vs. Job Executions — why they're separate tables**: A `job` is the
logical unit of work ("send this email"); a `job_execution` is one attempt
at it. Splitting them out means retry history is a genuine append-only log
(one row per attempt, with its own `started_at`/`duration_ms`/`error_message`)
rather than overwriting a single "last error" column on the job — this is
what lets the dashboard show a full retry timeline per job.

**Scheduled Jobs vs. Jobs**: `scheduled_jobs` holds cron *templates*
(the recurring definition); each firing produces a concrete row in `jobs`.
Conflating these would make it impossible to tell "the recurring
definition" apart from "this Tuesday's instance of it," and would break
per-instance retry/DLQ tracking.

**Cascading behavior**:
- `organizations → projects → queues → jobs`: `ON DELETE CASCADE`. Deleting
  a project should not leave orphaned queues/jobs; in a real product this
  would likely be a soft-delete (`deleted_at` column) instead, to preserve
  audit history — flagged here as a trade-off made for demo simplicity.
- `jobs → job_executions, job_logs, dead_letter_jobs`: `ON DELETE CASCADE`
  (these are subordinate records with no independent meaning).
- `workers → job_executions`: `ON DELETE SET NULL` — a job's execution
  history should survive even if the worker record is later pruned.
- `retry_policies → queues/jobs`: `ON DELETE SET NULL` — deleting a retry
  policy shouldn't cascade-delete the jobs using it; they just fall back to
  a default policy.

**Indexes** (the ones that matter for performance at scale):
- `idx_jobs_claim (queue_id, status, run_at, priority)` — this is the index
  the atomic claim query scans; without it, claiming degrades to a full
  table scan as job volume grows.
- `idx_jobs_idempotency`, `idx_jobs_batch`, `idx_jobs_parent` — support
  idempotent submission and workflow/batch lookups without scanning `jobs`.
- `idx_executions_job`, `idx_logs_job` — the job detail view (executions +
  logs for one job) is a hot read path in the dashboard.

**Normalization**: schema is in 3NF — retry policy parameters live once in
`retry_policies` and are referenced by FK rather than duplicated onto every
job/queue row. The one deliberate denormalization is `dead_letter_jobs.
payload_snapshot`: it stores a copy of the payload at time of failure so the
DLQ entry remains inspectable/auditable even if the original job row is
later purged.

**JSON columns** (`payload`, `result`, `job_template`): job payloads are
inherently variable-shape (different job `type`s need different fields), so
these are stored as JSON text rather than modeled relationally — a deliberate
trade-off of schema flexibility over query-ability on payload contents,
acceptable because nothing filters or joins on payload fields.
