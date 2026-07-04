/**
 * Database layer using Node's built-in node:sqlite (experimental, Node 22+).
 *
 * NOTE ON PRODUCTION MIGRATION (see docs/DESIGN_DECISIONS.md):
 * This schema is written in SQLite for zero-setup local/demo use, but every
 * table and index here maps 1:1 onto PostgreSQL. The one piece of logic that
 * would change in Postgres is the atomic claim query in jobRepo.claimNextJob():
 * SQLite lacks `SELECT ... FOR UPDATE SKIP LOCKED`, so we use an immediate
 * (write-locking) transaction to get equivalent atomicity for a single-writer
 * demo. The Postgres version of that query is included as a comment there.
 */
const { DatabaseSync } = require('node:sqlite');
const path = require('path');

const DB_PATH = process.env.DB_PATH || path.join(__dirname, '..', 'data.sqlite');
const db = new DatabaseSync(DB_PATH);

db.exec('PRAGMA journal_mode = WAL;');
db.exec('PRAGMA foreign_keys = ON;');

db.exec(`
-- ========== USERS & ORGS (auth + multi-tenancy) ==========
CREATE TABLE IF NOT EXISTS users (
  id TEXT PRIMARY KEY,
  email TEXT UNIQUE NOT NULL,
  password_hash TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS organizations (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- many-to-many users <-> orgs, with RBAC role
CREATE TABLE IF NOT EXISTS org_members (
  org_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  role TEXT NOT NULL DEFAULT 'member' CHECK(role IN ('admin','member','viewer')),
  PRIMARY KEY (org_id, user_id)
);

-- ========== PROJECTS & QUEUES ==========
CREATE TABLE IF NOT EXISTS projects (
  id TEXT PRIMARY KEY,
  org_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_projects_org ON projects(org_id);

CREATE TABLE IF NOT EXISTS retry_policies (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  strategy TEXT NOT NULL CHECK(strategy IN ('fixed','linear','exponential')),
  base_delay_ms INTEGER NOT NULL DEFAULT 1000,
  max_retries INTEGER NOT NULL DEFAULT 3,
  max_delay_ms INTEGER NOT NULL DEFAULT 300000
);

CREATE TABLE IF NOT EXISTS queues (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 0,          -- higher = claimed first
  concurrency_limit INTEGER NOT NULL DEFAULT 5, -- max jobs running at once for this queue
  retry_policy_id TEXT REFERENCES retry_policies(id) ON DELETE SET NULL,
  is_paused INTEGER NOT NULL DEFAULT 0,         -- boolean 0/1
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(project_id, name)
);
CREATE INDEX IF NOT EXISTS idx_queues_project ON queues(project_id);

-- ========== JOBS (logical unit of work) ==========
CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  type TEXT NOT NULL,                     -- e.g. "send_email", "generate_report"
  payload TEXT NOT NULL,                  -- JSON blob
  status TEXT NOT NULL DEFAULT 'queued'
    CHECK(status IN ('queued','scheduled','claimed','running','completed','failed','dead_letter','cancelled')),
  priority INTEGER NOT NULL DEFAULT 0,
  run_at TEXT NOT NULL DEFAULT (datetime('now')), -- for delayed/scheduled jobs
  cron_expr TEXT,                         -- non-null => recurring job template
  parent_job_id TEXT REFERENCES jobs(id) ON DELETE SET NULL, -- batch/workflow dependency
  batch_id TEXT,                          -- groups jobs created together
  idempotency_key TEXT,                   -- dedupe key for safe re-submission
  retry_policy_id TEXT REFERENCES retry_policies(id) ON DELETE SET NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  claimed_by TEXT,                        -- worker id
  claimed_at TEXT,
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
-- The single most important index in the system: this is what the claim
-- query scans. Composite + partial-style ordering keeps claiming O(log n).
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(queue_id, status, run_at, priority);
CREATE INDEX IF NOT EXISTS idx_jobs_idempotency ON jobs(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_jobs_batch ON jobs(batch_id);
CREATE INDEX IF NOT EXISTS idx_jobs_parent ON jobs(parent_job_id);

-- ========== SCHEDULED JOBS (cron templates, distinct from job instances) ==========
CREATE TABLE IF NOT EXISTS scheduled_jobs (
  id TEXT PRIMARY KEY,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  job_template TEXT NOT NULL,  -- JSON: {type, payload, max_attempts, retry_policy_id}
  cron_expr TEXT NOT NULL,
  is_active INTEGER NOT NULL DEFAULT 1,
  next_run_at TEXT NOT NULL,
  last_run_at TEXT,
  created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_scheduled_next_run ON scheduled_jobs(is_active, next_run_at);

-- ========== WORKERS & HEARTBEATS ==========
CREATE TABLE IF NOT EXISTS workers (
  id TEXT PRIMARY KEY,
  hostname TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'online' CHECK(status IN ('online','draining','offline')),
  concurrency INTEGER NOT NULL DEFAULT 4,
  last_heartbeat_at TEXT NOT NULL DEFAULT (datetime('now')),
  started_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS worker_heartbeats (
  id TEXT PRIMARY KEY,
  worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
  active_job_count INTEGER NOT NULL DEFAULT 0,
  timestamp TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_heartbeats_worker ON worker_heartbeats(worker_id, timestamp);

-- ========== JOB EXECUTIONS (one row per attempt = retry history) ==========
CREATE TABLE IF NOT EXISTS job_executions (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  worker_id TEXT REFERENCES workers(id) ON DELETE SET NULL,
  attempt_number INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('running','completed','failed')),
  started_at TEXT NOT NULL DEFAULT (datetime('now')),
  finished_at TEXT,
  duration_ms INTEGER,
  error_message TEXT,
  result TEXT -- JSON
);
CREATE INDEX IF NOT EXISTS idx_executions_job ON job_executions(job_id);
CREATE INDEX IF NOT EXISTS idx_executions_worker ON job_executions(worker_id);

-- ========== JOB LOGS (structured, append-only) ==========
CREATE TABLE IF NOT EXISTS job_logs (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  execution_id TEXT REFERENCES job_executions(id) ON DELETE CASCADE,
  level TEXT NOT NULL DEFAULT 'info' CHECK(level IN ('debug','info','warn','error')),
  message TEXT NOT NULL,
  timestamp TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_logs_job ON job_logs(job_id, timestamp);

-- ========== DEAD LETTER QUEUE ==========
CREATE TABLE IF NOT EXISTS dead_letter_jobs (
  id TEXT PRIMARY KEY,
  original_job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  payload_snapshot TEXT NOT NULL,
  final_error TEXT,
  attempt_count INTEGER NOT NULL,
  failed_at TEXT NOT NULL DEFAULT (datetime('now')),
  reprocessed INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_dlq_queue ON dead_letter_jobs(queue_id);
`);

module.exports = db;
