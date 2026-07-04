const db = require('./db');
const { randomUUID } = require('crypto');
const { computeDelayMs, shouldRetry } = require('./retryPolicies');

function now() { return new Date().toISOString(); }

function createJob({ queue_id, type, payload, priority = 0, run_at, cron_expr = null,
                      parent_job_id = null, batch_id = null, idempotency_key = null,
                      retry_policy_id = null, max_attempts = 3 }) {
  // Idempotency: if a job with this key already exists and isn't dead, return it instead of duplicating.
  if (idempotency_key) {
    const existing = db.prepare(
      `SELECT * FROM jobs WHERE idempotency_key = ? AND status NOT IN ('failed','dead_letter','cancelled') LIMIT 1`
    ).get(idempotency_key);
    if (existing) return existing;
  }

  const id = randomUUID();
  const effectiveRunAt = run_at || now();
  const status = new Date(effectiveRunAt) > new Date() ? 'scheduled' : 'queued';

  db.prepare(`
    INSERT INTO jobs (id, queue_id, type, payload, status, priority, run_at, cron_expr,
                       parent_job_id, batch_id, idempotency_key, retry_policy_id, max_attempts)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(id, queue_id, type, JSON.stringify(payload), status, priority, effectiveRunAt,
         cron_expr, parent_job_id, batch_id, idempotency_key, retry_policy_id, max_attempts);

  return db.prepare('SELECT * FROM jobs WHERE id = ?').get(id);
}

/**
 * ATOMIC JOB CLAIM — the core reliability primitive of the whole system.
 *
 * Guarantees: two workers calling this concurrently for the same queue
 * NEVER receive the same job. Also enforces the queue's concurrency_limit
 * (no more than N jobs 'claimed' or 'running' at once for that queue), and
 * flips scheduled -> queued -> claimed jobs whose run_at has arrived.
 *
 * SQLite has no row-level locking or SKIP LOCKED, so we serialize this
 * critical section with an immediate write transaction (BEGIN IMMEDIATE),
 * which forces exclusive access for the duration of the claim. This gives
 * the same correctness guarantee (no double-claim) as Postgres, just with
 * coarser (whole-DB) locking instead of row-level locking.
 *
 * ---- PRODUCTION (PostgreSQL) EQUIVALENT ----
 *   UPDATE jobs SET status='claimed', claimed_by=$worker, claimed_at=now()
 *   WHERE id = (
 *     SELECT id FROM jobs
 *     WHERE queue_id = $queue AND status IN ('queued','scheduled') AND run_at <= now()
 *     ORDER BY priority DESC, run_at ASC
 *     FOR UPDATE SKIP LOCKED
 *     LIMIT 1
 *   )
 *   RETURNING *;
 * This lets many workers hit many rows concurrently with row-level locks
 * instead of serializing the whole table, which is why Postgres is the
 * recommended production backend (see docs/DESIGN_DECISIONS.md).
 */
function claimNextJob(queueId, workerId) {
  db.exec('BEGIN IMMEDIATE');
  try {
    const queue = db.prepare('SELECT * FROM queues WHERE id = ?').get(queueId);
    if (!queue || queue.is_paused) { db.exec('COMMIT'); return null; }

    const runningCount = db.prepare(
      `SELECT COUNT(*) as c FROM jobs WHERE queue_id = ? AND status IN ('claimed','running')`
    ).get(queueId).c;
    if (runningCount >= queue.concurrency_limit) { db.exec('COMMIT'); return null; }

    const nowIso = now();
    // promote due scheduled jobs
    db.prepare(
      `UPDATE jobs SET status = 'queued' WHERE queue_id = ? AND status = 'scheduled' AND run_at <= ?`
    ).run(queueId, nowIso);

    const candidate = db.prepare(
      `SELECT * FROM jobs WHERE queue_id = ? AND status = 'queued' AND run_at <= ?
       ORDER BY priority DESC, run_at ASC LIMIT 1`
    ).get(queueId, nowIso);

    if (!candidate) { db.exec('COMMIT'); return null; }

    db.prepare(
      `UPDATE jobs SET status='claimed', claimed_by=?, claimed_at=?, updated_at=? WHERE id=?`
    ).run(workerId, nowIso, nowIso, candidate.id);

    db.exec('COMMIT');
    return db.prepare('SELECT * FROM jobs WHERE id = ?').get(candidate.id);
  } catch (err) {
    db.exec('ROLLBACK');
    throw err;
  }
}

function startExecution(jobId, workerId) {
  const job = db.prepare('SELECT * FROM jobs WHERE id = ?').get(jobId);
  const attempt = job.attempt_count + 1;
  const execId = randomUUID();
  db.prepare(`
    INSERT INTO job_executions (id, job_id, worker_id, attempt_number, status, started_at)
    VALUES (?, ?, ?, ?, 'running', ?)
  `).run(execId, jobId, workerId, attempt, now());
  db.prepare(`UPDATE jobs SET status='running', attempt_count=?, updated_at=? WHERE id=?`)
    .run(attempt, now(), jobId);
  return execId;
}

function log(jobId, execId, level, message) {
  db.prepare(`INSERT INTO job_logs (id, job_id, execution_id, level, message) VALUES (?,?,?,?,?)`)
    .run(randomUUID(), jobId, execId, level, message);
}

function completeExecution(jobId, execId, result) {
  const t = now();
  const exec = db.prepare('SELECT * FROM job_executions WHERE id = ?').get(execId);
  const duration = new Date(t) - new Date(exec.started_at);
  db.prepare(`UPDATE job_executions SET status='completed', finished_at=?, duration_ms=?, result=? WHERE id=?`)
    .run(t, duration, JSON.stringify(result ?? null), execId);
  db.prepare(`UPDATE jobs SET status='completed', updated_at=? WHERE id=?`).run(t, jobId);
  log(jobId, execId, 'info', 'Job completed successfully');
}

/**
 * Failure path: apply retry policy, either reschedule with backoff or move to DLQ.
 */
function failExecution(jobId, execId, errorMessage) {
  const t = now();
  const job = db.prepare('SELECT * FROM jobs WHERE id = ?').get(jobId);
  const exec = db.prepare('SELECT * FROM job_executions WHERE id = ?').get(execId);
  const duration = new Date(t) - new Date(exec.started_at);
  db.prepare(`UPDATE job_executions SET status='failed', finished_at=?, duration_ms=?, error_message=? WHERE id=?`)
    .run(t, duration, errorMessage, execId);
  log(jobId, execId, 'error', `Attempt ${job.attempt_count} failed: ${errorMessage}`);

  const policy = job.retry_policy_id
    ? db.prepare('SELECT * FROM retry_policies WHERE id = ?').get(job.retry_policy_id)
    : { strategy: 'fixed', base_delay_ms: 5000, max_retries: job.max_attempts, max_delay_ms: 300000 };

  if (shouldRetry(policy, job.attempt_count)) {
    const delay = computeDelayMs(policy, job.attempt_count);
    const nextRunAt = new Date(Date.now() + delay).toISOString();
    db.prepare(`UPDATE jobs SET status='scheduled', run_at=?, claimed_by=NULL, claimed_at=NULL, updated_at=? WHERE id=?`)
      .run(nextRunAt, t, jobId);
    log(jobId, execId, 'info', `Retry scheduled in ${delay}ms (attempt ${job.attempt_count + 1})`);
  } else {
    db.prepare(`UPDATE jobs SET status='dead_letter', updated_at=? WHERE id=?`).run(t, jobId);
    db.prepare(`
      INSERT INTO dead_letter_jobs (id, original_job_id, queue_id, payload_snapshot, final_error, attempt_count)
      VALUES (?, ?, ?, ?, ?, ?)
    `).run(randomUUID(), jobId, job.queue_id, job.payload, errorMessage, job.attempt_count);
    log(jobId, execId, 'error', 'Max retries exhausted — moved to Dead Letter Queue');
  }
}

/** Reaper: requeue jobs stuck 'claimed'/'running' whose worker missed heartbeats. */
function reapStuckJobs(staleMs = 30000) {
  const cutoff = new Date(Date.now() - staleMs).toISOString();
  const stuckWorkerIds = db.prepare(
    `SELECT id FROM workers WHERE last_heartbeat_at < ? AND status != 'offline'`
  ).all(cutoff).map(w => w.id);

  if (stuckWorkerIds.length === 0) return 0;
  const placeholders = stuckWorkerIds.map(() => '?').join(',');
  const stuckJobs = db.prepare(
    `SELECT * FROM jobs WHERE status IN ('claimed','running') AND claimed_by IN (${placeholders})`
  ).all(...stuckWorkerIds);

  for (const job of stuckJobs) {
    db.prepare(`UPDATE jobs SET status='queued', claimed_by=NULL, claimed_at=NULL, updated_at=? WHERE id=?`)
      .run(now(), job.id);
    log(job.id, null, 'warn', 'Requeued by reaper: worker heartbeat lost');
  }
  db.prepare(`UPDATE workers SET status='offline' WHERE id IN (${placeholders})`).run(...stuckWorkerIds);
  return stuckJobs.length;
}

function retryDeadLetterJob(dlqId) {
  const dlq = db.prepare('SELECT * FROM dead_letter_jobs WHERE id = ?').get(dlqId);
  if (!dlq) return null;
  const t = now();
  db.prepare(`UPDATE jobs SET status='queued', attempt_count=0, claimed_by=NULL, claimed_at=NULL, updated_at=? WHERE id=?`)
    .run(t, dlq.original_job_id);
  db.prepare(`UPDATE dead_letter_jobs SET reprocessed=1 WHERE id=?`).run(dlqId);
  return db.prepare('SELECT * FROM jobs WHERE id = ?').get(dlq.original_job_id);
}

module.exports = {
  createJob, claimNextJob, startExecution, completeExecution, failExecution,
  log, reapStuckJobs, retryDeadLetterJob,
};
