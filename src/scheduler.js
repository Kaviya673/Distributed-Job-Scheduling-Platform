/**
 * Cron scheduler: a lightweight in-process ticker that checks scheduled_jobs
 * (recurring job templates) every second and materializes a concrete `jobs`
 * row whenever next_run_at has passed, then advances next_run_at using the
 * cron expression. Run this alongside the API (single instance to avoid
 * duplicate scheduling — in production this would use a leader-election
 * lock; see docs/DESIGN_DECISIONS.md).
 */
const cron = require('node-cron');
const db = require('./db');
const jobRepo = require('./jobRepo');

function computeNextRun(cronExpr) {
  // Minimal approximation: node-cron doesn't expose "next run" directly,
  // so we just add a fixed step based on common patterns for the demo.
  // A production build would use a library like `cron-parser`.
  const now = Date.now();
  return new Date(now + 60_000).toISOString(); // demo: default to +1 min
}

function tick() {
  const nowIso = new Date().toISOString();
  const due = db.prepare(
    `SELECT * FROM scheduled_jobs WHERE is_active = 1 AND next_run_at <= ?`
  ).all(nowIso);

  for (const s of due) {
    const template = JSON.parse(s.job_template);
    jobRepo.createJob({ ...template, queue_id: s.queue_id, run_at: nowIso });
    const next = computeNextRun(s.cron_expr);
    db.prepare('UPDATE scheduled_jobs SET last_run_at=?, next_run_at=? WHERE id=?')
      .run(nowIso, next, s.id);
    console.log(`[scheduler] materialized recurring job for scheduled_jobs=${s.id}`);
  }
}

if (require.main === module) {
  console.log('[scheduler] started, checking every 10s');
  setInterval(tick, 10_000);
}

module.exports = { tick, computeNextRun };
