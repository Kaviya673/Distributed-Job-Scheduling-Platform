/**
 * Worker service. Run multiple instances of this (different processes/machines)
 * pointed at the same DB/API to get horizontal scaling — the atomic claim in
 * jobRepo.claimNextJob() guarantees no two workers ever run the same job.
 */
const db = require('./db');
const jobRepo = require('./jobRepo');
const { randomUUID } = require('crypto');

const CONCURRENCY = Number(process.env.WORKER_CONCURRENCY || 4);
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 1000);
const HEARTBEAT_INTERVAL_MS = 5000;

const workerId = randomUUID();
const hostname = require('os').hostname();
let draining = false;
let activeJobs = 0;

db.prepare('INSERT INTO workers (id, hostname, concurrency) VALUES (?,?,?)').run(workerId, hostname, CONCURRENCY);
console.log(`[worker ${workerId}] started on ${hostname}, concurrency=${CONCURRENCY}`);

// ---------- fake job execution (demo "handlers" registry) ----------
// In a real system this would dispatch to registered task handlers by job.type.
async function executeJob(job) {
  const payload = JSON.parse(job.payload);
  await new Promise(r => setTimeout(r, 200 + Math.random() * 500)); // simulate work

  // Demo failure injection: payload.fail_until_attempt lets you test retries/DLQ end-to-end.
  if (payload.fail_until_attempt && job.attempt_count < payload.fail_until_attempt) {
    throw new Error(`Simulated failure (attempt ${job.attempt_count}/${payload.fail_until_attempt})`);
  }
  return { message: `Executed ${job.type}`, echoedPayload: payload };
}

async function runOneJob(job) {
  activeJobs++;
  const { execution_id } = { execution_id: jobRepo.startExecution(job.id, workerId) };
  jobRepo.log(job.id, execution_id, 'info', `Claimed by worker ${workerId}, starting execution`);
  try {
    const result = await executeJob(job);
    jobRepo.completeExecution(job.id, execution_id, result);
  } catch (err) {
    jobRepo.failExecution(job.id, execution_id, err.message);
  } finally {
    activeJobs--;
  }
}

async function pollLoop() {
  while (!draining) {
    if (activeJobs < CONCURRENCY) {
      const queues = db.prepare('SELECT * FROM queues WHERE is_paused = 0 ORDER BY priority DESC').all();
      let claimedAny = false;
      for (const q of queues) {
        if (activeJobs >= CONCURRENCY) break;
        const job = jobRepo.claimNextJob(q.id, workerId);
        if (job) {
          claimedAny = true;
          runOneJob(job); // fire and forget; concurrency tracked via activeJobs
        }
      }
      if (!claimedAny) await sleep(POLL_INTERVAL_MS);
    } else {
      await sleep(POLL_INTERVAL_MS);
    }
  }
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

function heartbeat() {
  db.prepare('UPDATE workers SET last_heartbeat_at=?, status=? WHERE id=?')
    .run(new Date().toISOString(), draining ? 'draining' : 'online', workerId);
  db.prepare('INSERT INTO worker_heartbeats (id, worker_id, active_job_count) VALUES (?,?,?)')
    .run(randomUUID(), workerId, activeJobs);
}
const heartbeatTimer = setInterval(heartbeat, HEARTBEAT_INTERVAL_MS);

// reaper: reclaim jobs from workers whose heartbeat has gone stale
const reaperTimer = setInterval(() => {
  const n = jobRepo.reapStuckJobs(30000);
  if (n > 0) console.log(`[worker ${workerId}] reaper requeued ${n} stuck job(s)`);
}, 15000);

// ---------- graceful shutdown ----------
async function shutdown(signal) {
  console.log(`[worker ${workerId}] received ${signal}, draining...`);
  draining = true;
  db.prepare(`UPDATE workers SET status='draining' WHERE id=?`).run(workerId);
  clearInterval(heartbeatTimer);
  clearInterval(reaperTimer);

  const start = Date.now();
  while (activeJobs > 0 && Date.now() - start < 30000) {
    console.log(`[worker ${workerId}] waiting on ${activeJobs} active job(s)...`);
    await sleep(500);
  }
  db.prepare(`UPDATE workers SET status='offline' WHERE id=?`).run(workerId);
  console.log(`[worker ${workerId}] shutdown complete`);
  process.exit(0);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

pollLoop();
