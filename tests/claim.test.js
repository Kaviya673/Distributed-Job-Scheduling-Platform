process.env.DB_PATH = ':memory:';
const { randomUUID } = require('crypto');
const db = require('../src/db');
const jobRepo = require('../src/jobRepo');

function makeQueueWithJobs(n, concurrencyLimit = 100) {
  const projectId = randomUUID();
  const orgId = randomUUID();
  db.prepare('INSERT INTO organizations (id, name) VALUES (?,?)').run(orgId, 'org');
  db.prepare('INSERT INTO projects (id, org_id, name) VALUES (?,?,?)').run(projectId, orgId, 'proj');
  const queueId = randomUUID();
  db.prepare('INSERT INTO queues (id, project_id, name, concurrency_limit) VALUES (?,?,?,?)')
    .run(queueId, projectId, 'q', concurrencyLimit);
  for (let i = 0; i < n; i++) {
    jobRepo.createJob({ queue_id: queueId, type: 'noop', payload: {} });
  }
  return queueId;
}

test('concurrent claims never return the same job to two workers', () => {
  const queueId = makeQueueWithJobs(20);
  const claimedIds = new Set();
  let duplicates = 0;

  // Simulate 5 "workers" each attempting to claim repeatedly (synchronous
  // since node:sqlite is sync, but this still exercises the exact same
  // locking path a real concurrent scenario would hit).
  const workers = ['w1', 'w2', 'w3', 'w4', 'w5'];
  let claimedTotal = 0;
  for (let round = 0; round < 10; round++) {
    for (const w of workers) {
      const job = jobRepo.claimNextJob(queueId, w);
      if (job) {
        if (claimedIds.has(job.id)) duplicates++;
        claimedIds.add(job.id);
        claimedTotal++;
      }
    }
  }

  expect(duplicates).toBe(0);
  expect(claimedIds.size).toBe(20); // all 20 jobs claimed exactly once
  const remaining = db.prepare(`SELECT COUNT(*) c FROM jobs WHERE queue_id=? AND status='queued'`).get(queueId).c;
  expect(remaining).toBe(0);
});

test('concurrency_limit is respected: claim returns null once the limit is reached', () => {
  const queueId = makeQueueWithJobs(10, 3); // limit of 3
  const claimed = [];
  for (let i = 0; i < 10; i++) {
    const job = jobRepo.claimNextJob(queueId, 'w1');
    if (job) claimed.push(job);
  }
  // only 3 should ever be claimable since none have been marked completed
  expect(claimed.length).toBe(3);
  const fourth = jobRepo.claimNextJob(queueId, 'w1');
  expect(fourth).toBeNull();
});

test('paused queue never yields a job', () => {
  const queueId = makeQueueWithJobs(5);
  db.prepare('UPDATE queues SET is_paused = 1 WHERE id = ?').run(queueId);
  expect(jobRepo.claimNextJob(queueId, 'w1')).toBeNull();
});

test('idempotency_key prevents duplicate job creation', () => {
  const queueId = makeQueueWithJobs(0);
  const j1 = jobRepo.createJob({ queue_id: queueId, type: 'send_email', payload: {}, idempotency_key: 'key-123' });
  const j2 = jobRepo.createJob({ queue_id: queueId, type: 'send_email', payload: {}, idempotency_key: 'key-123' });
  expect(j1.id).toBe(j2.id);
});
