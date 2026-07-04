const db = require('./db');
const { register } = require('./auth');
const jobRepo = require('./jobRepo');
const { randomUUID } = require('crypto');

console.log('Seeding demo data...');

let userId, orgId;
try {
  ({ userId, orgId } = register('demo@example.com', 'password123', 'Demo Org'));
} catch {
  const u = db.prepare('SELECT id FROM users WHERE email=?').get('demo@example.com');
  const m = db.prepare('SELECT org_id FROM org_members WHERE user_id=?').get(u.id);
  userId = u.id; orgId = m.org_id;
}

const projectId = randomUUID();
db.prepare('INSERT OR IGNORE INTO projects (id, org_id, name) VALUES (?,?,?)').run(projectId, orgId, 'Demo Project');

const expBackoffId = randomUUID();
db.prepare(`INSERT INTO retry_policies (id,name,strategy,base_delay_ms,max_retries,max_delay_ms) VALUES (?,?,?,?,?,?)`)
  .run(expBackoffId, 'Exponential 3x', 'exponential', 1000, 3, 30000);

const linearId = randomUUID();
db.prepare(`INSERT INTO retry_policies (id,name,strategy,base_delay_ms,max_retries,max_delay_ms) VALUES (?,?,?,?,?,?)`)
  .run(linearId, 'Linear 5x', 'linear', 2000, 5, 60000);

const emailQueueId = randomUUID();
db.prepare(`INSERT INTO queues (id, project_id, name, priority, concurrency_limit, retry_policy_id) VALUES (?,?,?,?,?,?)`)
  .run(emailQueueId, projectId, 'emails', 5, 3, expBackoffId);

const reportsQueueId = randomUUID();
db.prepare(`INSERT INTO queues (id, project_id, name, priority, concurrency_limit, retry_policy_id) VALUES (?,?,?,?,?,?)`)
  .run(reportsQueueId, projectId, 'reports', 1, 2, linearId);

// sample jobs: immediate, delayed, and one designed to fail then land in DLQ
jobRepo.createJob({ queue_id: emailQueueId, type: 'send_email', payload: { to: 'a@x.com' }, retry_policy_id: expBackoffId, max_attempts: 3 });
jobRepo.createJob({ queue_id: emailQueueId, type: 'send_email', payload: { to: 'b@x.com' }, retry_policy_id: expBackoffId, max_attempts: 3 });
jobRepo.createJob({
  queue_id: emailQueueId, type: 'send_email',
  payload: { to: 'flaky@x.com', fail_until_attempt: 99 }, // never succeeds -> demonstrates DLQ
  retry_policy_id: expBackoffId, max_attempts: 3,
});
jobRepo.createJob({
  queue_id: reportsQueueId, type: 'generate_report', payload: { report: 'weekly' },
  run_at: new Date(Date.now() + 15000).toISOString(), retry_policy_id: linearId,
});

console.log('Seed complete.');
console.log(`Login: demo@example.com / password123`);
console.log(`org_id=${orgId} project_id=${projectId}`);
console.log(`queues: emails=${emailQueueId} reports=${reportsQueueId}`);
