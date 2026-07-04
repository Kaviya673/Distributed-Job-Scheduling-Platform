const express = require('express');
const cors = require('cors');
const { randomUUID } = require('crypto');
const db = require('./db');
const { register, login, authMiddleware } = require('./auth');
const jobRepo = require('./jobRepo');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(require('path').join(__dirname, '..', 'public')));

// ---------- structured error handling ----------
function asyncHandler(fn) {
  return (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);
}
function validate(condition, message) {
  if (!condition) throw Object.assign(new Error(message), { status: 400 });
}

// ---------- request logging (simple structured logger) ----------
app.use((req, res, next) => {
  const start = Date.now();
  res.on('finish', () => {
    console.log(JSON.stringify({
      ts: new Date().toISOString(), method: req.method, path: req.path,
      status: res.statusCode, ms: Date.now() - start,
    }));
  });
  next();
});

// ================= AUTH =================
app.post('/api/auth/register', asyncHandler(async (req, res) => {
  const { email, password, orgName } = req.body;
  validate(email && password, 'email and password are required');
  const result = register(email, password, orgName);
  res.status(201).json(result);
}));

app.post('/api/auth/login', asyncHandler(async (req, res) => {
  const { email, password } = req.body;
  validate(email && password, 'email and password are required');
  const token = login(email, password);
  res.json({ token });
}));

app.use('/api', authMiddleware); // everything below requires auth

// ================= PROJECTS =================
app.post('/api/projects', asyncHandler(async (req, res) => {
  const { org_id, name } = req.body;
  validate(org_id && name, 'org_id and name are required');
  const id = randomUUID();
  db.prepare('INSERT INTO projects (id, org_id, name) VALUES (?,?,?)').run(id, org_id, name);
  res.status(201).json(db.prepare('SELECT * FROM projects WHERE id=?').get(id));
}));

app.get('/api/projects', asyncHandler(async (req, res) => {
  const { org_id } = req.query;
  const rows = org_id
    ? db.prepare('SELECT * FROM projects WHERE org_id = ? ORDER BY created_at DESC').all(org_id)
    : db.prepare('SELECT * FROM projects ORDER BY created_at DESC').all();
  res.json(rows);
}));

// ================= RETRY POLICIES =================
app.post('/api/retry-policies', asyncHandler(async (req, res) => {
  const { name, strategy, base_delay_ms, max_retries, max_delay_ms } = req.body;
  validate(['fixed', 'linear', 'exponential'].includes(strategy), 'invalid strategy');
  const id = randomUUID();
  db.prepare(`INSERT INTO retry_policies (id,name,strategy,base_delay_ms,max_retries,max_delay_ms)
              VALUES (?,?,?,?,?,?)`)
    .run(id, name, strategy, base_delay_ms ?? 1000, max_retries ?? 3, max_delay_ms ?? 300000);
  res.status(201).json(db.prepare('SELECT * FROM retry_policies WHERE id=?').get(id));
}));
app.get('/api/retry-policies', asyncHandler(async (req, res) => {
  res.json(db.prepare('SELECT * FROM retry_policies').all());
}));

// ================= QUEUES =================
app.post('/api/queues', asyncHandler(async (req, res) => {
  const { project_id, name, priority, concurrency_limit, retry_policy_id } = req.body;
  validate(project_id && name, 'project_id and name are required');
  const id = randomUUID();
  db.prepare(`INSERT INTO queues (id, project_id, name, priority, concurrency_limit, retry_policy_id)
              VALUES (?,?,?,?,?,?)`)
    .run(id, project_id, name, priority ?? 0, concurrency_limit ?? 5, retry_policy_id ?? null);
  res.status(201).json(db.prepare('SELECT * FROM queues WHERE id=?').get(id));
}));

app.get('/api/queues', asyncHandler(async (req, res) => {
  const { project_id } = req.query;
  const rows = project_id
    ? db.prepare('SELECT * FROM queues WHERE project_id = ?').all(project_id)
    : db.prepare('SELECT * FROM queues').all();
  res.json(rows);
}));

app.patch('/api/queues/:id', asyncHandler(async (req, res) => {
  const { is_paused, concurrency_limit, priority } = req.body;
  const q = db.prepare('SELECT * FROM queues WHERE id=?').get(req.params.id);
  validate(q, 'queue not found');
  db.prepare(`UPDATE queues SET is_paused = COALESCE(?, is_paused),
              concurrency_limit = COALESCE(?, concurrency_limit),
              priority = COALESCE(?, priority) WHERE id = ?`)
    .run(is_paused === undefined ? null : (is_paused ? 1 : 0), concurrency_limit ?? null, priority ?? null, req.params.id);
  res.json(db.prepare('SELECT * FROM queues WHERE id=?').get(req.params.id));
}));

// queue statistics: counts by status + throughput
app.get('/api/queues/:id/stats', asyncHandler(async (req, res) => {
  const qid = req.params.id;
  const byStatus = db.prepare(`SELECT status, COUNT(*) as count FROM jobs WHERE queue_id=? GROUP BY status`).all(qid);
  const completedLastHour = db.prepare(
    `SELECT COUNT(*) as c FROM jobs WHERE queue_id=? AND status='completed' AND updated_at >= datetime('now','-1 hour')`
  ).get(qid).c;
  const avgDuration = db.prepare(`
    SELECT AVG(je.duration_ms) as avg_ms FROM job_executions je
    JOIN jobs j ON j.id = je.job_id WHERE j.queue_id = ? AND je.status='completed'
  `).get(qid).avg_ms;
  res.json({ by_status: byStatus, completed_last_hour: completedLastHour, avg_duration_ms: avgDuration });
}));

// ================= JOBS =================
app.post('/api/jobs', asyncHandler(async (req, res) => {
  const { queue_id, type, payload, priority, run_at, cron_expr, batch_id,
          idempotency_key, retry_policy_id, max_attempts } = req.body;
  validate(queue_id && type, 'queue_id and type are required');
  const job = jobRepo.createJob({
    queue_id, type, payload: payload ?? {}, priority, run_at, cron_expr,
    batch_id, idempotency_key, retry_policy_id, max_attempts,
  });
  res.status(201).json(job);
}));

// batch creation: array of jobs sharing a batch_id
app.post('/api/jobs/batch', asyncHandler(async (req, res) => {
  const { queue_id, jobs } = req.body;
  validate(queue_id && Array.isArray(jobs) && jobs.length > 0, 'queue_id and non-empty jobs[] required');
  const batch_id = randomUUID();
  const created = jobs.map(j => jobRepo.createJob({ ...j, queue_id, batch_id }));
  res.status(201).json({ batch_id, jobs: created });
}));

// job explorer: pagination + filtering
app.get('/api/jobs', asyncHandler(async (req, res) => {
  const { queue_id, status, type, page = 1, limit = 20 } = req.query;
  const clauses = [];
  const params = [];
  if (queue_id) { clauses.push('queue_id = ?'); params.push(queue_id); }
  if (status) { clauses.push('status = ?'); params.push(status); }
  if (type) { clauses.push('type = ?'); params.push(type); }
  const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
  const offset = (Number(page) - 1) * Number(limit);

  const total = db.prepare(`SELECT COUNT(*) as c FROM jobs ${where}`).get(...params).c;
  const rows = db.prepare(`SELECT * FROM jobs ${where} ORDER BY created_at DESC LIMIT ? OFFSET ?`)
    .all(...params, Number(limit), offset);
  res.json({ data: rows, page: Number(page), limit: Number(limit), total, total_pages: Math.ceil(total / limit) });
}));

app.get('/api/jobs/:id', asyncHandler(async (req, res) => {
  const job = db.prepare('SELECT * FROM jobs WHERE id=?').get(req.params.id);
  validate(job, 'job not found');
  const executions = db.prepare('SELECT * FROM job_executions WHERE job_id=? ORDER BY attempt_number').all(job.id);
  const logs = db.prepare('SELECT * FROM job_logs WHERE job_id=? ORDER BY timestamp').all(job.id);
  res.json({ ...job, executions, logs });
}));

app.post('/api/jobs/:id/cancel', asyncHandler(async (req, res) => {
  db.prepare(`UPDATE jobs SET status='cancelled', updated_at=datetime('now') WHERE id=? AND status IN ('queued','scheduled')`)
    .run(req.params.id);
  res.json(db.prepare('SELECT * FROM jobs WHERE id=?').get(req.params.id));
}));

// ================= WORKER-FACING ENDPOINTS =================
app.post('/api/workers/register', asyncHandler(async (req, res) => {
  const { hostname, concurrency } = req.body;
  const id = randomUUID();
  db.prepare('INSERT INTO workers (id, hostname, concurrency) VALUES (?,?,?)')
    .run(id, hostname || 'unknown', concurrency ?? 4);
  res.status(201).json({ worker_id: id });
}));

app.post('/api/workers/:id/heartbeat', asyncHandler(async (req, res) => {
  const { active_job_count } = req.body;
  const t = new Date().toISOString();
  db.prepare('UPDATE workers SET last_heartbeat_at=?, status=? WHERE id=?').run(t, 'online', req.params.id);
  db.prepare('INSERT INTO worker_heartbeats (id, worker_id, active_job_count, timestamp) VALUES (?,?,?,?)')
    .run(randomUUID(), req.params.id, active_job_count ?? 0, t);
  res.json({ ok: true });
}));

app.post('/api/workers/:id/drain', asyncHandler(async (req, res) => {
  db.prepare(`UPDATE workers SET status='draining' WHERE id=?`).run(req.params.id);
  res.json({ ok: true });
}));

app.get('/api/workers', asyncHandler(async (req, res) => {
  res.json(db.prepare('SELECT * FROM workers ORDER BY started_at DESC').all());
}));

// atomic claim — called by the worker polling loop
app.post('/api/queues/:id/claim', asyncHandler(async (req, res) => {
  const { worker_id } = req.body;
  validate(worker_id, 'worker_id is required');
  const job = jobRepo.claimNextJob(req.params.id, worker_id);
  res.json({ job });
}));

app.post('/api/jobs/:id/start', asyncHandler(async (req, res) => {
  const { worker_id } = req.body;
  const execId = jobRepo.startExecution(req.params.id, worker_id);
  res.json({ execution_id: execId });
}));

app.post('/api/jobs/:id/complete', asyncHandler(async (req, res) => {
  const { execution_id, result } = req.body;
  jobRepo.completeExecution(req.params.id, execution_id, result);
  res.json({ ok: true });
}));

app.post('/api/jobs/:id/fail', asyncHandler(async (req, res) => {
  const { execution_id, error } = req.body;
  jobRepo.failExecution(req.params.id, execution_id, error);
  res.json({ ok: true });
}));

// ================= DEAD LETTER QUEUE =================
app.get('/api/dead-letter', asyncHandler(async (req, res) => {
  const { queue_id } = req.query;
  const rows = queue_id
    ? db.prepare('SELECT * FROM dead_letter_jobs WHERE queue_id=? ORDER BY failed_at DESC').all(queue_id)
    : db.prepare('SELECT * FROM dead_letter_jobs ORDER BY failed_at DESC').all();
  res.json(rows);
}));

app.post('/api/dead-letter/:id/retry', asyncHandler(async (req, res) => {
  const job = jobRepo.retryDeadLetterJob(req.params.id);
  validate(job, 'dead letter entry not found');
  res.json(job);
}));

// ================= SYSTEM HEALTH =================
app.get('/api/health/summary', asyncHandler(async (req, res) => {
  const jobsByStatus = db.prepare('SELECT status, COUNT(*) as count FROM jobs GROUP BY status').all();
  const workers = db.prepare("SELECT COUNT(*) as c FROM workers WHERE status='online'").get().c;
  const dlqCount = db.prepare('SELECT COUNT(*) as c FROM dead_letter_jobs WHERE reprocessed=0').get().c;
  res.json({ jobs_by_status: jobsByStatus, online_workers: workers, dlq_count: dlqCount });
}));

// ---------- 404 + structured error handler ----------
app.use((req, res) => res.status(404).json({ error: 'Not found' }));
app.use((err, req, res, next) => {
  const status = err.status || 500;
  if (status >= 500) console.error(err);
  res.status(status).json({ error: err.message || 'Internal server error' });
});

const PORT = process.env.PORT || 4000;
if (require.main === module) {
  app.listen(PORT, () => console.log(`API server listening on :${PORT}`));
}

module.exports = app;
