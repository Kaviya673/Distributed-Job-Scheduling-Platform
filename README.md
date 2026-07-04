# Distributed Job Scheduling Platform

A production-inspired async job scheduler: REST API, horizontally-scalable
worker service, and a live dashboard, built around one core guarantee —
**a job is claimed by exactly one worker, ever.**

## Stack
- **API + Worker**: Node.js (Express) — chosen for speed of iteration and
  because `node:sqlite` ships built-in in Node 22+ (no native build step).
- **Database**: SQLite via `node:sqlite` for zero-setup local/demo use.
  Schema and every query are written to be a straight port to PostgreSQL
  (see `docs/DESIGN_DECISIONS.md` for the exact production migration path
  and why Postgres is the right call for real deployment).
- **Dashboard**: single static HTML/JS file (no build tooling), polls the
  API every 4s for live updates.
- **Tests**: Jest.

## Setup

```bash
npm install
npm run seed      # creates demo user/org/project/queues/jobs
npm start         # starts the API + dashboard on http://localhost:4000
npm run worker    # in a second terminal — starts a worker (run multiple
                   # copies of this in parallel to see horizontal scaling)
```

Open **http://localhost:4000** and log in with:
```
email:    demo@example.com
password: password123
```

Run tests:
```bash
npm test
```

## Project Layout
```
src/
  db.js            schema (all 12 required entities) + connection
  auth.js          register/login/JWT middleware/RBAC check
  jobRepo.js        atomic claim, lifecycle transitions, retry/DLQ logic
  retryPolicies.js  pure fixed/linear/exponential backoff calculators
  app.js           REST API (Express)
  worker.js        worker service: poll, claim, execute, heartbeat, drain
  scheduler.js     cron ticker that materializes recurring job instances
  seed.js          demo data
public/
  index.html       dashboard (queues, job explorer, workers, DLQ, health)
tests/
  claim.test.js         concurrency correctness (the critical test)
  retryPolicies.test.js backoff strategy unit tests
docs/
  ARCHITECTURE.md
  ER_DIAGRAM.md
  API.md
  DESIGN_DECISIONS.md
```

## Try the failure/retry/DLQ path live
The seed script includes a job with `payload.fail_until_attempt: 99`
(never succeeds). Watch it in the dashboard: it will retry with exponential
backoff, exhaust `max_attempts`, land in the Dead Letter Queue, and can be
retried from there with one click (or `POST /api/dead-letter/:id/retry`).

## Scaling workers
Run `npm run worker` in multiple terminals. Each gets its own worker id and
polls the same queues. `jobRepo.claimNextJob()` guarantees no two of them
ever claim the same job — see `tests/claim.test.js` and
`docs/DESIGN_DECISIONS.md` for how.
