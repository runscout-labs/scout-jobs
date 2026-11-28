# scout-jobs

Background job engine for Scout: queueing, retries, schedules and limits, built on [pg-boss](https://github.com/timgit/pg-boss) and the existing Scout Supabase database.

It holds **no Scout business logic**. The Scout backend defines every task (its settings live in the backend's manifest), adds jobs through this service's API, and runs each job when asked, reporting heartbeats and the outcome back. This replaces Trigger.dev.

## Status

Working today:
- the service starts, connects pg-boss to Supabase and creates its schema;
- `GET /health`;
- request signing in both directions;
- the whole job pipe for one no-op task, `scout-ping`: manifest, add job, start on the backend, report back, completed;
- heartbeats and lost-job detection;
- retry rules from the manifest;
- limits, duplicate protection, delays and batch adds;
- schedules from the manifest;
- retention and logs.

## How a job runs

1. On startup scout-jobs fetches the backend's manifest (`GET /api/jobs/manifest`) and creates a pg-boss queue per task. If the backend doesn't answer, it asks again every 30 s. After that it re-reads the manifest every 5 minutes; if the backend can't be reached, the last manifest keeps working.
2. The backend adds a job with `POST /v1/jobs`.
3. scout-jobs takes queued jobs (at once when a job is added or one finishes, otherwise every 10 s with one query for all tasks) and sends a signed start (`POST /api/jobs/start`). The backend answers right away with `started` and its boot ID, or `rejected`. A rejected or unreachable start fails the job.
4. The job stays `active` in pg-boss while the backend runs it.
5. The backend reports the outcome with `POST /v1/jobs/report` and re-sends until it gets a 200. scout-jobs then completes or fails the job.

## Task settings and retry rules

The backend's manifest gives each task:

| Field | Meaning |
|---|---|
| `kind` | `money` (spends provider credits) or `free`. |
| `maxAttempts` | Total attempts, first run included. Must be 1 for money tasks. |
| `backoff` | `{delaySeconds, maxDelaySeconds}`: gap before the first retry, doubling (with jitter) up to the maximum. Optional, defaults to 30 s / 15 min. |
| `timeoutSeconds` | A job running longer is asked about and, unless it finished, interrupted. |
| `concurrency` | Most jobs of this task running at once. Optional; defaults to (and is capped at) the overall limit. |
| `schedule` | Optional `{cron, timezone, payload}`: a 5-field cron, read in `timezone` (default UTC). |

The manifest's top-level `concurrency` (default 3) is the most jobs running on the backend at once, across all tasks.

A task with a bad entry is left out with an `error` log line naming the task and the problem. The other tasks still run.

What happens when an attempt doesn't succeed:
- **Failed or interrupted, free task:** retried after the backoff gap, until `maxAttempts` is used up; then the job is `failed`.
- **Failed or interrupted, money task:** `failed` straight away, never retried. Whatever it saved stays saved.
- **Backend says busy, or can't be reached:** the job goes back in the queue for 60 s. The attempt isn't used up.
- **Backend rejects the start** (unknown task, bad signature): `failed` straight away, since it would be rejected again.
- **Past its timeout:** scout-jobs asks the backend. A finished job is recorded as usual; otherwise it's interrupted.

## Schedules

Every task with a `schedule` is registered with pg-boss's own scheduler. Each manifest refresh adds new schedules, updates changed ones and removes those no longer in the manifest. Changes need no redeploy.

- A tick is skipped if the previous tick of the same schedule is still waiting to start. Queues use pg-boss's `short` policy, and every tick carries the singleton key `schedule`. Jobs added on demand get their own key, so they're never held back.
- Ticks missed while scout-jobs was down are skipped, not caught up. Every scheduled task is a "process what's due" sweep, so the next tick does the work.

## Adding jobs

`POST /v1/jobs` takes one job, `POST /v1/jobs/batch` takes `{jobs: [...]}` (up to 500). Each job is:

| Field | Meaning |
|---|---|
| `task` | A task from the manifest. |
| `payload` | Any JSON; passed to the backend's handler. |
| `idempotencyKey` | Optional. A repeat add with the same key for the same task returns the existing job (`created: false`) and adds nothing, even after that job finished. |
| `limitKey` | Optional. Jobs sharing a limit key never run at the same time (for example one Gmail sync per account). Different keys run in parallel. |
| `notBefore` | Optional ISO time. The job doesn't start before it. |

The reply is `{jobId, created}` (or `{jobs: [...]}` in the same order). A batch with any bad job is refused as a whole and adds nothing.

Jobs are handed to the backend only while the overall limit, the task's limit and the job's limit key all allow it. The order tasks are served in rotates, so one task's backlog can't hold the others up.

## Catching lost jobs

scout-jobs keeps a record of every job it handed out: the job, the attempt, the backend's boot ID and the start time. After a scout-jobs restart it rebuilds this record from the active jobs in pg-boss.

- **Heartbeat:** the backend sends `POST /v1/heartbeat` with its boot ID and every job it's running, once at boot and then every 30 s.
- **New boot ID:** the backend restarted, so every job handed to the old boot is interrupted at once.
- **Missing from the list** (and started more than 30 s ago): scout-jobs asks `POST /api/jobs/status`. "running" means leave it; "finished" is recorded like a report; "unknown" means interrupted.
- **No heartbeat for 2 minutes:** scout-jobs asks about every handed-out job.
- **Backend can't answer:** the job is kept and asked about again on the next heartbeat or silence check.

An interrupted job is failed in pg-boss with `{"error":"interrupted","reason":...}`.

## Deploy

scout-jobs runs as a free Render web service on its own Render account. `render.yaml` is a Render Blueprint:
- build: `npm ci --omit=dev`
- start: `node src/main.ts`
- health check: `/health`
- Node 22.18

The full runbook lives in the backend repo, `docs/scout-jobs-deploy.md`. It covers:
- env vars for both services
- deploy order
- the Supabase keep-alive SQL
- UptimeRobot
- rollback

After deploying, check the whole pipe from your machine:

```bash
SCOUT_JOBS_SECRET=<the secret> npm run verify-deploy -- https://<scout-jobs host>
```

This checks `/health`, adds a `scout-ping`, and waits for it to complete through the backend. It looks the job up with `GET /v1/jobs/<id>` (signed).

## Capacity simulation

`scripts/capacity-sim.ts` checks whether the setup copes with **10 workspaces x 5 campaigns**. It replays a busy hour of stand-in jobs, each shaped like the real task it stands for (provider waits, CPU, memory), with the same limits. It makes no real provider calls.

It measures:
- the backend's peak memory and event-loop delay
- API response times while jobs run
- jobs per minute
- the longest queue wait

It then deletes the jobs it added and prints a report with a recommendation. The load assumptions are at the top of the script and listed in the report.

1. Set `SCOUT_JOBS_SIM=true` on the backend. This adds the `scout-sim-*` tasks to its manifest; scout-jobs picks them up within 5 minutes.
2. Run:
   ```bash
   SCOUT_JOBS_URL=https://<scout-jobs> BACKEND_URL=https://<backend> SCOUT_JOBS_SECRET=<secret> \
     npm run capacity-sim -- --minutes 60 --label "Render free" --out capacity-report.md
   ```
   `--speed 6` runs a sped-up version (rates x6, job durations / 6) for a quick check.
3. Remove `SCOUT_JOBS_SIM` from the backend.

Signed endpoints it uses:
- `GET /v1/stats?since=<time>` (per-task counts and waits)
- `POST /v1/sim/cleanup` (deletes `scout-sim-*` jobs only)
- the backend's `GET /api/jobs/stats`

## Run locally

Needs Node 22.18 or newer. Node runs the TypeScript files directly, so there's no build step.

```bash
npm install
cp .env.example .env   # fill in the values
node --env-file=.env src/main.ts
```

| Variable | Required | Meaning |
|---|---|---|
| `DATABASE_URL` | yes | Supabase Postgres through the **session pooler** (port 5432 on `*.pooler.supabase.com`). |
| `BACKEND_URL` | yes | The Scout backend origin. |
| `SCOUT_JOBS_SECRET` | yes | Shared secret, at least 32 characters, with the same value on the backend. |
| `DATABASE_MAX_CONNECTIONS` | no (5) | pg-boss pool size. Keep it small: the free pooler is shared with the backend. |
| `PGBOSS_SCHEMA` | no (`pgboss`) | Schema pg-boss creates and owns. |
| `PORT` | no (3000) | Set by Render. |

The service refuses to start, listing every problem at once, if a required setting is missing or invalid.

## Endpoints

- `GET /health`: public, used by the keep-alive ping and UptimeRobot.
  - `200 {"status":"ok","database":"up"}` when everything is fine.
  - `503 {"status":"degraded","database":"down"}` when the database can't be reached.
- Everything under `/v1/` must be signed (see below).
  - `POST /v1/ping`: a signed no-op the backend can use to check its signing.
  - `POST /v1/jobs` `{task, payload}`: queues a job. Returns `201 {jobId}`, `400` for an unknown task, or `503` before the manifest is loaded.
  - `GET /v1/jobs/<id>`: a job's task, state, attempt, times and output. `404` if there's no such job.
  - `POST /v1/heartbeat` `{bootId, running: [{jobId, attempt}]}`: answered at once; the check against handed-out jobs runs afterwards.
  - `POST /v1/jobs/report` `{jobId, task, attempt, outcome: "done"|"failed", result?, error?}`: records the outcome. Returns `200 {confirmed: true}`, also for a repeat. `404` means there's no such job, so the backend stops re-sending.

## Request signing

Every request between scout-jobs and the backend, in either direction, carries two headers:

```
x-scout-timestamp: <unix seconds>
x-scout-signature: v1=<hex HMAC-SHA256(secret, canonical)>

canonical = timestamp + "\n" + METHOD + "\n" + path-with-query + "\n" + hex(SHA-256(body))
```

A request is rejected (`401`) if either header is missing, if the timestamp is more than 5 minutes off, or if the signature doesn't match. A captured request therefore can't be replayed later, sent to another endpoint, or altered.

`test/signing-vectors.json` holds fixed examples generated from this spec with plain `node:crypto`. The backend runs the same vectors, so both sides are proven to sign identically.

## Retention

- **Completed jobs** are deleted after **7 days**, by an hourly cleanup in scout-jobs (`src/retention.ts`).
- **Failed jobs** are kept **30 days**. pg-boss deletes them itself (each queue's `deleteAfterSeconds`).
- Jobs still waiting are never deleted by this.

## Logs

scout-jobs writes one JSON line per event, so Render's log search can filter by field (`task`, `jobId`, `attempt`, `reason`, `level`). Every line about a job's failure, interruption, busy, retry or a lost report names the task, job id, attempt and reason.

| Message | Level | When |
|---|---|---|
| `Job failed; no more attempts` | **error** for money tasks, warn for free | The job is finished as failed. |
| `Job failed; will retry` | warn | A free task failed; `retryAt` says when it runs again. |
| `Job interrupted` | warn | The backend restarted, lost the job, or it timed out. |
| `Job put back in the queue` | warn | The backend was busy or unreachable. No attempt was used up. |
| `Backend rejected job; failing it without retry` | error | Unknown task or bad signature on the backend. |
| `Job finished but its report never arrived; ...` | warn | Recorded from the backend's status answer (`reason: "lost report"`). |
| `Report for a job scout-jobs doesn't have; dropped` | warn | `reason: "unknown job"`. |
| `Manifest task rejected; it will not run` | error | A bad manifest entry. |

To see every failed money job: search Render logs for `"level":"error"` and `no more attempts`.

## Inspecting jobs

Run these in the Supabase SQL editor. Jobs live in the `pgboss` schema; `name` is the task.

```sql
-- How many jobs each task has in each state
select name, state, count(*) from pgboss.job group by 1, 2 order by 1, 2;

-- Running right now
select name, id, retry_count as attempt, started_on, data
from pgboss.job where state = 'active' order by started_on;

-- Waiting, and when the earliest may start
select name, count(*), min(start_after) as next_start
from pgboss.job where state in ('created', 'retry') group by 1 order by 1;

-- Latest failures, with their error
select name, id, retry_count as attempt, completed_on, output
from pgboss.job where state = 'failed' order by completed_on desc limit 50;

-- Interrupted jobs (backend restarted, lost the job, or timed out)
select name, id, retry_count as attempt, completed_on, output->>'reason' as reason
from pgboss.job where output->>'error' = 'interrupted' order by completed_on desc limit 50;

-- One job in full
select * from pgboss.job where id = '<job id>';

-- Registered schedules
select name, cron, timezone, data from pgboss.schedule order by name;
```

## Tests

```bash
npm test
npm run typecheck
```

Database tests run a real Postgres in-process (PGlite on a local socket), so no Docker or Supabase is needed.
