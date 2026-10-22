# scout-jobs

Background job engine for Scout: queueing, retries, schedules and limits, built on [pg-boss](https://github.com/timgit/pg-boss) and the existing Scout Supabase database.

It holds **no Scout business logic**. The Scout backend defines every task (its settings live in the backend's manifest), adds jobs through this service's API, and runs each job when asked, reporting heartbeats and the outcome back. This replaces Trigger.dev.

## Status

Working today:
- the service starts, connects pg-boss to Supabase and creates its schema;
- `GET /health`;
- request signing in both directions;
- the whole job pipe for one no-op task, `scout-ping`: manifest, add job, start on the backend, report back, completed.

Heartbeats, lost-job detection, retry rules, limits and schedules come in later tickets.

## How a job runs

1. On startup scout-jobs fetches the backend's manifest (`GET /api/jobs/manifest`) and creates a pg-boss queue per task. If the backend doesn't answer, it asks again every 30 s.
2. The backend adds a job with `POST /v1/jobs`.
3. scout-jobs takes queued jobs (every 2 s) and sends a signed start (`POST /api/jobs/start`). The backend answers right away with `started` and its boot ID, or `rejected`. A rejected or unreachable start fails the job.
4. The job stays `active` in pg-boss while the backend runs it.
5. The backend reports the outcome with `POST /v1/jobs/report` and re-sends until it gets a 200. scout-jobs then completes or fails the job.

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

## Tests

```bash
npm test
npm run typecheck
```

Database tests run a real Postgres in-process (PGlite on a local socket), so no Docker or Supabase is needed.
