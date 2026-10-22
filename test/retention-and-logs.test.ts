import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createBackendClient, MANIFEST_PATH, START_PATH, STATUS_PATH, type JobStatus } from "../src/backend-client.ts";
import { Dispatcher } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { FAILED_RETENTION_SECONDS, pruneCompletedJobs } from "../src/retention.ts";
import { SIGNATURE_HEADER, TIMESTAMP_HEADER, verify } from "../src/signing.ts";
import { HEARTBEAT_GRACE_MS, LostJobWatcher } from "../src/watcher.ts";
import { testTask } from "./support/manifest.ts";
import { startTestPostgres } from "./support/postgres.ts";

const secret = "g".repeat(40);
const backend = { startReply: { status: "started", bootId: "boot-1" } as unknown, statuses: new Map<string, JobStatus>() };
const backendServer = createServer(async (request, response) => {
  let body = "";
  for await (const chunk of request) body += chunk;
  const path = request.url ?? "/";
  const signed = verify(secret, {
    method: request.method ?? "GET",
    path,
    body,
    timestamp: request.headers[TIMESTAMP_HEADER] as string | undefined,
    signature: request.headers[SIGNATURE_HEADER] as string | undefined,
  });
  response.writeHead(signed.ok ? 200 : 401, { "content-type": "application/json" });
  if (!signed.ok) return response.end("{}");
  if (path === MANIFEST_PATH)
    return response.end(JSON.stringify({
      tasks: [testTask({ name: "money", kind: "money", maxAttempts: 1 }), testTask({ name: "free", kind: "free", maxAttempts: 3 })],
    }));
  if (path === START_PATH) return response.end(JSON.stringify(backend.startReply));
  if (path === STATUS_PATH) {
    const { jobId } = JSON.parse(body) as { jobId: string };
    return response.end(JSON.stringify(backend.statuses.get(jobId) ?? { state: "unknown" }));
  }
  response.end("{}");
});

let clock = Date.now();
let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let dispatcher: Dispatcher;
let watcher: LostJobWatcher;

async function listen(server: Server) {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

type LogLine = { level: string; message: string; [field: string]: unknown };

/** Run `work` and return the JSON log lines it printed. */
async function captureLogs(work: () => Promise<unknown>) {
  const lines: LogLine[] = [];
  const original = { log: console.log, error: console.error };
  console.log = console.error = (text: string) => lines.push(JSON.parse(text) as LogLine);
  try {
    await work();
  } finally {
    Object.assign(console, original);
  }
  return lines;
}

function assertNamesTheJob(line: LogLine | undefined, jobId: string, task: string, attempt: number) {
  assert.ok(line, "a log line was written");
  assert.equal(line.jobId, jobId);
  assert.equal(line.task, task);
  assert.equal(line.attempt, attempt);
  assert.ok(typeof line.reason === "string" && line.reason.length > 0, `has a reason: ${JSON.stringify(line)}`);
}

async function startJob(task: string) {
  const jobId = await dispatcher.addJob(task, {});
  await dispatcher.tick();
  assert.ok(dispatcher.handedOut.has(jobId));
  return jobId;
}

before(async () => {
  postgres = await startTestPostgres(54408);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
  const client = createBackendClient({ backendUrl: await listen(backendServer), sharedSecret: secret });
  dispatcher = new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: client, now: () => new Date(clock) });
  await dispatcher.applyManifest(await client.getManifest());
  watcher = new LostJobWatcher({ dispatcher, backend: client, now: () => clock });
});

after(async () => {
  await new Promise((resolve) => backendServer.close(resolve));
  await engine.stop(1_000);
  await postgres.close();
});

beforeEach(() => {
  backend.startReply = { status: "started", bootId: "boot-1" };
  backend.statuses.clear();
  clock = Date.now();
});

test("completed jobs older than 7 days are deleted; failed jobs are kept 30 days", async () => {
  const ages: Array<[string, number]> = [["completed", 8], ["completed", 6], ["failed", 8], ["cancelled", 9]];
  const ids: string[] = [];
  for (const [state, days] of ages) {
    const id = await dispatcher.addJob("free", { state, days });
    ids.push(id);
    await engine.boss.getDb().executeSql(
      `update pgboss.job set state = $2::pgboss.job_state, completed_on = now() - make_interval(days => $3) where id = $1`,
      [id, state, days],
    );
  }
  assert.equal(await pruneCompletedJobs(engine.boss, "pgboss"), 2);
  const { rows } = await engine.boss.getDb().executeSql("select id from pgboss.job where id = any($1::uuid[])", [ids]);
  const left = new Set((rows as Array<{ id: string }>).map((row) => row.id));
  assert.deepEqual([...ids.map((id) => left.has(id))], [false, true, true, false]);
  // pg-boss itself deletes failed jobs once their 30 days are up.
  assert.equal((await engine.boss.getQueue("free"))?.deleteAfterSeconds, FAILED_RETENTION_SECONDS);
  assert.equal(FAILED_RETENTION_SECONDS, 30 * 86_400);
});

test("a failed money job is logged at error level with task, job id, attempt and reason", async () => {
  const jobId = await startJob("money");
  const lines = await captureLogs(() =>
    dispatcher.recordReport({ jobId, task: "money", attempt: 0, outcome: "failed", error: "provider quota exceeded" }),
  );
  const line = lines.find((entry) => entry.message === "Job failed; no more attempts");
  assertNamesTheJob(line, jobId, "money", 0);
  assert.equal(line!.level, "error");
  assert.equal(line!.reason, "provider quota exceeded");
});

test("a failed free job that will retry is logged as a warning with when it retries", async () => {
  const jobId = await startJob("free");
  const lines = await captureLogs(() => dispatcher.recordReport({ jobId, task: "free", attempt: 0, outcome: "failed", error: "timeout" }));
  const line = lines.find((entry) => entry.message === "Job failed; will retry");
  assertNamesTheJob(line, jobId, "free", 0);
  assert.equal(line!.level, "warn");
  assert.ok(line!.retryAt);
});

test("an interruption is logged with its reason", async () => {
  const jobId = await startJob("free");
  const lines = await captureLogs(() => watcher.receiveHeartbeat({ bootId: "boot-2", running: [] }));
  const line = lines.find((entry) => entry.message === "Job interrupted");
  assertNamesTheJob(line, jobId, "free", 0);
  assert.equal(line!.reason, "backend restarted");
});

test("busy is logged with the job and the reason", async () => {
  backend.startReply = { status: "busy" };
  let jobId = "";
  const lines = await captureLogs(async () => {
    jobId = await startJobWithoutCheck("money");
  });
  assertNamesTheJob(lines.find((entry) => entry.message === "Job put back in the queue"), jobId, "money", 0);
});

async function startJobWithoutCheck(task: string) {
  const jobId = await dispatcher.addJob(task, {});
  await dispatcher.tick();
  return jobId;
}

test("a lost report is logged, and so is a report for an unknown job", async () => {
  const jobId = await startJob("free");
  backend.statuses.set(jobId, { state: "finished", outcome: "done", result: {} });
  clock += HEARTBEAT_GRACE_MS + 1;
  const lost = await captureLogs(() => watcher.receiveHeartbeat({ bootId: "boot-1", running: [] }));
  assertNamesTheJob(lost.find((entry) => entry.reason === "lost report"), jobId, "free", 0);

  const unknownId = "00000000-0000-4000-8000-000000000001";
  const unknown = await captureLogs(() => dispatcher.recordReport({ jobId: unknownId, task: "free", attempt: 2, outcome: "done" }));
  assertNamesTheJob(unknown.find((entry) => entry.reason === "unknown job"), unknownId, "free", 2);

  const repeat = await captureLogs(() => dispatcher.recordReport({ jobId, task: "free", attempt: 0, outcome: "done" }));
  assertNamesTheJob(repeat.find((entry) => /already settled/.test(entry.message)), jobId, "free", 0);
});
