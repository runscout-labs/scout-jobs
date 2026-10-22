import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createBackendClient, MANIFEST_PATH, START_PATH, STATUS_PATH, type JobStatus } from "../src/backend-client.ts";
import { Dispatcher, REQUEUE_DELAY_SECONDS } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { SIGNATURE_HEADER, TIMESTAMP_HEADER, verify } from "../src/signing.ts";
import { LostJobWatcher } from "../src/watcher.ts";
import { testTask } from "./support/manifest.ts";
import { startTestPostgres } from "./support/postgres.ts";

const secret = "r".repeat(40);
const FREE = "free-task";
const MONEY = "money-task";

/** A stand-in backend whose start and status answers each test can set. */
const backend = {
  startReply: { status: "started", bootId: "boot-1" } as unknown,
  startDown: false,
  statuses: new Map<string, JobStatus>(),
};
const backendServer = createServer(async (request, response) => {
  let body = "";
  for await (const chunk of request) body += chunk;
  const path = request.url ?? "/";
  const reply = (status: number, value: unknown) => {
    response.writeHead(status, { "content-type": "application/json" });
    response.end(JSON.stringify(value));
  };
  const signed = verify(secret, {
    method: request.method ?? "GET",
    path,
    body,
    timestamp: request.headers[TIMESTAMP_HEADER] as string | undefined,
    signature: request.headers[SIGNATURE_HEADER] as string | undefined,
  });
  if (!signed.ok) return reply(401, {});
  if (path === MANIFEST_PATH)
    return reply(200, {
      tasks: [
        testTask({ name: FREE, kind: "free", maxAttempts: 3, backoff: { delaySeconds: 10, maxDelaySeconds: 600 } }),
        testTask({ name: MONEY, kind: "money", maxAttempts: 1, timeoutSeconds: 60 }),
        testTask({ name: "broken", kind: "money", maxAttempts: 5 }),
      ],
    });
  if (path === START_PATH) {
    if (backend.startDown) return reply(502, {});
    return reply(200, backend.startReply);
  }
  if (path === STATUS_PATH) {
    const { jobId } = JSON.parse(body) as { jobId: string };
    return reply(200, backend.statuses.get(jobId) ?? { state: "unknown" });
  }
  return reply(404, {});
});

let clock = Date.now();
let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let client: ReturnType<typeof createBackendClient>;
let dispatcher: Dispatcher;
let watcher: LostJobWatcher;

async function listen(server: Server) {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

const job = (task: string, jobId: string) => engine.boss.getJobById(task, jobId);

/** Make a waiting job (retry or put back) due now, as if its gap had passed. */
async function makeDue(jobId: string) {
  await engine.boss.getDb().executeSql(`update pgboss.job set start_after = now() - interval '1 second' where id = $1`, [jobId]);
}

async function startAttempt(task: string, jobId: string) {
  await makeDue(jobId);
  await dispatcher.tick();
  const handedOut = dispatcher.handedOut.get(jobId);
  assert.ok(handedOut, `${task} job was handed out`);
  return handedOut.attempt;
}

const secondsUntil = (date: Date) => Math.round((date.getTime() - Date.now()) / 1000);

before(async () => {
  postgres = await startTestPostgres(54405);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
  client = createBackendClient({ backendUrl: await listen(backendServer), sharedSecret: secret });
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
  backend.startDown = false;
  backend.statuses.clear();
  clock = Date.now();
});

test("each task's queue carries its retry settings; a bad manifest entry is left out", async () => {
  const free = await engine.boss.getQueue(FREE);
  assert.equal(free?.retryLimit, 2);
  assert.equal(free?.retryBackoff, true);
  assert.equal(free?.retryDelay, 10);
  assert.equal(free?.retryDelayMax, 600);
  assert.equal(free?.policy, "short");
  assert.equal((await engine.boss.getQueue(MONEY))?.retryLimit, 0);
  assert.equal(dispatcher.hasTask("broken"), false);
  assert.equal(await engine.boss.getQueue("broken"), null);
});

test("a failing free task retries with growing gaps, then fails after its last attempt", async () => {
  const jobId = await dispatcher.addJob(FREE, {});
  const gaps: number[] = [];
  for (const expectedAttempt of [0, 1]) {
    assert.equal(await startAttempt(FREE, jobId), expectedAttempt);
    await dispatcher.recordReport({ jobId, task: FREE, attempt: expectedAttempt, outcome: "failed", error: "boom" });
    const waiting = await job(FREE, jobId);
    assert.equal(waiting?.state, "retry");
    gaps.push(secondsUntil(waiting!.startAfter));
  }
  // Backoff with jitter: the first gap is around 10 s, the second clearly longer.
  assert.ok(gaps[0] >= 5 && gaps[0] <= 20, `first gap ${gaps[0]}s`);
  assert.ok(gaps[1] > gaps[0], `gaps grow: ${gaps.join(", ")}`);

  assert.equal(await startAttempt(FREE, jobId), 2);
  await dispatcher.recordReport({ jobId, task: FREE, attempt: 2, outcome: "failed", error: "boom" });
  assert.equal((await job(FREE, jobId))?.state, "failed");
});

test("a failing money task fails at once and is never retried", async () => {
  const jobId = await dispatcher.addJob(MONEY, {});
  await startAttempt(MONEY, jobId);
  await dispatcher.recordReport({ jobId, task: MONEY, attempt: 0, outcome: "failed", error: "provider 500" });
  const failed = await job(MONEY, jobId);
  assert.equal(failed?.state, "failed");
  assert.deepEqual(failed?.output, { error: "provider 500" });
  await makeDue(jobId);
  await dispatcher.tick();
  assert.equal(dispatcher.handedOut.has(jobId), false, "not picked up again");
});

test("an interrupted money task fails without retry; an interrupted free task retries", async () => {
  const money = await dispatcher.addJob(MONEY, {});
  const free = await dispatcher.addJob(FREE, {});
  await startAttempt(MONEY, money);
  await startAttempt(FREE, free);
  await watcher.receiveHeartbeat({ bootId: "boot-2", running: [] });
  assert.equal((await job(MONEY, money))?.state, "failed");
  assert.equal((await job(FREE, free))?.state, "retry");
});

test("busy puts the job back about a minute later without using an attempt", async () => {
  backend.startReply = { status: "busy" };
  const jobId = await dispatcher.addJob(MONEY, {});
  await dispatcher.tick();
  const waiting = await job(MONEY, jobId);
  assert.equal(waiting?.state, "created");
  assert.equal(waiting?.retryCount, 0);
  const gap = secondsUntil(waiting!.startAfter);
  assert.ok(Math.abs(gap - REQUEUE_DELAY_SECONDS) <= 2, `put back for ${gap}s`);
  assert.equal(dispatcher.handedOut.has(jobId), false);

  // Not picked up early; then it starts as the same, first attempt.
  await dispatcher.tick();
  assert.equal(dispatcher.handedOut.has(jobId), false);
  backend.startReply = { status: "started", bootId: "boot-1" };
  assert.equal(await startAttempt(MONEY, jobId), 0);
  await dispatcher.interrupt(jobId, "test cleanup");
});

test("an unreachable backend also puts the job back without using an attempt", async () => {
  backend.startDown = true;
  const jobId = await dispatcher.addJob(MONEY, {});
  await dispatcher.tick();
  const waiting = await job(MONEY, jobId);
  assert.equal(waiting?.state, "created");
  assert.equal(waiting?.retryCount, 0);
});

test("a rejected start fails the job without retry, even for a free task", async () => {
  backend.startReply = { status: "rejected", reason: "unknown_task" };
  const jobId = await dispatcher.addJob(FREE, {});
  await dispatcher.tick();
  const failed = await job(FREE, jobId);
  assert.equal(failed?.state, "failed");
  assert.deepEqual(failed?.output, { error: "rejected", reason: "unknown_task" });
});

test("a job past its timeout is asked about, and interrupted unless it finished", async () => {
  const running = await dispatcher.addJob(MONEY, {});
  const finished = await dispatcher.addJob(MONEY, {});
  const fresh = await dispatcher.addJob(FREE, {});
  await startAttempt(MONEY, running);
  await startAttempt(MONEY, finished);
  backend.statuses.set(running, { state: "running" });
  backend.statuses.set(finished, { state: "finished", outcome: "done", result: { saved: 3 } });
  clock += 61_000; // past the money task's 60 s timeout
  await startAttempt(FREE, fresh); // started now, well inside its 900 s timeout
  await watcher.checkTimeouts();
  assert.deepEqual((await job(MONEY, running))?.output, { error: "interrupted", reason: "timed out" });
  assert.equal((await job(MONEY, running))?.state, "failed");
  assert.equal((await job(MONEY, finished))?.state, "completed");
  assert.equal((await job(FREE, fresh))?.state, "active");
  await dispatcher.interrupt(fresh, "test cleanup");
});

test("changed settings in the manifest update the queue", async () => {
  await dispatcher.applyManifest({ manifest: { concurrency: 3, tasks: [testTask({ name: FREE, maxAttempts: 5 })] } });
  assert.equal((await engine.boss.getQueue(FREE))?.retryLimit, 4);
  await dispatcher.applyManifest(await client.getManifest());
  assert.equal((await engine.boss.getQueue(FREE))?.retryLimit, 2);
});
