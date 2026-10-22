import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createBackendClient, MANIFEST_PATH, START_PATH, STATUS_PATH, type JobStatus } from "../src/backend-client.ts";
import { Dispatcher } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { createHttpServer } from "../src/http.ts";
import { SIGNATURE_HEADER, signedHeaders, TIMESTAMP_HEADER, verify } from "../src/signing.ts";
import { HEARTBEAT_GRACE_MS, LostJobWatcher, SILENCE_LIMIT_MS, parseHeartbeat } from "../src/watcher.ts";
import { startTestPostgres } from "./support/postgres.ts";
import { testTask } from "./support/manifest.ts";

const secret = "h".repeat(40);
const TASK = "scout-ping";

/** A stand-in backend: starts every job under its current boot id and answers status questions. */
const backend = {
  bootId: "boot-1",
  statuses: new Map<string, JobStatus>(),
  statusQuestions: [] as string[],
  statusFails: false,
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
  if (path === MANIFEST_PATH) return reply(200, { tasks: [testTask({ name: TASK, kind: "money", maxAttempts: 1 })] });
  if (path === START_PATH) return reply(200, { status: "started", bootId: backend.bootId });
  if (path === STATUS_PATH) {
    const { jobId } = JSON.parse(body) as { jobId: string };
    backend.statusQuestions.push(jobId);
    if (backend.statusFails) return reply(503, {});
    return reply(200, backend.statuses.get(jobId) ?? { state: "unknown" });
  }
  return reply(404, {});
});

// Starts at real time: recovered jobs carry the start time Postgres recorded.
let clock = Date.now();
const advance = (ms: number) => (clock += ms);

let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let client: ReturnType<typeof createBackendClient>;
let dispatcher: Dispatcher;
let watcher: LostJobWatcher;

async function listen(server: Server) {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

function newDispatcher() {
  return new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: client, now: () => new Date(clock) });
}

/** Queue a ping and hand it to the backend, so it is active and watched. */
async function startJob() {
  const jobId = await dispatcher.addJob(TASK, {});
  await dispatcher.tick();
  assert.ok(dispatcher.handedOut.has(jobId));
  return jobId;
}

const state = async (jobId: string) => (await engine.boss.getJobById(TASK, jobId))?.state;

before(async () => {
  postgres = await startTestPostgres(54404);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
  client = createBackendClient({ backendUrl: await listen(backendServer), sharedSecret: secret });
});

after(async () => {
  await new Promise((resolve) => backendServer.close(resolve));
  await engine.stop(1_000);
  await postgres.close();
});

beforeEach(async () => {
  dispatcher = newDispatcher();
  await dispatcher.applyManifest(await client.getManifest());
  watcher = new LostJobWatcher({ dispatcher, backend: client, now: () => clock });
  backend.bootId = "boot-1";
  backend.statuses.clear();
  backend.statusQuestions.length = 0;
  backend.statusFails = false;
});

test("a job listed in the heartbeat is left alone", async () => {
  const jobId = await startJob();
  advance(HEARTBEAT_GRACE_MS * 3);
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [{ jobId, attempt: 0 }] });
  assert.deepEqual(backend.statusQuestions, []);
  assert.equal(await state(jobId), "active");
  await dispatcher.interrupt(jobId, "test cleanup");
});

test("a missing job the backend finished is recorded with its outcome", async () => {
  const jobId = await startJob();
  backend.statuses.set(jobId, { state: "finished", outcome: "done", result: { pong: true } });
  advance(HEARTBEAT_GRACE_MS + 1);
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [] });
  assert.deepEqual(backend.statusQuestions, [jobId]);
  assert.equal(await state(jobId), "completed");
  assert.equal(dispatcher.handedOut.has(jobId), false);
});

test("a missing job the backend doesn't know is interrupted", async () => {
  const jobId = await startJob();
  advance(HEARTBEAT_GRACE_MS + 1);
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [] });
  const job = await engine.boss.getJobById(TASK, jobId);
  assert.equal(job?.state, "failed");
  assert.deepEqual(job?.output, { error: "interrupted", reason: "backend has no record of the job" });
  assert.equal(dispatcher.handedOut.has(jobId), false);
});

test("a missing job the backend says is still running stays active", async () => {
  const jobId = await startJob();
  backend.statuses.set(jobId, { state: "running" });
  advance(HEARTBEAT_GRACE_MS + 1);
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [] });
  assert.equal(await state(jobId), "active");
  await dispatcher.interrupt(jobId, "test cleanup");
});

test("a job started within the grace period isn't flagged", async () => {
  const jobId = await startJob();
  advance(HEARTBEAT_GRACE_MS - 1);
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [] });
  assert.deepEqual(backend.statusQuestions, []);
  assert.equal(await state(jobId), "active");
  await dispatcher.interrupt(jobId, "test cleanup");
});

test("a new boot id interrupts every job from the old boot at once", async () => {
  const first = await startJob();
  const second = await startJob();
  backend.bootId = "boot-2";
  const third = await startJob();
  // No waiting for the grace period: a restart is certain.
  await watcher.receiveHeartbeat({ bootId: "boot-2", running: [{ jobId: third, attempt: 0 }] });
  assert.deepEqual(backend.statusQuestions, [], "no questions needed");
  for (const jobId of [first, second]) {
    assert.deepEqual((await engine.boss.getJobById(TASK, jobId))?.output, { error: "interrupted", reason: "backend restarted" });
  }
  assert.equal(await state(third), "active");
  await dispatcher.interrupt(third, "test cleanup");
});

test("after two minutes without heartbeats, every job is asked about", async () => {
  const finished = await startJob();
  const lost = await startJob();
  backend.statuses.set(finished, { state: "finished", outcome: "failed", error: "boom" });
  advance(SILENCE_LIMIT_MS - 1);
  await watcher.checkSilence();
  assert.deepEqual(backend.statusQuestions, [], "not yet");
  advance(1);
  await watcher.checkSilence();
  assert.deepEqual(backend.statusQuestions.sort(), [finished, lost].sort());
  assert.deepEqual((await engine.boss.getJobById(TASK, finished))?.output, { error: "boom" });
  assert.equal(await state(lost), "failed");
  // It doesn't ask again on every check while still silent.
  advance(30_000);
  await watcher.checkSilence();
  assert.equal(backend.statusQuestions.length, 2);
});

test("when the backend can't answer, the job is kept and asked about again later", async () => {
  const jobId = await startJob();
  backend.statusFails = true;
  advance(HEARTBEAT_GRACE_MS + 1);
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [] });
  assert.equal(await state(jobId), "active");
  assert.equal(dispatcher.handedOut.has(jobId), true);
  backend.statusFails = false;
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [] });
  assert.equal(await state(jobId), "failed");
});

test("after scout-jobs restarts, active jobs are recovered and watched again", async () => {
  const kept = await startJob();
  const lost = await startJob();
  // A fresh process: empty record, same database.
  dispatcher = newDispatcher();
  await dispatcher.applyManifest(await client.getManifest());
  await dispatcher.recoverActiveJobs();
  assert.equal(dispatcher.handedOut.get(kept)?.bootId, null);
  watcher = new LostJobWatcher({ dispatcher, backend: client, now: () => clock });
  advance(HEARTBEAT_GRACE_MS + 1);
  // The backend did not restart; a recovered job is not interrupted just for having no boot id.
  await watcher.receiveHeartbeat({ bootId: "boot-1", running: [{ jobId: kept, attempt: 0 }] });
  assert.equal(dispatcher.handedOut.get(kept)?.bootId, "boot-1", "adopted by the boot that lists it");
  assert.equal(await state(kept), "active");
  assert.equal(await state(lost), "failed");
  await dispatcher.interrupt(kept, "test cleanup");
});

test("heartbeats arrive over the signed API", async () => {
  const api = createHttpServer({ sharedSecret: secret, isDatabaseUp: async () => true, jobs: dispatcher, heartbeats: watcher });
  const base = await listen(api);
  try {
    const post = (value: unknown) => {
      const body = JSON.stringify(value);
      return fetch(`${base}/v1/heartbeat`, {
        method: "POST",
        headers: signedHeaders(secret, { method: "POST", path: "/v1/heartbeat", body }),
        body,
      });
    };
    assert.equal((await post({ bootId: "boot-1", running: [] })).status, 200);
    assert.equal((await post({ bootId: "boot-1" })).status, 400);
    assert.equal((await fetch(`${base}/v1/heartbeat`, { method: "POST", body: "{}" })).status, 401);
  } finally {
    await new Promise((resolve) => api.close(resolve));
  }
  assert.equal(parseHeartbeat({ bootId: "b", running: [{ jobId: "x" }] }), null);
  assert.deepEqual(parseHeartbeat({ bootId: "b", running: [{ jobId: "x", attempt: 0 }] }), {
    bootId: "b",
    running: [{ jobId: "x", attempt: 0 }],
  });
});
