import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createBackendClient, MANIFEST_PATH, START_PATH, type StartRequest } from "../src/backend-client.ts";
import { Dispatcher } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { createHttpServer } from "../src/http.ts";
import { SIGNATURE_HEADER, signedHeaders, TIMESTAMP_HEADER, verify } from "../src/signing.ts";
import { startTestPostgres } from "./support/postgres.ts";
import { testTask } from "./support/manifest.ts";

const secret = "t".repeat(40);

/** A stand-in Scout backend that checks signatures the same way the real one must. */
function fakeBackend() {
  const starts: StartRequest[] = [];
  let startReply: unknown = { status: "started", bootId: "boot-1" };
  const server = createServer(async (request, response) => {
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
    const reply = (status: number, value: unknown) => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(JSON.stringify(value));
    };
    if (!signed.ok) return reply(401, { error: "unauthorized" });
    if (path === MANIFEST_PATH) return reply(200, { tasks: [testTask({ kind: "money", maxAttempts: 1 })] });
    if (path === START_PATH) {
      starts.push(JSON.parse(body));
      return reply(200, startReply);
    }
    return reply(404, {});
  });
  return {
    server,
    starts,
    setStartReply(value: unknown) {
      startReply = value;
    },
  };
}

async function listen(server: Server) {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let backend: ReturnType<typeof fakeBackend>;
let dispatcher: Dispatcher;
let api: Server;
let apiUrl: string;

async function signedPost(path: string, value: unknown, key = secret) {
  const body = JSON.stringify(value);
  const response = await fetch(`${apiUrl}${path}`, {
    method: "POST",
    headers: { ...signedHeaders(key, { method: "POST", path, body }), "content-type": "application/json" },
    body,
  });
  return { status: response.status, body: await response.json() };
}

before(async () => {
  postgres = await startTestPostgres(54403);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
  backend = fakeBackend();
  const client = createBackendClient({ backendUrl: await listen(backend.server), sharedSecret: secret });
  dispatcher = new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: client });
  await dispatcher.applyManifest(await client.getManifest());
  api = createHttpServer({ sharedSecret: secret, isDatabaseUp: async () => true, jobs: dispatcher });
  apiUrl = await listen(api);
});

after(async () => {
  await new Promise((resolve) => api.close(resolve));
  await new Promise((resolve) => backend.server.close(resolve));
  await engine.stop(1_000);
  await postgres.close();
});

test("the manifest is loaded from the backend and gives each task a queue", async () => {
  assert.equal(dispatcher.hasTask("scout-ping"), true);
  assert.ok(await engine.boss.getQueue("scout-ping"));
  // Loading the same manifest again is harmless.
  await dispatcher.applyManifest({ manifest: { concurrency: 3, tasks: [testTask({ kind: "money", maxAttempts: 1 })] } });
});

test("a ping job runs end to end: added, started on the backend, reported done, completed", async () => {
  const added = await signedPost("/v1/jobs", { task: "scout-ping", payload: { hello: "world" } });
  assert.equal(added.status, 201);
  const { jobId } = added.body as { jobId: string };

  await dispatcher.tick();
  const start = backend.starts.at(-1);
  assert.deepEqual(start, { jobId, task: "scout-ping", attempt: 0, payload: { hello: "world" } });
  assert.equal(dispatcher.handedOut.get(jobId)?.bootId, "boot-1");
  assert.equal((await engine.boss.getJobById("scout-ping", jobId))?.state, "active");

  const report = { jobId, task: "scout-ping", attempt: 0, outcome: "done", result: { pong: true } };
  assert.deepEqual(await signedPost("/v1/jobs/report", report), { status: 200, body: { confirmed: true } });
  const job = await engine.boss.getJobById("scout-ping", jobId);
  assert.equal(job?.state, "completed");
  assert.deepEqual(job?.output, { result: { pong: true } });
  assert.equal(dispatcher.handedOut.has(jobId), false);

  // The backend re-sends when it missed our confirmation: confirmed again, nothing changes.
  assert.equal((await signedPost("/v1/jobs/report", report)).status, 200);
  assert.equal((await engine.boss.getJobById("scout-ping", jobId))?.state, "completed");
});

test("a failed report marks the job failed", async () => {
  const { body } = await signedPost("/v1/jobs", { task: "scout-ping" });
  const { jobId } = body as { jobId: string };
  await dispatcher.tick();
  await signedPost("/v1/jobs/report", { jobId, task: "scout-ping", attempt: 0, outcome: "failed", error: "boom" });
  const job = await engine.boss.getJobById("scout-ping", jobId);
  assert.equal(job?.state, "failed");
  assert.deepEqual(job?.output, { error: "boom" });
});

test("a job the backend rejects is failed, not left hanging", async () => {
  backend.setStartReply({ status: "rejected", reason: "unknown_task" });
  try {
    const { body } = await signedPost("/v1/jobs", { task: "scout-ping" });
    const { jobId } = body as { jobId: string };
    await dispatcher.tick();
    assert.equal((await engine.boss.getJobById("scout-ping", jobId))?.state, "failed");
    assert.equal(dispatcher.handedOut.has(jobId), false);
  } finally {
    backend.setStartReply({ status: "started", bootId: "boot-1" });
  }
});

test("the backend refuses a start signed with the wrong secret", async () => {
  const client = createBackendClient({
    backendUrl: `http://127.0.0.1:${(backend.server.address() as AddressInfo).port}`,
    sharedSecret: "w".repeat(40),
  });
  assert.deepEqual(await client.startJob({ jobId: "x", task: "scout-ping", attempt: 0, payload: {} }), {
    status: "rejected",
    reason: "signature",
  });
});

test("bad add-job and report requests are refused", async () => {
  assert.equal((await signedPost("/v1/jobs", { task: "no-such-task" })).status, 400);
  assert.equal((await signedPost("/v1/jobs", { task: "scout-ping" }, "w".repeat(40))).status, 401);
  assert.equal((await signedPost("/v1/jobs/report", { jobId: "x" })).status, 400);
  const unknown = { jobId: "00000000-0000-4000-8000-000000000000", task: "scout-ping", attempt: 0, outcome: "done" };
  assert.equal((await signedPost("/v1/jobs/report", unknown)).status, 404);
});

test("a job can be looked up by id over the signed API", async () => {
  const { body } = await signedPost("/v1/jobs", { task: "scout-ping" });
  const { jobId } = body as { jobId: string };
  const get = async (path: string, key = secret) => {
    const response = await fetch(`${apiUrl}${path}`, { headers: signedHeaders(key, { method: "GET", path, body: "" }) });
    return { status: response.status, body: (await response.json()) as Record<string, unknown> };
  };
  const found = await get(`/v1/jobs/${jobId}`);
  assert.equal(found.status, 200);
  assert.equal(found.body.jobId, jobId);
  assert.equal(found.body.task, "scout-ping");
  assert.equal(found.body.state, "created");
  assert.equal(found.body.attempt, 0);
  assert.equal((await get("/v1/jobs/00000000-0000-4000-8000-0000000000aa")).status, 404);
  assert.equal((await get(`/v1/jobs/${jobId}`, "w".repeat(40))).status, 401);
});
