import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createBackendClient, MANIFEST_PATH, START_PATH, type StartRequest } from "../src/backend-client.ts";
import { Dispatcher, idempotentJobId } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { createHttpServer, MAX_BATCH_JOBS } from "../src/http.ts";
import { SIGNATURE_HEADER, signedHeaders, TIMESTAMP_HEADER, verify } from "../src/signing.ts";
import { testTask } from "./support/manifest.ts";
import { startTestPostgres } from "./support/postgres.ts";

const secret = "l".repeat(40);
const manifest = {
  concurrency: 3,
  tasks: [
    testTask({ name: "enrich", kind: "money", maxAttempts: 1, concurrency: 1 }),
    testTask({ name: "draft", kind: "money", maxAttempts: 1, concurrency: 1 }),
    testTask({ name: "sync", concurrency: 10 }), // capped at the overall 3
  ],
};

/** A backend that starts everything and never finishes, so started jobs stay running. */
const starts: StartRequest[] = [];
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
  if (path === MANIFEST_PATH) return response.end(JSON.stringify(manifest));
  if (path === START_PATH) {
    starts.push(JSON.parse(body));
    return response.end(JSON.stringify({ status: "started", bootId: "boot-1" }));
  }
  response.end("{}");
});

let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let client: ReturnType<typeof createBackendClient>;
let dispatcher: Dispatcher;

async function listen(server: Server) {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

const running = (task?: string) => [...dispatcher.handedOut.values()].filter((job) => !task || job.task === task).length;

before(async () => {
  postgres = await startTestPostgres(54406);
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
  await engine.boss.getDb().executeSql("delete from pgboss.job");
  starts.length = 0;
  dispatcher = new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: client });
  await dispatcher.applyManifest(await client.getManifest());
});

test("the overall limit is never exceeded", async () => {
  for (let i = 0; i < 6; i += 1) await dispatcher.addJob("sync", { i });
  await dispatcher.tick();
  assert.equal(running(), 3);
  await dispatcher.tick();
  await dispatcher.tick();
  assert.equal(running(), 3, "still 3 while those run");
});

test("each task's own limit is respected", async () => {
  for (let i = 0; i < 3; i += 1) {
    await dispatcher.addJob("enrich", { i });
    await dispatcher.addJob("draft", { i });
  }
  for (let i = 0; i < 4; i += 1) await dispatcher.tick();
  assert.equal(running("enrich"), 1);
  assert.equal(running("draft"), 1);
});

test("the overall limit applies across tasks", async () => {
  await dispatcher.addJob("enrich", {});
  await dispatcher.addJob("draft", {});
  for (let i = 0; i < 5; i += 1) await dispatcher.addJob("sync", { i });
  for (let i = 0; i < 4; i += 1) await dispatcher.tick();
  assert.equal(running(), 3);
});

test("a free slot is taken by the next job once one finishes", async () => {
  await dispatcher.addJob("enrich", { n: 1 });
  await dispatcher.addJob("enrich", { n: 2 });
  await dispatcher.tick();
  const [first] = [...dispatcher.handedOut.keys()];
  await dispatcher.recordReport({ jobId: first, task: "enrich", attempt: 0, outcome: "done" });
  await dispatcher.tick();
  assert.equal(running("enrich"), 1);
  assert.deepEqual(starts.map((start) => (start.payload as { n: number }).n), [1, 2]);
});

test("two jobs with the same limit key never run together; different keys run in parallel", async () => {
  const sameAccount = [
    await dispatcher.addJob("sync", { account: 1 }, { limitKey: "gmail:acct-1" }),
    await dispatcher.addJob("sync", { account: 1 }, { limitKey: "gmail:acct-1" }),
  ];
  const other = await dispatcher.addJob("sync", { account: 2 }, { limitKey: "gmail:acct-2" });
  await dispatcher.tick();
  await dispatcher.tick();
  const runningSame = sameAccount.filter((jobId) => dispatcher.handedOut.has(jobId));
  assert.equal(runningSame.length, 1, "only one sync of that account runs");
  assert.equal(dispatcher.handedOut.has(other), true, "the other account runs alongside it");

  await dispatcher.recordReport({ jobId: runningSame[0], task: "sync", attempt: 0, outcome: "done" });
  await dispatcher.tick();
  const waiting = sameAccount.find((jobId) => jobId !== runningSame[0])!;
  assert.equal(dispatcher.handedOut.has(waiting), true, "the second runs once the first is done");
});

test("a repeat add with the same idempotency key returns the existing job and creates nothing", async () => {
  const [first] = await dispatcher.add([{ task: "enrich", payload: { v: 1 }, idempotencyKey: "lead-enrichment:42" }]);
  const [again] = await dispatcher.add([{ task: "enrich", payload: { v: 2 }, idempotencyKey: "lead-enrichment:42" }]);
  assert.deepEqual(first, { jobId: idempotentJobId("enrich", "lead-enrichment:42"), created: true });
  assert.deepEqual(again, { jobId: first.jobId, created: false });
  const { rows } = await engine.boss.getDb().executeSql("select data from pgboss.job where name = 'enrich'");
  assert.deepEqual(rows, [{ data: { v: 1 } }], "one job, with the first payload");

  // Still true after the job has finished.
  await dispatcher.tick();
  await dispatcher.recordReport({ jobId: first.jobId, task: "enrich", attempt: 0, outcome: "done" });
  const [late] = await dispatcher.add([{ task: "enrich", idempotencyKey: "lead-enrichment:42" }]);
  assert.deepEqual(late, { jobId: first.jobId, created: false });

  // The same key for another task is a different job.
  const [draft] = await dispatcher.add([{ task: "draft", idempotencyKey: "lead-enrichment:42" }]);
  assert.equal(draft.created, true);
  assert.notEqual(draft.jobId, first.jobId);
});

test("a job with a not-before time doesn't start early", async () => {
  const later = await dispatcher.addJob("sync", {}, { notBefore: new Date(Date.now() + 60 * 60_000) });
  const due = await dispatcher.addJob("sync", {}, { notBefore: new Date(Date.now() - 1_000) });
  await dispatcher.tick();
  assert.equal(dispatcher.handedOut.has(due), true);
  assert.equal(dispatcher.handedOut.has(later), false);
  await engine.boss.getDb().executeSql("update pgboss.job set start_after = now() where id = $1", [later]);
  await dispatcher.tick();
  assert.equal(dispatcher.handedOut.has(later), true, "starts once its time comes");
});

test("one task's backlog doesn't keep another task waiting", async () => {
  for (let i = 0; i < 6; i += 1) await dispatcher.addJob("sync", { i });
  await dispatcher.addJob("enrich", {});
  for (let i = 0; i < 3; i += 1) {
    await dispatcher.tick();
    for (const [jobId, job] of [...dispatcher.handedOut]) {
      await dispatcher.recordReport({ jobId, task: job.task, attempt: job.attempt, outcome: "done" });
    }
  }
  assert.ok(starts.some((start) => start.task === "enrich"), "enrich got a turn");
});

test("a batch add over the API creates every job and applies the same rules to each", async () => {
  const api = createHttpServer({ sharedSecret: secret, isDatabaseUp: async () => true, jobs: dispatcher });
  const base = await listen(api);
  const post = async (path: string, value: unknown) => {
    const body = JSON.stringify(value);
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers: signedHeaders(secret, { method: "POST", path, body }),
      body,
    });
    return { status: response.status, body: (await response.json()) as Record<string, unknown> };
  };
  try {
    const notBefore = new Date(Date.now() + 60 * 60_000).toISOString();
    const batch = await post("/v1/jobs/batch", {
      jobs: [
        { task: "sync", payload: { n: 1 }, idempotencyKey: "send:1", limitKey: "enrollment:a" },
        { task: "sync", payload: { n: 2 }, idempotencyKey: "send:1" },
        { task: "sync", payload: { n: 3 }, notBefore },
      ],
    });
    assert.equal(batch.status, 201);
    const results = batch.body.jobs as Array<{ jobId: string; created: boolean }>;
    assert.deepEqual(results.map((result) => result.created), [true, false, true]);
    assert.equal(results[0].jobId, results[1].jobId);
    const queued = await engine.boss.getJobById("sync", results[2].jobId);
    assert.equal(queued?.startAfter.toISOString(), notBefore);
    const grouped = await engine.boss.getDb().executeSql("select group_id from pgboss.job where id = $1", [results[0].jobId]);
    assert.equal((grouped.rows[0] as { group_id: string }).group_id, "enrollment:a");

    // A batch with one bad job adds nothing.
    const before = (await engine.boss.getDb().executeSql("select count(*)::int as n from pgboss.job")).rows[0];
    const bad = await post("/v1/jobs/batch", { jobs: [{ task: "sync" }, { task: "nope" }] });
    assert.equal(bad.status, 400);
    const afterBad = (await engine.boss.getDb().executeSql("select count(*)::int as n from pgboss.job")).rows[0];
    assert.deepEqual(afterBad, before);

    const tooMany = await post("/v1/jobs/batch", { jobs: Array.from({ length: MAX_BATCH_JOBS + 1 }, () => ({ task: "sync" })) });
    assert.equal(tooMany.status, 400);
    assert.equal((await post("/v1/jobs", { task: "sync", notBefore: "not a date" })).status, 400);
    const single = await post("/v1/jobs", { task: "sync", idempotencyKey: "send:1" });
    assert.deepEqual(single, { status: 201, body: { jobId: results[0].jobId, created: false } });
  } finally {
    await new Promise((resolve) => api.close(resolve));
  }
});

test("the manifest's limits are checked", async () => {
  const { parseManifest } = await import("../src/manifest.ts");
  assert.equal(parseManifest({ tasks: [testTask({ concurrency: undefined as unknown as number })] }).manifest.tasks[0].concurrency, 3);
  assert.equal(parseManifest({ concurrency: 2, tasks: [testTask({ concurrency: 5 })] }).manifest.tasks[0].concurrency, 2);
  assert.match(parseManifest({ tasks: [testTask({ concurrency: 0 })] }).rejected[0].reason, /concurrency/);
  assert.throws(() => parseManifest({ concurrency: 0, tasks: [] }), /concurrency/);
});
