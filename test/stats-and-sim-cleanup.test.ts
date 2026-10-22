import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import type { AddressInfo } from "node:net";
import { Dispatcher } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { createHttpServer } from "../src/http.ts";
import { parseManifest } from "../src/manifest.ts";
import { signedHeaders } from "../src/signing.ts";
import { testTask } from "./support/manifest.ts";
import { startTestPostgres } from "./support/postgres.ts";

const secret = "c".repeat(40);
let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let dispatcher: Dispatcher;

before(async () => {
  postgres = await startTestPostgres(54409);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
  dispatcher = new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: {} as ConstructorParameters<typeof Dispatcher>[0]["backend"] });
  await dispatcher.applyManifest(parseManifest({ tasks: [testTask({ name: "scout-sim-send" }), testTask({ name: "real-task" })] }));
});

after(async () => {
  await engine.stop(1_000);
  await postgres.close();
});

const sql = (text: string, values?: unknown[]) => engine.boss.getDb().executeSql(text, values as never);

test("stats give each task's completions, failures, queue waits and backlog", async () => {
  const since = new Date(Date.now() - 60_000);
  const done = await dispatcher.addJob("scout-sim-send", {});
  const failed = await dispatcher.addJob("scout-sim-send", {});
  await dispatcher.addJob("scout-sim-send", {}); // still waiting
  // Started 4 s and 10 s after they were due; one finished, one failed.
  await sql(`update pgboss.job set state = 'completed', started_on = created_on + interval '4 seconds', completed_on = now() where id = $1`, [done]);
  await sql(`update pgboss.job set state = 'failed', started_on = created_on + interval '10 seconds', completed_on = now() where id = $1`, [failed]);
  const [send] = (await dispatcher.stats(since)).filter((row) => row.name === "scout-sim-send");
  assert.equal(send.completed, 1);
  assert.equal(send.failed, 1);
  assert.equal(send.waiting, 1);
  assert.equal(send.running, 0);
  assert.equal(send.max_wait_s, 10);
  assert.ok(send.p95_wait_s >= 9 && send.p95_wait_s <= 10, `p95 ${send.p95_wait_s}`);
});

test("the simulation's cleanup deletes its own jobs and nothing else", async () => {
  const real = await dispatcher.addJob("real-task", {});
  assert.ok((await dispatcher.deleteSimulationJobs()) >= 3);
  const { rows } = await sql("select name from pgboss.job");
  assert.deepEqual(rows, [{ name: "real-task" }]);
  assert.ok(await engine.boss.getJobById("real-task", real));
});

test("stats and cleanup are signed API calls", async () => {
  const api = createHttpServer({ sharedSecret: secret, isDatabaseUp: async () => true, jobs: dispatcher });
  await new Promise<void>((resolve) => api.listen(0, "127.0.0.1", resolve));
  const base = `http://127.0.0.1:${(api.address() as AddressInfo).port}`;
  try {
    const path = `/v1/stats?since=${encodeURIComponent(new Date(Date.now() - 60_000).toISOString())}`;
    const stats = await fetch(`${base}${path}`, { headers: signedHeaders(secret, { method: "GET", path, body: "" }) });
    assert.equal(stats.status, 200);
    const body = (await stats.json()) as { tasks: Array<{ name: string }>; handedOut: number };
    assert.ok(body.tasks.some((task) => task.name === "real-task"));
    assert.equal(body.handedOut, 0);
    assert.equal((await fetch(`${base}${path}`)).status, 401);
    const badPath = "/v1/stats?since=yesterday";
    assert.equal((await fetch(`${base}${badPath}`, { headers: signedHeaders(secret, { method: "GET", path: badPath, body: "" }) })).status, 400);
    const cleanup = await fetch(`${base}/v1/sim/cleanup`, {
      method: "POST",
      headers: signedHeaders(secret, { method: "POST", path: "/v1/sim/cleanup", body: "" }),
    });
    assert.deepEqual(await cleanup.json(), { deleted: 0 });
  } finally {
    await new Promise((resolve) => api.close(resolve));
  }
});
