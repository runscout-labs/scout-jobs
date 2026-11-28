import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createBackendClient, MANIFEST_PATH, START_PATH, type StartRequest } from "../src/backend-client.ts";
import { DISPATCH_INTERVAL_MS, Dispatcher } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { SIGNATURE_HEADER, TIMESTAMP_HEADER, verify } from "../src/signing.ts";
import { testTask } from "./support/manifest.ts";
import { startTestPostgres } from "./support/postgres.ts";

// Every dispatcher query goes to Supabase and Render bills it as outbound
// traffic, so an idle dispatcher must stay quiet.

const secret = "q".repeat(40);
const manifest = {
  concurrency: 5,
  tasks: Array.from({ length: 20 }, (_, i) => testTask({ name: `task-${i}`, concurrency: 2 })),
};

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
let fetched: string[] = [];

async function listen(server: Server) {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

async function until(check: () => boolean, timeoutMs = 3_000) {
  const end = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > end) throw new Error("timed out waiting");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

before(async () => {
  postgres = await startTestPostgres(54410);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
  client = createBackendClient({ backendUrl: await listen(backendServer), sharedSecret: secret });
  // Count the per-task fetches pg-boss is asked for.
  const original = engine.boss.fetch.bind(engine.boss);
  engine.boss.fetch = ((name: string, options?: object) => {
    fetched.push(name);
    return original(name, options as never);
  }) as typeof engine.boss.fetch;
});

after(async () => {
  await dispatcher?.stop();
  await new Promise((resolve) => backendServer.close(resolve));
  await engine.stop(1_000);
  await postgres.close();
});

beforeEach(async () => {
  await dispatcher?.stop();
  await engine.boss.getDb().executeSql("delete from pgboss.job");
  starts.length = 0;
  dispatcher = new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: client });
  await dispatcher.applyManifest(await client.getManifest());
  fetched = [];
});

test("the dispatcher looks for work every 10 seconds, not every 2", () => {
  assert.equal(DISPATCH_INTERVAL_MS, 10_000);
});

test("with nothing queued, a round fetches no task at all", async () => {
  await dispatcher.tick();
  await dispatcher.tick();
  assert.deepEqual(fetched, [], "twenty tasks, zero fetches");
});

test("only tasks with a due job are fetched", async () => {
  await dispatcher.addJob("task-3", {});
  await dispatcher.addJob("task-17", {});
  await dispatcher.tick();
  assert.deepEqual([...fetched].sort(), ["task-17", "task-3"]);
  assert.deepEqual(starts.map((start) => start.task).sort(), ["task-17", "task-3"]);
});

test("a job waiting for its start time is not fetched early", async () => {
  await dispatcher.add([{ task: "task-5", notBefore: new Date(Date.now() + 60 * 60_000) }]);
  await dispatcher.tick();
  assert.deepEqual(fetched, []);
  assert.equal(starts.length, 0);
});

test("a task already at its limit is not fetched", async () => {
  for (let i = 0; i < 3; i += 1) await dispatcher.addJob("task-0", { i });
  await dispatcher.tick();
  assert.equal(starts.length, 2, "task limit is 2");
  fetched = [];
  await dispatcher.tick();
  assert.deepEqual(fetched, [], "the third job waits without a fetch");
});

test("adding a job starts it at once, without waiting for the next round", async () => {
  dispatcher.start();
  await until(() => !(dispatcher as unknown as { ticking: unknown }).ticking);
  await dispatcher.addJob("task-1", {});
  await until(() => starts.length === 1, 2_000);
  assert.equal(starts[0].task, "task-1");
});

test("a finished job lets the next one in its queue start at once", async () => {
  dispatcher.start();
  await dispatcher.add([{ task: "task-2", payload: { n: 1 } }, { task: "task-2", payload: { n: 2 } }, { task: "task-2", payload: { n: 3 } }]);
  await until(() => starts.length === 2);
  const [jobId, job] = [...dispatcher.handedOut][0];
  await dispatcher.recordReport({ jobId, task: job.task, attempt: job.attempt, outcome: "done" });
  await until(() => starts.length === 3, 2_000);
});
