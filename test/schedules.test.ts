import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { Dispatcher, SCHEDULE_SINGLETON_KEY } from "../src/dispatcher.ts";
import { Engine } from "../src/engine.ts";
import { parseManifest, type Manifest } from "../src/manifest.ts";
import { ManifestLoader } from "../src/manifest-loader.ts";
import { testTask } from "./support/manifest.ts";
import { startTestPostgres } from "./support/postgres.ts";

let postgres: Awaited<ReturnType<typeof startTestPostgres>>;
let engine: Engine;
let dispatcher: Dispatcher;

/** The dispatcher needs a backend client only to start jobs, which these tests don't do. */
const noBackend = {} as ConstructorParameters<typeof Dispatcher>[0]["backend"];

function manifestWith(...tasks: ReturnType<typeof testTask>[]) {
  return parseManifest({ concurrency: 3, tasks });
}

const schedules = async () =>
  (await engine.boss.getSchedules()).map((schedule) => ({
    name: schedule.name,
    cron: schedule.cron,
    timezone: schedule.timezone,
    data: schedule.data,
  }));

before(async () => {
  postgres = await startTestPostgres(54407);
  engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  await engine.start();
});

after(async () => {
  await engine.stop(1_000);
  await postgres.close();
});

beforeEach(async () => {
  for (const schedule of await engine.boss.getSchedules()) await engine.boss.unschedule(schedule.name, schedule.key || undefined);
  await engine.boss.getDb().executeSql("delete from pgboss.job");
  dispatcher = new Dispatcher({ boss: engine.boss, schema: "pgboss", backend: noBackend });
});

test("every schedule in the manifest is registered", async () => {
  await dispatcher.applyManifest(
    manifestWith(
      testTask({ name: "signals", schedule: { cron: "0 */6 * * *", timezone: "UTC", payload: {} } }),
      testTask({ name: "health", schedule: { cron: "30 0 * * *", timezone: "Asia/Kolkata", payload: { full: true } } }),
      testTask({ name: "on-demand" }),
    ),
  );
  assert.deepEqual(
    (await schedules()).sort((a, b) => a.name.localeCompare(b.name)),
    [
      { name: "health", cron: "30 0 * * *", timezone: "Asia/Kolkata", data: { full: true } },
      { name: "signals", cron: "0 */6 * * *", timezone: "UTC", data: {} },
    ],
  );
  const [registered] = await engine.boss.getSchedules("signals");
  assert.equal((registered.options as { singletonKey?: string }).singletonKey, SCHEDULE_SINGLETON_KEY);
});

test("a changed schedule takes effect on the next refresh, and a removed one is unregistered", async () => {
  const signals = (cron: string) => testTask({ name: "signals", schedule: { cron, timezone: "UTC", payload: {} } });
  await dispatcher.applyManifest(manifestWith(signals("0 */6 * * *"), testTask({ name: "tick", schedule: { cron: "*/10 * * * *", timezone: "UTC", payload: {} } })));
  await dispatcher.applyManifest(manifestWith(signals("0 */3 * * *"), testTask({ name: "tick" })));
  assert.deepEqual(await schedules(), [{ name: "signals", cron: "0 */3 * * *", timezone: "UTC", data: {} }]);
  // A task dropped from the manifest altogether loses its schedule too.
  await dispatcher.applyManifest(manifestWith(testTask({ name: "other" })));
  assert.deepEqual(await schedules(), []);
});

test("a tick isn't queued while the previous tick of the same schedule is still waiting", async () => {
  await dispatcher.applyManifest(manifestWith(testTask({ name: "tick", schedule: { cron: "* * * * *", timezone: "UTC", payload: {} } })));
  // Send exactly what pg-boss's scheduler sends for each tick.
  const [schedule] = await engine.boss.getSchedules("tick");
  const tick = () => engine.boss.send("tick", schedule.data ?? {}, schedule.options);
  assert.ok(await tick(), "first tick queued");
  assert.equal(await tick(), null, "second tick skipped while the first waits");
  // Jobs added on demand are never held back by a waiting tick.
  assert.ok(await dispatcher.addJob("tick", {}));
  // Once the waiting tick has started, the next one can be queued.
  await engine.boss.fetch("tick", { batchSize: 5 });
  assert.ok(await tick(), "next tick queued after the first started");
});

test("bad schedules are rejected with a reason", () => {
  const bad = (schedule: unknown) =>
    parseManifest({ tasks: [{ ...testTask(), schedule }] }).rejected.map((problem) => problem.reason);
  assert.match(bad({ cron: "every minute" })[0], /5-field cron/);
  assert.match(bad({ cron: "* * * *" })[0], /5-field cron/);
  assert.match(bad({ cron: "* * * * *", timezone: "Mars/Olympus" })[0], /time zone/);
  assert.match(bad({ cron: "* * * * *", payload: [1] })[0], /payload/);
  const { manifest } = parseManifest({ tasks: [{ ...testTask(), schedule: { cron: "*/10 * * * *" } }] });
  assert.deepEqual(manifest.tasks[0].schedule, { cron: "*/10 * * * *", timezone: "UTC", payload: {} });
});

test("if the manifest can't be reached, the last known one keeps working", async () => {
  const current: Manifest = manifestWith(testTask({ name: "tick", schedule: { cron: "*/5 * * * *", timezone: "UTC", payload: {} } })).manifest;
  let reachable = true;
  let firstLoads = 0;
  const loader = new ManifestLoader({
    backend: {
      getManifest: async () => {
        if (!reachable) throw new Error("backend asleep");
        return { manifest: current, rejected: [] };
      },
    },
    dispatcher,
    onFirstLoad: () => {
      firstLoads += 1;
    },
  });
  assert.equal(await loader.load(), true);
  reachable = false;
  assert.equal(await loader.load(), false);
  assert.equal(dispatcher.hasTask("tick"), true, "tasks are kept");
  assert.equal((await schedules()).length, 1, "schedules are kept");
  reachable = true;
  assert.equal(await loader.load(), true);
  assert.equal(firstLoads, 1, "startup work runs only once");
});

test("the loader keeps asking until the first manifest arrives, then refreshes", async () => {
  let calls = 0;
  const loader = new ManifestLoader({
    backend: {
      getManifest: async () => {
        calls += 1;
        if (calls < 3) throw new Error("not up yet");
        return manifestWith(testTask({ name: "tick" }));
      },
    },
    dispatcher,
  });
  loader.start(5, 20);
  await new Promise((resolve) => setTimeout(resolve, 150));
  loader.stop();
  assert.ok(calls >= 4, `asked ${calls} times`);
  assert.equal(dispatcher.hasTask("tick"), true);
});
