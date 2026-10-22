import assert from "node:assert/strict";
import test from "node:test";
import { Engine } from "../src/engine.ts";
import { startTestPostgres } from "./support/postgres.ts";

test("pg-boss creates its schema on first start and keeps data across restarts", async () => {
  const postgres = await startTestPostgres(54401);
  try {
    // PGlite serves one connection at a time.
    const first = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
    await first.start();
    assert.equal(await first.boss.isInstalled(), true);
    assert.equal(await first.isDatabaseUp(), true);
    await first.boss.createQueue("restart-check");
    const jobId = await first.boss.send("restart-check", { kept: true });
    assert.ok(jobId);
    await first.stop(1_000);

    const second = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
    await second.start();
    const [job] = await second.boss.findJobs<{ kept: boolean }>("restart-check", { id: jobId! });
    assert.equal(job?.data.kept, true, "a job queued before the restart is still there");
    await second.stop(1_000);
  } finally {
    await postgres.close();
  }
});

test("the database check reports down when the database is unreachable", async () => {
  const postgres = await startTestPostgres(54402);
  const engine = new Engine({ databaseUrl: postgres.url, schema: "pgboss", maxConnections: 1 });
  try {
    await engine.start();
    assert.equal(await engine.isDatabaseUp(), true);
    await postgres.stopServer();
    assert.equal(await engine.isDatabaseUp(), false);
  } finally {
    await engine.stop(1_000).catch(() => undefined);
    await postgres.close();
  }
});
