import assert from "node:assert/strict";
import test from "node:test";
import { spawnSync } from "node:child_process";
import { ConfigError, loadConfig } from "../src/config.ts";

const valid = {
  DATABASE_URL: "postgresql://postgres.ref:pw@aws-0-eu-central-1.pooler.supabase.com:5432/postgres",
  BACKEND_URL: "https://scout-service.onrender.com/",
  SCOUT_JOBS_SECRET: "x".repeat(32),
};

test("a complete environment loads, with sensible defaults", () => {
  const config = loadConfig(valid);
  assert.equal(config.backendUrl, "https://scout-service.onrender.com");
  assert.equal(config.port, 3000);
  assert.equal(config.databaseSchema, "pgboss");
  assert.equal(config.databaseMaxConnections, 5);
  assert.equal(loadConfig({ ...valid, PORT: "10000", PGBOSS_SCHEMA: "jobs" }).port, 10000);
});

test("every missing setting is reported at once", () => {
  assert.throws(() => loadConfig({}), (error: unknown) => {
    assert.ok(error instanceof ConfigError);
    for (const name of ["DATABASE_URL", "BACKEND_URL", "SCOUT_JOBS_SECRET"]) assert.match(error.message, new RegExp(`${name} is missing`));
    return true;
  });
});

test("bad values are rejected with a clear reason", () => {
  assert.throws(() => loadConfig({ ...valid, SCOUT_JOBS_SECRET: "short" }), /at least 32 characters/);
  assert.throws(() => loadConfig({ ...valid, DATABASE_URL: "mysql://x" }), /postgres:\/\//);
  assert.throws(() => loadConfig({ ...valid, BACKEND_URL: "ftp://x" }), /http\(s\) URL/);
  assert.throws(() => loadConfig({ ...valid, BACKEND_URL: "not a url" }), /http\(s\) URL/);
  assert.throws(() => loadConfig({ ...valid, PORT: "99999" }), /PORT/);
  assert.throws(() => loadConfig({ ...valid, PGBOSS_SCHEMA: "drop table;" }), /PGBOSS_SCHEMA/);
  assert.throws(() => loadConfig({ ...valid, DATABASE_MAX_CONNECTIONS: "0" }), /DATABASE_MAX_CONNECTIONS/);
});

test("the service refuses to start without its settings", () => {
  const result = spawnSync(process.execPath, ["src/main.ts"], { env: { PATH: process.env.PATH }, encoding: "utf8", timeout: 20_000 });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /DATABASE_URL is missing/);
});
