import assert from "node:assert/strict";
import test from "node:test";
import type { AddressInfo } from "node:net";
import { createHttpServer, MAX_BODY_BYTES } from "../src/http.ts";
import { signedHeaders, SIGNATURE_HEADER, TIMESTAMP_HEADER } from "../src/signing.ts";

const secret = "s".repeat(40);

async function withServer(isDatabaseUp: () => Promise<boolean>, run: (base: string) => Promise<void>) {
  const server = createHttpServer({ sharedSecret: secret, isDatabaseUp });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  try {
    await run(`http://127.0.0.1:${port}`);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

test("health reports the service and database, publicly", async () => {
  await withServer(async () => true, async (base) => {
    const response = await fetch(`${base}/health`);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { service: "scout-jobs", status: "ok", database: "up" });
  });
  await withServer(async () => false, async (base) => {
    const response = await fetch(`${base}/health`);
    assert.equal(response.status, 503);
    assert.deepEqual(await response.json(), { service: "scout-jobs", status: "degraded", database: "down" });
  });
});

test("signed API requests are accepted; unsigned, stale or tampered ones are rejected", async () => {
  await withServer(async () => true, async (base) => {
    const body = "{}";
    const good = signedHeaders(secret, { method: "POST", path: "/v1/ping", body });
    const ok = await fetch(`${base}/v1/ping`, { method: "POST", headers: good, body });
    assert.equal(ok.status, 200);
    assert.deepEqual(await ok.json(), { ok: true });

    const unsigned = await fetch(`${base}/v1/ping`, { method: "POST", body });
    assert.equal(unsigned.status, 401);

    const old = signedHeaders(secret, { method: "POST", path: "/v1/ping", body }, new Date(Date.now() - 10 * 60_000));
    assert.equal((await fetch(`${base}/v1/ping`, { method: "POST", headers: old, body })).status, 401);

    const tampered = await fetch(`${base}/v1/ping`, { method: "POST", headers: good, body: "{\"x\":1}" });
    assert.equal(tampered.status, 401);

    const wrongKey = signedHeaders("w".repeat(40), { method: "POST", path: "/v1/ping", body });
    assert.equal((await fetch(`${base}/v1/ping`, { method: "POST", headers: wrongKey, body })).status, 401);

    // A valid signature for one path can't be used on another.
    const forPing = { [TIMESTAMP_HEADER]: good[TIMESTAMP_HEADER], [SIGNATURE_HEADER]: good[SIGNATURE_HEADER] };
    assert.equal((await fetch(`${base}/v1/jobs`, { method: "POST", headers: forPing, body })).status, 401);
  });
});

test("unknown routes are 404 and oversized bodies are refused", async () => {
  await withServer(async () => true, async (base) => {
    assert.equal((await fetch(`${base}/nope`)).status, 404);
    const signedUnknown = signedHeaders(secret, { method: "GET", path: "/v1/unknown", body: "" });
    assert.equal((await fetch(`${base}/v1/unknown`, { headers: signedUnknown })).status, 404);
    const big = "x".repeat(MAX_BODY_BYTES + 1);
    const response = await fetch(`${base}/v1/ping`, { method: "POST", body: big });
    assert.equal(response.status, 413);
  });
});
