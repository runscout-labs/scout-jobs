import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import { MAX_SKEW_SECONDS, canonicalString, sign, signedHeaders, verify, TIMESTAMP_HEADER, SIGNATURE_HEADER } from "../src/signing.ts";

// Produced from the spec with plain node:crypto, not with ../src/signing.ts.
// The Scout backend runs the same vectors to prove both sides sign identically.
const { secret, vectors } = JSON.parse(readFileSync(new URL("./signing-vectors.json", import.meta.url), "utf8")) as {
  secret: string;
  vectors: Array<{ name: string; method: string; path: string; timestamp: string; body: string; canonical: string; signature: string }>;
};

test("signatures match the published vectors", () => {
  for (const vector of vectors) {
    assert.equal(canonicalString(vector), vector.canonical, vector.name);
    assert.equal(sign(secret, vector), vector.signature, vector.name);
  }
});

const at = (timestamp: string, offsetSeconds = 0) => new Date((Number(timestamp) + offsetSeconds) * 1000);

test("a correctly signed request is accepted within the time window", () => {
  for (const vector of vectors) {
    const request = { ...vector, signature: vector.signature };
    assert.deepEqual(verify(secret, request, at(vector.timestamp)), { ok: true });
    assert.deepEqual(verify(secret, request, at(vector.timestamp, MAX_SKEW_SECONDS)), { ok: true });
    assert.deepEqual(verify(secret, request, at(vector.timestamp, -MAX_SKEW_SECONDS)), { ok: true });
  }
});

test("missing, stale, tampered or wrongly keyed requests are rejected", () => {
  const vector = vectors[1];
  const now = at(vector.timestamp);
  const base = { ...vector, signature: vector.signature };
  assert.deepEqual(verify(secret, { ...base, signature: undefined }, now), { ok: false, reason: "missing" });
  assert.deepEqual(verify(secret, { ...base, timestamp: undefined }, now), { ok: false, reason: "missing" });
  assert.deepEqual(verify(secret, base, at(vector.timestamp, MAX_SKEW_SECONDS + 1)), { ok: false, reason: "stale" });
  assert.deepEqual(verify(secret, base, at(vector.timestamp, -(MAX_SKEW_SECONDS + 1))), { ok: false, reason: "stale" });
  assert.deepEqual(verify(secret, { ...base, body: base.body + " " }, now), { ok: false, reason: "invalid" });
  assert.deepEqual(verify(secret, { ...base, path: "/v1/jobs" }, now), { ok: false, reason: "invalid" });
  assert.deepEqual(verify(secret, { ...base, method: "PUT" }, now), { ok: false, reason: "invalid" });
  assert.deepEqual(verify(`${secret}x`, base, now), { ok: false, reason: "invalid" });
  assert.deepEqual(verify(secret, { ...base, signature: "v1=deadbeef" }, now), { ok: false, reason: "invalid" });
  assert.deepEqual(verify(secret, { ...base, timestamp: "not-a-number" }, now), { ok: false, reason: "invalid" });
});

test("signedHeaders produces headers that verify", () => {
  const now = new Date("2026-10-22T10:00:00Z");
  const request = { method: "POST", path: "/v1/ping", body: "{}" };
  const headers = signedHeaders(secret, request, now);
  assert.equal(headers[TIMESTAMP_HEADER], String(Math.floor(now.getTime() / 1000)));
  assert.deepEqual(
    verify(secret, { ...request, timestamp: headers[TIMESTAMP_HEADER], signature: headers[SIGNATURE_HEADER] }, now),
    { ok: true },
  );
});
