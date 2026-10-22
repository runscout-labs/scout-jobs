import assert from "node:assert/strict";
import test from "node:test";
import { parseManifest } from "../src/manifest.ts";

test("a manifest lists tasks by name", () => {
  assert.deepEqual(parseManifest({ tasks: [{ name: "scout-ping", extra: 1 }] }), { tasks: [{ name: "scout-ping" }] });
});

test("malformed manifests are refused", () => {
  assert.throws(() => parseManifest(null), /tasks list/);
  assert.throws(() => parseManifest({ tasks: [{ name: "Bad Name" }] }), /invalid name/);
  assert.throws(() => parseManifest({ tasks: [{ name: "a" }, { name: "a" }] }), /listed twice/);
});
