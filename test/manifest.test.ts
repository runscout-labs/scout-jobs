import assert from "node:assert/strict";
import test from "node:test";
import { parseManifest } from "../src/manifest.ts";
import { testTask } from "./support/manifest.ts";

test("a manifest entry carries kind, attempts, backoff and timeout", () => {
  const { manifest, rejected } = parseManifest({ tasks: [{ ...testTask(), extra: 1 }] });
  assert.deepEqual(manifest.tasks, [testTask()]);
  assert.deepEqual(rejected, []);
});

test("backoff is optional and defaults sensibly", () => {
  const { backoff: _ignored, ...withoutBackoff } = testTask();
  const { manifest } = parseManifest({ tasks: [withoutBackoff] });
  assert.deepEqual(manifest.tasks[0].backoff, { delaySeconds: 30, maxDelaySeconds: 900 });
});

test("a bad entry is rejected with its reason while the others are kept", () => {
  const { manifest, rejected } = parseManifest({
    tasks: [
      testTask({ name: "good" }),
      testTask({ name: "money-retry", kind: "money", maxAttempts: 3 }),
      { ...testTask({ name: "no-kind" }), kind: "cheap" },
      testTask({ name: "no-timeout", timeoutSeconds: 0 }),
      testTask({ name: "bad-backoff", backoff: { delaySeconds: 60, maxDelaySeconds: 10 } }),
      { name: "Bad Name" },
      testTask({ name: "good" }),
    ],
  });
  assert.deepEqual(manifest.tasks.map((task) => task.name), ["good"]);
  assert.deepEqual(rejected, [
    { task: "money-retry", reason: "money tasks run once, so maxAttempts must be 1" },
    { task: "no-kind", reason: `kind must be "money" or "free"` },
    { task: "no-timeout", reason: "timeoutSeconds must be from 10 to 86400" },
    { task: "bad-backoff", reason: "backoff.maxDelaySeconds must not be below delaySeconds" },
    { task: "#5", reason: "invalid name" },
    { task: "good", reason: "listed twice" },
  ]);
});

test("a manifest that isn't a task list is refused outright", () => {
  assert.throws(() => parseManifest(null), /tasks list/);
  assert.throws(() => parseManifest({ tasks: "nope" }), /tasks list/);
});
