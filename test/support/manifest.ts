import type { TaskSettings } from "../../src/manifest.ts";

/** A complete, valid manifest entry for tests. */
export function testTask(overrides: Partial<TaskSettings> = {}): TaskSettings {
  return {
    name: "scout-ping",
    kind: "free",
    maxAttempts: 3,
    backoff: { delaySeconds: 10, maxDelaySeconds: 60 },
    timeoutSeconds: 900,
    concurrency: 3,
    ...overrides,
  };
}
