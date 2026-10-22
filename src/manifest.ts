/**
 * The backend's list of tasks and their settings. scout-jobs holds no task
 * knowledge of its own: everything it knows about a task comes from here.
 */
export type TaskSettings = {
  name: string;
  /**
   * "money" tasks cost provider credits: they run once and are never retried,
   * keeping whatever they saved. "free" tasks retry with growing gaps.
   */
  kind: "money" | "free";
  /** Total attempts, first run included. Always 1 for money tasks. */
  maxAttempts: number;
  /** Gap before the first retry, doubling each time up to the maximum. */
  backoff: { delaySeconds: number; maxDelaySeconds: number };
  /** A job running longer than this is asked about and, unless finished, interrupted. */
  timeoutSeconds: number;
  /** Most jobs of this task running at once. Defaults to the overall limit. */
  concurrency: number;
  /** Run on a timetable as well as on demand. */
  schedule?: TaskSchedule;
};

export type TaskSchedule = {
  /** Standard 5-field cron, e.g. "30 0 * * *" for 00:30 every day. */
  cron: string;
  /** IANA time zone the cron is read in. Defaults to UTC. */
  timezone: string;
  /** Payload each scheduled job gets. */
  payload: Record<string, unknown>;
};

export type Manifest = {
  /** Most jobs running on the backend at once, across all tasks. */
  concurrency: number;
  tasks: TaskSettings[];
};

export const DEFAULT_CONCURRENCY = 3;
const MAX_CONCURRENCY = 50;

export type RejectedTask = { task: string; reason: string };

export class ManifestError extends Error {}

const TASK_NAME = /^[a-z0-9][a-z0-9-]{0,63}$/;
const DEFAULT_BACKOFF = { delaySeconds: 30, maxDelaySeconds: 900 };

const CRON_FIELD = /^[\d*,/\-A-Za-z?LW#]+$/;

function validTimezone(timezone: string) {
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: timezone });
    return true;
  } catch {
    return false;
  }
}

function parseSchedule(raw: unknown, problems: string[]): TaskSchedule | undefined {
  if (raw === undefined || raw === null) return undefined;
  const schedule = raw as Record<string, unknown>;
  const cron = typeof schedule.cron === "string" ? schedule.cron.trim() : "";
  const fields = cron.split(/\s+/);
  if (fields.length !== 5 || !fields.every((field) => CRON_FIELD.test(field)))
    problems.push("schedule.cron must be a 5-field cron expression");
  const timezone = schedule.timezone ?? "UTC";
  if (typeof timezone !== "string" || !validTimezone(timezone)) problems.push("schedule.timezone must be an IANA time zone");
  const payload = schedule.payload ?? {};
  if (typeof payload !== "object" || Array.isArray(payload)) problems.push("schedule.payload must be an object");
  return { cron, timezone: timezone as string, payload: payload as Record<string, unknown> };
}

function wholeNumber(value: unknown, min: number, max: number) {
  return typeof value === "number" && Number.isInteger(value) && value >= min && value <= max;
}

function parseTask(raw: unknown, overall: number): TaskSettings {
  const task = (raw ?? {}) as Record<string, unknown>;
  const problems: string[] = [];
  if (task.kind !== "money" && task.kind !== "free") problems.push(`kind must be "money" or "free"`);
  if (!wholeNumber(task.maxAttempts, 1, 20)) problems.push("maxAttempts must be a whole number from 1 to 20");
  else if (task.kind === "money" && task.maxAttempts !== 1) problems.push("money tasks run once, so maxAttempts must be 1");
  if (!wholeNumber(task.timeoutSeconds, 10, 24 * 60 * 60)) problems.push("timeoutSeconds must be from 10 to 86400");
  const backoff = (task.backoff ?? DEFAULT_BACKOFF) as Record<string, unknown>;
  if (!wholeNumber(backoff.delaySeconds, 1, 24 * 60 * 60) || !wholeNumber(backoff.maxDelaySeconds, 1, 7 * 24 * 60 * 60))
    problems.push("backoff needs delaySeconds and maxDelaySeconds in seconds");
  else if ((backoff.maxDelaySeconds as number) < (backoff.delaySeconds as number))
    problems.push("backoff.maxDelaySeconds must not be below delaySeconds");
  if (task.concurrency !== undefined && !wholeNumber(task.concurrency, 1, MAX_CONCURRENCY))
    problems.push(`concurrency must be a whole number from 1 to ${MAX_CONCURRENCY}`);
  const schedule = parseSchedule(task.schedule, problems);
  if (problems.length) throw new ManifestError(problems.join("; "));
  return {
    name: task.name as string,
    kind: task.kind as TaskSettings["kind"],
    maxAttempts: task.maxAttempts as number,
    backoff: { delaySeconds: backoff.delaySeconds as number, maxDelaySeconds: backoff.maxDelaySeconds as number },
    timeoutSeconds: task.timeoutSeconds as number,
    concurrency: Math.min((task.concurrency as number | undefined) ?? overall, overall),
    ...(schedule ? { schedule } : {}),
  };
}

/**
 * Throws only when the manifest as a whole is unusable. A single bad task is
 * left out and listed in `rejected`, so one mistake can't stop every task.
 */
export function parseManifest(value: unknown): { manifest: Manifest; rejected: RejectedTask[] } {
  if (!value || typeof value !== "object" || !Array.isArray((value as { tasks?: unknown }).tasks))
    throw new ManifestError("Manifest must be an object with a tasks list");
  const rawConcurrency = (value as { concurrency?: unknown }).concurrency ?? DEFAULT_CONCURRENCY;
  if (!wholeNumber(rawConcurrency, 1, MAX_CONCURRENCY))
    throw new ManifestError(`Manifest concurrency must be a whole number from 1 to ${MAX_CONCURRENCY}`);
  const concurrency = rawConcurrency as number;
  const names = new Set<string>();
  const tasks: TaskSettings[] = [];
  const rejected: RejectedTask[] = [];
  (value as { tasks: unknown[] }).tasks.forEach((raw, index) => {
    const name = (raw as { name?: unknown } | null)?.name;
    if (typeof name !== "string" || !TASK_NAME.test(name)) {
      rejected.push({ task: `#${index}`, reason: "invalid name" });
      return;
    }
    if (names.has(name)) {
      rejected.push({ task: name, reason: "listed twice" });
      return;
    }
    names.add(name);
    try {
      tasks.push(parseTask(raw, concurrency));
    } catch (error) {
      rejected.push({ task: name, reason: (error as Error).message });
    }
  });
  return { manifest: { concurrency, tasks }, rejected };
}
