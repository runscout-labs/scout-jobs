import { createHash, randomUUID } from "node:crypto";
import type { PgBoss } from "pg-boss";
import type { BackendClient } from "./backend-client.ts";
import { DEFAULT_CONCURRENCY, type Manifest, type RejectedTask, type TaskSettings } from "./manifest.ts";
import { log } from "./log.ts";
import { FAILED_RETENTION_SECONDS } from "./retention.ts";

/** "Busy" or an unreachable backend puts the job back this long, without using an attempt. */
export const REQUEUE_DELAY_SECONDS = 60;
/**
 * pg-boss's own expiry is only a backstop: scout-jobs asks the backend about a
 * job past its timeout first (see the watcher), so pg-boss waits longer.
 */
export const EXPIRY_MARGIN_SECONDS = 600;
/**
 * How often the dispatcher looks for due jobs. Every look is a query to
 * Supabase, and Render bills that traffic, so this stays slow. A job added
 * through the API doesn't wait for it: adding wakes the dispatcher at once.
 */
export const DISPATCH_INTERVAL_MS = 10_000;

/**
 * Every schedule tick carries this singleton key. Queues use the "short"
 * policy, so a tick isn't queued while the previous one is still waiting.
 */
export const SCHEDULE_SINGLETON_KEY = "schedule";

export type AddJobRequest = {
  task: string;
  payload?: unknown;
  /** A repeat add with the same key (for the same task) returns the existing job and creates nothing. */
  idempotencyKey?: string;
  /** Jobs sharing a limit key never run at the same time, e.g. two syncs of one Gmail account. */
  limitKey?: string;
  /** The job doesn't start before this time. */
  notBefore?: Date;
};

export type AddJobResult = { jobId: string; created: boolean };

/** The same task and idempotency key always give the same job id. */
export function idempotentJobId(task: string, key: string) {
  const hash = createHash("sha256").update(`${task}\n${key}`).digest("hex");
  const variant = ((Number.parseInt(hash[16], 16) & 0x3) | 0x8).toString(16);
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-4${hash.slice(13, 16)}-${variant}${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

/** pg-boss queue settings for a task. */
export function queueOptions(task: TaskSettings) {
  return {
    retryLimit: task.kind === "money" ? 0 : task.maxAttempts - 1,
    retryDelay: task.backoff.delaySeconds,
    retryBackoff: true,
    retryDelayMax: task.backoff.maxDelaySeconds,
    expireInSeconds: task.timeoutSeconds + EXPIRY_MARGIN_SECONDS,
    // pg-boss deletes every finished job this long after it ends; completed
    // jobs are pruned sooner by retention.ts.
    deleteAfterSeconds: FAILED_RETENTION_SECONDS,
  };
}

export type Report = {
  jobId: string;
  task: string;
  attempt: number;
  outcome: "done" | "failed";
  result?: unknown;
  error?: unknown;
};

/** A job scout-jobs handed to the backend and is waiting to hear back about. */
export type HandedOutJob = {
  task: string;
  attempt: number;
  /** The backend process that took it; null for jobs recovered after scout-jobs restarted. */
  bootId: string | null;
  startedAt: Date;
};

/**
 * Moves jobs from pg-boss to the backend: takes a queued job, asks the backend
 * to start it, and leaves it active in pg-boss until the backend reports back
 * or the job is found to be lost.
 */
export class Dispatcher {
  readonly handedOut = new Map<string, HandedOutJob>();
  private readonly boss: PgBoss;
  private readonly schema: string;
  private readonly backend: BackendClient;
  private readonly pollIntervalMs: number;
  private readonly now: () => Date;
  private tasks = new Map<string, TaskSettings>();
  private overallLimit = DEFAULT_CONCURRENCY;
  private rotation = 0;
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private ticking: Promise<void> | null = null;
  /** A wake-up arrived while a tick was running: run another one straight after. */
  private wokenDuringTick = false;

  constructor(options: {
    boss: PgBoss;
    schema: string;
    backend: BackendClient;
    pollIntervalMs?: number;
    now?: () => Date;
  }) {
    this.boss = options.boss;
    this.schema = options.schema;
    this.backend = options.backend;
    this.pollIntervalMs = options.pollIntervalMs ?? DISPATCH_INTERVAL_MS;
    this.now = options.now ?? (() => new Date());
  }

  get ready() {
    return this.tasks.size > 0;
  }

  get handedOutCount() {
    return this.handedOut.size;
  }

  hasTask(name: string) {
    return this.tasks.has(name);
  }

  settingsFor(name: string) {
    return this.tasks.get(name);
  }

  /** Make sure every task in the manifest has a queue with the task's current settings. */
  async applyManifest({ manifest, rejected = [] }: { manifest: Manifest; rejected?: RejectedTask[] }) {
    for (const problem of rejected)
      log("error", "Manifest task rejected; it will not run", { task: problem.task, reason: problem.reason });
    for (const task of manifest.tasks) {
      const options = queueOptions(task);
      const queue = await this.boss.getQueue(task.name);
      // "short": at most one waiting job per singleton key. Added jobs get a
      // unique key, so this only ever holds back a second schedule tick.
      if (!queue) await this.boss.createQueue(task.name, { ...options, policy: "short" });
      else {
        if (queue.policy !== "short")
          log("warn", "Queue was created with an older policy; schedule ticks may pile up", { task: task.name, policy: queue.policy });
        await this.boss.updateQueue(task.name, options);
      }
    }
    await this.syncSchedules(manifest.tasks);
    this.tasks = new Map(manifest.tasks.map((task) => [task.name, task]));
    this.overallLimit = manifest.concurrency;
    log("info", "Manifest applied", { tasks: [...this.tasks.keys()], concurrency: manifest.concurrency });
  }

  /**
   * After scout-jobs restarts, its record of handed-out jobs is empty while
   * pg-boss still has them active. Rebuild the record so they are watched too.
   */
  async recoverActiveJobs() {
    const { rows } = await this.boss.getDb().executeSql(
      `select id, name, retry_count, started_on from ${this.schema}.job where state = 'active'`,
    );
    for (const row of rows as Array<{ id: string; name: string; retry_count: number; started_on: Date | string }>) {
      if (this.handedOut.has(row.id)) continue;
      this.handedOut.set(row.id, {
        task: row.name,
        attempt: row.retry_count,
        bootId: null,
        startedAt: new Date(row.started_on),
      });
    }
    if (rows.length) log("info", "Recovered active jobs after restart", { count: rows.length });
  }

  /**
   * Per-task counts and queue waits for jobs since `since`, plus what is
   * waiting or running now. A job's wait is from when it was due (added, or
   * its not-before time) to when it started.
   */
  async stats(since: Date) {
    const { rows } = await this.boss.getDb().executeSql(
      `with recent as (
         select name, state, created_on, started_on, completed_on, start_after,
                extract(epoch from (started_on - greatest(created_on, start_after))) as wait_s
           from ${this.schema}.job
          where created_on >= $1 or state in ('created', 'retry', 'active')
       )
       select name,
              count(*) filter (where state = 'completed' and completed_on >= $1)::int as completed,
              count(*) filter (where state = 'failed' and completed_on >= $1)::int as failed,
              count(*) filter (where state in ('created', 'retry'))::int as waiting,
              count(*) filter (where state = 'active')::int as running,
              round(coalesce(percentile_cont(0.95) within group (order by wait_s) filter (where started_on >= $1), 0)::numeric, 1)::float as p95_wait_s,
              round(coalesce(max(wait_s) filter (where started_on >= $1), 0)::numeric, 1)::float as max_wait_s,
              round(coalesce(max(extract(epoch from (now() - start_after))) filter (where state in ('created', 'retry') and start_after <= now()), 0)::numeric, 1)::float as oldest_due_s
         from recent
        group by name
        order by name`,
      [since],
    );
    return rows as Array<{
      name: string;
      completed: number;
      failed: number;
      waiting: number;
      running: number;
      p95_wait_s: number;
      max_wait_s: number;
      oldest_due_s: number;
    }>;
  }

  /** Delete every job the capacity simulation added. Only ever touches scout-sim-* tasks. */
  async deleteSimulationJobs() {
    const { rows } = await this.boss.getDb().executeSql(
      `with deleted as (delete from ${this.schema}.job where name like 'scout-sim-%' returning 1)
       select count(*)::int as count from deleted`,
    );
    for (const jobId of [...this.handedOut.keys()])
      if (this.handedOut.get(jobId)?.task.startsWith("scout-sim-")) this.handedOut.delete(jobId);
    return (rows[0] as { count: number }).count;
  }

  /** A job's current state, by id alone. Null when there is no such job (or it was pruned). */
  async findJob(jobId: string) {
    if (!/^[0-9a-f-]{36}$/i.test(jobId)) return null;
    const { rows } = await this.boss.getDb().executeSql(
      `select id, name, state, retry_count, created_on, started_on, completed_on, output
         from ${this.schema}.job where id = $1`,
      [jobId],
    );
    const row = rows[0] as
      | { id: string; name: string; state: string; retry_count: number; created_on: Date; started_on: Date | null; completed_on: Date | null; output: unknown }
      | undefined;
    if (!row) return null;
    return {
      jobId: row.id,
      task: row.name,
      state: row.state,
      attempt: row.retry_count,
      createdOn: row.created_on,
      startedOn: row.started_on,
      completedOn: row.completed_on,
      output: row.output,
    };
  }

  /** Queue jobs. Each one is checked and added on its own; the results keep the order. */
  async add(requests: AddJobRequest[]): Promise<AddJobResult[]> {
    const results: AddJobResult[] = [];
    for (const request of requests) {
      const id = request.idempotencyKey ? idempotentJobId(request.task, request.idempotencyKey) : randomUUID();
      const queued = await this.boss.send(request.task, (request.payload ?? {}) as object, {
        id,
        singletonKey: id,
        ...(request.limitKey ? { group: { id: request.limitKey } } : {}),
        ...(request.notBefore ? { startAfter: request.notBefore } : {}),
      });
      // pg-boss returns null when a job with this id already exists.
      results.push({ jobId: id, created: queued !== null });
    }
    if (results.some((result) => result.created)) this.wake();
    return results;
  }

  /**
   * Make pg-boss's schedules match the manifest: add new ones, update changed
   * ones, and remove any whose task no longer has a schedule.
   */
  private async syncSchedules(tasks: TaskSettings[]) {
    const wanted = new Map(tasks.flatMap((task) => (task.schedule ? [[task.name, task.schedule] as const] : [])));
    const existing = await this.boss.getSchedules();
    for (const schedule of existing) {
      if (wanted.has(schedule.name)) continue;
      await this.boss.unschedule(schedule.name, schedule.key || undefined);
      log("info", "Schedule removed", { task: schedule.name, cron: schedule.cron });
    }
    for (const [name, schedule] of wanted) {
      const current = existing.find((existingSchedule) => existingSchedule.name === name);
      const unchanged =
        current?.cron === schedule.cron
        && current.timezone === schedule.timezone
        && JSON.stringify(current.data ?? {}) === JSON.stringify(schedule.payload)
        && (current.options as { singletonKey?: string } | undefined)?.singletonKey === SCHEDULE_SINGLETON_KEY;
      if (unchanged) continue;
      await this.boss.schedule(name, schedule.cron, schedule.payload, {
        tz: schedule.timezone,
        singletonKey: SCHEDULE_SINGLETON_KEY,
      });
      log("info", current ? "Schedule changed" : "Schedule added", { task: name, cron: schedule.cron, timezone: schedule.timezone });
    }
  }

  async addJob(task: string, payload: unknown, options: Omit<AddJobRequest, "task" | "payload"> = {}) {
    const [result] = await this.add([{ task, payload, ...options }]);
    return result.jobId;
  }

  private runningCount(task: string) {
    let count = 0;
    for (const job of this.handedOut.values()) if (job.task === task) count += 1;
    return count;
  }

  /**
   * Hand queued jobs to the backend, within the overall limit and each task's
   * limit. pg-boss skips a job whose limit key already has one running. The
   * task order rotates so one busy task can't keep the others waiting.
   */
  async tick() {
    const names = [...this.tasks.keys()];
    if (!names.length) return;
    this.rotation = (this.rotation + 1) % names.length;
    if (this.overallLimit - this.handedOut.size <= 0) return;
    // One query for every task, so an empty queue costs one small round trip
    // instead of a fetch per task.
    const due = await this.tasksWithDueJobs(names.filter((task) => this.tasks.get(task)!.concurrency > this.runningCount(task)));
    for (const task of [...names.slice(this.rotation), ...names.slice(0, this.rotation)]) {
      if (!due.has(task)) continue;
      const overallRoom = this.overallLimit - this.handedOut.size;
      if (overallRoom <= 0) return;
      const room = Math.min(overallRoom, this.tasks.get(task)!.concurrency - this.runningCount(task));
      if (room <= 0) continue;
      const jobs = await this.boss.fetch(task, { batchSize: room, groupConcurrency: 1 });
      for (const job of jobs) await this.handOut(task, job.id, job.retryCount, job.data);
    }
  }

  /** Which of these tasks have a job pg-boss would hand out now (the same test as its fetch). */
  private async tasksWithDueJobs(tasks: string[]) {
    if (!tasks.length) return new Set<string>();
    const { rows } = await this.boss.getDb().executeSql(
      `select distinct name from ${this.schema}.job
        where name = any($1::text[]) and state < 'active' and not blocked and start_after <= ${this.schema}.job_now()`,
      [tasks],
    );
    return new Set((rows as Array<{ name: string }>).map((row) => row.name));
  }

  private async handOut(task: string, jobId: string, attempt: number, payload: unknown) {
    try {
      const reply = await this.backend.startJob({ jobId, task, attempt, payload });
      if (reply.status === "started") {
        this.handedOut.set(jobId, { task, attempt, bootId: reply.bootId, startedAt: this.now() });
        log("info", "Job started on backend", { jobId, task, attempt, bootId: reply.bootId });
        return;
      }
      if (reply.status === "busy") {
        await this.requeue(task, jobId, attempt, "backend busy");
        return;
      }
      // A rejected start (unknown task, bad signature) would be rejected again: no retries.
      log("error", "Backend rejected job; failing it without retry", { jobId, task, attempt, reason: reply.reason });
      await this.failWithoutRetry(task, jobId, { error: "rejected", reason: reply.reason });
    } catch (error) {
      // Asleep, deploying or briefly down: not the job's fault, so the attempt isn't used.
      log("warn", "Could not reach backend to start job", { jobId, task, attempt, error });
      await this.requeue(task, jobId, attempt, "backend unreachable");
    }
  }

  /** Put an active job back in the queue for later, keeping its attempt count. */
  private async requeue(task: string, jobId: string, attempt: number, reason: string) {
    await this.boss.getDb().executeSql(
      `update ${this.schema}.job
          set state = 'created', started_on = null, start_after = now() + make_interval(secs => $3)
        where name = $1 and id = $2 and state = 'active'`,
      [task, jobId, REQUEUE_DELAY_SECONDS],
    );
    log("warn", "Job put back in the queue", { jobId, task, attempt, reason, retryInSeconds: REQUEUE_DELAY_SECONDS });
  }

  /** Fail an active job outright, whatever its retry settings. */
  private async failWithoutRetry(task: string, jobId: string, output: object) {
    await this.boss.getDb().executeSql(
      `update ${this.schema}.job
          set state = 'failed', completed_on = now(), output = $3::jsonb
        where name = $1 and id = $2 and state = 'active'`,
      [task, jobId, JSON.stringify(output)],
    );
  }

  /**
   * Record the backend's report. Returns "unknown" when there is no such job,
   * so the backend can stop re-sending. A repeated or out-of-date report is
   * confirmed without changing anything.
   */
  async recordReport(report: Report): Promise<"recorded" | "unknown"> {
    const fields = { jobId: report.jobId, task: report.task, attempt: report.attempt, outcome: report.outcome };
    const job = this.tasks.has(report.task) ? await this.boss.getJobById(report.task, report.jobId) : null;
    if (!job) {
      log("warn", "Report for a job scout-jobs doesn't have; dropped", { ...fields, reason: "unknown job" });
      return "unknown";
    }
    if (job.state !== "active" || job.retryCount !== report.attempt) {
      // A repeat, or a report arriving after the attempt was settled (e.g. interrupted).
      log("info", "Report for an attempt already settled; nothing changed", {
        ...fields,
        reason: `job is ${job.state}, attempt ${job.retryCount}`,
      });
    } else {
      const attemptRef = { id: report.jobId, retryCount: report.attempt };
      if (report.outcome === "done")
        await this.boss.complete(report.task, attemptRef, { result: report.result ?? null });
      else await this.boss.fail(report.task, attemptRef, { error: report.error ?? null });
      if (report.outcome === "done")
        log("info", "Job done", { jobId: report.jobId, task: report.task, attempt: report.attempt });
      else await this.logFailure(report.task, report.jobId, report.attempt, String(report.error ?? "failed"));
    }
    this.forget(report.jobId, report.attempt);
    // A slot is free and a retry may be due: hand out the next job now.
    this.wake();
    return "recorded";
  }

  /**
   * The backend is no longer running this attempt and has no outcome for it
   * (it restarted, or the job vanished). Fail the attempt so it isn't left
   * active forever; retry rules decide what happens next.
   */
  async interrupt(jobId: string, reason: string) {
    const job = this.handedOut.get(jobId);
    if (!job) return;
    await this.boss.fail(job.task, { id: jobId, retryCount: job.attempt }, { error: "interrupted", reason });
    this.forget(jobId, job.attempt);
    this.wake();
    log("warn", "Job interrupted", { jobId, task: job.task, attempt: job.attempt, reason });
    await this.logFailure(job.task, jobId, job.attempt, `interrupted: ${reason}`);
  }

  /**
   * One line per failed attempt saying what happens next: a retry (and when),
   * or the end. A money task's end is an error: it stopped and won't run again.
   */
  private async logFailure(task: string, jobId: string, attempt: number, reason: string) {
    const job = await this.boss.getJobById(task, jobId);
    const kind = this.tasks.get(task)?.kind;
    if (job?.state === "retry") {
      log("warn", "Job failed; will retry", { jobId, task, attempt, reason, retryAt: job.startAfter });
    } else {
      log(kind === "money" ? "error" : "warn", "Job failed; no more attempts", { jobId, task, attempt, reason, kind });
    }
  }

  private forget(jobId: string, attempt: number) {
    if (this.handedOut.get(jobId)?.attempt === attempt) this.handedOut.delete(jobId);
  }

  start() {
    this.running = true;
    void this.loop();
  }

  /**
   * Look for due jobs now instead of at the next interval: called after jobs
   * are added. A wake-up during a tick runs one more tick right after it.
   */
  wake() {
    if (!this.running) return;
    if (this.ticking) {
      this.wokenDuringTick = true;
      return;
    }
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
    void this.loop();
  }

  private async loop() {
    if (!this.running) return;
    this.wokenDuringTick = false;
    this.ticking = this.tick().catch((error) => log("error", "Dispatch tick failed", { error }));
    await this.ticking;
    this.ticking = null;
    if (!this.running) return;
    if (this.wokenDuringTick) void this.loop();
    else this.timer = setTimeout(() => void this.loop(), this.pollIntervalMs);
  }

  async stop() {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    await this.ticking;
  }
}
