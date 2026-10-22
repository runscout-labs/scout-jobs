import type { PgBoss } from "pg-boss";
import type { BackendClient } from "./backend-client.ts";
import type { Manifest } from "./manifest.ts";
import { log } from "./log.ts";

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
  private tasks = new Set<string>();
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private ticking: Promise<void> | null = null;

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
    this.pollIntervalMs = options.pollIntervalMs ?? 2_000;
    this.now = options.now ?? (() => new Date());
  }

  get ready() {
    return this.tasks.size > 0;
  }

  hasTask(name: string) {
    return this.tasks.has(name);
  }

  /** Make sure every task in the manifest has a queue. */
  async applyManifest(manifest: Manifest) {
    for (const task of manifest.tasks) {
      // Retry rules come from the manifest in a later ticket; until then a failed job stays failed.
      if (!(await this.boss.getQueue(task.name))) await this.boss.createQueue(task.name, { retryLimit: 0 });
    }
    this.tasks = new Set(manifest.tasks.map((task) => task.name));
    log("info", "Manifest applied", { tasks: [...this.tasks] });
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

  async addJob(task: string, payload: unknown) {
    const jobId = await this.boss.send(task, (payload ?? {}) as object);
    if (!jobId) throw new Error(`pg-boss did not queue a ${task} job`);
    return jobId;
  }

  /** Hand every queued job to the backend, one fetch per task. */
  async tick() {
    for (const task of this.tasks) {
      const jobs = await this.boss.fetch(task, { batchSize: 1 });
      for (const job of jobs) await this.handOut(task, job.id, job.retryCount, job.data);
    }
  }

  private async handOut(task: string, jobId: string, attempt: number, payload: unknown) {
    const attemptRef = { id: jobId, retryCount: attempt };
    try {
      const reply = await this.backend.startJob({ jobId, task, attempt, payload });
      if (reply.status === "started") {
        this.handedOut.set(jobId, { task, attempt, bootId: reply.bootId, startedAt: this.now() });
        log("info", "Job started on backend", { jobId, task, attempt, bootId: reply.bootId });
        return;
      }
      // Busy goes back in the queue without using an attempt once retry rules land.
      log("warn", "Backend did not start job", { jobId, task, reply });
      await this.boss.fail(task, attemptRef, { error: reply.status === "busy" ? "backend_busy" : `rejected: ${reply.reason}` });
    } catch (error) {
      log("error", "Could not reach backend to start job", { jobId, task, error });
      await this.boss.fail(task, attemptRef, { error: "backend_unreachable" });
    }
  }

  /**
   * Record the backend's report. Returns "unknown" when there is no such job,
   * so the backend can stop re-sending. A repeated or out-of-date report is
   * confirmed without changing anything.
   */
  async recordReport(report: Report): Promise<"recorded" | "unknown"> {
    if (!this.tasks.has(report.task)) return "unknown";
    const job = await this.boss.getJobById(report.task, report.jobId);
    if (!job) return "unknown";
    if (job.state === "active" && job.retryCount === report.attempt) {
      const attemptRef = { id: report.jobId, retryCount: report.attempt };
      if (report.outcome === "done")
        await this.boss.complete(report.task, attemptRef, { result: report.result ?? null });
      else await this.boss.fail(report.task, attemptRef, { error: report.error ?? null });
      log(report.outcome === "done" ? "info" : "warn", "Job finished", {
        jobId: report.jobId,
        task: report.task,
        attempt: report.attempt,
        outcome: report.outcome,
      });
    }
    this.forget(report.jobId, report.attempt);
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
    log("warn", "Job interrupted", { jobId, task: job.task, attempt: job.attempt, reason });
  }

  private forget(jobId: string, attempt: number) {
    if (this.handedOut.get(jobId)?.attempt === attempt) this.handedOut.delete(jobId);
  }

  start() {
    this.running = true;
    const loop = async () => {
      if (!this.running) return;
      this.ticking = this.tick().catch((error) => log("error", "Dispatch tick failed", { error }));
      await this.ticking;
      if (this.running) this.timer = setTimeout(loop, this.pollIntervalMs);
    };
    void loop();
  }

  async stop() {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    await this.ticking;
  }
}
