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
  bootId: string;
  startedAt: Date;
};

/**
 * Moves jobs from pg-boss to the backend: takes a queued job, asks the backend
 * to start it, and leaves it active in pg-boss until the backend reports back.
 */
export class Dispatcher {
  readonly handedOut = new Map<string, HandedOutJob>();
  private readonly boss: PgBoss;
  private readonly backend: BackendClient;
  private readonly pollIntervalMs: number;
  private tasks = new Set<string>();
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private ticking: Promise<void> | null = null;

  constructor(options: { boss: PgBoss; backend: BackendClient; pollIntervalMs?: number }) {
    this.boss = options.boss;
    this.backend = options.backend;
    this.pollIntervalMs = options.pollIntervalMs ?? 2_000;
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
        this.handedOut.set(jobId, { task, attempt, bootId: reply.bootId, startedAt: new Date() });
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
    const handedOut = this.handedOut.get(report.jobId);
    if (handedOut?.attempt === report.attempt) this.handedOut.delete(report.jobId);
    return "recorded";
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
