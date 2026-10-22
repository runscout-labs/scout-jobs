import type { BackendClient } from "./backend-client.ts";
import type { Dispatcher, HandedOutJob } from "./dispatcher.ts";
import { log } from "./log.ts";

/** A job started this recently may not be in the backend's list yet. */
export const HEARTBEAT_GRACE_MS = 30_000;
/** No heartbeat for this long: ask about every handed-out job directly. */
export const SILENCE_LIMIT_MS = 120_000;
export const SILENCE_CHECK_INTERVAL_MS = 30_000;

export type Heartbeat = {
  bootId: string;
  running: Array<{ jobId: string; attempt: number }>;
};

export function parseHeartbeat(value: unknown): Heartbeat | null {
  const heartbeat = value as Partial<Heartbeat> | null;
  if (typeof heartbeat?.bootId !== "string" || !heartbeat.bootId || !Array.isArray(heartbeat.running)) return null;
  const running = heartbeat.running.filter(
    (job): job is Heartbeat["running"][number] =>
      typeof (job as { jobId?: unknown })?.jobId === "string" && Number.isInteger((job as { attempt?: unknown }).attempt),
  );
  if (running.length !== heartbeat.running.length) return null;
  return { bootId: heartbeat.bootId, running };
}

/**
 * Makes sure every job scout-jobs handed out is really still running on the
 * backend. Each heartbeat is compared with scout-jobs' own record:
 * - a job from an older boot id is interrupted at once (the backend restarted);
 * - a job missing from the list gets a status question: running, finished
 *   (recorded like a report), or unknown (interrupted).
 * If heartbeats stop altogether, every job is asked about directly. A job past
 * its task's timeout is asked about too, and interrupted unless it finished.
 */
export class LostJobWatcher {
  private readonly dispatcher: Dispatcher;
  private readonly backend: Pick<BackendClient, "jobStatus">;
  private readonly now: () => number;
  private readonly asking = new Set<string>();
  private lastHeartbeatAt: number;
  private lastSilenceCheckAt = 0;
  private timer: NodeJS.Timeout | null = null;

  constructor(options: { dispatcher: Dispatcher; backend: Pick<BackendClient, "jobStatus">; now?: () => number }) {
    this.dispatcher = options.dispatcher;
    this.backend = options.backend;
    this.now = options.now ?? Date.now;
    // Give the backend a full silence window after scout-jobs starts.
    this.lastHeartbeatAt = this.now();
  }

  /** Resolves once every interruption and status question for this heartbeat is settled. */
  async receiveHeartbeat(heartbeat: Heartbeat) {
    const now = this.now();
    this.lastHeartbeatAt = now;
    const running = new Set(heartbeat.running.map((job) => `${job.jobId}:${job.attempt}`));
    const work: Promise<void>[] = [];
    for (const [jobId, job] of this.dispatcher.handedOut) {
      const listed = running.has(`${jobId}:${job.attempt}`);
      if (job.bootId && job.bootId !== heartbeat.bootId) {
        work.push(this.dispatcher.interrupt(jobId, "backend restarted"));
      } else if (listed) {
        // A job recovered after a scout-jobs restart belongs to this boot.
        job.bootId ??= heartbeat.bootId;
      } else if (now - job.startedAt.getTime() > HEARTBEAT_GRACE_MS) {
        work.push(this.ask(jobId, job));
      }
    }
    await Promise.all(work);
  }

  /** The safety net: called on a timer, asks about everything after a long silence. */
  async checkSilence() {
    const now = this.now();
    if (now - this.lastHeartbeatAt < SILENCE_LIMIT_MS || now - this.lastSilenceCheckAt < SILENCE_LIMIT_MS) return;
    this.lastSilenceCheckAt = now;
    if (!this.dispatcher.handedOut.size) return;
    log("warn", "No heartbeat from the backend; asking about every running job", {
      silentForMs: now - this.lastHeartbeatAt,
      jobs: this.dispatcher.handedOut.size,
    });
    await Promise.all([...this.dispatcher.handedOut].map(([jobId, job]) => this.ask(jobId, job)));
  }

  /** Ask about every job running longer than its task's timeout. */
  async checkTimeouts() {
    const now = this.now();
    const work: Promise<void>[] = [];
    for (const [jobId, job] of this.dispatcher.handedOut) {
      const timeoutSeconds = this.dispatcher.settingsFor(job.task)?.timeoutSeconds;
      if (timeoutSeconds && now - job.startedAt.getTime() > timeoutSeconds * 1000) work.push(this.ask(jobId, job, true));
    }
    await Promise.all(work);
  }

  private async ask(jobId: string, job: HandedOutJob, pastTimeout = false) {
    if (this.asking.has(jobId)) return;
    this.asking.add(jobId);
    try {
      const status = await this.backend.jobStatus({ jobId, attempt: job.attempt });
      if (status.state === "finished") {
        const { outcome, result, error } = status;
        log("warn", "Job finished but its report never arrived; recording the backend's answer", {
          jobId,
          task: job.task,
          attempt: job.attempt,
          reason: "lost report",
          outcome,
        });
        await this.dispatcher.recordReport({ jobId, task: job.task, attempt: job.attempt, outcome, result, error });
      } else if (status.state === "unknown") {
        await this.dispatcher.interrupt(jobId, "backend has no record of the job");
      } else if (pastTimeout) {
        await this.dispatcher.interrupt(jobId, "timed out");
      }
    } catch (error) {
      // The backend may be asleep or deploying; the next heartbeat or silence check asks again.
      log("warn", "Could not ask the backend about a job", { jobId, task: job.task, attempt: job.attempt, reason: "status question failed", error });
    } finally {
      this.asking.delete(jobId);
    }
  }

  start(intervalMs = SILENCE_CHECK_INTERVAL_MS) {
    this.timer ??= setInterval(() => {
      this.checkSilence().catch((error) => log("error", "Silence check failed", { error }));
      this.checkTimeouts().catch((error) => log("error", "Timeout check failed", { error }));
    }, intervalMs);
  }

  stop() {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }
}
