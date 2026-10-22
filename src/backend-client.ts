import { parseManifest } from "./manifest.ts";
import { signedHeaders } from "./signing.ts";

export const MANIFEST_PATH = "/api/jobs/manifest";
export const START_PATH = "/api/jobs/start";
export const STATUS_PATH = "/api/jobs/status";

export type StartRequest = {
  jobId: string;
  task: string;
  /** pg-boss retry count for this attempt; the backend echoes it in its report. */
  attempt: number;
  payload: unknown;
};

export type StartReply =
  | { status: "started"; bootId: string }
  | { status: "busy" }
  | { status: "rejected"; reason: string };

export type JobStatus =
  | { state: "running" }
  | { state: "finished"; outcome: "done" | "failed"; result?: unknown; error?: unknown }
  | { state: "unknown" };

export type BackendClient = ReturnType<typeof createBackendClient>;

/** Signed calls from scout-jobs to the Scout backend. */
export function createBackendClient(options: {
  backendUrl: string;
  sharedSecret: string;
  fetch?: typeof fetch;
  timeoutMs?: number;
}) {
  const fetchImpl = options.fetch ?? fetch;
  const timeoutMs = options.timeoutMs ?? 10_000;

  async function call(method: "GET" | "POST", path: string, body?: unknown) {
    const text = body === undefined ? "" : JSON.stringify(body);
    const response = await fetchImpl(`${options.backendUrl}${path}`, {
      method,
      headers: {
        ...signedHeaders(options.sharedSecret, { method, path, body: text }),
        ...(text ? { "content-type": "application/json" } : {}),
      },
      body: text || undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const reply = await response.json().catch(() => null);
    return { status: response.status, reply };
  }

  return {
    async getManifest() {
      const { status, reply } = await call("GET", MANIFEST_PATH);
      if (status !== 200) throw new Error(`Backend manifest request failed with ${status}`);
      return parseManifest(reply);
    },

    async startJob(request: StartRequest): Promise<StartReply> {
      const { status, reply } = await call("POST", START_PATH, request);
      if (status === 401) return { status: "rejected", reason: "signature" };
      const value = reply as Partial<{ status: string; bootId: string; reason: string }> | null;
      if (value?.status === "started" && typeof value.bootId === "string")
        return { status: "started", bootId: value.bootId };
      if (value?.status === "busy") return { status: "busy" };
      if (value?.status === "rejected") return { status: "rejected", reason: String(value.reason ?? "unknown") };
      throw new Error(`Backend start request failed with ${status}`);
    },

    /** Ask the backend what happened to a job attempt it should be running. */
    async jobStatus(request: { jobId: string; attempt: number }): Promise<JobStatus> {
      const { status, reply } = await call("POST", STATUS_PATH, request);
      const value = reply as Partial<{ state: string; outcome: string; result: unknown; error: unknown }> | null;
      if (status !== 200 || !value) throw new Error(`Backend status request failed with ${status}`);
      if (value.state === "running" || value.state === "unknown") return { state: value.state };
      if (value.state === "finished" && (value.outcome === "done" || value.outcome === "failed"))
        return { state: "finished", outcome: value.outcome, result: value.result, error: value.error };
      throw new Error("Backend gave an unreadable status answer");
    },
  };
}
