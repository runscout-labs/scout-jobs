import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { SIGNATURE_HEADER, TIMESTAMP_HEADER, verify } from "./signing.ts";
import { log } from "./log.ts";
import type { AddJobRequest, AddJobResult, Report } from "./dispatcher.ts";
import { parseHeartbeat, type Heartbeat } from "./watcher.ts";

export const MAX_BODY_BYTES = 1024 * 1024;

export type HttpDeps = {
  sharedSecret: string;
  isDatabaseUp: () => Promise<boolean>;
  now?: () => Date;
  jobs?: JobsApi;
  heartbeats?: { receiveHeartbeat(heartbeat: Heartbeat): Promise<void> };
};

/** What the job endpoints need from the engine. */
export type JobsApi = {
  readonly ready: boolean;
  readonly handedOutCount: number;
  hasTask(name: string): boolean;
  add(requests: AddJobRequest[]): Promise<AddJobResult[]>;
  findJob(jobId: string): Promise<object | null>;
  stats(since: Date): Promise<object[]>;
  deleteSimulationJobs(): Promise<number>;
  recordReport(report: Report): Promise<"recorded" | "unknown">;
};

class HttpError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

function send(response: ServerResponse, status: number, body: unknown) {
  const text = JSON.stringify(body);
  response.writeHead(status, { "content-type": "application/json", "content-length": Buffer.byteLength(text) });
  response.end(text);
}

async function readBody(request: IncomingMessage) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request) {
    size += (chunk as Buffer).length;
    if (size > MAX_BODY_BYTES) throw new HttpError(413, "Request body is too large");
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString("utf8");
}

function parseJson(body: string) {
  try {
    return JSON.parse(body) as unknown;
  } catch {
    throw new HttpError(400, "Body must be JSON");
  }
}

export const MAX_BATCH_JOBS = 500;

function parseAddRequest(value: unknown, hasTask: (name: string) => boolean): AddJobRequest {
  const request = value as Record<string, unknown> | null;
  if (typeof request?.task !== "string" || !hasTask(request.task)) throw new HttpError(400, "unknown_task");
  const optionalText = (name: string) => {
    const field = request[name];
    if (field === undefined || field === null) return undefined;
    if (typeof field !== "string" || !field || field.length > 512) throw new HttpError(400, `${name} must be text`);
    return field;
  };
  const notBeforeText = optionalText("notBefore");
  const notBefore = notBeforeText ? new Date(notBeforeText) : undefined;
  if (notBefore && Number.isNaN(notBefore.getTime())) throw new HttpError(400, "notBefore must be a date");
  return {
    task: request.task,
    payload: request.payload ?? {},
    idempotencyKey: optionalText("idempotencyKey"),
    limitKey: optionalText("limitKey"),
    notBefore,
  };
}

function parseReport(value: unknown): Report {
  const report = value as Partial<Report> | null;
  if (
    typeof report?.jobId !== "string"
    || typeof report.task !== "string"
    || !Number.isInteger(report.attempt)
    || (report.outcome !== "done" && report.outcome !== "failed")
  )
    throw new HttpError(400, "Report needs jobId, task, attempt and outcome");
  return report as Report;
}

function header(request: IncomingMessage, name: string) {
  const value = request.headers[name];
  return Array.isArray(value) ? value[0] : value;
}

/**
 * The HTTP API. `/health` is public (uptime pings). Everything under `/v1/` must
 * be signed with the shared secret.
 */
export function createHttpServer(deps: HttpDeps) {
  const now = deps.now ?? (() => new Date());

  return createServer(async (request, response) => {
    const method = request.method ?? "GET";
    const path = request.url ?? "/";
    try {
      if (method === "GET" && path === "/health") {
        const databaseUp = await deps.isDatabaseUp();
        return send(response, databaseUp ? 200 : 503, {
          service: "scout-jobs",
          status: databaseUp ? "ok" : "degraded",
          database: databaseUp ? "up" : "down",
        });
      }

      if (path.startsWith("/v1/")) {
        const body = await readBody(request);
        const result = verify(deps.sharedSecret, {
          method,
          path,
          body,
          timestamp: header(request, TIMESTAMP_HEADER),
          signature: header(request, SIGNATURE_HEADER),
        }, now());
        if (!result.ok) {
          log("warn", "Rejected unsigned or badly signed request", { method, path, reason: result.reason });
          return send(response, 401, { error: "unauthorized" });
        }
        // A signed no-op, so the backend can check its signing against a live scout-jobs.
        if (method === "POST" && path === "/v1/ping") return send(response, 200, { ok: true });

        if (deps.jobs && method === "POST" && path === "/v1/jobs") {
          if (!deps.jobs.ready) return send(response, 503, { error: "not_ready" });
          const jobs = deps.jobs;
          const [result] = await jobs.add([parseAddRequest(parseJson(body), (name) => jobs.hasTask(name))]);
          return send(response, 201, result);
        }

        // Many jobs in one request (e.g. a dispatcher fanning out sends). All are checked before any is added.
        if (deps.jobs && method === "POST" && path === "/v1/jobs/batch") {
          if (!deps.jobs.ready) return send(response, 503, { error: "not_ready" });
          const jobs = deps.jobs;
          const list = (parseJson(body) as { jobs?: unknown } | null)?.jobs;
          if (!Array.isArray(list) || list.length > MAX_BATCH_JOBS)
            return send(response, 400, { error: `jobs must be a list of up to ${MAX_BATCH_JOBS}` });
          const requests = list.map((item) => parseAddRequest(item, (name) => jobs.hasTask(name)));
          return send(response, 201, { jobs: await jobs.add(requests) });
        }

        // Answered at once; checking the list against handed-out jobs may need status questions to the backend.
        if (deps.heartbeats && method === "POST" && path === "/v1/heartbeat") {
          const heartbeat = parseHeartbeat(parseJson(body));
          if (!heartbeat) return send(response, 400, { error: "invalid_heartbeat" });
          deps.heartbeats
            .receiveHeartbeat(heartbeat)
            .catch((error) => log("error", "Heartbeat check failed", { error }));
          return send(response, 200, { ok: true });
        }

        // Throughput and queue waits per task, for the capacity simulation.
        if (deps.jobs && method === "GET" && path.startsWith("/v1/stats")) {
          const sinceText = new URL(path, "http://local").searchParams.get("since");
          const since = sinceText ? new Date(sinceText) : new Date(Date.now() - 60 * 60_000);
          if (Number.isNaN(since.getTime())) return send(response, 400, { error: "since must be a date" });
          return send(response, 200, { since, tasks: await deps.jobs.stats(since), handedOut: deps.jobs.handedOutCount });
        }

        if (deps.jobs && method === "POST" && path === "/v1/sim/cleanup") {
          return send(response, 200, { deleted: await deps.jobs.deleteSimulationJobs() });
        }

        // Look a job up, e.g. to check a deploy end to end.
        const jobPath = /^\/v1\/jobs\/([0-9a-fA-F-]{36})$/.exec(path);
        if (deps.jobs && method === "GET" && jobPath) {
          const job = await deps.jobs.findJob(jobPath[1]);
          return job ? send(response, 200, job) : send(response, 404, { error: "unknown_job" });
        }

        // The backend re-sends a report until it gets a 200 here. 404 tells it to give up.
        if (deps.jobs && method === "POST" && path === "/v1/jobs/report") {
          const outcome = await deps.jobs.recordReport(parseReport(parseJson(body)));
          if (outcome === "unknown") return send(response, 404, { error: "unknown_job" });
          return send(response, 200, { confirmed: true });
        }
      }

      return send(response, 404, { error: "not_found" });
    } catch (error) {
      if (error instanceof HttpError) return send(response, error.status, { error: error.message });
      log("error", "Request failed", { method, path, error });
      return send(response, 500, { error: "internal_error" });
    }
  });
}
