// Checks a deployed scout-jobs end to end: its health, then one scout-ping
// job through the backend and back.
//
//   SCOUT_JOBS_SECRET=... node scripts/verify-deploy.ts https://<scout-jobs>.onrender.com
//
// Exits 0 when the ping completed, 1 otherwise.
import { signedHeaders } from "../src/signing.ts";

class VerifyFailed extends Error {}

async function verify(baseUrl: string, secret: string, timeoutMs: number) {
  async function signed(method: "GET" | "POST", path: string, value?: unknown) {
    const body = value === undefined ? "" : JSON.stringify(value);
    const response = await fetch(`${baseUrl}${path}`, {
      method,
      headers: { ...signedHeaders(secret, { method, path, body }), ...(body ? { "content-type": "application/json" } : {}) },
      body: body || undefined,
    });
    return { status: response.status, body: (await response.json().catch(() => null)) as Record<string, unknown> | null };
  }

  const healthResponse = await fetch(`${baseUrl}/health`);
  const health = { status: healthResponse.status, body: await healthResponse.json().catch(() => null) };
  console.log("health:", health.status, JSON.stringify(health.body));
  if (health.status !== 200) throw new VerifyFailed("scout-jobs is not healthy");

  const added = await signed("POST", "/v1/jobs", { task: "scout-ping", payload: { from: "verify-deploy" } });
  if (added.status === 401) throw new VerifyFailed("signature refused: SCOUT_JOBS_SECRET doesn't match scout-jobs");
  if (added.status === 503)
    throw new VerifyFailed("scout-jobs hasn't loaded the backend's manifest yet; check BACKEND_URL and the backend's SCOUT_JOBS_SECRET");
  if (added.status !== 201) throw new VerifyFailed(`could not add a scout-ping job (${added.status} ${JSON.stringify(added.body)})`);
  const jobId = String(added.body!.jobId);
  console.log("added scout-ping job", jobId);

  // A free Render backend can take a minute to wake up.
  const end = Date.now() + timeoutMs;
  let last = "";
  while (Date.now() < end) {
    const job = await signed("GET", `/v1/jobs/${jobId}`);
    const state = String(job.body?.state);
    if (state !== last) console.log("state:", state);
    last = state;
    if (state === "completed") {
      console.log("output:", JSON.stringify(job.body?.output));
      console.log("OK: scout-ping ran end to end between scout-jobs and the backend");
      return;
    }
    if (state === "failed") throw new VerifyFailed(`the job failed: ${JSON.stringify(job.body?.output)}`);
    await new Promise((resolve) => setTimeout(resolve, 2_000));
  }
  throw new VerifyFailed(`no result after ${timeoutMs / 1000}s (last state: ${last}); check both services' logs`);
}

const baseUrl = process.argv[2]?.replace(/\/+$/, "");
const secret = process.env.SCOUT_JOBS_SECRET;
if (!baseUrl || !secret) {
  console.error("Usage: SCOUT_JOBS_SECRET=... node scripts/verify-deploy.ts <scout-jobs URL>");
  process.exitCode = 1;
} else {
  try {
    await verify(baseUrl, secret, Number(process.env.VERIFY_TIMEOUT_MS) || 180_000);
  } catch (error) {
    console.error(`FAILED: ${error instanceof VerifyFailed ? error.message : String(error)}`);
    process.exitCode = 1;
  }
}
