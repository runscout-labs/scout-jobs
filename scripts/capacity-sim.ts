// Capacity simulation: 10 workspaces x 5 campaigns against a backend and
// scout-jobs, using stand-in tasks (no real provider calls). Measures backend
// memory, API response times while jobs run, job throughput and queue waits,
// then deletes the jobs it added and prints a report.
//
// The backend must have SCOUT_JOBS_SIM=true (it adds the scout-sim-* tasks to
// its manifest; scout-jobs picks them up within 5 minutes). Remove it after.
//
//   SCOUT_JOBS_URL=https://<scout-jobs> BACKEND_URL=https://<backend> SCOUT_JOBS_SECRET=... \
//     node scripts/capacity-sim.ts --minutes 60 --label "Render free" --out capacity-report.md
import { writeFileSync } from "node:fs";
import { signedHeaders } from "../src/signing.ts";

type Work = { waitMs: number; cpuMs: number; memoryKb: number };
type Load = { task: string; perHour: number; work: Work; limitKeys?: number; why: string };

/**
 * One busy sending hour for 10 workspaces with 5 active campaigns each (50
 * campaigns, 10 Gmail accounts). Each line says where its number comes from.
 */
export const BUSY_HOUR: Load[] = [
  { task: "scout-sim-send", perHour: 150, work: { waitMs: 1_500, cpuMs: 30, memoryKb: 512 },
    why: "50 campaigns x ~30 emails a day, sent over ~10 sending hours; ~1.5 s Gmail API call" },
  { task: "scout-sim-sync", perHour: 120, limitKeys: 10, work: { waitMs: 1_000, cpuMs: 30, memoryKb: 512 },
    why: "10 Gmail accounts, a push notice about every 5 minutes each; one sync per account at a time" },
  { task: "scout-sim-draft", perHour: 75, work: { waitMs: 10_000, cpuMs: 50, memoryKb: 1_024 },
    why: "about half the sends are follow-ups drafted just in time; ~10 s LLM call each" },
  { task: "scout-sim-find", perHour: 9, limitKeys: 50, work: { waitMs: 180_000, cpuMs: 400, memoryKb: 8_192 },
    why: "50 campaign refills every 6 hours; ~3 minutes of directory searches each" },
  { task: "scout-sim-enrich", perHour: 9, work: { waitMs: 300_000, cpuMs: 300, memoryKb: 4_096 },
    why: "one enrichment run per refill; ~5 minutes of email finding and verification" },
  { task: "scout-sim-sweep", perHour: 56, work: { waitMs: 1_000, cpuMs: 50, memoryKb: 1_024 },
    why: "send dispatch every 2 min, follow-up dispatch every 5, LinkedIn tick every 10, Gmail poll and enrichment recovery every 15" },
];

const RENDER_FREE_MEMORY_MB = 512;

function arg(name: string, fallback: string) {
  const index = process.argv.indexOf(`--${name}`);
  return index >= 0 && process.argv[index + 1] ? process.argv[index + 1] : fallback;
}

const minutes = Number(arg("minutes", "60"));
const speed = Number(arg("speed", "1"));
const label = arg("label", "unlabelled run");
const out = arg("out", "");
const keep = process.argv.includes("--keep");
const scoutJobsUrl = process.env.SCOUT_JOBS_URL?.replace(/\/+$/, "");
const backendUrl = process.env.BACKEND_URL?.replace(/\/+$/, "");
const secret = process.env.SCOUT_JOBS_SECRET;
if (!scoutJobsUrl || !backendUrl || !secret || !(minutes > 0) || !(speed >= 1)) {
  console.error("Set SCOUT_JOBS_URL, BACKEND_URL and SCOUT_JOBS_SECRET; --minutes > 0, --speed >= 1");
  process.exit(1);
}

async function signed(base: string, method: "GET" | "POST", path: string, value?: unknown) {
  const body = value === undefined ? "" : JSON.stringify(value);
  const response = await fetch(`${base}${path}`, {
    method,
    headers: { ...signedHeaders(secret!, { method, path, body }), ...(body ? { "content-type": "application/json" } : {}) },
    body: body || undefined,
    signal: AbortSignal.timeout(30_000),
  });
  return { status: response.status, body: (await response.json().catch(() => null)) as Record<string, unknown> | null };
}

type BackendStats = { rssMb: number; heapUsedMb: number; running: number; eventLoopDelayMs: { p99: number; max: number } };
type TaskStats = { name: string; completed: number; failed: number; waiting: number; running: number; p95_wait_s: number; max_wait_s: number; oldest_due_s: number };

const percentile = (values: number[], p: number) => {
  if (!values.length) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
};

// --- Preflight ---------------------------------------------------------------
const preflight = await signed(backendUrl, "GET", "/api/jobs/stats");
if (preflight.status !== 200) {
  console.error(`Backend stats not available (${preflight.status}). Is BACKEND_URL right and the secret shared?`);
  process.exit(1);
}
const probe = await signed(scoutJobsUrl, "POST", "/v1/jobs", { task: "scout-sim-sweep", payload: { waitMs: 0, cpuMs: 0, memoryKb: 0 } });
if (probe.status !== 201) {
  console.error(`scout-jobs doesn't know the scout-sim-* tasks (${probe.status}). Set SCOUT_JOBS_SIM=true on the backend and wait up to 5 minutes for scout-jobs to re-read the manifest.`);
  process.exit(1);
}

// --- Arrivals: evenly spaced with a little jitter, keyed round robin ---------
const startedAt = new Date();
const loadMs = minutes * 60_000;
let seed = 42;
const random = () => ((seed = (seed * 1_103_515_245 + 12_345) % 2 ** 31) / 2 ** 31);
const arrivals = BUSY_HOUR.flatMap((load) => {
  const count = Math.round((load.perHour * minutes * speed) / 60);
  return Array.from({ length: count }, (_unused, index) => ({
    at: ((index + 0.5 + (random() - 0.5) * 0.8) / count) * loadMs,
    job: {
      task: load.task,
      payload: {
        waitMs: Math.round(load.work.waitMs / speed),
        cpuMs: Math.round(load.work.cpuMs / speed),
        memoryKb: load.work.memoryKb,
      },
      ...(load.limitKeys ? { limitKey: `${load.task}:${index % load.limitKeys}` } : {}),
    },
  }));
}).sort((a, b) => a.at - b.at);
console.log(`${label}: ${arrivals.length} jobs over ${minutes} min at speed x${speed}`);

// --- Run ----------------------------------------------------------------------
const latencies: number[] = [];
const backendSamples: BackendStats[] = [];
let added = 0;
let addFailures = 0;
let stopped = false;

const health = (async () => {
  while (!stopped) {
    const t0 = performance.now();
    try {
      const response = await fetch(`${backendUrl}/api/health`, { signal: AbortSignal.timeout(30_000) });
      await response.arrayBuffer();
      latencies.push(performance.now() - t0);
    } catch {
      latencies.push(30_000);
    }
    await new Promise((resolve) => setTimeout(resolve, 1_000));
  }
})();

const sampler = (async () => {
  while (!stopped) {
    const stats = await signed(backendUrl, "GET", "/api/jobs/stats").catch(() => null);
    if (stats?.status === 200) backendSamples.push(stats.body as unknown as BackendStats);
    await new Promise((resolve) => setTimeout(resolve, 5_000));
  }
})();

async function simStats() {
  const path = `/v1/stats?since=${encodeURIComponent(startedAt.toISOString())}`;
  const stats = await signed(scoutJobsUrl!, "GET", path);
  return ((stats.body?.tasks ?? []) as TaskStats[]).filter((task) => task.name.startsWith("scout-sim-"));
}

let next = 0;
let lastProgress = 0;
while (Date.now() - startedAt.getTime() < loadMs) {
  const elapsed = Date.now() - startedAt.getTime();
  const due: typeof arrivals = [];
  while (next < arrivals.length && arrivals[next].at <= elapsed) due.push(arrivals[next++]);
  if (due.length) {
    const result = await signed(scoutJobsUrl, "POST", "/v1/jobs/batch", { jobs: due.map((arrival) => arrival.job) }).catch(() => null);
    if (result?.status === 201) added += due.length;
    else addFailures += due.length;
  }
  if (elapsed - lastProgress >= 60_000) {
    lastProgress = elapsed;
    const tasks = await simStats();
    const done = tasks.reduce((sum, task) => sum + task.completed, 0);
    const waiting = tasks.reduce((sum, task) => sum + task.waiting, 0);
    const memory = backendSamples.at(-1)?.rssMb ?? 0;
    console.log(`${Math.round(elapsed / 60_000)} min: added ${added}, done ${done}, waiting ${waiting}, backend ${memory} MB`);
  }
  await new Promise((resolve) => setTimeout(resolve, 1_000));
}
const loadEndedAt = Date.now();

// Let the backlog finish (up to 30 minutes) so waits and failures are complete.
const drainLimit = Date.now() + 30 * 60_000;
let final = await simStats();
while (Date.now() < drainLimit && final.some((task) => task.waiting + task.running > 0)) {
  await new Promise((resolve) => setTimeout(resolve, 5_000));
  final = await simStats();
}
const drainedMinutes = (Date.now() - loadEndedAt) / 60_000;
stopped = true;
await Promise.all([health, sampler]);

// --- Report -------------------------------------------------------------------
const totals = final.reduce(
  (sum, task) => ({ completed: sum.completed + task.completed, failed: sum.failed + task.failed, left: sum.left + task.waiting + task.running }),
  { completed: 0, failed: 0, left: 0 },
);
const peakRss = Math.max(0, ...backendSamples.map((sample) => sample.rssMb));
const peakHeap = Math.max(0, ...backendSamples.map((sample) => sample.heapUsedMb));
const worstLoopP99 = Math.max(0, ...backendSamples.map((sample) => sample.eventLoopDelayMs.p99));
const worstLoopMax = Math.max(0, ...backendSamples.map((sample) => sample.eventLoopDelayMs.max));
const peakRunning = Math.max(0, ...backendSamples.map((sample) => sample.running));
const apiP50 = percentile(latencies, 50);
const apiP95 = percentile(latencies, 95);
const apiMax = Math.max(0, ...latencies);
const runMinutes = (Date.now() - startedAt.getTime()) / 60_000;
const longestWait = Math.max(0, ...final.map((task) => task.max_wait_s));
const heavy = final.filter((task) => ["scout-sim-find", "scout-sim-enrich", "scout-sim-draft"].includes(task.name));
const heavyWait = Math.max(0, ...heavy.map((task) => task.max_wait_s));

const findings: string[] = [];
let verdict = "Keep the current limits.";
if (peakRss > RENDER_FREE_MEMORY_MB * 0.8) {
  verdict = "Upgrade the backend (or lower the overall limit).";
  findings.push(`Peak memory ${peakRss} MB is over 80% of Render free's ${RENDER_FREE_MEMORY_MB} MB.`);
}
if (apiP95 > 1_000 || worstLoopP99 > 250) {
  verdict = "Lower the overall limit, or upgrade the backend.";
  findings.push(`API p95 ${apiP95.toFixed(0)} ms / event-loop p99 ${worstLoopP99} ms: jobs are slowing the app down.`);
}
if (totals.left > 0 || drainedMinutes > 20) {
  if (verdict === "Keep the current limits.") verdict = "Raise the per-task limit for the backed-up task(s), if memory allows.";
  findings.push(`The backlog took ${drainedMinutes.toFixed(1)} min to clear after the load ended (${totals.left} still waiting).`);
}
if (heavyWait > 30 * 60 * (1 / speed)) findings.push(`A money task waited ${(heavyWait / 60).toFixed(1)} min to start.`);
if (totals.failed > 0) findings.push(`${totals.failed} stand-in job(s) failed; check scout-jobs logs.`);
if (!findings.length) findings.push("Memory, response times and queue waits all stayed within bounds.");

const row = (task: TaskStats) => {
  const load = BUSY_HOUR.find((item) => item.task === task.name);
  return `| ${task.name.replace("scout-sim-", "")} | ${Math.round(((load?.perHour ?? 0) * minutes * speed) / 60)} | ${task.completed} | ${task.failed} | ${(task.completed / runMinutes).toFixed(1)} | ${task.p95_wait_s} | ${task.max_wait_s} |`;
};

const report = `# Capacity simulation: ${label}

- **When:** ${startedAt.toISOString()}
- **Load:** ${minutes} min of a busy hour for 10 workspaces x 5 campaigns${speed > 1 ? `, sped up x${speed} (rates x${speed}, job durations / ${speed})` : ""}; then ${drainedMinutes.toFixed(1)} min for the backlog to clear.
- **Jobs:** ${added} added${addFailures ? ` (${addFailures} could not be added)` : ""}, ${totals.completed} completed, ${totals.failed} failed, ${totals.left} left.
- **Providers:** stubbed; no real calls were made.

## Results

| Measure | Result |
|---|---|
| Backend peak memory (RSS) | **${peakRss} MB** of ${RENDER_FREE_MEMORY_MB} MB on Render free (heap ${peakHeap} MB) |
| API response time while jobs run (\`/api/health\`, ${latencies.length} samples) | p50 ${apiP50.toFixed(0)} ms, **p95 ${apiP95.toFixed(0)} ms**, max ${apiMax.toFixed(0)} ms |
| Backend event-loop delay | worst p99 ${worstLoopP99} ms, worst single ${worstLoopMax} ms |
| Jobs per minute (completed) | **${(totals.completed / runMinutes).toFixed(1)}** |
| Longest queue wait | **${longestWait} s** (money tasks: ${heavyWait} s) |
| Most jobs running at once on the backend | ${peakRunning} (limit 3) |

| Task | Added | Completed | Failed | Per min | p95 wait (s) | Max wait (s) |
|---|---|---|---|---|---|---|
${final.map(row).join("\n")}

## Recommendation

**${verdict}**

${findings.map((finding) => `- ${finding}`).join("\n")}

## Load assumptions (per busy hour)

| Stand-in for | Jobs/hour | Each job | Why |
|---|---|---|---|
${BUSY_HOUR.map((load) => `| ${load.task.replace("scout-sim-", "")} | ${load.perHour} | ${(load.work.waitMs / 1000).toFixed(1)} s waiting, ${load.work.cpuMs} ms CPU, ${load.work.memoryKb} KB${load.limitKeys ? `, ${load.limitKeys} limit keys` : ""} | ${load.why} |`).join("\n")}
`;

if (out) writeFileSync(out, report);
console.log(`\n${report}`);

if (!keep) {
  const cleanup = await signed(scoutJobsUrl, "POST", "/v1/sim/cleanup");
  console.log(`Cleanup: deleted ${cleanup.body?.deleted ?? "?"} simulation jobs. Remove SCOUT_JOBS_SIM from the backend.`);
}
