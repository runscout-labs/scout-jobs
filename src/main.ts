import { ConfigError, loadConfig } from "./config.ts";
import { createBackendClient } from "./backend-client.ts";
import { Dispatcher } from "./dispatcher.ts";
import { Engine } from "./engine.ts";
import { createHttpServer } from "./http.ts";
import { log } from "./log.ts";
import { LostJobWatcher } from "./watcher.ts";

let config;
try {
  config = loadConfig(process.env);
} catch (error) {
  if (error instanceof ConfigError) {
    log("error", error.message);
    process.exit(1);
  }
  throw error;
}

const engine = new Engine({
  databaseUrl: config.databaseUrl,
  schema: config.databaseSchema,
  maxConnections: config.databaseMaxConnections,
});
await engine.start();

const backend = createBackendClient({ backendUrl: config.backendUrl, sharedSecret: config.sharedSecret });
const dispatcher = new Dispatcher({ boss: engine.boss, schema: config.databaseSchema, backend });
const watcher = new LostJobWatcher({ dispatcher, backend });

const server = createHttpServer({
  sharedSecret: config.sharedSecret,
  isDatabaseUp: () => engine.isDatabaseUp(),
  jobs: dispatcher,
  heartbeats: watcher,
});
server.listen(config.port, () => log("info", "scout-jobs listening", { port: config.port, backendUrl: config.backendUrl }));

// The backend may be asleep or deploying when scout-jobs boots, so keep asking for the manifest until it answers.
const MANIFEST_RETRY_MS = 30_000;
let stopping = false;
let manifestRetry: NodeJS.Timeout | null = null;
async function loadManifest() {
  try {
    await dispatcher.applyManifest(await backend.getManifest());
    await dispatcher.recoverActiveJobs();
    if (stopping) return;
    dispatcher.start();
    watcher.start();
  } catch (error) {
    log("warn", "Could not load the backend manifest; retrying", { error, retryInMs: MANIFEST_RETRY_MS });
    if (!stopping) manifestRetry = setTimeout(loadManifest, MANIFEST_RETRY_MS);
  }
}
void loadManifest();

// Render sends SIGTERM on deploy and gives about 30 seconds before killing the process.
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  log("info", "Shutting down", { signal });
  if (manifestRetry) clearTimeout(manifestRetry);
  watcher.stop();
  server.close();
  try {
    await dispatcher.stop();
    await engine.stop(25_000);
  } finally {
    process.exit(0);
  }
}
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
