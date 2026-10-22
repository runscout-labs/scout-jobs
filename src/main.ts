import { ConfigError, loadConfig } from "./config.ts";
import { createBackendClient } from "./backend-client.ts";
import { Dispatcher } from "./dispatcher.ts";
import { Engine } from "./engine.ts";
import { createHttpServer } from "./http.ts";
import { log } from "./log.ts";
import { ManifestLoader } from "./manifest-loader.ts";
import { startPruning } from "./retention.ts";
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
const stopPruning = startPruning(engine.boss, config.databaseSchema);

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

// The backend may be asleep or deploying when scout-jobs boots: the loader
// keeps asking until the manifest arrives, then starts dispatching and
// re-reads the manifest every few minutes.
let stopping = false;
const manifestLoader = new ManifestLoader({
  backend,
  dispatcher,
  onFirstLoad: async () => {
    await dispatcher.recoverActiveJobs();
    if (stopping) return;
    dispatcher.start();
    watcher.start();
  },
});
manifestLoader.start();

// Render sends SIGTERM on deploy and gives about 30 seconds before killing the process.
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  log("info", "Shutting down", { signal });
  manifestLoader.stop();
  stopPruning();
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
