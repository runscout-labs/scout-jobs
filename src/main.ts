import { ConfigError, loadConfig } from "./config.ts";
import { Engine } from "./engine.ts";
import { createHttpServer } from "./http.ts";
import { log } from "./log.ts";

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

const server = createHttpServer({
  sharedSecret: config.sharedSecret,
  isDatabaseUp: () => engine.isDatabaseUp(),
});
server.listen(config.port, () => log("info", "scout-jobs listening", { port: config.port, backendUrl: config.backendUrl }));

// Render sends SIGTERM on deploy and gives about 30 seconds before killing the process.
let stopping = false;
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  log("info", "Shutting down", { signal });
  server.close();
  try {
    await engine.stop(25_000);
  } finally {
    process.exit(0);
  }
}
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
