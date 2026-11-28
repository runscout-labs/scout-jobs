import { PgBoss } from "pg-boss";
import { log } from "./log.ts";

export type EngineOptions = {
  databaseUrl: string;
  schema: string;
  /** Connection pool size. Supabase's session pooler allows few connections on the free plan. */
  maxConnections?: number;
};

/** The pg-boss engine. Later tickets add queues, dispatching and schedules on top of it. */
export class Engine {
  readonly boss: PgBoss;

  constructor(options: EngineOptions) {
    this.boss = new PgBoss({
      connectionString: options.databaseUrl,
      schema: options.schema,
      max: options.maxConnections ?? 5,
      application_name: "scout-jobs",
      // pg-boss checks for due schedule ticks this often (default 5 s). Every
      // check is a query Render bills as outbound traffic; schedules are cron
      // minutes, so 30 s is plenty.
      cronWorkerIntervalSeconds: 30,
    });
    // pg-boss reports background errors as events; without a listener they would crash the process.
    this.boss.on("error", (error) => log("error", "pg-boss error", { error }));
  }

  /** Connect and create or migrate pg-boss's schema. Safe to run on every start. */
  async start() {
    await this.boss.start();
    log("info", "pg-boss started", { schemaVersion: await this.boss.schemaVersion() });
  }

  /** Stop taking work and wait for in-flight database calls, up to `timeoutMs`. */
  async stop(timeoutMs = 25_000) {
    await this.boss.stop({ graceful: true, close: true, timeout: timeoutMs });
  }

  /** True when the database answers a trivial query. Used by the health check. */
  async isDatabaseUp() {
    try {
      await this.boss.getDb().executeSql("select 1");
      return true;
    } catch {
      return false;
    }
  }
}
