import type { PgBoss } from "pg-boss";
import { log } from "./log.ts";

/** Completed jobs are kept this long, for looking back at what ran. */
export const COMPLETED_RETENTION_SECONDS = 7 * 24 * 60 * 60;
/** Failed jobs are kept longer, for working out what went wrong. pg-boss deletes them itself. */
export const FAILED_RETENTION_SECONDS = 30 * 24 * 60 * 60;
export const PRUNE_INTERVAL_MS = 60 * 60_000;

/**
 * pg-boss keeps every finished job for the same time. Completed jobs are
 * useful for less long than failed ones, so delete them after 7 days here.
 * Returns how many were deleted.
 */
export async function pruneCompletedJobs(boss: PgBoss, schema: string) {
  const { rows } = await boss.getDb().executeSql(
    `with deleted as (
       delete from ${schema}.job
        where state in ('completed', 'cancelled')
          and completed_on < now() - make_interval(secs => $1)
       returning 1
     )
     select count(*)::int as count from deleted`,
    [COMPLETED_RETENTION_SECONDS],
  );
  const count = (rows[0] as { count: number }).count;
  if (count) log("info", "Old completed jobs deleted", { count, olderThanDays: COMPLETED_RETENTION_SECONDS / 86_400 });
  return count;
}

export function startPruning(boss: PgBoss, schema: string, intervalMs = PRUNE_INTERVAL_MS) {
  const prune = () => pruneCompletedJobs(boss, schema).catch((error) => log("error", "Pruning old jobs failed", { error }));
  void prune();
  const timer = setInterval(prune, intervalMs);
  timer.unref();
  return () => clearInterval(timer);
}
