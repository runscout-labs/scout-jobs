import { PGlite } from "@electric-sql/pglite";
import { PGLiteSocketServer } from "@electric-sql/pglite-socket";

/**
 * A real Postgres for tests, in-process: PGlite exposed on a local socket so
 * pg-boss connects to it like any database. No Docker or Supabase needed.
 */
export async function startTestPostgres(port: number) {
  const db = await PGlite.create();
  const server = new PGLiteSocketServer({ db, port, host: "127.0.0.1" });
  await server.start();
  return {
    url: `postgres://postgres@127.0.0.1:${port}/postgres`,
    /** Stop accepting connections, as if the database went away. */
    async stopServer() {
      await server.stop();
    },
    async close() {
      await server.stop().catch(() => undefined);
      await db.close();
    },
  };
}
