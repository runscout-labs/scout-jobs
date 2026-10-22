export type Config = {
  /** Supabase Postgres, through the session pooler. */
  databaseUrl: string;
  /** Postgres schema pg-boss owns. */
  databaseSchema: string;
  /** pg-boss connection pool size. Supabase's session pooler allows few connections, shared with the backend. */
  databaseMaxConnections: number;
  /** Scout backend origin, e.g. https://scout-service.onrender.com */
  backendUrl: string;
  /** Shared with the backend; signs every request in both directions. */
  sharedSecret: string;
  port: number;
};

export class ConfigError extends Error {}

export const MIN_SECRET_LENGTH = 32;

/** Read and check the environment. Every problem is reported at once, not one per restart. */
export function loadConfig(env: Record<string, string | undefined>): Config {
  const problems: string[] = [];
  const required = (name: string) => {
    const value = env[name]?.trim();
    if (!value) problems.push(`${name} is missing`);
    return value ?? "";
  };

  const databaseUrl = required("DATABASE_URL");
  const backendUrl = required("BACKEND_URL");
  const sharedSecret = required("SCOUT_JOBS_SECRET");

  if (databaseUrl && !/^postgres(ql)?:\/\//.test(databaseUrl)) {
    problems.push("DATABASE_URL must be a postgres:// connection string");
  }
  if (backendUrl) {
    try {
      const url = new URL(backendUrl);
      if (url.protocol !== "https:" && url.protocol !== "http:") problems.push("BACKEND_URL must be an http(s) URL");
    } catch {
      problems.push("BACKEND_URL must be an http(s) URL");
    }
  }
  if (sharedSecret && sharedSecret.length < MIN_SECRET_LENGTH) {
    problems.push(`SCOUT_JOBS_SECRET must be at least ${MIN_SECRET_LENGTH} characters`);
  }

  const port = Number(env.PORT ?? 3000);
  if (!Number.isInteger(port) || port < 1 || port > 65_535) problems.push("PORT must be a port number");

  const databaseMaxConnections = Number(env.DATABASE_MAX_CONNECTIONS ?? 5);
  if (!Number.isInteger(databaseMaxConnections) || databaseMaxConnections < 1 || databaseMaxConnections > 50) {
    problems.push("DATABASE_MAX_CONNECTIONS must be a whole number from 1 to 50");
  }

  const databaseSchema = env.PGBOSS_SCHEMA?.trim() || "pgboss";
  if (!/^[a-z_][a-z0-9_]*$/.test(databaseSchema)) problems.push("PGBOSS_SCHEMA must be a plain lowercase identifier");

  if (problems.length) throw new ConfigError(`scout-jobs cannot start: ${problems.join("; ")}`);
  return {
    databaseUrl,
    databaseSchema,
    databaseMaxConnections,
    backendUrl: new URL(backendUrl).origin,
    sharedSecret,
    port,
  };
}
