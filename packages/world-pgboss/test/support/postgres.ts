import { createServer } from "node:net";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { Client } from "pg";
import { PgBoss, type ConstructorOptions } from "pg-boss";
import { portOf } from "./net.js";

export interface RunningPostgres {
  url: string;
  stop(): Promise<void>;
}

export async function startPostgres(): Promise<RunningPostgres> {
  const container = await new PostgreSqlContainer("postgres:17-alpine").start();
  return {
    url: container.getConnectionUri(),
    stop: async () => {
      await container.stop();
    },
  };
}

export interface RestartablePostgres extends RunningPostgres {
  /** Restarts the server on the same port: every open connection is cut. Resolves once it accepts connections. */
  restart(): Promise<void>;
}

/** A host port free right now: a restarted container keeps it, so the URL survives the restart. */
async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = portOf(server);
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** Whether a new connection to `url` is accepted and answers a query. */
export async function acceptsConnections(url: string): Promise<boolean> {
  const client = new Client({ connectionString: url, connectionTimeoutMillis: 1_000 });
  client.on("error", () => undefined);
  try {
    await client.connect();
    await client.query("SELECT 1");
    return true;
  } catch {
    return false;
  } finally {
    await client.end().catch(() => undefined);
  }
}

export async function startRestartablePostgres(): Promise<RestartablePostgres> {
  const container = await new PostgreSqlContainer("postgres:17-alpine")
    .withExposedPorts({ container: 5432, host: await freePort() })
    .start();
  const url = container.getConnectionUri();
  return {
    url,
    async restart() {
      await container.restart();
      const deadline = Date.now() + 60_000;
      // oxlint-disable-next-line no-await-in-loop -- a readiness loop: one try, then the pause
      while (!(await acceptsConnections(url))) {
        if (Date.now() > deadline) throw new Error("PostgreSQL did not come back after the restart");
        // oxlint-disable-next-line no-await-in-loop -- see above
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    },
    stop: async () => {
      await container.stop();
    },
  };
}

export async function startBoss(url: string, opts: Partial<ConstructorOptions> = {}): Promise<PgBoss> {
  const boss = new PgBoss({
    connectionString: url,
    schema: "workflow_pgboss",
    supervise: true,
    monitorIntervalSeconds: 1,
    superviseIntervalSeconds: 1,
    ...opts,
  });
  boss.on("error", () => {});
  await boss.start();
  return boss;
}
