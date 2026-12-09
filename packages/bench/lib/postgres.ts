import { createServer, type Server } from "node:net";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { Client, Pool } from "pg";

const RESTART_TIMEOUT_MS = 60_000;

/** The TCP port `server` listens on; throws when it is not listening on one. */
export function portOf(server: Server): number {
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("the server does not listen on a TCP port");
  return address.port;
}

/** A host port free right now: a restarted container keeps it, so URLs survive the restart. */
async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = portOf(server);
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

async function waitUntilReady(url: string): Promise<void> {
  const deadline = Date.now() + RESTART_TIMEOUT_MS;
  // oxlint-disable no-await-in-loop -- a retry loop: each attempt connects, fails, then waits
  for (;;) {
    const client = new Client({ connectionString: url });
    try {
      await client.connect();
      await client.query("SELECT 1");
      return;
    } catch (error) {
      if (Date.now() > deadline) throw error;
      await new Promise((resolve) => setTimeout(resolve, 200));
    } finally {
      await client.end().catch(() => undefined);
    }
  }
  // oxlint-enable no-await-in-loop
}

export interface BenchPostgres {
  adminUrl: string;
  /** A new, empty database on the same server; returns its URL. */
  createDatabase(name: string): Promise<string>;
  /** Restarts the server; its URLs stay valid, every open connection is cut. */
  restart(): Promise<void>;
  stop(): Promise<void>;
}

/** One PostgreSQL for every world and round, so they share its settings and hardware. */
export async function startBenchPostgres(): Promise<BenchPostgres> {
  const container = await new PostgreSqlContainer("postgres:17-alpine")
    .withCommand(["postgres", "-c", "max_connections=300"])
    .withExposedPorts({ container: 5432, host: await freePort() })
    .start();
  const adminUrl = container.getConnectionUri();
  const admin = new Pool({ connectionString: adminUrl, max: 1 });
  // A restart cuts the pool's idle connection: the pool drops it, and the next query opens another.
  admin.on("error", () => undefined);
  return {
    adminUrl,
    async createDatabase(name) {
      if (!/^[a-z_][a-z0-9_]{0,62}$/.test(name)) throw new Error(`invalid database name: ${name}`);
      await admin.query(`CREATE DATABASE ${name}`);
      const url = new URL(adminUrl);
      url.pathname = `/${name}`;
      return url.toString();
    },
    async restart() {
      await container.restart();
      await waitUntilReady(adminUrl);
    },
    async stop() {
      await admin.end();
      await container.stop();
    },
  };
}
