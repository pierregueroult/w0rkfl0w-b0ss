import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { PgBoss, type ConstructorOptions } from "pg-boss";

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
