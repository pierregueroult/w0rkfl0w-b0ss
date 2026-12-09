import { Pool } from "pg";
import { afterAll, afterEach, beforeAll, expect, test } from "vitest";
import { checkInvariants } from "../lib/invariants.js";
import { waitForRuns } from "../lib/metrics.js";
import { type BenchPostgres, startBenchPostgres } from "../lib/postgres.js";
import { type BenchServer, spawnServer, stopAllServers } from "../lib/server.js";
import { PGBOSS } from "../lib/worlds.js";
import { flowQueueName } from "workflow-world-pgboss";

const RUNS = 20;
/** pg-boss's minimum heartbeat, and a fast monitor: a dead worker's jobs come back in seconds. */
const FAST_FAILOVER = { WORKFLOW_PGBOSS_HEARTBEAT_SECONDS: "10", WORKFLOW_PGBOSS_MONITOR_SECONDS: "1" };
const QUEUE = { schema: "workflow_pgboss", flowQueue: flowQueueName("workflow_") };
const INLINE = "workflows/inline-execution.ts";
/** Heartbeat, a few monitor passes and the first retry delays, with room for a loaded machine. */
const RECLAIM_BOUND_MS = 30_000;

let postgres: BenchPostgres;
let databases = 0;
const pools: Pool[] = [];

beforeAll(async () => {
  postgres = await startBenchPostgres();
});

afterEach(async () => {
  await stopAllServers();
  await Promise.all(pools.splice(0).map((p) => p.end()));
});

afterAll(async () => {
  await postgres?.stop();
});

async function database(): Promise<{ url: string; pool: Pool }> {
  const url = await postgres.createDatabase(`faults_${++databases}_${Date.now().toString(36)}`);
  await PGBOSS.setup(url);
  const pool = new Pool({ connectionString: url, max: 2 });
  pool.on("error", () => undefined);
  pools.push(pool);
  return { url, pool };
}

async function startRuns(servers: BenchServer[]): Promise<string[]> {
  return Promise.all(
    Array.from({ length: RUNS }, (_, i) => servers[i % servers.length].invoke(INLINE, "sequentialStepsWorkflow", [1])),
  );
}

test("the runs of a worker killed mid-load finish on the other one", async () => {
  const { url, pool } = await database();
  const servers = [await spawnServer(PGBOSS, url, FAST_FAILOVER), await spawnServer(PGBOSS, url, FAST_FAILOVER)];
  const runIds = await startRuns(servers);
  await servers[0].kill();
  const killedAt = Date.now();
  const outcome = await waitForRuns(pool, runIds, 90_000);
  expect(outcome.completed).toBe(RUNS);
  // A lapsed heartbeat (10 s) is seen by the next monitor pass (1 s), then the job is retried.
  expect(Date.now() - killedAt).toBeLessThan(RECLAIM_BOUND_MS);
  expect(await checkInvariants(pool, runIds, QUEUE)).toEqual([]);
}, 180_000);

test("the runs in flight when PostgreSQL restarts finish without restarting the worker", async () => {
  const { url, pool } = await database();
  const server = await spawnServer(PGBOSS, url, FAST_FAILOVER);
  const runIds = await startRuns([server]);
  await postgres.restart();
  const outcome = await waitForRuns(pool, runIds, 90_000);
  expect(outcome.completed).toBe(RUNS);
  expect(await checkInvariants(pool, runIds, QUEUE)).toEqual([]);
  // The worker still serves new runs on its new connections.
  const after = await startRuns([server]);
  expect((await waitForRuns(pool, after, 30_000)).completed).toBe(RUNS);
}, 180_000);
