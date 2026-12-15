import { createServer, type Server } from "node:http";
import type { QueuePayload } from "@workflow/world";
import { Client, type Pool } from "pg";
import type { PgBoss } from "pg-boss";
import { afterAll, afterEach, beforeAll, expect, test } from "vitest";
import { resolveConfig } from "../src/config.js";
import { createDispatcher, type Dispatcher, type JobOutcome } from "../src/queue/dispatcher.js";
import { flowQueueName } from "../src/queue/names.js";
import { createPgBossQueue, type PgBossQueue } from "../src/queue/queue.js";
import { portOf } from "./support/net.js";
import { type RestartablePostgres, startBoss, startRestartablePostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

/**
 * A settle (complete, fail, continuation) sent while PostgreSQL restarts. The
 * claims outlive each test, so only a settle that survives the restart can
 * move the job before the test ends: an expiry would take a minute.
 */
const HEARTBEAT_SECONDS = 60;
const SETTLED_WITHIN_MS = 30_000;

let pgc: RestartablePostgres;
let boss: PgBoss;
let pool: Pool;
let dispatcher: Dispatcher | undefined;
let queue: PgBossQueue | undefined;
let server: Server | undefined;
let queues = 0;

beforeAll(async () => {
  pgc = await startRestartablePostgres();
  pool = testPool(pgc.url);
  // As the World's own pool (world.ts): a checked-out client cut by the restart must not throw out of the process.
  pool.on("connect", (client) => client.on("error", () => undefined));
  boss = await startBoss(pgc.url, { useListenNotify: false });
});

afterEach(async () => {
  await dispatcher?.stop(1_000);
  dispatcher = undefined;
  await queue?.stopConsuming(1_000);
  queue = undefined;
  server?.closeAllConnections();
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

afterAll(async () => {
  await boss?.stop({ graceful: false });
  await pool?.end();
  await pgc?.stop();
});

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A promise and the function that resolves it. */
function gate(): { opened: Promise<void>; open: () => void } {
  const latch: { open: () => void } = { open: () => undefined };
  const opened = new Promise<void>((resolve) => (latch.open = resolve));
  return { opened, open: () => latch.open() };
}

async function eventually(check: () => Promise<boolean>, ms = SETTLED_WITHIN_MS): Promise<void> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await pause(100);
  }
  // oxlint-enable no-await-in-loop
}

/**
 * Lets the handler finish while another transaction holds job `id`'s row, so
 * the settle statement is sent and waits on the lock; restarts PostgreSQL
 * then, which cuts that statement in flight, as a restart under load does.
 * Resolves once the server is back.
 */
async function restartDuringSettle(id: string, finish: () => void): Promise<void> {
  const locker = new Client({ connectionString: pgc.url });
  locker.on("error", () => undefined);
  await locker.connect();
  await locker.query("BEGIN");
  await locker.query("SELECT 1 FROM workflow_pgboss.job WHERE id = $1 FOR UPDATE", [id]);
  finish();
  await eventually(
    async () =>
      ((
        await locker.query(
          "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query ILIKE '%workflow_pgboss%job%'",
        )
      ).rowCount ?? 0) > 0,
    10_000,
  );
  await pgc.restart();
  await locker.end().catch(() => undefined);
}

async function jobState(name: string, id: string): Promise<{ state?: string; retryCount?: number }> {
  const job = await boss.getJobById(name, id);
  return { state: job?.state, retryCount: job?.retryCount };
}

function startDispatcher(name: string, handle: () => Promise<JobOutcome>): void {
  dispatcher = createDispatcher<{ n: number }>({
    boss,
    queue: name,
    concurrency: 1,
    pollIntervalMs: 200,
    heartbeatSeconds: HEARTBEAT_SECONDS,
    handle,
    onError: () => undefined,
  });
  dispatcher.start();
}

async function newJob(): Promise<{ name: string; id: string }> {
  const name = `r${++queues}`;
  await boss.createQueue(name, { heartbeatSeconds: HEARTBEAT_SECONDS, retryLimit: 5, retryDelay: 0 });
  const id = await boss.send(name, { n: 1 });
  if (id === null) throw new Error("no job sent");
  return { name, id };
}

test("a job whose handler finishes while PostgreSQL restarts is completed once it is back, and delivered once", async () => {
  const { name, id } = await newJob();
  const started = gate();
  const finish = gate();
  let deliveries = 0;
  startDispatcher(name, async () => {
    deliveries++;
    started.open();
    await finish.opened;
    return "complete";
  });
  await started.opened;
  await restartDuringSettle(id, finish.open);
  await eventually(async () => (await jobState(name, id)).state === "completed");
  expect(deliveries).toBe(1);
});

test("a job whose handler fails while PostgreSQL restarts is retried once it is back", async () => {
  const { name, id } = await newJob();
  const started = gate();
  const finish = gate();
  let deliveries = 0;
  startDispatcher(name, async () => {
    deliveries++;
    started.open();
    if (deliveries > 1) return "complete";
    await finish.opened;
    throw new Error("the handler failed");
  });
  await started.opened;
  await restartDuringSettle(id, finish.open);
  await eventually(async () => (await jobState(name, id)).state === "completed");
  expect(deliveries).toBe(2);
  expect((await jobState(name, id)).retryCount).toBe(1);
});

test("a continuation sent while PostgreSQL restarts is delivered once it is back", async () => {
  const answer = gate();
  const deliveries: number[] = [];
  server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      deliveries.push(Date.now());
      const first = deliveries.length === 1;
      const reply = () => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(first ? { timeoutSeconds: 0 } : { ok: true }));
      };
      if (first) void answer.opened.then(reply);
      else reply();
    });
  });
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  const config = resolveConfig(
    { DATABASE_URL: pgc.url },
    { jobPrefix: `rq${++queues}_`, port: portOf(server), heartbeatSeconds: HEARTBEAT_SECONDS },
  );
  queue = createPgBossQueue({
    boss,
    pool,
    config,
    authKey: { current: async () => "test-key", reload: async () => "test-key" },
  });
  await queue.startConsuming();
  const payload: QueuePayload = { runId: "wrun_restart", runSpecVersion: 10 };
  await queue.queue("__wkf_workflow_restart", payload);
  await eventually(async () => deliveries.length === 1);
  const flows = flowQueueName(config.jobPrefix, config.deploymentId);
  const { rows } = await pool.query<{ id: string }>(
    `SELECT id FROM workflow_pgboss.job WHERE name = $1 AND state = 'active'`,
    [flows],
  );
  const [active] = rows;
  if (!active) throw new Error("no active job");
  await restartDuringSettle(active.id, answer.open);
  await eventually(async () => deliveries.length === 2);
  // Continued, not failed and retried: the first message completed on its first attempt.
  expect(await jobState(flows, active.id)).toEqual({ state: "completed", retryCount: 0 });
  const live = async () =>
    (await pool.query(`SELECT 1 FROM workflow_pgboss.job WHERE name = $1 AND state = 'active'`, [flows])).rowCount;
  await eventually(async () => (await live()) === 0);
});
