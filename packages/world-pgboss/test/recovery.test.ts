import { createServer, type Server } from "node:http";
import { type AnyEventRequest, type CreateEventParams, SPEC_VERSION_LOCKS, type ValidQueueName } from "@workflow/world";
import { Pool } from "pg";
import type { PgBoss } from "pg-boss";
import { ulid } from "ulid";
import { afterAll, afterEach, beforeAll, expect, test, vi } from "vitest";
import type { WorldConfig } from "../src/config.js";
import { migrate } from "../src/migrate.js";
import { deadLetterQueueName, flowQueueName } from "../src/queue/names.js";
import { recoveryLockKey } from "../src/recovery.js";
import { createWorld, type PgBossWorld } from "../src/world.js";
import { portOf } from "./support/net.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

const SCHEMA = "workflow_pgboss";
const WORKFLOW = "recovered";
const ORCHESTRATOR_QUEUE = `__wkf_workflow_${WORKFLOW}` as ValidQueueName;

let pgc: RunningPostgres;
let pool: Pool;
let boss: PgBoss;
let server: Server | undefined;
const worlds: PgBossWorld[] = [];
let prefixes = 0;

beforeAll(async () => {
  pgc = await startPostgres();
  await migrate({ connectionString: pgc.url, schema: SCHEMA });
  pool = testPool(pgc.url);
  boss = await startBoss(pgc.url, { migrate: false });
});

afterEach(async () => {
  vi.restoreAllMocks();
  await Promise.all(worlds.splice(0).map(async (w) => w.close?.()));
  server?.closeAllConnections();
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

afterAll(async () => {
  await boss?.stop({ graceful: false });
  await pool?.end();
  await pgc?.stop();
});

/** Fake app: answers every delivery 200 and records the run each one is for. */
async function startApp(): Promise<{ port: number; runIds: string[] }> {
  const app = { port: 0, runIds: [] as string[] };
  server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const body: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      const runId = typeof body === "object" && body !== null && "runId" in body ? body.runId : undefined;
      if (typeof runId === "string" && runId) app.runIds.push(runId);
      res.writeHead(200, { "content-type": "application/json" });
      res.end("{}");
    });
  });
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  app.port = portOf(server);
  return app;
}

/** A World on its own prefix, whose timer never sweeps unless `overrides` say so. */
function newWorld(overrides: Partial<WorldConfig> = {}): PgBossWorld {
  const world = createWorld({
    connectionString: pgc.url,
    jobPrefix: `r${++prefixes}_`,
    recoveryIntervalSeconds: 3600,
    ...overrides,
  });
  worlds.push(world);
  return world;
}

/** A started run whose first delivery was never sent: what a crash between the two leaves. */
async function createRun(world: PgBossWorld): Promise<string> {
  const create = (runId: string, data: AnyEventRequest) =>
    (world.events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, data);
  const runId = `wrun_${ulid()}`;
  await create(runId, {
    eventType: "run_created",
    specVersion: 8,
    eventData: { deploymentId: "dpl_recovery", workflowName: WORKFLOW, input: new Uint8Array([1]) },
  });
  await create(runId, { eventType: "run_started", specVersion: 8 });
  return runId;
}

async function openHook(world: PgBossWorld, runId: string): Promise<void> {
  await (world.events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, {
    eventType: "hook_created",
    specVersion: 8,
    correlationId: `hook_${ulid()}`,
    eventData: { token: `token_${ulid()}` },
  });
}

/** Moves the run's last update back, past any recovery interval of these tests. */
async function age(runId: string): Promise<void> {
  await pool.query(`UPDATE workflow.workflow_runs SET updated_at = now() - interval '2 hours' WHERE id = $1`, [runId]);
}

const wakePending = async (runId: string): Promise<boolean> =>
  (await pool.query("SELECT wake_pending FROM workflow.workflow_runs WHERE id = $1", [runId])).rows[0]?.wake_pending;

async function eventually(check: () => Promise<boolean> | boolean, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  // oxlint-enable no-await-in-loop
}

const jobsOf = async (queue: string, runId: string): Promise<number> =>
  Number(
    (
      await pool.query(`SELECT count(*) AS n FROM ${SCHEMA}.job WHERE name = $1 AND data->>'runId' = $2`, [
        queue,
        runId,
      ])
    ).rows[0]?.n,
  );

/** A write as the runtime sends it; in-band writes carry the run's current fence count. */
async function write(world: PgBossWorld, runId: string, data: AnyEventRequest, inBand = false): Promise<unknown> {
  type Create = (runId: string, data: AnyEventRequest, params?: CreateEventParams) => Promise<unknown>;
  if (!inBand) return (world.events.create as Create)(runId, data);
  const page = await world.events.list({ runId });
  return (world.events.create as Create)(runId, data, { inBand: true, expectedSeqInBand: page.snapshot?.seqInBand });
}

/** A started spec 11 run that called experimental_lock("room") at concurrency 1. */
async function lockingRun(world: PgBossWorld): Promise<string> {
  const runId = `wrun_${ulid()}`;
  await write(world, runId, {
    eventType: "run_created",
    specVersion: SPEC_VERSION_LOCKS,
    eventData: { deploymentId: "dpl_recovery", workflowName: WORKFLOW, input: new Uint8Array([1]) },
  });
  await write(world, runId, { eventType: "run_started", specVersion: SPEC_VERSION_LOCKS }, true);
  await write(
    world,
    runId,
    {
      eventType: "lock_created",
      specVersion: SPEC_VERSION_LOCKS,
      correlationId: `lock_${ulid()}`,
      eventData: { key: "room", concurrency: 1, leaseTtlMs: 3_600_000, creatorMessageId: "msg_1" },
    },
    true,
  );
  return runId;
}

/** The event type the run's lock call committed: lock_acquired at once, lock_created when it waits. */
const lockEventOf = async (world: PgBossWorld, runId: string): Promise<string | undefined> =>
  (await world.events.list({ runId })).data.findLast((e) => e.eventType.startsWith("lock_"))?.eventType;

test("an invocation job carries its run, a health check does not", async () => {
  const world = newWorld();
  const runId = `wrun_${ulid()}`;
  await world.queue(ORCHESTRATOR_QUEUE, { runId }, { delaySeconds: 3600 });
  await world.queue(
    ORCHESTRATOR_QUEUE,
    { __healthCheck: true, correlationId: "c" },
    {
      delaySeconds: 3600,
    },
  );
  const { rows } = await pool.query(`SELECT data FROM ${SCHEMA}.job WHERE name = $1 ORDER BY created_on`, [
    flowQueueName(world.config.jobPrefix),
  ]);
  expect(rows.map((r) => [r.data.runId, r.data.orchestrator])).toEqual([
    [runId, true],
    [undefined, false],
  ]);
});

test("a completed delivery of the orchestrator clears wake_pending, a step delivery does not", async () => {
  const app = await startApp();
  const world = newWorld({ port: app.port });
  await world.start();
  const stepRun = await createRun(world);
  const orchestratedRun = await createRun(world);
  expect(await wakePending(orchestratedRun)).toBe(true);
  // A step message travels on the same queue: only its stepId tells it apart.
  await world.queue(ORCHESTRATOR_QUEUE, { runId: stepRun, stepId: "step_1" });
  await world.queue(ORCHESTRATOR_QUEUE, { runId: orchestratedRun });
  await eventually(() => app.runIds.length === 2);
  await eventually(async () => !(await wakePending(orchestratedRun)));
  expect(await wakePending(stepRun)).toBe(true);
});

test("a running run without a job is recovered, and its delivery reaches the app", async () => {
  const app = await startApp();
  const world = newWorld({ port: app.port });
  const runId = await createRun(world);
  await age(runId);
  expect(await world.recoverRuns()).toEqual({ recovered: 1, gaveUp: 0, skipped: false });
  await world.start();
  await eventually(() => app.runIds.includes(runId));
});

test("a run with a live job is not recovered", async () => {
  const world = newWorld();
  const runId = await createRun(world);
  await world.queue(ORCHESTRATOR_QUEUE, { runId }, { delaySeconds: 3600 });
  await age(runId);
  expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 0, skipped: false });
});

test("a run waiting on a lock with its backstop timer queued is not recovered", async () => {
  const world = newWorld();
  await lockingRun(world);
  const waiter = await lockingRun(world);
  expect(await lockEventOf(world, waiter)).toBe("lock_created");
  // The runtime's backstop timer: a delayed orchestrator message keyed on the lock call.
  await world.queue(ORCHESTRATOR_QUEUE, { runId: waiter }, { delaySeconds: 65, idempotencyKey: `lock:${ulid()}` });
  await age(waiter);
  // The holder was updated within the interval: neither run is a candidate.
  expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 0, skipped: false });
  expect(await jobsOf(flowQueueName(world.config.jobPrefix), waiter)).toBe(1);
});

test("a run waiting on a lock with no job at all is recovered", async () => {
  const world = newWorld();
  await lockingRun(world);
  const waiter = await lockingRun(world);
  expect(await lockEventOf(world, waiter)).toBe("lock_created");
  await age(waiter);
  expect(await world.recoverRuns()).toEqual({ recovered: 1, gaveUp: 0, skipped: false });
  const { rows: jobs } = await pool.query(`SELECT data FROM ${SCHEMA}.job WHERE name = $1 AND data->>'runId' = $2`, [
    flowQueueName(world.config.jobPrefix),
    waiter,
  ]);
  expect(jobs.map((j: { data: { runId: string } }) => j.data.runId)).toEqual([waiter]);
});

test("a run updated within the interval is not recovered", async () => {
  const world = newWorld();
  await createRun(world);
  expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 0, skipped: false });
});

test("a run parked on a hook after a completed delivery is not recovered", async () => {
  const app = await startApp();
  const world = newWorld({ port: app.port });
  await world.start();
  const runId = await createRun(world);
  await openHook(world, runId);
  await world.queue(ORCHESTRATOR_QUEUE, { runId });
  await eventually(async () => !(await wakePending(runId)));
  await age(runId);
  expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 0, skipped: false });
});

test("concurrent sweeps leave one recovery job", async () => {
  const world = newWorld();
  const twin = newWorld({ jobPrefix: world.config.jobPrefix });
  const runId = await createRun(world);
  await age(runId);
  const reports = await Promise.all([world.recoverRuns(), twin.recoverRuns()]);
  expect(reports.reduce((sum, r) => sum + r.recovered, 0)).toBe(1);
  expect(await jobsOf(flowQueueName(world.config.jobPrefix), runId)).toBe(1);
});

test("a sweep is skipped while another process holds the lock", async () => {
  const world = newWorld();
  const runId = await createRun(world);
  await age(runId);
  const holder = await pool.connect();
  try {
    await holder.query("SELECT pg_advisory_lock($1)", [recoveryLockKey(SCHEMA, world.config.jobPrefix)]);
    expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 0, skipped: true });
  } finally {
    await holder.query("SELECT pg_advisory_unlock_all()");
    holder.release();
  }
});

test("a run with one dead-lettered message is recovered once more, then reported", async () => {
  const world = newWorld();
  const errors = vi.spyOn(console, "error").mockImplementation(() => undefined);
  const runId = await createRun(world);
  await age(runId);
  const deadLetters = deadLetterQueueName(flowQueueName(world.config.jobPrefix));
  await boss.send(deadLetters, { runId });
  expect((await world.recoverRuns()).recovered).toBe(1);
  // The recovery delivery failed in turn: a second dead letter.
  await pool.query(`DELETE FROM ${SCHEMA}.job WHERE name = $1 AND data->>'runId' = $2`, [
    flowQueueName(world.config.jobPrefix),
    runId,
  ]);
  await boss.send(deadLetters, { runId });
  expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 1, skipped: false });
  expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 1, skipped: false });
  expect(errors.mock.calls.filter(([line]) => String(line).includes(runId))).toHaveLength(1);
});

test("a consuming World recovers on its own every interval, a producer does not", async () => {
  const app = await startApp();
  const producer = newWorld({ port: app.port, mode: "producer", recoveryIntervalSeconds: 1 });
  await producer.start();
  const runId = await createRun(producer);
  await age(runId);
  await new Promise((resolve) => setTimeout(resolve, 2_500));
  expect(await jobsOf(flowQueueName(producer.config.jobPrefix), runId)).toBe(0);
  const worker = newWorld({ port: app.port, jobPrefix: producer.config.jobPrefix, recoveryIntervalSeconds: 1 });
  await worker.start();
  await eventually(() => app.runIds.includes(runId), 5_000);
});

test("a consuming World sweeps as soon as it starts", async () => {
  const app = await startApp();
  const producer = newWorld({ port: app.port, mode: "producer" });
  await producer.start();
  const runId = await createRun(producer);
  await age(runId);
  const worker = newWorld({ port: app.port, jobPrefix: producer.config.jobPrefix });
  await worker.start();
  await eventually(() => app.runIds.includes(runId), 5_000);
});

test("a World pinned to a deployment leaves the runs of another deployment alone", async () => {
  const jobPrefix = `r${++prefixes}_`;
  const pinnedA = newWorld({ jobPrefix, deploymentId: "dpla" });
  const pinnedB = newWorld({ jobPrefix, deploymentId: "dplb" });
  const runId = await createRun(pinnedB);
  await age(runId);
  expect((await pinnedA.recoverRuns()).recovered).toBe(0);
  expect((await pinnedB.recoverRuns()).recovered).toBe(1);
});

test("runs with a live job neither take the places of a sweep nor cost a read of the jobs per page", async () => {
  const world = newWorld();
  // Listed last: the list runs from the newest run down.
  const stuck = await createRun(world);
  await age(stuck);
  const busy = await Promise.all(Array.from({ length: 100 }, () => createRun(world)));
  await Promise.all(
    busy.map(async (runId) => {
      await world.queue(ORCHESTRATOR_QUEUE, { runId }, { delaySeconds: 3600 });
      await age(runId);
    }),
  );
  const query = vi.spyOn(Pool.prototype, "query");
  expect(await world.recoverRuns()).toEqual({ recovered: 1, gaveUp: 0, skipped: false });
  // Two pages of runs: the live jobs, the dead letters, then the check of the picked run.
  const jobReads = query.mock.calls.filter(([text]) => typeof text === "string" && text.includes(`"${SCHEMA}".job`));
  expect(jobReads).toHaveLength(3);
  query.mockRestore();
  expect(await jobsOf(flowQueueName(world.config.jobPrefix), stuck)).toBe(1);
});

test("a job sent for a run while the sweep pages is not doubled", async () => {
  const world = newWorld();
  const runId = await createRun(world);
  await age(runId);
  // The World makes its own pools: their prototype is the one place to see the sweep's queries.
  // The method is inherited, so an own property overrides it and deleting that property restores it.
  const query: unknown = Reflect.get(Pool.prototype, "query");
  if (typeof query !== "function" || Object.hasOwn(Pool.prototype, "query")) {
    throw new Error("Pool.prototype.query is not the inherited method");
  }
  let sent = false;
  Object.defineProperty(Pool.prototype, "query", {
    configurable: true,
    writable: true,
    async value(this: Pool, ...args: unknown[]): Promise<unknown> {
      const result: unknown = await Reflect.apply(query, this, args);
      if (!sent && typeof args[0] === "string" && args[0].includes("$2::text[] IS NULL")) {
        sent = true;
        await world.queue(ORCHESTRATOR_QUEUE, { runId }, { delaySeconds: 3600 });
      }
      return result;
    },
  });
  try {
    expect(await world.recoverRuns()).toEqual({ recovered: 0, gaveUp: 0, skipped: false });
  } finally {
    Reflect.deleteProperty(Pool.prototype, "query");
  }
  expect(sent).toBe(true);
  expect(await jobsOf(flowQueueName(world.config.jobPrefix), runId)).toBe(1);
});
