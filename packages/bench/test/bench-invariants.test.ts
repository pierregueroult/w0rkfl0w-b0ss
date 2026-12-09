import type { AnyEventRequest, ValidQueueName } from "@workflow/world";
import { Pool } from "pg";
import { ulid } from "ulid";
import { afterAll, beforeAll, expect, test } from "vitest";
import { createWorld, flowQueueName, migrate, type PgBossWorld } from "workflow-world-pgboss";
import { checkInvariants } from "../lib/invariants.js";
import { type BenchPostgres, startBenchPostgres } from "../lib/postgres.js";

const SCHEMA = "workflow_pgboss";
const ORCHESTRATOR_QUEUE = "__wkf_workflow_checked" as ValidQueueName;

let pgc: BenchPostgres;
let pool: Pool;
let world: PgBossWorld;
let queue: { schema: string; flowQueue: string; settleMs: number };

beforeAll(async () => {
  pgc = await startBenchPostgres();
  const url = await pgc.createDatabase("invariants");
  await migrate({ connectionString: url, schema: SCHEMA });
  pool = new Pool({ connectionString: url, max: 4 });
  // Late connection errors when the container stops must not surface as uncaught.
  pool.on("error", () => undefined);
  world = createWorld({ connectionString: url, jobPrefix: "inv_", mode: "producer" });
  await world.start();
  queue = { schema: SCHEMA, flowQueue: flowQueueName(world.config.jobPrefix), settleMs: 200 };
});

afterAll(async () => {
  await world?.close?.();
  await pool?.end();
  await pgc?.stop();
});

const create = (runId: string, data: AnyEventRequest) =>
  (world.events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, {
    specVersion: 8,
    ...data,
  });

/** A run through one step to its completion, as the runtime writes it. */
async function completedRun(): Promise<string> {
  const runId = `wrun_${ulid()}`;
  const step = `step_${ulid()}`;
  const value = new Uint8Array([1]);
  await create(runId, {
    eventType: "run_created",
    eventData: { deploymentId: "dpl_inv", workflowName: "checked", input: value },
  });
  await create(runId, { eventType: "run_started" });
  await create(runId, { eventType: "step_created", correlationId: step, eventData: { stepName: "s", input: value } });
  await create(runId, { eventType: "step_started", correlationId: step });
  await create(runId, { eventType: "step_completed", correlationId: step, eventData: { result: value } });
  await create(runId, { eventType: "run_completed", eventData: { output: value } });
  return runId;
}

/** Copies one of the run's events under a new, later id: a duplicate the runtime could not write. */
async function duplicate(runId: string, type: string): Promise<void> {
  const { rows } = await pool.query(
    `SELECT column_name FROM information_schema.columns
      WHERE table_schema = 'workflow' AND table_name = 'workflow_events' AND column_name <> 'id'`,
  );
  const columns = rows.map((row) => `"${row.column_name}"`).join(", ");
  await pool.query(
    `INSERT INTO workflow.workflow_events (id, ${columns})
     SELECT 'wevt_' || $3, ${columns} FROM workflow.workflow_events WHERE run_id = $1 AND type = $2 LIMIT 1`,
    [runId, type, ulid()],
  );
}

test("a completed run breaks no invariant", async () => {
  expect(await checkInvariants(pool, [await completedRun()], queue)).toEqual([]);
});

test("a run that is not completed is reported", async () => {
  const runId = `wrun_${ulid()}`;
  await create(runId, {
    eventType: "run_created",
    eventData: { deploymentId: "dpl_inv", workflowName: "checked", input: new Uint8Array([1]) },
  });
  expect(await checkInvariants(pool, [runId])).toContain(`run ${runId} is pending, not completed`);
});

test("a second run_created is reported", async () => {
  const runId = await completedRun();
  await duplicate(runId, "run_created");
  expect(await checkInvariants(pool, [runId])).toContain(`run ${runId} has 2 run_created events`);
});

test("an event after the terminal one is reported", async () => {
  const runId = await completedRun();
  await duplicate(runId, "step_started");
  expect(await checkInvariants(pool, [runId])).toEqual([`run ${runId} has events after its terminal event`]);
});

test("a second terminal event is reported", async () => {
  const runId = await completedRun();
  await duplicate(runId, "run_completed");
  expect(await checkInvariants(pool, [runId])).toEqual([`run ${runId} has 2 terminal events`]);
});

test("a step completed twice is reported", async () => {
  const runId = await completedRun();
  const { rows } = await pool.query(
    `SELECT correlation_id FROM workflow.workflow_events WHERE run_id = $1 AND type = 'step_completed'`,
    [runId],
  );
  await duplicate(runId, "step_completed");
  const violations = await checkInvariants(pool, [runId]);
  expect(violations).toContain(`step ${rows[0].correlation_id} of run ${runId} completed 2 times`);
});

test("a live job left for a completed run is reported", async () => {
  const runId = await completedRun();
  await world.queue(ORCHESTRATOR_QUEUE, { runId }, { delaySeconds: 3600 });
  expect(await checkInvariants(pool, [runId], queue)).toEqual([`run ${runId} still has a created job`]);
});

test("a dead letter is reported", async () => {
  const runId = await completedRun();
  await pool.query(`INSERT INTO ${SCHEMA}.job (name, data) VALUES ($1, $2)`, [`${queue.flowQueue}_dlq`, { runId }]);
  expect(await checkInvariants(pool, [runId], queue)).toEqual([`1 messages in ${queue.flowQueue}_dlq`]);
});
