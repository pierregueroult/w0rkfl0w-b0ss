import type { AnyEventRequest } from "@workflow/world";
import type { Pool } from "pg";
import type { PgBoss } from "pg-boss";
import { ulid } from "ulid";
import { afterAll, afterEach, beforeAll, expect, test } from "vitest";
import type { WorldConfig } from "../src/config.js";
import { migrate } from "../src/migrate.js";
import { createWorld, type PgBossWorld } from "../src/world.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

const SCHEMA = "workflow_pgboss";

let pgc: RunningPostgres;
let pool: Pool;
let boss: PgBoss;
const worlds: PgBossWorld[] = [];
let prefixes = 0;

beforeAll(async () => {
  pgc = await startPostgres();
  await migrate({ connectionString: pgc.url, schema: SCHEMA });
  pool = testPool(pgc.url);
  boss = await startBoss(pgc.url, { migrate: false });
});

afterEach(async () => {
  await Promise.all(worlds.splice(0).map(async (w) => w.close?.()));
});

afterAll(async () => {
  await boss?.stop({ graceful: false });
  await pool?.end();
  await pgc?.stop();
});

/** A World on `jobPrefix` (a fresh one by default), closed after the test. */
function newWorld(overrides: Partial<WorldConfig> = {}): PgBossWorld {
  const world = createWorld({ connectionString: pgc.url, jobPrefix: `k${++prefixes}_`, ...overrides });
  worlds.push(world);
  return world;
}

const sweepQueue = (w: PgBossWorld) => `${w.config.jobPrefix}retention_sweep`;

const schedules = async (name: string): Promise<number> =>
  Number((await pool.query(`SELECT count(*) AS n FROM ${SCHEMA}.schedule WHERE name = $1`, [name])).rows[0]?.n);

/** A completed run, its completion moved `daysAgo` back. */
async function finishedRun(w: PgBossWorld, daysAgo: number): Promise<string> {
  const create = (runId: string, data: AnyEventRequest) =>
    (w.events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, data);
  const runId = `wrun_${ulid()}`;
  await create(runId, {
    eventType: "run_created",
    specVersion: 8,
    eventData: { deploymentId: "dpl_retention", workflowName: "kept", input: new Uint8Array([1]) },
  });
  await create(runId, { eventType: "run_started", specVersion: 8 });
  await create(runId, { eventType: "run_completed", specVersion: 8, eventData: { output: new Uint8Array([2]) } });
  await pool.query(
    `UPDATE workflow.workflow_runs SET completed_at = now() - make_interval(secs => $2::float8 * 86400) WHERE id = $1`,
    [runId, daysAgo],
  );
  return runId;
}

const row = async (runId: string) =>
  (await pool.query("SELECT expired_at FROM workflow.workflow_runs WHERE id = $1", [runId])).rows[0];

async function eventually(check: () => Promise<boolean>, ms = 15_000): Promise<void> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  // oxlint-enable no-await-in-loop
}

test("two consuming Worlds with retention leave one schedule", async () => {
  const first = newWorld({ metadataRetentionDays: 30 });
  const second = newWorld({ jobPrefix: first.config.jobPrefix, metadataRetentionDays: 30 });
  await Promise.all([first.start(), second.start()]);
  expect(await schedules(sweepQueue(first))).toBe(1);
});

test("a retention tick deletes a run finished past metadataRetentionDays and purges data past dataRetentionDays", async () => {
  const w = newWorld({ dataRetentionDays: 1, metadataRetentionDays: 2 });
  await w.start();
  const purged = await finishedRun(w, 1.5);
  const deleted = await finishedRun(w, 3);
  const kept = await finishedRun(w, 0.5);
  await boss.send(sweepQueue(w), null);
  await eventually(async () => {
    const { rows } = await pool.query("SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = $1", [deleted]);
    return rows.length === 1;
  });
  expect(await row(deleted)).toBeUndefined();
  await eventually(async () => (await row(purged))?.expired_at != null);
  expect((await row(kept))?.expired_at).toBeNull();
});

test("a World without retention neither schedules nor works the sweep", async () => {
  const w = newWorld();
  await w.start();
  expect(await schedules(sweepQueue(w))).toBe(0);
  expect(await boss.getQueue(sweepQueue(w))).toBeNull();
});

test("a producer with retention does not schedule", async () => {
  const w = newWorld({ mode: "producer", metadataRetentionDays: 30 });
  await w.start();
  expect(await schedules(sweepQueue(w))).toBe(0);
});

test("a retention setting resolved from the environment is validated before the World opens a connection", () => {
  expect(() => newWorld({ dataRetentionDays: -1 })).toThrow(/WORKFLOW_PGBOSS_DATA_RETENTION_DAYS/);
});
