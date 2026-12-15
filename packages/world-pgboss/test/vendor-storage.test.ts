import {
  type AnyEventRequest,
  IN_BAND_SEQ_AT_RUN_CREATION,
  RETENTION_ATTRIBUTE,
  type WorldCapabilities,
} from "@workflow/world";
import { atomicStartHookConformance } from "@workflow/world/test-support/atomic-start-hook-conformance.js";
import { inBandFenceConformance } from "@workflow/world/test-support/in-band-fence-conformance.js";
import type { Pool } from "pg";
import type { PgBoss } from "pg-boss";
import { ulid } from "ulid";
import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";
import { createClient } from "../src/vendor/world-postgres/drizzle/index.js";
import { setPurgeBackstopBoss } from "../src/vendor/world-postgres/retention.js";
import { createEventsStorage, createHooksStorage, createRunsStorage } from "../src/vendor/world-postgres/storage.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";
import { migrateStorage, testPool } from "./support/storage.js";

const PURGE = "workflow_purge";
const CAPABILITIES: WorldCapabilities = {
  hookRetention: { active: true },
  atomicStartHook: { active: true },
  dynamicWorkflowCode: true,
  hookResumeDedup: true,
  hookForceClaim: true,
  inBandFence: true,
  consumedThrough: true,
  rateLimits: true,
  locks: true,
};

let postgres: RunningPostgres;
let pool: Pool;
let boss: PgBoss;
let events: ReturnType<typeof createEventsStorage>;
let runs: ReturnType<typeof createRunsStorage>;
let hooks: ReturnType<typeof createHooksStorage>;

const create = (runId: string, data: AnyEventRequest) =>
  (events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, data);

beforeAll(async () => {
  postgres = await startPostgres();
  await migrateStorage(postgres.url);
  boss = await startBoss(postgres.url);
  await boss.createQueue(PURGE, { policy: "exclusive" });
  setPurgeBackstopBoss(boss);
  pool = testPool(postgres.url);
  const drizzle = createClient(pool);
  events = createEventsStorage(drizzle, { purgeTask: PURGE });
  runs = createRunsStorage(drizzle);
  hooks = createHooksStorage(drizzle);
});

afterAll(async () => {
  setPurgeBackstopBoss(undefined);
  await pool.end();
  await boss.stop({ graceful: false });
  await postgres.stop();
});

describe("in-band fence", () => {
  inBandFenceConformance({
    name: "workflow-world-pgboss",
    events: () => events,
    secondEvents: () => createEventsStorage(createClient(pool)),
    capabilities: () => CAPABILITIES,
    newRunId: () => `wrun_${ulid()}`,
    atRunCreation: IN_BAND_SEQ_AT_RUN_CREATION,
    concurrentWriters: 12,
  });
});

describe("atomic start hook", () => {
  atomicStartHookConformance({
    name: "workflow-world-pgboss",
    storage: () => ({ events, runs, hooks }),
    secondEvents: () => createEventsStorage(createClient(pool)),
    capabilities: () => CAPABILITIES,
    newRunId: () => `wrun_${ulid()}`,
    concurrentCandidates: 12,
    advanceClock: (ms) => {
      if (ms === 0) {
        vi.useRealTimers();
        return;
      }
      const target = Date.now() + ms;
      vi.useFakeTimers({ toFake: ["Date"], shouldAdvanceTime: true });
      vi.setSystemTime(target);
    },
    passRetention: async (until) => {
      await pool.query(
        `UPDATE workflow.workflow_hooks SET token_retention_until = now() - interval '1 millisecond'
          WHERE token_retention_until <= $1`,
        [until],
      );
    },
  });
});

async function zeroRetentionRun(): Promise<string> {
  const runId = `wrun_${ulid()}`;
  await create(runId, {
    eventType: "run_created",
    specVersion: 8,
    eventData: {
      deploymentId: "dpl_purge",
      workflowName: "purge",
      input: new Uint8Array([1]),
      attributes: { [RETENTION_ATTRIBUTE]: "0" },
      allowReservedAttributes: true,
    },
  });
  await create(runId, { eventType: "run_started", specVersion: 8 });
  return runId;
}

const purgeJobs = async (runId: string) => boss.findJobs(PURGE, { key: `purge:${runId}` });

describe("purge backstop on pg-boss", () => {
  test("the purge backstop job commits with the terminal event", async () => {
    const runId = await zeroRetentionRun();
    await create(runId, {
      eventType: "run_completed",
      specVersion: 8,
      eventData: { output: new Uint8Array([2]) },
    });
    expect(await purgeJobs(runId)).toHaveLength(1);
  });

  test("the purge backstop job disappears when the event transaction rolls back", async () => {
    const runId = await zeroRetentionRun();
    await pool.query(`
      CREATE OR REPLACE FUNCTION workflow.fail_terminal() RETURNS trigger AS $$
      BEGIN RAISE EXCEPTION 'injected failure'; END $$ LANGUAGE plpgsql;
      CREATE CONSTRAINT TRIGGER fail_terminal AFTER UPDATE ON workflow.workflow_runs
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        WHEN (NEW.status = 'completed') EXECUTE FUNCTION workflow.fail_terminal();
    `);
    try {
      const error = await create(runId, {
        eventType: "run_completed",
        specVersion: 8,
        eventData: { output: new Uint8Array([2]) },
      }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(Error);
    } finally {
      await pool.query(`
        DROP TRIGGER IF EXISTS fail_terminal ON workflow.workflow_runs;
        DROP FUNCTION IF EXISTS workflow.fail_terminal();
      `);
    }
    expect(await purgeJobs(runId)).toHaveLength(0);
  });
});
