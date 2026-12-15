import { createServer, type Server } from "node:http";
import { verifyQueueAuthKey } from "@workflow/utils";
import {
  type AnyEventRequest,
  type QueuePayload,
  RETENTION_ATTRIBUTE,
  SPEC_VERSION_LOCKS,
  SPEC_VERSION_RATE_LIMITS,
  type ValidQueueName,
} from "@workflow/world";
import type { Pool } from "pg";
import type { PgBoss } from "pg-boss";
import { ulid } from "ulid";
import { afterAll, afterEach, assert, beforeAll, expect, test, vi } from "vitest";
import { registerDatabaseQueueAuthKey } from "../src/auth-key.js";
import type { WorldConfig } from "../src/config.js";
import { migrate, SchemaNotReadyError } from "../src/migrate.js";
import { flowQueueName, purgeQueueName } from "../src/queue/names.js";
import { createWorld, type PgBossWorld } from "../src/world.js";
import { portOf } from "./support/net.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

const SCHEMA = "workflow_pgboss";
const QUEUE_NAME = "__wkf_workflow_test" as ValidQueueName;
// A body outside the payload union on purpose: the queue carries bodies it never parses.
// oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see above
const PAYLOAD = { probe: true } as unknown as QueuePayload;

let pgc: RunningPostgres;
let pool: Pool;
let boss: PgBoss;
let server: Server | undefined;
let world: PgBossWorld | undefined;
let prefixes = 0;
let databases = 0;

beforeAll(async () => {
  pgc = await startPostgres();
  await migrate({ connectionString: pgc.url, schema: SCHEMA });
  pool = testPool(pgc.url);
  boss = await startBoss(pgc.url, { migrate: false });
});

afterEach(async () => {
  await world?.close?.();
  world = undefined;
  server?.closeAllConnections();
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

afterAll(async () => {
  await boss?.stop({ graceful: false });
  await pool?.end();
  await pgc?.stop();
});

async function freshDatabase(): Promise<string> {
  const name = `world_${++databases}`;
  await pool.query(`CREATE DATABASE ${name}`);
  const url = new URL(pgc.url);
  url.pathname = `/${name}`;
  return url.toString();
}

function newWorld(overrides: Partial<WorldConfig> = {}): PgBossWorld {
  world = createWorld({ connectionString: pgc.url, jobPrefix: `w${++prefixes}_`, ...overrides });
  return world;
}

interface App {
  port: number;
  deliveries: { start: number; end: number }[];
}

/** Fake app: holds each delivery `holdMs`, then answers 200. */
async function startApp(holdMs = 0): Promise<App> {
  const app: App = { port: 0, deliveries: [] };
  server = createServer((req, res) => {
    const start = Date.now();
    req.resume();
    req.on("end", () =>
      setTimeout(() => {
        app.deliveries.push({ start, end: Date.now() });
        res.end("{}");
      }, holdMs),
    );
  });
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  app.port = portOf(server);
  return app;
}

async function eventually<T>(read: () => Promise<T> | T, done: (value: T) => boolean, ms = 20_000): Promise<T> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  for (;;) {
    const value = await read();
    if (done(value)) return value;
    if (Date.now() > deadline) throw new Error(`condition not met: ${JSON.stringify(value)}`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  // oxlint-enable no-await-in-loop
}

test("start() on an unmigrated database fails with the migrate command, then succeeds after migrate", async () => {
  const url = await freshDatabase();
  const w = newWorld({ connectionString: url });
  const error = await w.start().then(
    () => undefined,
    (e: unknown) => e,
  );
  expect(error).toBeInstanceOf(SchemaNotReadyError);
  assert(error instanceof Error);
  expect(error.message).toContain("npx workflow-world-pgboss migrate");
  expect(w.readiness()).toBe(false);
  expect(await w.healthCheck()).toMatchObject({ ok: false });

  await migrate({ connectionString: url, schema: SCHEMA });
  await w.start();
  expect(w.readiness()).toBe(true);
  expect(await w.healthCheck()).toEqual({ ok: true });
});

test("start() twice starts one consumer", async () => {
  const app = await startApp(1_500);
  const w = newWorld({ port: app.port, concurrency: 1 });
  await Promise.all([w.start(), w.start()]);
  await w.start();
  await w.queue(QUEUE_NAME, PAYLOAD);
  await w.queue(QUEUE_NAME, PAYLOAD);
  await eventually(
    () => app.deliveries.length,
    (n) => n === 2,
  );
  const [first, second] = app.deliveries;
  // One consumer with one slot: the second delivery starts after the first ends.
  expect((second?.start ?? 0) - (first?.end ?? 0)).toBeGreaterThanOrEqual(-50);
});

test("producer mode sends but never consumes, even after start()", async () => {
  const app = await startApp();
  const w = newWorld({ port: app.port, mode: "producer" });
  const { messageId } = await w.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "produced" });
  expect(messageId).toMatch(/^msg_/);
  await w.start();
  await new Promise((resolve) => setTimeout(resolve, 3_000));
  expect(app.deliveries).toHaveLength(0);
  const [job] = await boss.findJobs(flowQueueName(w.config.jobPrefix), { key: "produced" });
  expect(job?.state).toBe("created");
});

test("worker mode consumes", async () => {
  const app = await startApp();
  const w = newWorld({ port: app.port, mode: "worker" });
  await w.start();
  await w.queue(QUEUE_NAME, PAYLOAD);
  await eventually(
    () => app.deliveries.length,
    (n) => n === 1,
  );
});

test("close() waits for the active delivery", async () => {
  const app = await startApp(2_000);
  const w = newWorld({ port: app.port });
  await w.start();
  await w.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "slow" });
  await eventually(
    async () => (await boss.findJobs(flowQueueName(w.config.jobPrefix), { key: "slow" }))[0]?.state,
    (state) => state === "active",
  );
  const closing = Date.now();
  await w.close?.();
  world = undefined;
  expect(Date.now() - closing).toBeGreaterThanOrEqual(1_000);
  expect(app.deliveries).toHaveLength(1);
  const [job] = await boss.findJobs(flowQueueName(w.config.jobPrefix), { key: "slow" });
  expect(job?.state).toBe("completed");
});

test("a started World opens no more connections than maxPoolSize", async () => {
  const url = await freshDatabase();
  await migrate({ connectionString: url, schema: SCHEMA });
  const database = new URL(url).pathname.slice(1);
  const app = await startApp(50);
  const w = newWorld({ connectionString: url, port: app.port, maxPoolSize: 6 });
  await w.start();
  const backends = async (filter = "") =>
    Number(
      (
        await pool.query<{ n: string }>(
          `SELECT count(*) AS n FROM pg_stat_activity WHERE datname = $1 AND backend_type = 'client backend' ${filter}`,
          [database],
        )
      ).rows[0]?.n,
    );
  let peak = 0;
  const sampler = setInterval(() => {
    void backends().then((n) => (peak = Math.max(peak, n)));
  }, 20);
  try {
    await Promise.all(Array.from({ length: 20 }, () => w.queue(QUEUE_NAME, PAYLOAD)));
    await eventually(
      () => app.deliveries.length,
      (n) => n === 20,
    );
  } finally {
    clearInterval(sampler);
  }
  // The one LISTEN connection, shared by the storage and the queue, is part of the budget.
  expect(peak).toBeLessThanOrEqual(6);
});

test("a started World listens to the storage and the queue on one connection", async () => {
  const w = newWorld();
  await w.start();
  const { rows } = await pool.query<{ application_name: string }>(
    `SELECT application_name FROM pg_stat_activity
      WHERE datname = current_database() AND (query ILIKE 'LISTEN%' OR application_name = 'workflow-world-pgboss')`,
  );
  expect(rows.map((r) => r.application_name)).toEqual(["workflow-world-pgboss"]);
});

test("the queue auth key comes from PostgreSQL and a rotation is picked up on reload", async () => {
  const reader = await registerDatabaseQueueAuthKey(pool, SCHEMA);
  const second = await registerDatabaseQueueAuthKey(pool, SCHEMA);
  try {
    const { rows } = await pool.query<{ key: string }>(`SELECT key FROM ${SCHEMA}.queue_auth_key WHERE id = 1`);
    const stored = rows[0]?.key;
    expect(await reader.current()).toBe(stored);
    expect(await verifyQueueAuthKey(stored)).toBe(true);
    // A second process registering against the same database reads the same row.
    expect(await second.current()).toBe(stored);
    // Rotation written by another process: accepted once the reload window passes.
    const rotated = "R".repeat(43);
    await pool.query(`UPDATE ${SCHEMA}.queue_auth_key SET key = $1 WHERE id = 1`, [rotated]);
    await new Promise((resolve) => setTimeout(resolve, 1_100));
    expect(await verifyQueueAuthKey(rotated)).toBe(true);
    expect(await verifyQueueAuthKey(stored)).toBe(false);
    expect(await second.current()).toBe(rotated);
  } finally {
    await Promise.all([reader.close(), second.close()]);
  }
});

test("a pinned World declares deploymentAffinity, an unpinned one does not", async () => {
  const pinned = createWorld({ connectionString: pgc.url, deploymentId: "v1" });
  const unpinned = createWorld({ connectionString: pgc.url });
  try {
    expect(pinned.capabilities?.deploymentAffinity).toBe(true);
    expect(unpinned.capabilities?.deploymentAffinity).toBeUndefined();
  } finally {
    await pinned.close?.();
    await unpinned.close?.();
  }
});

test("mints spec 11 by default and declares locks and consumedThrough, without lock ticks or a batch barrier", async () => {
  const w = createWorld({ connectionString: pgc.url });
  try {
    expect(w.specVersion).toBe(SPEC_VERSION_LOCKS);
    expect(w.capabilities).toMatchObject({ locks: true, consumedThrough: true, inBandFence: true, rateLimits: true });
    expect(w.capabilities?.lockTicks).toBeUndefined();
    expect(w.capabilities?.batchOutcomeBarrier).toBeUndefined();
    expect(w.locks).toBeUndefined();
  } finally {
    await w.close?.();
  }
});

test("WORKFLOW_SPEC_VERSION=10 mints spec 10", async () => {
  vi.stubEnv("WORKFLOW_SPEC_VERSION", "10");
  const w = createWorld({ connectionString: pgc.url });
  try {
    expect(w.specVersion).toBe(SPEC_VERSION_RATE_LIMITS);
  } finally {
    vi.unstubAllEnvs();
    await w.close?.();
  }
});

test("a run created through the World is stamped with the app prefix", async () => {
  const w = newWorld({ deploymentId: "v1" });
  const runId = await finishRun(w, {});
  const { rows } = await pool.query("SELECT app_prefix FROM workflow.workflow_runs WHERE id = $1", [runId]);
  // The base prefix, without the deployment: the scope of the retention sweep.
  expect(rows[0]?.app_prefix).toBe(w.config.jobPrefix);
});

/** Writes a run from creation to completion through the World's storage. */
async function finishRun(w: PgBossWorld, attributes: Record<string, string>): Promise<string> {
  const create = (runId: string, data: AnyEventRequest) =>
    (w.events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, data);
  const runId = `wrun_${ulid()}`;
  await create(runId, {
    eventType: "run_created",
    specVersion: 8,
    eventData: {
      deploymentId: "dpl_purge",
      workflowName: "purge",
      input: new Uint8Array([1]),
      attributes,
      allowReservedAttributes: true,
    },
  });
  await create(runId, { eventType: "run_started", specVersion: 8 });
  await create(runId, {
    eventType: "run_completed",
    specVersion: 8,
    eventData: { output: new Uint8Array([2]) },
  });
  return runId;
}

const runRow = async (runId: string) =>
  (await pool.query("SELECT status, expired_at FROM workflow.workflow_runs WHERE id = $1", [runId])).rows[0];

test("a zero-retention run finishes on a World that was never started", async () => {
  const runId = await finishRun(newWorld(), { [RETENTION_ATTRIBUTE]: "0" });
  expect((await runRow(runId))?.status).toBe("completed");
});

test("a started World runs the purge backstop of a zero-retention run whose purge was lost", async () => {
  const w = newWorld();
  await w.start();
  // A run kept by default, then marked zero-retention: as if the process died before its purge.
  const runId = await finishRun(w, {});
  await pool.query(`UPDATE workflow.workflow_runs SET attributes = $2 WHERE id = $1`, [
    runId,
    JSON.stringify({ [RETENTION_ATTRIBUTE]: "0" }),
  ]);
  await boss.send(purgeQueueName(w.config.jobPrefix), { runId }, { singletonKey: `purge:${runId}` });
  const row = await eventually(
    () => runRow(runId),
    (r) => r?.expired_at != null,
  );
  expect(row.status).toBe("completed");
}, 40_000);

test("the key of another database is refused", async () => {
  const urls = [await freshDatabase(), await freshDatabase()] as const;
  const pools = [testPool(urls[0], 2), testPool(urls[1], 2)] as const;
  try {
    await Promise.all(urls.map((url) => migrate({ connectionString: url, schema: SCHEMA })));
    const [appA, appB] = pools;
    const a = await registerDatabaseQueueAuthKey(appA, SCHEMA);
    const keyOfA = await a.current();
    // App A's process is gone: only app B's key source remains.
    await a.close();
    const b = await registerDatabaseQueueAuthKey(appB, SCHEMA);
    try {
      expect(keyOfA).not.toBe(await b.current());
      expect(await verifyQueueAuthKey(keyOfA)).toBe(false);
      expect(await verifyQueueAuthKey(await b.current())).toBe(true);
    } finally {
      await b.close();
    }
  } finally {
    await Promise.all(pools.map((p) => p.end()));
  }
});

test("a role without grants cannot read the key table", async () => {
  await pool.query(`CREATE ROLE intruder LOGIN PASSWORD 'intruder'`);
  const url = new URL(pgc.url);
  url.username = "intruder";
  url.password = "intruder";
  const intruder = testPool(url.toString(), 1);
  try {
    await expect(intruder.query(`SELECT key FROM ${SCHEMA}.queue_auth_key`)).rejects.toMatchObject({ code: "42501" });
  } finally {
    await intruder.end();
    await pool.query("DROP ROLE intruder");
  }
});
