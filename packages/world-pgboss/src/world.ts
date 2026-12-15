import type { World, WorldCapabilities } from "@workflow/world";
import { mintedSpecVersion } from "@workflow/world";
import { Pool } from "pg";
import { PgBoss } from "pg-boss";
import { type DatabaseQueueAuthKey, registerDatabaseQueueAuthKey } from "./auth-key.js";
import { resolveConfig, type WorldConfig } from "./config.js";
import { assertSchemaReady, SchemaNotReadyError } from "./migrate.js";
import { type AuthKeyReader, createPgBossQueue } from "./queue/queue.js";
import { createRecovery, type RecoveryReport } from "./recovery.js";
import { createTelemetry } from "./telemetry.js";
import { resolveJobPrefix } from "./vendor/world-postgres/config.js";
import { createClient } from "./vendor/world-postgres/drizzle/index.js";
import { createKeyListResolver, toWorldKeyFunction } from "./vendor/world-postgres/encryption.js";
import { createPurgeBackstopTask, setPurgeBackstopBoss, worldPurgeTask } from "./vendor/world-postgres/retention.js";
import {
  createRetentionSweepTask,
  RETENTION_SWEEP_CRON,
  resolveRetentionPolicy,
  worldRetentionSweepTask,
} from "./vendor/world-postgres/retention-sweep.js";
import { createRunEventsFeed } from "./vendor/world-postgres/run-events.js";
import { createRunStatusListener } from "./vendor/world-postgres/run-status.js";
import { createSnapshotsStorage } from "./vendor/world-postgres/snapshots.js";
import {
  createEventsStorage,
  createHooksStorage,
  createRunsStorage,
  createStepsStorage,
} from "./vendor/world-postgres/storage.js";
import { createStreamer } from "./vendor/world-postgres/streamer.js";
import { withTransportErrors } from "./vendor/world-postgres/transport-errors.js";

const STOP_TIMEOUT_MS = 30_000;

export type PgBossWorld = World & {
  readonly config: WorldConfig;
  start(): Promise<void>;
  healthCheck(): Promise<{ ok: boolean; reason?: string }>;
  readiness(): boolean;
  /** Sends a recovery message to every run left without a live job (see {@link createRecovery}). */
  recoverRuns(): Promise<RecoveryReport>;
};

/** Memoizes `run` while it is pending or has succeeded; a failure re-arms it. */
function rearmable(run: () => Promise<void>): () => Promise<void> {
  let current: Promise<void> | undefined;
  return () => {
    if (current === undefined) {
      current = run();
      current.catch(() => {
        current = undefined;
      });
    }
    return current;
  };
}

/**
 * `maxPoolSize` is the World's whole budget: pg-boss gets a small pool (its completes are grouped,
 * so a burst needs one connection), the queue's LISTEN one, and the storage the rest.
 */
const QUEUE_POOL_SIZE = 2;
const LISTEN_CONNECTIONS = 1;

/** A pool whose connection errors (database restart, terminated backend) never crash the process. */
function createOwnedPool(config: WorldConfig): Pool {
  const pool = new Pool({
    connectionString: config.connectionString,
    max: config.maxPoolSize - QUEUE_POOL_SIZE - LISTEN_CONNECTIONS,
  });
  pool.on("error", () => undefined);
  pool.on("connect", (client) => client.on("error", () => undefined));
  return pool;
}

/** pg-boss refuses a missing or older schema in `start()` when it may not migrate. */
function isBossSchemaError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : "";
  return /not installed|requires migrations/.test(message);
}

/**
 * The World the Workflow SDK loads (`WORKFLOW_TARGET_WORLD=workflow-world-pgboss`).
 * Reads its configuration from `WORKFLOW_PGBOSS_*`, then `overrides`.
 */
/**
 * The World's `getEncryptionKeyForRun()`, or `undefined` when encryption is off.
 * resolveConfig has already refused a callback given with a key list, and a malformed list.
 */
function resolveEncryptionKeyFunction(config: WorldConfig) {
  if (config.getEncryptionKeyForRun) return toWorldKeyFunction(config.getEncryptionKeyForRun);
  if (config.encryptionKeys === undefined || config.encryptionKeys.length === 0) return undefined;
  return toWorldKeyFunction(createKeyListResolver(config.encryptionKeys));
}

export function createWorld(overrides: Partial<WorldConfig> = {}): PgBossWorld {
  const config = resolveConfig(process.env, overrides);
  // Before anything opens a connection.
  const getEncryptionKeyForRun = resolveEncryptionKeyFunction(config);
  const pool = createOwnedPool(config);
  const boss = new PgBoss({
    connectionString: config.connectionString,
    schema: config.schema,
    migrate: false,
    monitorIntervalSeconds: config.monitorIntervalSeconds,
    // The monitor pass, which fails the jobs of a dead worker once their heartbeat lapses, only
    // runs inside a supervise pass (60 s by default): without this, the slower of the two wins.
    superviseIntervalSeconds: config.monitorIntervalSeconds,
    // The queue's dispatcher keeps its own LISTEN connection: pg-boss opens none.
    useListenNotify: false,
    max: QUEUE_POOL_SIZE,
  });
  boss.on("error", () => undefined);
  setPurgeBackstopBoss(boss);

  let authKey: DatabaseQueueAuthKey | undefined;
  const queueAuthKey: AuthKeyReader = {
    current: () => (authKey ? authKey.current() : Promise.reject(new Error("The World is not started"))),
    reload: () => (authKey ? authKey.reload() : Promise.reject(new Error("The World is not started"))),
  };
  const drizzle = createClient(pool);
  const telemetry = createTelemetry();
  // The app's base prefix, whichever deployment this process is: the scope of the retention sweep.
  const appPrefix = resolveJobPrefix({ jobPrefix: config.jobPrefix });
  // resolveConfig validated the days; an empty env keeps the upstream variables out (see config.ts).
  const retentionPolicy = resolveRetentionPolicy(config, {});
  const queue = createPgBossQueue({
    boss,
    pool,
    config,
    authKey: queueAuthKey,
    purgeTask: createPurgeBackstopTask(drizzle),
    telemetry,
    ...(retentionPolicy && {
      retentionSweep: {
        name: worldRetentionSweepTask(config),
        cron: RETENTION_SWEEP_CRON,
        run: createRetentionSweepTask(drizzle, retentionPolicy, appPrefix),
      },
    }),
  });

  const runStatusListener = createRunStatusListener(pool);
  const runEventsFeed = createRunEventsFeed(pool, {
    maxLiveSubscriptions: config.concurrency < 2 ? 0 : Math.floor(config.concurrency / 2),
  });
  const streamer = createStreamer(pool, drizzle);
  const storage = {
    runs: withTransportErrors(createRunsStorage(drizzle, runStatusListener)),
    events: withTransportErrors(
      createEventsStorage(drizzle, {
        jobPrefix: resolveJobPrefix(config),
        // The app a run belongs to, whichever deployment created it: the scope of the retention sweep.
        appPrefix,
        purgeTask: worldPurgeTask(config),
        runEventsFeed,
        // Shared by every deployment of the app, as upstream.
        rateLimitScope: resolveJobPrefix(config, undefined),
      }),
    ),
    hooks: withTransportErrors(createHooksStorage(drizzle)),
    steps: withTransportErrors(createStepsStorage(drizzle)),
    experimental_snapshots: withTransportErrors(createSnapshotsStorage(drizzle)),
  };

  const recovery = createRecovery({ pool, drizzle, runs: storage.runs, queue: queue.queue, config, telemetry });

  const capabilities = {
    hookRetention: { active: true },
    atomicStartHook: { active: true },
    dynamicWorkflowCode: true,
    hookResumeDedup: true,
    hookForceClaim: true,
    inBandFence: true,
    // Stored with the fenced event (migration 0036) and read back with it.
    consumedThrough: true,
    rateLimits: true,
    // experimental_lock(): decided in the fenced write's transaction (locks.ts). Handoff
    // wakes and backstop timers are ordinary queue messages; no lockTicks, no batch write.
    locks: true,
    ...(config.deploymentId !== undefined ? { deploymentAffinity: true as const } : {}),
  } satisfies WorldCapabilities;

  /** Everything a producer needs: pg-boss, a ready schema, the key, the queues. */
  const prepare = rearmable(async () => {
    // Settles once and never rejects: a producer's first sends are then counted.
    await telemetry.ready;
    try {
      await boss.start();
    } catch (error) {
      if (isBossSchemaError(error)) throw new SchemaNotReadyError("no pg-boss schema of this version");
      throw error;
    }
    await assertSchemaReady(pool, config.schema);
    // A retried prepare must not leave the previous registration behind.
    await authKey?.close();
    authKey = await registerDatabaseQueueAuthKey(pool, config.schema, { fixedKey: config.queueAuthKey });
    await queue.ensureQueues();
  });

  let ready = false;
  const start = rearmable(async () => {
    await prepare();
    if (config.mode !== "producer") {
      await queue.startConsuming();
      recovery.start();
    }
    ready = true;
  });

  return {
    config,
    specVersion: mintedSpecVersion(process.env, {
      inBandFence: capabilities.inBandFence,
      rateLimits: capabilities.rateLimits,
      locks: capabilities.locks,
    }),
    capabilities,
    ...(getEncryptionKeyForRun && { getEncryptionKeyForRun }),
    ...storage,
    events: {
      ...storage.events,
      // A terminal write may add a purge backstop job, which needs a started pg-boss.
      create: async (...args: Parameters<typeof storage.events.create>) => {
        await prepare();
        return storage.events.create(...args);
      },
    },
    ...streamer,
    queueAuthMode: queue.queueAuthMode,
    getDeploymentId: queue.getDeploymentId,
    createQueueHandler: queue.createQueueHandler,
    registerHandler: queue.registerHandler,
    registerRoute: queue.registerRoute,
    // A producer may send before start(): the first send prepares the World.
    async queue(queueName, message, opts) {
      await prepare();
      return queue.queue(queueName, message, opts);
    },
    async queueBatch(queueName, messages) {
      await prepare();
      return queue.queueBatch(queueName, messages);
    },
    start,
    readiness: () => ready,
    async healthCheck() {
      try {
        await pool.query("SELECT 1");
        await assertSchemaReady(pool, config.schema);
        return { ok: true };
      } catch (error) {
        return { ok: false, reason: error instanceof Error ? error.message : String(error) };
      }
    },
    async recoverRuns() {
      await prepare();
      return recovery.sweep();
    },
    async close() {
      ready = false;
      await recovery.stop();
      await queue.stopConsuming(STOP_TIMEOUT_MS);
      await boss.stop({ graceful: true, timeout: STOP_TIMEOUT_MS });
      setPurgeBackstopBoss(undefined);
      await authKey?.close();
      authKey = undefined;
      await streamer.close();
      await runStatusListener.close();
      await runEventsFeed.close();
      await pool.end();
    },
  };
}
