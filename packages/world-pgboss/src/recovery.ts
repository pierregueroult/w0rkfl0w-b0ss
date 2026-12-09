import { createHash } from "node:crypto";
import { type Queue, reenqueueActiveRuns, type Storage } from "@workflow/world";
import { escapeIdentifier, type Pool } from "pg";
import type { WorldConfig } from "./config.js";
import { deadLetterQueueName, flowQueueName } from "./queue/names.js";
import type { Telemetry } from "./telemetry.js";
import { resolveJobPrefix } from "./vendor/world-postgres/config.js";
import type { Drizzle } from "./vendor/world-postgres/drizzle/index.js";
import { createRecoverableRunsList } from "./vendor/world-postgres/storage.js";

/** At most this many runs are sent again per sweep; the next sweep takes the rest. */
const RECOVERIES_PER_SWEEP = 100;
/** The message that went to the DLQ, then one recovery that went there too. */
const DEAD_LETTERS_BEFORE_GIVING_UP = 2;
/** Runs reported once per process, then forgotten so the set stays bounded. */
const MAX_REPORTED_RUNS = 10_000;
/** A sweep starts at a random point of ±20 % around the interval. */
const JITTER = 0.2;

export interface RecoveryReport {
  /** Runs sent a recovery message by this sweep. */
  recovered: number;
  /** Runs left alone because their messages kept going to the DLQ. */
  gaveUp: number;
  /** Another process was sweeping: this one did nothing. */
  skipped: boolean;
}

export interface Recovery {
  sweep(): Promise<RecoveryReport>;
  /** Sweeps now, then every interval. */
  start(): void;
  stop(): Promise<void>;
}

export interface RecoveryOptions {
  pool: Pool;
  drizzle: Drizzle;
  runs: Storage["runs"];
  queue: Queue["queue"];
  config: WorldConfig;
  /** Counts the runs recovered and given up; none when not given. */
  telemetry?: Pick<Telemetry, "runsRecovered" | "runGivenUp">;
}

/** The advisory lock one app's sweeps share: a schema and a job prefix name the app. */
export function recoveryLockKey(schema: string, jobPrefix: string): string {
  const digest = createHash("sha256").update(`workflow-world-pgboss:recovery:${schema}:${jobPrefix}`).digest();
  return BigInt.asIntN(64, digest.readBigUInt64BE(0)).toString();
}

/**
 * Finds the runs of this World that are not terminal, not parked on a hook or
 * a wait, last updated more than an interval ago and without a job alive in
 * its queue, and sends each a recovery message. One sweep at a time per app
 * (advisory lock), and a sweep sees the recovery job of the previous one as
 * live: a run gets one recovery job. A run whose messages went to the DLQ
 * twice is reported instead.
 */
export function createRecovery(options: RecoveryOptions): Recovery {
  const { pool, drizzle, runs, queue, config } = options;
  const jobPrefix = resolveJobPrefix(config);
  const lockKey = recoveryLockKey(config.schema, jobPrefix);
  const flows = flowQueueName(config.jobPrefix, config.deploymentId);
  const deadLetters = deadLetterQueueName(flows);
  const jobs = `${escapeIdentifier(config.schema)}.job`;
  const reported = new Set<string>();
  let timer: NodeJS.Timeout | undefined;
  let running: Promise<unknown> | undefined;
  let stopped = true;
  let failing = false;

  /** The runs with a job alive in this World's queue: all of them, or those of `ids`. */
  async function liveRunIds(ids?: string[]): Promise<Set<string>> {
    const { rows } = await pool.query<{ run_id: string }>(
      `SELECT DISTINCT data->>'runId' AS run_id FROM ${jobs}
        WHERE name = $1 AND state IN ('created', 'retry', 'active') AND data ? 'runId'
          AND ($2::text[] IS NULL OR data->>'runId' = ANY($2::text[]))`,
      [flows, ids ?? null],
    );
    return new Set(rows.map((row) => row.run_id));
  }

  /** The runs with enough dead letters to be given up, and how many each has. */
  async function givenUpRuns(): Promise<Map<string, number>> {
    const { rows } = await pool.query<{ run_id: string; n: number }>(
      `SELECT data->>'runId' AS run_id, count(*)::int AS n FROM ${jobs}
        WHERE name = $1 AND data ? 'runId' GROUP BY 1 HAVING count(*) >= $2`,
      [deadLetters, DEAD_LETTERS_BEFORE_GIVING_UP],
    );
    return new Map(rows.map((row) => [row.run_id, row.n]));
  }

  function reportGivenUp(runId: string, deadLettered: number): void {
    if (reported.has(runId)) return;
    if (reported.size >= MAX_REPORTED_RUNS) reported.clear();
    reported.add(runId);
    options.telemetry?.runGivenUp();
    console.error(
      `[workflow-world-pgboss] run ${runId} has no live job and ${deadLettered} messages in ${deadLetters}: ` +
        "it is not recovered again until they are removed",
    );
  }

  async function recoverUnderLock(): Promise<Omit<RecoveryReport, "skipped">> {
    const { rows } = await pool.query<{ cutoff: Date }>("SELECT now() - make_interval(secs => $1) AS cutoff", [
      config.recoveryIntervalSeconds,
    ]);
    const cutoff = rows[0]?.cutoff ?? new Date(0);
    const recoverable = createRecoverableRunsList(drizzle, jobPrefix, []);
    // One read of the job table for the whole sweep, not one per page: its
    // live jobs are not indexed by run. A job sent after this read is caught
    // by the check of the picked runs below.
    const [live, givenUp] = await Promise.all([liveRunIds(), givenUpRuns()]);
    type Run = Awaited<ReturnType<typeof recoverable>>["data"][number];
    const picked: Run[] = [];
    let recovered = 0;
    let gaveUp = 0;
    let cursor: string | undefined;
    do {
      // oxlint-disable-next-line no-await-in-loop -- each page starts at the cursor the previous one returned
      const page = await recoverable({
        status: ["pending", "running"],
        resolveData: "none",
        pagination: { cursor, limit: RECOVERIES_PER_SWEEP },
      });
      for (const run of page.data) {
        if (run.updatedAt > cutoff || live.has(run.runId)) continue;
        const deadLettered = givenUp.get(run.runId);
        if (deadLettered !== undefined) {
          gaveUp++;
          reportGivenUp(run.runId, deadLettered);
          continue;
        }
        picked.push(run);
        if (picked.length >= RECOVERIES_PER_SWEEP) break;
      }
      cursor = page.hasMore ? (page.cursor ?? undefined) : undefined;
    } while (cursor !== undefined && picked.length < RECOVERIES_PER_SWEEP);
    if (picked.length === 0) return { recovered, gaveUp };

    const sentSince = await liveRunIds(picked.map((run) => run.runId));
    const data = picked.filter((run) => !sentSince.has(run.runId));
    // reenqueueActiveRuns lists with `resolveData: 'none'` only, the one overload these data-less runs fit.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- one function cannot honor every list overload
    const list = (async () => ({ data, hasMore: false, cursor: null })) as Storage["runs"]["list"];
    await reenqueueActiveRuns(
      { ...runs, list },
      async (queueName, message, opts) => {
        const result = await queue(queueName, message, opts);
        recovered++;
        return result;
      },
      "workflow-world-pgboss",
    );
    options.telemetry?.runsRecovered(recovered);
    return { recovered, gaveUp };
  }

  async function sweep(): Promise<RecoveryReport> {
    const client = await pool.connect();
    let broken: Error | undefined;
    try {
      const { rows } = await client.query<{ locked: boolean }>("SELECT pg_try_advisory_lock($1::bigint) AS locked", [
        lockKey,
      ]);
      if (!rows[0]?.locked) return { recovered: 0, gaveUp: 0, skipped: true };
      try {
        return { ...(await recoverUnderLock()), skipped: false };
      } finally {
        // A connection that cannot unlock is dropped, and the lock with it.
        await client.query("SELECT pg_advisory_unlock($1::bigint)", [lockKey]).catch((error: unknown) => {
          broken = error instanceof Error ? error : new Error(String(error));
        });
      }
    } finally {
      client.release(broken);
    }
  }

  function schedule(delayMs: number): void {
    if (stopped) return;
    timer = setTimeout(() => {
      timer = undefined;
      running = sweep()
        .then(
          () => {
            failing = false;
          },
          (error: unknown) => {
            if (!failing) {
              console.warn(`[workflow-world-pgboss] recovery sweep failed; retrying next interval: ${String(error)}`);
            }
            failing = true;
          },
        )
        .finally(() => {
          running = undefined;
          schedule(config.recoveryIntervalSeconds * 1000 * (1 - JITTER + Math.random() * 2 * JITTER));
        });
    }, delayMs);
    timer.unref();
  }

  return {
    sweep,
    start() {
      if (!stopped) return;
      stopped = false;
      schedule(0);
    },
    async stop() {
      stopped = true;
      if (timer) clearTimeout(timer);
      timer = undefined;
      await running;
    },
  };
}
