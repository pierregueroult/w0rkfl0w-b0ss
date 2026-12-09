import { Pool } from "pg";
import {
  deltaPg,
  measureClockOffset,
  type PgDelta,
  type RunsOutcome,
  type Summary,
  samplePostgres,
  sampleProcess,
  summarize,
  waitForRuns,
} from "./lib/metrics.js";
import { flowQueueName } from "workflow-world-pgboss";
import { checkInvariants } from "./lib/invariants.js";
import type { BenchPostgres } from "./lib/postgres.js";
import { type BenchServer, spawnServer } from "./lib/server.js";
import type { WorldUnderTest } from "./lib/worlds.js";

export interface ScenarioContext {
  postgres: BenchPostgres;
  world: WorldUnderTest;
}

export interface Sizes {
  /** Workflow runs the scenario starts. */
  runs: number;
  /** Time the scenario's body may take, server start excluded. */
  timeoutMs: number;
}

export interface ScenarioResult {
  scenario: string;
  world: string;
  complete: boolean;
  runs: number;
  completed: number;
  wallMs: number;
  latency: Summary;
  extra?: Record<string, number>;
  cpuMs: number;
  peakRssKb: number;
  peakConnections: number;
  /** Database activity of the worlds' servers: the harness's own polling commits are taken out. */
  pg: PgDelta;
  /** The harness's polling transactions on the measured database, removed from `pg.xactCommit`. */
  observerCommits: number;
  /** Database clock minus host clock, added to `completed_at` in every latency. */
  clockOffsetMs: number;
  /** Starts the server refused or that timed out: those runs never began. */
  failedStarts: number;
  /** The last start or resume error, when there was one. */
  error?: string;
}

type Scenario = (ctx: ScenarioContext, size: Sizes) => Promise<ScenarioResult>;

const SAMPLE_INTERVAL_MS = 250;
/** Lets the exited backends' statistics reach `pg_stat_database` before the final reading. */
const STATS_SETTLE_MS = 1_000;
const MAX_IN_FLIGHT = 20;
const STEPS_PER_THROUGHPUT_RUN = 3;
const TIMER_SLEEP_MS = 1_000;
const SUSPENDED_PROBE_RUNS = 10;
/** Our own pools carry this name, so connection counts leave them out. */
const OBSERVER = "bench-observer";

const INLINE = "workflows/inline-execution.ts";
/** How long a fault scenario waits for its runs after the fault, whatever the profile's timeout. */
const FAULT_RECOVERY_LIMIT_MS = 180_000;
/** The flow queue of a server on the default configuration (`jobPrefix` `workflow_`). */
const DEFAULT_FLOW_QUEUE = flowQueueName("workflow_");
const REPORTED_VIOLATIONS = 5;

interface Run {
  servers: BenchServer[];
  pool: Pool;
  deadline: number;
  /** Database clock minus host clock (see `measureClockOffset`). */
  clockOffsetMs: number;
  /** Starts one run; a refused or timed-out start is counted and gives `undefined`, never throws. */
  invoke(server: BenchServer, file: string, workflow: string, args: unknown[]): Promise<string | undefined>;
  /** Resumes a hook; false, counted as the error, when the server refuses or times out. */
  resumeHook(server: BenchServer, token: string, payload: unknown): Promise<boolean>;
  /** Starts `count` runs, at most `MAX_IN_FLIGHT` invocations at once, round robin over the servers. */
  startMany(count: number, file: string, workflow: string, args: (i: number) => unknown[]): Promise<string[]>;
  waitFor(runIds: string[]): Promise<RunsOutcome>;
}

interface BodyResult {
  runs: number;
  outcome: RunsOutcome;
  latenciesMs?: number[];
  extra?: Record<string, number>;
  /** False when a condition beyond the runs' completion was not met. */
  conditionsMet?: boolean;
  /** Broken reliability invariants: the scenario fails and reports the first ones. */
  violations?: string[];
}

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
let databaseSequence = 0;

function databaseName(scenario: string, world: string): string {
  databaseSequence += 1;
  return `b_${scenario.replaceAll("-", "_")}_${world}_${Date.now().toString(36)}_${databaseSequence}`;
}

/** Samples the servers' processes and the database's connections until stopped. */
function startSampler(admin: Pool, database: string, pids: number[]) {
  /** Read by the sampling loop, cleared by stop(). */
  const state = { running: true };
  let peakRssKb = 0;
  let peakConnections = 0;
  const lastCpuMs = new Map<number, number>();
  const sampleOnce = async () => {
    const processes = await Promise.all(pids.map((pid) => sampleProcess(pid).catch(() => undefined)));
    let rssKb = 0;
    processes.forEach((sample, i) => {
      if (!sample) return;
      rssKb += sample.rssKb;
      lastCpuMs.set(pids[i], sample.cpuMs);
    });
    peakRssKb = Math.max(peakRssKb, rssKb);
    const { rows } = await admin.query<{ n: string }>(
      "SELECT count(*) AS n FROM pg_stat_activity WHERE datname = $1 AND application_name <> $2",
      [database, OBSERVER],
    );
    peakConnections = Math.max(peakConnections, Number(rows[0].n));
  };
  // A failed reading is skipped: the loop must never reject, or the whole run dies.
  const sampleSafely = () => sampleOnce().catch(() => undefined);
  const loop = (async () => {
    // oxlint-disable no-await-in-loop -- one sample, then the interval: samples never overlap
    while (state.running) {
      await sampleSafely();
      await pause(SAMPLE_INTERVAL_MS);
    }
    // oxlint-enable no-await-in-loop
  })();
  const totalCpuMs = () => [...lastCpuMs.values()].reduce((a, b) => a + b, 0);
  return {
    cpuMs: totalCpuMs,
    async stop() {
      if (state.running) {
        state.running = false;
        await loop;
        await sampleSafely();
      }
      return { peakRssKb, peakConnections, cpuMs: totalCpuMs() };
    },
  };
}

/** Runs `body` on a fresh database with `serverCount` servers, and measures it. */
export async function measure(
  scenario: string,
  ctx: ScenarioContext,
  size: Sizes,
  serverCount: number,
  body: (run: Run) => Promise<BodyResult>,
): Promise<ScenarioResult> {
  const database = databaseName(scenario, ctx.world.name);
  const url = await ctx.postgres.createDatabase(database);
  await ctx.world.setup(url);
  // Polling pool: each checkout is one transaction of ours, subtracted from the database's commits.
  const pool = new Pool({ connectionString: url, max: 2, application_name: OBSERVER });
  const statsPool = new Pool({ connectionString: url, max: 1, application_name: OBSERVER });
  // A database restart cuts the idle connections: each pool drops them and opens new ones.
  pool.on("error", () => undefined);
  statsPool.on("error", () => undefined);
  let observerCommits = 0;
  pool.on("acquire", () => {
    observerCommits += 1;
  });
  const admin = new Pool({ connectionString: ctx.postgres.adminUrl, max: 1, application_name: OBSERVER });
  admin.on("error", () => undefined);
  const servers: BenchServer[] = [];
  let sampler: ReturnType<typeof startSampler> | undefined;
  let poolEnded = false;
  const endPool = async () => {
    if (poolEnded) return;
    poolEnded = true;
    await pool.end();
  };
  try {
    const clockOffsetMs = await measureClockOffset(statsPool);
    // Counters are read before the servers start and after they exit: a backend publishes its
    // statistics late while idle, but always when it closes. Start and stop are in the delta.
    const before = await samplePostgres(statsPool);
    for (let i = 0; i < serverCount; i++) {
      // oxlint-disable-next-line no-await-in-loop -- the servers start one at a time, as the measured setup always did
      servers.push(await spawnServer(ctx.world, url));
    }
    observerCommits = 0;
    const activeSampler = startSampler(
      admin,
      database,
      servers.map((s) => s.pid),
    );
    sampler = activeSampler;
    await pause(SAMPLE_INTERVAL_MS);
    const cpuAtStart = activeSampler.cpuMs();
    const startedAt = Date.now();
    const deadline = startedAt + size.timeoutMs;
    let next = 0;
    let failedStarts = 0;
    let lastError: string | undefined;
    const untilDeadline = () => AbortSignal.timeout(Math.max(1, deadline - Date.now()));
    const run: Run = {
      servers,
      pool,
      deadline,
      clockOffsetMs,
      async invoke(server, file, workflow, args) {
        try {
          return await server.invoke(file, workflow, args, untilDeadline());
        } catch (error) {
          failedStarts += 1;
          lastError = error instanceof Error ? error.message : String(error);
          return undefined;
        }
      },
      async resumeHook(server, token, payload) {
        try {
          await server.resumeHook(token, payload, untilDeadline());
          return true;
        } catch (error) {
          lastError = error instanceof Error ? error.message : String(error);
          return false;
        }
      },
      async startMany(count, file, workflow, args) {
        const runIds: string[] = [];
        let index = 0;
        const worker = async () => {
          while (index < count && Date.now() < deadline) {
            const i = index++;
            // oxlint-disable-next-line no-await-in-loop -- one start in flight per worker, MAX_IN_FLIGHT workers at once
            const runId = await run.invoke(servers[next++ % servers.length], file, workflow, args(i));
            if (runId) runIds.push(runId);
          }
        };
        await Promise.all(Array.from({ length: Math.min(MAX_IN_FLIGHT, count) }, worker));
        return runIds;
      },
      waitFor: (runIds) => waitForRuns(pool, runIds, Math.max(0, deadline - Date.now()), clockOffsetMs),
    };
    const result = await body(run);
    const wallMs = Date.now() - startedAt;
    const usage = await activeSampler.stop();
    await Promise.all(servers.map((s) => s.stop()));
    const observed = observerCommits;
    await endPool();
    await pause(STATS_SETTLE_MS);
    const after = await samplePostgres(statsPool);
    const pgDelta = deltaPg(before, after);
    const completed = result.outcome.completed;
    return {
      scenario,
      world: ctx.world.name,
      complete: completed === result.runs && (result.conditionsMet ?? true) && !result.violations?.length,
      runs: result.runs,
      completed,
      wallMs,
      latency: summarize(result.latenciesMs ?? result.outcome.latenciesMs),
      extra: result.extra,
      cpuMs: usage.cpuMs - cpuAtStart,
      peakRssKb: usage.peakRssKb,
      peakConnections: usage.peakConnections,
      pg: { ...pgDelta, xactCommit: pgDelta.xactCommit - observed },
      observerCommits: observed,
      clockOffsetMs,
      failedStarts,
      error: result.violations?.length ? result.violations.slice(0, REPORTED_VIOLATIONS).join("; ") : lastError,
    };
  } catch (error) {
    const outputs = servers.map((s) => s.output()).join("\n---\n");
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`${scenario} on ${ctx.world.name}: ${message}\n${outputs}`, { cause: error });
  } finally {
    await sampler?.stop();
    await Promise.all(servers.map((s) => s.stop()));
    await endPool();
    await statsPool.end();
    await admin.end();
  }
}

/** Starts runs one after the other and waits for them all. */
async function sequentialStarts(run: Run, count: number): Promise<RunsOutcome> {
  const runIds: string[] = [];
  for (let i = 0; i < count && Date.now() < run.deadline; i++) {
    // oxlint-disable-next-line no-await-in-loop -- sequential starts are what this scenario measures
    const runId = await run.invoke(run.servers[0], "workflows/addition.ts", "addition", [i, 1]);
    if (runId) runIds.push(runId);
  }
  return run.waitFor(runIds);
}

function throughput(scenario: string, serverCount: number): Scenario {
  return (ctx, size) =>
    measure(scenario, ctx, size, serverCount, async (run) => {
      const startedAt = Date.now();
      const runIds = await run.startMany(size.runs, INLINE, "sequentialStepsWorkflow", () => [1]);
      const outcome = await run.waitFor(runIds);
      const seconds = (Date.now() - startedAt) / 1000;
      const runsPerSecond = outcome.completed / seconds;
      return {
        runs: size.runs,
        outcome,
        extra: { runsPerSecond, stepsPerSecond: runsPerSecond * STEPS_PER_THROUGHPUT_RUN },
      };
    });
}

/**
 * From `recoveredFrom` (host clock) to the last of `completedMs` (database clock, which runs
 * `clockOffsetMs` ahead of the host); 0 when nothing completed after it.
 */
export function recoveryMsOf(recoveredFrom: number, clockOffsetMs: number, completedMs: number[]): number {
  const from = recoveredFrom + clockOffsetMs;
  return completedMs.reduce((last, ms) => Math.max(last, ms), from) - from;
}

/**
 * Starts `count` runs, injects `fault` while they execute, waits for them at
 * most `FAULT_RECOVERY_LIMIT_MS` after it, and checks the invariants.
 * `recoveryMs` runs from the end of the fault to the last completion.
 */
async function underFault(
  ctx: ScenarioContext,
  run: Run,
  count: number,
  fault: () => Promise<void>,
): Promise<BodyResult> {
  const runIds = await run.startMany(count, INLINE, "sequentialStepsWorkflow", () => [1]);
  const faultAt = Date.now();
  await fault();
  const recoveredFrom = Date.now();
  const limit = Math.min(FAULT_RECOVERY_LIMIT_MS, Math.max(0, run.deadline - Date.now()));
  const outcome = await waitForRuns(run.pool, runIds, limit, run.clockOffsetMs);
  const queue = ctx.world.name === "pgboss" ? { schema: "workflow_pgboss", flowQueue: DEFAULT_FLOW_QUEUE } : {};
  const violations = outcome.runs.length === runIds.length ? await checkInvariants(run.pool, runIds, queue) : [];
  return {
    runs: count,
    outcome,
    violations,
    extra: {
      recoveryMs: recoveryMsOf(
        recoveredFrom,
        run.clockOffsetMs,
        outcome.runs.map((r) => r.completedMs),
      ),
      faultMs: recoveredFrom - faultAt,
    },
  };
}

async function waitUntil(run: Run, check: () => Promise<boolean>): Promise<boolean> {
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (Date.now() < run.deadline) {
    if (await check()) return true;
    await pause(50);
  }
  // oxlint-enable no-await-in-loop
  return false;
}

/** Commits of the measured database so far, as its statistics show them. */
async function databaseCommits(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ n: string }>(
    "SELECT xact_commit AS n FROM pg_stat_database WHERE datname = current_database()",
  );
  return Number(rows[0].n);
}

async function dbNowMs(pool: Pool): Promise<number> {
  const { rows } = await pool.query<{ ms: string }>(
    "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::float8 AS ms",
  );
  return Number(rows[0].ms);
}

export const SCENARIOS: Record<string, Scenario> = {
  "start-latency": (ctx, size) =>
    measure("start-latency", ctx, size, 1, async (run) => ({
      runs: size.runs,
      outcome: await sequentialStarts(run, size.runs),
    })),

  throughput: throughput("throughput", 1),

  "throughput-3-workers": throughput("throughput-3-workers", 3),

  "timer-resume": (ctx, size) =>
    measure("timer-resume", ctx, size, 1, async (run) => {
      // The wait rows hold the due time but go when the run ends: read them while the runs sleep.
      const dueAt = new Map<string, number>();
      /** Read by the collecting loop, cleared once every run is done. */
      const collection = { running: true };
      const collector = (async () => {
        // oxlint-disable no-await-in-loop -- a polling loop: one read, then the pause
        while (collection.running && Date.now() < run.deadline) {
          const { rows } = await run.pool
            .query<{ run_id: string; ms: string }>(
              `SELECT run_id, (extract(epoch FROM resume_at) * 1000)::float8 AS ms
                 FROM workflow.workflow_waits WHERE resume_at IS NOT NULL`,
            )
            .catch(() => ({ rows: [] }));
          for (const row of rows) dueAt.set(row.run_id, Number(row.ms));
          await pause(50);
        }
        // oxlint-enable no-await-in-loop
      })();
      const runIds = await run.startMany(size.runs, INLINE, "sleepWorkflow", () => []);
      const outcome = await run.waitFor(runIds);
      collection.running = false;
      await collector;
      const completedIds = outcome.runs.filter((r) => r.status === "completed").map((r) => r.runId);
      // The run is awake once the step after the sleep starts. `resume_at` is on the server clock,
      // the event on the database clock.
      const { rows } = await run.pool.query<{ run_id: string; ms: string }>(
        `SELECT run_id, (extract(epoch FROM min(created_at)) * 1000)::float8 AS ms
           FROM workflow.workflow_events
          WHERE run_id = ANY($1) AND type = 'step_started'
          GROUP BY run_id`,
        [completedIds],
      );
      const latenciesMs = rows.flatMap((r) => {
        const due = dueAt.get(r.run_id);
        return due === undefined ? [] : [Number(r.ms) - (due + run.clockOffsetMs)];
      });
      const endToEnd = summarize(outcome.latenciesMs.map((ms) => ms - TIMER_SLEEP_MS));
      return {
        runs: size.runs,
        outcome,
        latenciesMs,
        extra: { endToEndP50Ms: endToEnd.p50, endToEndP95Ms: endToEnd.p95, dueTimesSeen: dueAt.size },
      };
    }),

  "hook-resume": (ctx, size) =>
    measure("hook-resume", ctx, size, 1, async (run) => {
      const resumedAt = new Map<string, number>();
      const runIds: string[] = [];
      // oxlint-disable no-await-in-loop -- one run at a time: start, wait for its hook, resume, as measured
      for (let i = 0; i < size.runs && Date.now() < run.deadline; i++) {
        const token = `bench-${Date.now().toString(36)}-${i}`;
        const runId = await run.invoke(run.servers[0], "workflows/hooks.ts", "collectWithHook", [token, "bench"]);
        if (!runId) continue;
        runIds.push(runId);
        const registered = await waitUntil(run, async () => {
          const { rowCount } = await run.pool.query("SELECT 1 FROM workflow.workflow_hooks WHERE token = $1", [token]);
          return (rowCount ?? 0) > 0;
        });
        if (!registered) break;
        resumedAt.set(runId, await dbNowMs(run.pool));
        await run.resumeHook(run.servers[0], token, { data: "x", done: true });
      }
      // oxlint-enable no-await-in-loop
      const outcome = await run.waitFor(runIds);
      const latenciesMs = outcome.runs.flatMap((r) => {
        const resumed = resumedAt.get(r.runId);
        return r.status === "completed" && resumed !== undefined ? [r.completedMs - resumed] : [];
      });
      return { runs: size.runs, outcome, latenciesMs };
    }),

  "suspended-load": (ctx, size) =>
    measure("suspended-load", ctx, size, 1, async (run) => {
      const sleeping = await run.startMany(size.runs, INLINE, "longSleepWorkflow", () => []);
      let suspended = 0;
      const allSuspended = await waitUntil(run, async () => {
        const { rows } = await run.pool.query<{ n: string }>(
          "SELECT count(DISTINCT run_id) AS n FROM workflow.workflow_waits WHERE run_id = ANY($1)",
          [sleeping],
        );
        suspended = Number(rows[0].n);
        return suspended === size.runs;
      });
      const probeRuns = Math.min(SUSPENDED_PROBE_RUNS, size.runs);
      const outcome = allSuspended ? await sequentialStarts(run, probeRuns) : await run.waitFor([]);
      return { runs: probeRuns, outcome, extra: { suspended }, conditionsMet: allSuspended };
    }),

  "idle-cost": (ctx, size) =>
    measure("idle-cost", ctx, size, 1, async (run) => {
      // Only the idle window counts: the server's start and stop would swamp a few commits a second.
      // Backends publish their statistics about once a second, so the window is a little blurred.
      const startedAt = Date.now();
      const before = await databaseCommits(run.pool);
      await pause(size.runs * 1_000);
      const after = await databaseCommits(run.pool);
      const seconds = (Date.now() - startedAt) / 1000;
      // The first reading's own transaction is in the second one.
      const commits = Math.max(0, after - before - 1);
      return { runs: 0, outcome: await run.waitFor([]), extra: { xactPerSecond: commits / seconds } };
    }),

  "fan-out": (ctx, size) =>
    measure("fan-out", ctx, size, 1, async (run) => {
      const startedAt = Date.now();
      const runIds = await run.startMany(size.runs, INLINE, "parallelStepsWorkflow", () => []);
      const outcome = await run.waitFor(runIds);
      const seconds = (Date.now() - startedAt) / 1000;
      return { runs: size.runs, outcome, extra: { runsPerSecond: outcome.completed / seconds } };
    }),

  // A worker dies mid-load (SIGKILL): its claimed jobs must go to the other one (L2).
  "crash-recovery": (ctx, size) =>
    measure("crash-recovery", ctx, size, 2, (run) => underFault(ctx, run, size.runs, () => run.servers[0].kill())),

  // PostgreSQL restarts mid-load: the server must reconnect on its own and finish every run.
  "postgres-restart": (ctx, size) =>
    measure("postgres-restart", ctx, size, 1, (run) => underFault(ctx, run, size.runs, () => ctx.postgres.restart())),

  retries: (ctx, size) =>
    measure("retries", ctx, size, 1, async (run) => {
      const runIds = await run.startMany(
        size.runs,
        "workflows/retriable-and-fatal.ts",
        "retryableAndFatalErrorWorkflow",
        () => [],
      );
      return { runs: size.runs, outcome: await run.waitFor(runIds) };
    }),
};
