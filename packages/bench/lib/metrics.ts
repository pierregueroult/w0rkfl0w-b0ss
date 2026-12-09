import { execFile } from "node:child_process";
import { promisify } from "node:util";
import type { Pool } from "pg";

const run = promisify(execFile);

export interface Summary {
  n: number;
  p50: number;
  p95: number;
  max: number;
}

/** Nearest-rank percentile of `values` (unsorted), NaN when there are none. */
export function percentile(values: number[], p: number): number {
  if (values.length === 0) return Number.NaN;
  const sorted = values.toSorted((a, b) => a - b);
  const rank = Math.max(1, Math.ceil((p / 100) * sorted.length));
  return sorted[Math.min(rank, sorted.length) - 1];
}

export function summarize(values: number[]): Summary {
  return {
    n: values.length,
    p50: percentile(values, 50),
    p95: percentile(values, 95),
    max: values.length === 0 ? Number.NaN : Math.max(...values),
  };
}

/** `ps` cputime, `[d-][[hh:]mm:]ss[.cc]` on both macOS and Linux, in milliseconds. */
export function parseCpuTime(text: string): number {
  const [days, clock] = text.trim().includes("-") ? text.trim().split("-") : ["0", text.trim()];
  const seconds = clock.split(":").reduce((total, part) => total * 60 + Number(part), 0);
  return Math.round((Number(days) * 86_400 + seconds) * 1000);
}

export interface ProcessSample {
  cpuMs: number;
  rssKb: number;
}

/** CPU time used so far and resident memory of one process. */
export async function sampleProcess(pid: number): Promise<ProcessSample> {
  const { stdout } = await run("ps", ["-o", "cputime=,rss=", "-p", String(pid)]);
  const [cpu, rss] = stdout.trim().split(/\s+/);
  return { cpuMs: parseCpuTime(cpu), rssKb: Number(rss) };
}

export interface PgCounters {
  xactCommit: number;
  xactRollback: number;
  tupInserted: number;
  tupUpdated: number;
  tupDeleted: number;
  /** Tables, indexes and TOAST of each schema, in bytes. */
  schemaBytes: Record<string, number>;
}

export interface PgSample extends PgCounters {
  /** Backends on the database, the sampler's own excluded. */
  connections: number;
  /** When the server started, in ms: a restart resets the activity counters. */
  startedAt: number;
}

export type PgDelta = PgCounters;

/** One reading of `pool`'s database: connections, activity counters and sizes. */
export async function samplePostgres(pool: Pool): Promise<PgSample> {
  const client = await pool.connect();
  try {
    await client.query("SELECT pg_stat_clear_snapshot()");
    const stats = await client.query<Record<string, string>>(
      `SELECT
         (SELECT count(*) FROM pg_stat_activity
           WHERE datname = current_database() AND pid <> pg_backend_pid()) AS connections,
         (extract(epoch FROM pg_postmaster_start_time()) * 1000)::float8 AS started_at,
         xact_commit, xact_rollback, tup_inserted, tup_updated, tup_deleted
       FROM pg_stat_database WHERE datname = current_database()`,
    );
    const sizes = await client.query<{ schema: string; bytes: string }>(
      `SELECT n.nspname AS schema, sum(pg_total_relation_size(c.oid))::bigint AS bytes
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'm')
          AND n.nspname NOT IN ('pg_catalog', 'information_schema')
          AND n.nspname NOT LIKE 'pg_toast%'
        GROUP BY n.nspname`,
    );
    const row = stats.rows[0];
    return {
      connections: Number(row.connections),
      startedAt: Number(row.started_at),
      xactCommit: Number(row.xact_commit),
      xactRollback: Number(row.xact_rollback),
      tupInserted: Number(row.tup_inserted),
      tupUpdated: Number(row.tup_updated),
      tupDeleted: Number(row.tup_deleted),
      schemaBytes: Object.fromEntries(sizes.rows.map((r) => [r.schema, Number(r.bytes)])),
    };
  } finally {
    client.release();
  }
}

/** The counters are NaN, unknown, when the server restarted in between: the restart resets them. */
export function deltaPg(before: PgSample, after: PgSample): PgDelta {
  const schemas = new Set([...Object.keys(before.schemaBytes), ...Object.keys(after.schemaBytes)]);
  const counter = (b: number, a: number) => (after.startedAt === before.startedAt ? a - b : Number.NaN);
  return {
    xactCommit: counter(before.xactCommit, after.xactCommit),
    xactRollback: counter(before.xactRollback, after.xactRollback),
    tupInserted: counter(before.tupInserted, after.tupInserted),
    tupUpdated: counter(before.tupUpdated, after.tupUpdated),
    tupDeleted: counter(before.tupDeleted, after.tupDeleted),
    schemaBytes: Object.fromEntries(
      [...schemas].map((s) => [s, (after.schemaBytes[s] ?? 0) - (before.schemaBytes[s] ?? 0)]),
    ),
  };
}

export interface FinishedRun {
  runId: string;
  status: string;
  createdMs: number;
  completedMs: number;
}

export interface RunsOutcome {
  /** Runs that ended `completed`; a failed or cancelled run ends the wait but is not counted. */
  completed: number;
  failed: number;
  /** `completed_at - created_at` of each completed run, in milliseconds. */
  latenciesMs: number[];
  /** Every terminal run, whatever its status. */
  runs: FinishedRun[];
}

const TERMINAL = ["completed", "failed", "cancelled"];

/**
 * Database clock minus host clock, in milliseconds. `created_at` is written by the database,
 * `completed_at` by the server on the host: latencies add this offset to compare the two.
 */
export async function measureClockOffset(pool: Pool): Promise<number> {
  const sentAt = Date.now();
  const { rows } = await pool.query<{ ms: string }>(
    "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::float8 AS ms",
  );
  const receivedAt = Date.now();
  return Number(rows[0].ms) - (sentAt + receivedAt) / 2;
}

/**
 * Waits until every run is terminal or `timeoutMs` passes; never throws on a timeout.
 * `clockOffsetMs` (see `measureClockOffset`) moves `completed_at` onto the database clock.
 */
export async function waitForRuns(
  pool: Pool,
  runIds: string[],
  timeoutMs: number,
  clockOffsetMs = 0,
): Promise<RunsOutcome> {
  const deadline = Date.now() + timeoutMs;
  // oxlint-disable no-await-in-loop -- a polling loop: one read, then the pause
  for (;;) {
    const { rows } = await pool.query<{ id: string; status: string; created: string; completed: string }>(
      `SELECT id, status,
              (extract(epoch FROM created_at) * 1000)::float8 AS created,
              (extract(epoch FROM coalesce(completed_at, updated_at)) * 1000)::float8 AS completed
         FROM workflow.workflow_runs
        WHERE id = ANY($1) AND status = ANY($2)`,
      [runIds, TERMINAL],
    );
    if (rows.length === runIds.length || Date.now() >= deadline) {
      const runs = rows.map((r) => ({
        runId: r.id,
        status: r.status,
        createdMs: Number(r.created),
        completedMs: Number(r.completed) + clockOffsetMs,
      }));
      const succeeded = runs.filter((r) => r.status === "completed");
      return {
        completed: succeeded.length,
        failed: runs.length - succeeded.length,
        latenciesMs: succeeded.map((r) => r.completedMs - r.createdMs),
        runs,
      };
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  // oxlint-enable no-await-in-loop
}
