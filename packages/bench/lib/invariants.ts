import { escapeIdentifier, type Pool } from "pg";

/** How long the queue may take to settle once every run is terminal. */
const QUEUE_SETTLE_MS = 10_000;
const POLL_MS = 100;

const TERMINAL_EVENTS = ["run_completed", "run_failed", "run_cancelled"];

export interface InvariantOptions {
  /** pg-boss's schema; with `flowQueue`, the queue is checked too. */
  schema?: string;
  /** The flow queue whose jobs carry `data.runId`, and whose `_dlq` must stay empty. */
  flowQueue?: string;
  /** How long a live job may take to go; 10 s by default. */
  settleMs?: number;
}

/** The violations of the reliability invariants for `runIds`, empty when they all hold. */
export async function checkInvariants(pool: Pool, runIds: string[], options: InvariantOptions = {}): Promise<string[]> {
  if (runIds.length === 0) return [];
  const violations = [...(await checkRuns(pool, runIds)), ...(await checkJournals(pool, runIds))];
  if (options.schema && options.flowQueue) {
    violations.push(
      ...(await checkQueue(pool, runIds, options.schema, options.flowQueue, options.settleMs ?? QUEUE_SETTLE_MS)),
    );
  }
  return violations;
}

async function checkRuns(pool: Pool, runIds: string[]): Promise<string[]> {
  const { rows } = await pool.query<{ id: string; status: string | null }>(
    `SELECT ids.id, r.status FROM unnest($1::text[]) AS ids(id)
       LEFT JOIN workflow.workflow_runs r ON r.id = ids.id
      WHERE r.status IS DISTINCT FROM 'completed'`,
    [runIds],
  );
  return rows.map((row) => `run ${row.id} is ${row.status ?? "missing"}, not completed`);
}

async function checkJournals(pool: Pool, runIds: string[]): Promise<string[]> {
  const { rows } = await pool.query<{ run_id: string; created: number; terminal: number; terminal_last: boolean }>(
    `SELECT run_id,
            count(*) FILTER (WHERE type = 'run_created')::int AS created,
            count(*) FILTER (WHERE type = ANY($2::text[]))::int AS terminal,
            coalesce((array_agg(type ORDER BY id DESC))[1] = ANY($2::text[]), false) AS terminal_last
       FROM workflow.workflow_events WHERE run_id = ANY($1::text[]) GROUP BY run_id`,
    [runIds, TERMINAL_EVENTS],
  );
  const violations: string[] = [];
  for (const row of rows) {
    if (row.created !== 1) violations.push(`run ${row.run_id} has ${row.created} run_created events`);
    if (row.terminal !== 1) violations.push(`run ${row.run_id} has ${row.terminal} terminal events`);
    else if (!row.terminal_last) violations.push(`run ${row.run_id} has events after its terminal event`);
  }
  const { rows: steps } = await pool.query<{ run_id: string; correlation_id: string; n: number }>(
    `SELECT run_id, correlation_id, count(*)::int AS n FROM workflow.workflow_events
      WHERE run_id = ANY($1::text[]) AND type = 'step_completed'
      GROUP BY run_id, correlation_id HAVING count(*) > 1`,
    [runIds],
  );
  for (const step of steps) {
    violations.push(`step ${step.correlation_id} of run ${step.run_id} completed ${step.n} times`);
  }
  return violations;
}

async function checkQueue(
  pool: Pool,
  runIds: string[],
  schema: string,
  flowQueue: string,
  settleMs: number,
): Promise<string[]> {
  const jobs = `${escapeIdentifier(schema)}.job`;
  const liveJobs = async () =>
    (
      await pool.query<{ run_id: string; state: string }>(
        `SELECT data->>'runId' AS run_id, state FROM ${jobs}
          WHERE name = $1 AND state IN ('created', 'retry', 'active') AND data->>'runId' = ANY($2::text[])`,
        [flowQueue, runIds],
      )
    ).rows;
  const deadline = Date.now() + settleMs;
  let live = await liveJobs();
  // oxlint-disable no-await-in-loop -- a polling loop: one pause, then one read
  while (live.length > 0 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
    live = await liveJobs();
  }
  // oxlint-enable no-await-in-loop
  const violations = live.map((job) => `run ${job.run_id} still has a ${job.state} job`);
  const { rows } = await pool.query<{ n: number }>(`SELECT count(*)::int AS n FROM ${jobs} WHERE name = $1`, [
    `${flowQueue}_dlq`,
  ]);
  if ((rows[0]?.n ?? 0) > 0) violations.push(`${rows[0]?.n} messages in ${flowQueue}_dlq`);
  return violations;
}
