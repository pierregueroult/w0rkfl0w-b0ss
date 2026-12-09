import { escapeIdentifier, type Pool } from "pg";
import { JOB_HEADERS } from "./message.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const RETRY_COUNT = /^\d{1,9}$/;

type QueueRoute = (request: Request) => Promise<Response>;

/**
 * Whether the runtime has stopped checking the queue key, and with it this
 * check: `WORKFLOW_QUEUE_AUTH=off`, unless dynamic workflows are on, since a
 * forged delivery could then run stored dynamic code. The same rule as
 * `isQueueAuthEnforced` in @workflow/core 5.9.0 (runtime/queue-auth.js),
 * which the package does not export. Read on every call, as the runtime does.
 */
function authenticationIsOff(): boolean {
  const off = process.env.WORKFLOW_QUEUE_AUTH?.trim().toLowerCase() === "off";
  const dynamic = process.env.WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS;
  const dynamicOn = dynamic !== undefined && (dynamic === "1" || dynamic.toLowerCase() === "true");
  return off && !dynamicOn;
}

/** The claimed job a delivery names, once its headers are well formed. */
interface NamedJob {
  queue: string;
  id: string;
  retry: number;
  messageId: string;
}

/** One key per delivery: a job at one retry count, for one message. */
export function deliveryToken(queue: string, id: string, retry: number, messageId: string): string {
  return JSON.stringify([queue, id, retry, messageId]);
}

function namedJob(headers: Headers): NamedJob | undefined {
  const queue = headers.get(JOB_HEADERS.queue);
  const id = headers.get(JOB_HEADERS.id);
  const retry = headers.get(JOB_HEADERS.retry);
  const messageId = headers.get("x-vqs-message-id");
  if (!queue || !id || !retry || !messageId || !UUID.test(id) || !RETRY_COUNT.test(retry)) return undefined;
  return { queue, id, retry: Number(retry), messageId };
}

/**
 * Whether `job` is claimed right now, at this retry count, for this message.
 * A replayed delivery names a job that is done or retried since; a forged one
 * names no job: with the queue key alone, neither reaches the handler.
 */
async function isActiveJob(pool: Pick<Pool, "query">, schema: string, job: NamedJob): Promise<boolean> {
  const { rowCount } = await pool.query(
    `SELECT 1 FROM ${escapeIdentifier(schema)}.job
      WHERE name = $1 AND id = $2 AND state = 'active' AND retry_count = $3 AND data->>'messageId' = $4`,
    [job.queue, job.id, job.retry, job.messageId],
  );
  return rowCount === 1;
}

/**
 * Wraps a queue route so it serves only deliveries of a live job. `delivering`
 * holds the deliveries this process is making now (see {@link deliveryToken}):
 * their job is claimed and unsettled, so they skip the query, which under a
 * burst waits for a storage connection. Any other delivery is checked in the
 * database.
 */
export function guardLiveDeliveries(
  pool: Pick<Pool, "query">,
  schema: string,
  route: QueueRoute,
  delivering: ReadonlySet<string>,
): QueueRoute {
  return async (request) => {
    if (authenticationIsOff()) return route(request);
    const job = namedJob(request.headers);
    if (job && delivering.has(deliveryToken(job.queue, job.id, job.retry, job.messageId))) return route(request);
    let live: boolean;
    try {
      live = job !== undefined && (await isActiveJob(pool, schema, job));
    } catch {
      // Unchecked is refused: the queue retries the delivery.
      return Response.json({ error: "Could not check the delivery", code: "DELIVERY_CHECK_FAILED" }, { status: 503 });
    }
    if (!live) {
      return Response.json({ error: "No live job for this delivery", code: "DELIVERY_NOT_ACTIVE" }, { status: 409 });
    }
    return route(request);
  };
}
