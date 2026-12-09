import type { Job } from "pg-boss";

/** Version of the job payload format, checked by the worker. */
export const MESSAGE_FORMAT = 1;

/** Handoffs not counted as attempts, per message, before they count again (world-local's cap). */
export const MAX_HANDOFFS = 10_000;

export interface JobData {
  v: typeof MESSAGE_FORMAT;
  queueName: string;
  prefix: string;
  messageId: string;
  /** Dedupe key of the logical message, carried to its continuations. */
  key: string;
  /** Tagged JSON body (world-postgres format), base64. */
  body: string;
  /** Deliveries made by earlier jobs of the same logical message. */
  deliveryOffset: number;
  /** Handoffs (timeoutSeconds 0) that must not count as attempts. */
  attemptOffset: number;
  /** Message of a single-orchestrator run (spec >= 9): only these hand off. */
  handsOff: boolean;
  headers?: Record<string, string>;
  createdAt: string;
  /** The run an invocation message is for (none on a health check): recovery reads it. */
  runId?: string;
  /** A delivery of the run's orchestrator, not of a step or a timer hop. */
  orchestrator?: boolean;
  /** When the job becomes available to workers (epoch ms, sender's clock): its delivery lag starts there. */
  availableAt?: number;
  /** The sender's trace context, copied from the message so a delivery need not decode the body. */
  traceCarrier?: Record<string, string>;
}

export type DeliveredJob = Pick<Job<JobData>, "data" | "retryCount">;

/** Headers the World sets itself: a caller never supplies them. */
const RESERVED_CALLER_HEADERS = new Set([
  "x-workflow-auth",
  "x-workflow-pgboss-queue",
  "x-workflow-pgboss-job",
  "x-workflow-pgboss-retry",
  "x-workflow-local-invocation-started-at",
]);

interface TaggedBytes {
  __type: "Uint8Array";
  data: string;
}

function isTaggedBytes(value: unknown): value is TaggedBytes {
  return (
    typeof value === "object" &&
    value !== null &&
    // oxlint-disable-next-line no-underscore-dangle -- `__type` is the upstream serialization's field name
    (value as { __type?: unknown }).__type === "Uint8Array" &&
    typeof (value as { data?: unknown }).data === "string"
  );
}

/** Same tagged JSON as world-postgres, read back by world-local's TypedJsonTransport. */
export function serializeBody(value: unknown): Buffer {
  return Buffer.from(
    JSON.stringify(value, (_key, v: unknown) =>
      v instanceof Uint8Array ? { __type: "Uint8Array", data: Buffer.from(v).toString("base64") } : v,
    ),
  );
}

export function deserializeBody(body: Buffer): unknown {
  return JSON.parse(body.toString("utf8"), (_key, v: unknown) =>
    isTaggedBytes(v) ? new Uint8Array(Buffer.from(v.data, "base64")) : v,
  );
}

export function callerHeaders(headers: Record<string, string> | undefined): Record<string, string> | undefined {
  if (headers === undefined) return undefined;
  return Object.fromEntries(
    Object.entries(headers).filter(([name]) => !RESERVED_CALLER_HEADERS.has(name.toLowerCase())),
  );
}

/** The caller's headers, then the delivery headers, which always win. */
/** The claimed pg-boss job a delivery comes from; the receiver checks it is still active. */
export const JOB_HEADERS = {
  queue: "x-workflow-pgboss-queue",
  id: "x-workflow-pgboss-job",
  retry: "x-workflow-pgboss-retry",
} as const;

export function deliveryHeaders(job: DeliveredJob & Partial<Pick<Job<JobData>, "id" | "name">>): Headers {
  const d = job.data;
  const deliveryCount = job.retryCount + 1 + d.deliveryOffset;
  const headers = new Headers(callerHeaders(d.headers));
  headers.set("content-type", "application/json");
  headers.set("x-vqs-queue-name", d.queueName);
  headers.set("x-vqs-message-id", d.messageId);
  headers.set("x-vqs-message-attempt", String(deliveryCount - d.attemptOffset));
  headers.set("x-vqs-message-delivery-count", String(deliveryCount));
  headers.set("x-vqs-message-created-at", d.createdAt);
  if (job.id !== undefined && job.name !== undefined) {
    headers.set(JOB_HEADERS.queue, job.name);
    headers.set(JOB_HEADERS.id, job.id);
    headers.set(JOB_HEADERS.retry, String(job.retryCount));
  }
  return headers;
}

/** `{timeoutSeconds: 0}` is a handoff only for a single-orchestrator message, and only up to the cap. */
function isHandoff(data: JobData, timeoutSeconds: number): boolean {
  return timeoutSeconds === 0 && data.handsOff && data.attemptOffset < MAX_HANDOFFS;
}

/** The next job of the same logical message, after a `{timeoutSeconds}` answer. */
export function continuationOf(job: DeliveredJob, timeoutSeconds: number): JobData {
  return {
    ...job.data,
    availableAt: Date.now() + timeoutSeconds * 1000,
    deliveryOffset: job.data.deliveryOffset + job.retryCount + 1,
    attemptOffset: job.data.attemptOffset + (isHandoff(job.data, timeoutSeconds) ? 1 : 0),
  };
}
