import { isQueueAuthRefusal, QUEUE_AUTH_HEADER } from "@workflow/utils";
import {
  isSingleOrchestratorMessage,
  MessageId,
  orchestratorRunIdOf,
  parseQueueName,
  parseQueueRoute,
  type Queue,
  type QueueBatchResult,
  type QueueOptions,
  type QueuePayload,
  type QueuePrefix,
  type QueueResult,
  singleOrchestratorRunIdOf,
  type ValidQueueName,
  WORKFLOW_FLOW_ROUTE,
} from "@workflow/world";
import { createWorld as createLocalWorld } from "@workflow/world-local";
import type { Pool } from "pg";
import type { ConnectionOptions, Job, PgBoss, SendOptions } from "pg-boss";
import { ulid } from "ulid";
import type { WorldConfig } from "../config.js";
import { assertValidDeploymentId, UNPINNED_DEPLOYMENT_ID } from "../vendor/world-postgres/config.js";
import { retryOnConnectionLoss } from "../vendor/world-postgres/transport-errors.js";
import { deliverOverHttp, type DeliveryResult } from "./delivery.js";
import { deliveryToken, guardLiveDeliveries } from "./live-delivery.js";
import { createDispatcher, type Dispatcher, type JobOutcome } from "./dispatcher.js";
import {
  callerHeaders,
  continuationOf,
  deliveryHeaders,
  type JobData,
  MESSAGE_FORMAT,
  serializeBody,
} from "./message.js";
import { deadLetterQueueName, flowQueueName, purgeQueueName } from "./names.js";
import { createTelemetry, type DeliveryOutcome, type MessageKind, type Telemetry } from "../telemetry.js";
import { createPurgeQueue } from "./purge-queue.js";
import { createRetentionQueue } from "./retention-queue.js";
import { listenHubFor } from "../listen-hub.js";
import { createWakeListener, notifyChannel, type WakeListener } from "./wake-listener.js";

type IDatabase = NonNullable<ConnectionOptions["db"]>;
type DirectHandler = (request: Request) => Promise<Response>;

/** The app's queue key, as every delivery carries it in `x-workflow-auth`. */
export interface AuthKeyReader {
  current(): Promise<string>;
  /** Reads the key again: another process may have written a new one. */
  reload(): Promise<string>;
}

export interface PgBossQueueOptions {
  boss: PgBoss;
  /** Pool of the transactions that settle a job and send its successor. */
  pool: Pool;
  config: WorldConfig;
  authKey: AuthKeyReader;
  /** Runs a purge backstop job (vendor `createPurgeBackstopTask`); consumed when given. */
  purgeTask?: (payload: unknown) => Promise<void>;
  /** Metrics and spans; none when not given. */
  telemetry?: Telemetry;
  /**
   * The retention sweep: scheduled and worked by a consuming process when
   * given. pg-boss claims each cron slot once per schema, so many processes
   * keep one schedule and one tick.
   */
  retentionSweep?: { name: string; cron: string; run(): Promise<void> };
}

/** Spike values (see the spike report): about 2 hours of backoff before the DLQ. */
const FLOW_RETRY = { retryLimit: 73, retryDelay: 1, retryBackoff: true, retryDelayMax: 300 } as const;
/** A refused delivery is retried this many times before it is dead-lettered. */
const AUTH_REFUSALS_BEFORE_DLQ = 3;
const POLL_INTERVAL_MS = 500;
const FETCH_BATCH_MAX = 5;
/** How long `stopConsuming()` waits for active deliveries before aborting them. */
const DEFAULT_STOP_TIMEOUT_MS = 30_000;

/** The run an invocation message is for, and whether it drives the run's orchestrator. */
function invocationOf(message: QueuePayload): Pick<JobData, "runId" | "orchestrator" | "traceCarrier"> {
  // Strict on purpose: only a literal true marks a health check, whatever the payload holds at runtime.
  // `__healthCheck` is the upstream queue protocol's field name.
  // oxlint-disable-next-line typescript/no-unnecessary-boolean-literal-compare, no-underscore-dangle -- see above
  if ("__healthCheck" in message && message.__healthCheck === true) return { orchestrator: false };
  const runId = "runId" in message && typeof message.runId === "string" ? message.runId : undefined;
  const traceCarrier = traceCarrierOf(message);
  return {
    ...(runId !== undefined && { runId }),
    orchestrator: orchestratorRunIdOf(message) !== undefined,
    ...(traceCarrier !== undefined && { traceCarrier }),
  };
}

function traceCarrierOf(message: QueuePayload): Record<string, string> | undefined {
  const carrier: unknown = "traceCarrier" in message ? message.traceCarrier : undefined;
  if (typeof carrier !== "object" || carrier === null) return undefined;
  const entries = Object.entries(carrier).filter((entry): entry is [string, string] => typeof entry[1] === "string");
  return entries.length > 0 ? Object.fromEntries(entries) : undefined;
}

function kindOf(data: JobData): MessageKind {
  if (data.orchestrator) return "orchestrator";
  return data.runId !== undefined ? "step" : "health_check";
}

/** A refused delivery that pg-boss retries. */
class DeliveryRefusedError extends Error {}

function readTimeoutSeconds(text: string): number | undefined {
  try {
    const parsed: unknown = JSON.parse(text);
    if (parsed && typeof parsed === "object" && "timeoutSeconds" in parsed) {
      const n = Number(parsed.timeoutSeconds);
      return Number.isFinite(n) && n >= 0 ? n : undefined;
    }
  } catch {
    // Not JSON: a plain success.
  }
  return undefined;
}

/** Runs `work` in one transaction of `pool`, handing pg-boss the same connection. */
async function inTransaction<T>(pool: Pool, work: (db: IDatabase) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  const db: IDatabase = {
    executeSql: async (text: string, values?: unknown[]) => client.query(text, values),
  };
  try {
    await client.query("BEGIN");
    const result = await work(db);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

function jobOf(queueName: ValidQueueName, message: QueuePayload, opts: QueueOptions | undefined) {
  const { prefix } = parseQueueName(queueName);
  const messageId = MessageId.parse(`msg_${ulid()}`);
  const key = opts?.idempotencyKey ?? messageId;
  const headers = callerHeaders(opts?.headers);
  const data: JobData = {
    v: MESSAGE_FORMAT,
    queueName,
    prefix,
    messageId,
    key,
    body: serializeBody(message).toString("base64"),
    deliveryOffset: 0,
    attemptOffset: 0,
    handsOff: isSingleOrchestratorMessage(message),
    ...(headers && { headers }),
    createdAt: new Date().toISOString(),
    availableAt: Date.now() + Math.ceil(opts?.delaySeconds ?? 0) * 1000,
    ...invocationOf(message),
  };
  const runId = singleOrchestratorRunIdOf(message);
  const sendOptions: SendOptions = {
    singletonKey: key,
    ...(opts?.delaySeconds ? { startAfter: Math.ceil(opts.delaySeconds) } : {}),
    ...(runId !== undefined && { group: { id: runId } }),
  };
  return { messageId, data, sendOptions };
}

export function createPgBossQueue(options: PgBossQueueOptions) {
  const { boss, pool, config, authKey, purgeTask, retentionSweep } = options;
  const telemetry = options.telemetry ?? createTelemetry(() => Promise.reject(new Error("no telemetry")));
  const ownQueue = flowQueueName(config.jobPrefix, config.deploymentId);
  const ownDeploymentId = config.deploymentId ?? UNPINNED_DEPLOYMENT_ID;
  // Only for its header parsing and handler protocol, as world-postgres does.
  const localWorld = createLocalWorld({
    dataDir: undefined,
    port: config.port,
    queueAuthKey: "read",
    readUnstampedRunSpec: false,
  });
  const directHandlers = new Map<string, DirectHandler>();
  const routes = new Map<string, string>();
  /** Flow queues known to exist, by name; a failed creation is forgotten. */
  const created = new Map<string, Promise<void>>();
  let ensured: Promise<void> | undefined;
  let dispatcher: Dispatcher | undefined;
  let wakeListener: WakeListener | undefined;
  let purgeWorkerId: string | undefined;
  let sweepWorkerId: string | undefined;

  async function stopConsuming(timeoutMs = DEFAULT_STOP_TIMEOUT_MS): Promise<void> {
    const flows = dispatcher;
    const listener = wakeListener;
    const purgeId = purgeWorkerId;
    const sweepId = sweepWorkerId;
    dispatcher = undefined;
    wakeListener = undefined;
    purgeWorkerId = undefined;
    sweepWorkerId = undefined;
    await Promise.all([
      flows?.stop(timeoutMs),
      listener?.close(),
      purgeId ? boss.offWork(purgeQueueName(config.jobPrefix), { id: purgeId }) : undefined,
      sweepId && retentionSweep ? boss.offWork(retentionSweep.name, { id: sweepId }) : undefined,
    ]);
  }

  /** Tells this process's dispatcher about a job it just put on its own queue. */
  function announce(target: string, delaySeconds: number | undefined): void {
    if (target !== ownQueue || dispatcher === undefined) return;
    if (delaySeconds) dispatcher.wakeAt(Date.now() + delaySeconds * 1000);
    else dispatcher.wake();
  }

  async function createFlowQueue(name: string): Promise<void> {
    const deadLetterQueue = deadLetterQueueName(name);
    await boss.createQueue(deadLetterQueue);
    const queueOptions = {
      ...FLOW_RETRY,
      heartbeatSeconds: config.heartbeatSeconds,
      expireInSeconds: config.expireInSeconds,
      deadLetter: deadLetterQueue,
      // Wakes idle workers on a send; polling stays the fallback.
      notify: config.useListenNotify,
    };
    await boss.createQueue(name, { policy: "exclusive", ...queueOptions });
    // createQueue leaves an existing queue as it was: this World's own queue follows its config.
    if (name === ownQueue) await boss.updateQueue(name, queueOptions);
  }

  function flowQueueReady(name: string): Promise<void> {
    let ready = created.get(name);
    if (ready === undefined) {
      ready = createFlowQueue(name);
      created.set(name, ready);
      ready.catch(() => created.delete(name));
    }
    return ready;
  }

  /** This World's flow queue, its DLQ and the purge queue; retried after a failure. */
  function ensureQueues(): Promise<void> {
    if (ensured === undefined) {
      ensured = Promise.all([flowQueueReady(ownQueue), createPurgeQueue(boss, purgeQueueName(config.jobPrefix))]).then(
        () => undefined,
      );
      ensured.catch(() => {
        ensured = undefined;
      });
    }
    return ensured;
  }

  /** Upstream `deploymentTask`: where a message for `deploymentId`'s runs goes. */
  function targetQueue(deploymentId: string | undefined): string {
    if (deploymentId === undefined || deploymentId === ownDeploymentId) return ownQueue;
    if (deploymentId === UNPINNED_DEPLOYMENT_ID) return flowQueueName(config.jobPrefix);
    try {
      // An id that cannot name a deployment's queue stays here, as upstream.
      assertValidDeploymentId(deploymentId, config.jobPrefix);
      return flowQueueName(config.jobPrefix, deploymentId);
    } catch {
      return ownQueue;
    }
  }

  async function readyTarget(deploymentId: string | undefined): Promise<string> {
    await ensureQueues();
    const name = targetQueue(deploymentId);
    await flowQueueReady(name);
    return name;
  }

  const queue = async (queueName: ValidQueueName, message: QueuePayload, opts?: QueueOptions): Promise<QueueResult> => {
    const target = await readyTarget(opts?.deploymentId);
    const { messageId, data, sendOptions } = jobOf(queueName, message, opts);
    const id = await boss.send(target, data, sendOptions);
    if (id) {
      telemetry.messageSent(kindOf(data));
      announce(target, opts?.delaySeconds ? Math.ceil(opts.delaySeconds) : undefined);
    }
    return { messageId: id ? messageId : null };
  };

  const queueBatch = async (
    queueName: ValidQueueName,
    messages: readonly { message: QueuePayload; opts?: QueueOptions }[],
  ): Promise<QueueBatchResult[]> => {
    try {
      const targets = await Promise.all(messages.map(({ opts }) => readyTarget(opts?.deploymentId)));
      const results = await inTransaction(pool, async (db) => {
        const sent: (QueueBatchResult & { kind?: MessageKind })[] = [];
        for (const [index, { message, opts }] of messages.entries()) {
          const { messageId, data, sendOptions } = jobOf(queueName, message, opts);
          // oxlint-disable-next-line no-await-in-loop -- one transaction client: its sends cannot overlap
          const id = await boss.send(targets[index], data, { ...sendOptions, db });
          sent.push({ messageId: id ? messageId : null, ...(id && { kind: kindOf(data) }) });
        }
        return sent;
      });
      // After the commit: the jobs are only visible from now on.
      for (const [index, { opts }] of messages.entries()) {
        const kind = results[index]?.kind;
        if (kind !== undefined) telemetry.messageSent(kind);
        if (results[index]?.messageId) {
          announce(targets[index], opts?.delaySeconds ? Math.ceil(opts.delaySeconds) : undefined);
        }
      }
      return results.map(({ kind: _kind, ...result }) => result);
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      return messages.map(() => ({ messageId: null, error: reason, retryable: true }));
    }
  };

  /** Deliveries this process is making now: the receiving route serves them without a query. */
  const delivering = new Set<string>();

  async function deliver(job: Job<JobData>, signal: AbortSignal, key: string): Promise<DeliveryResult> {
    const token = deliveryToken(job.name, job.id, job.retryCount, job.data.messageId);
    delivering.add(token);
    try {
      return await send(job, signal, key);
    } finally {
      delivering.delete(token);
    }
  }

  async function send(job: Job<JobData>, signal: AbortSignal, key: string): Promise<DeliveryResult> {
    const headers = deliveryHeaders(job);
    headers.set(QUEUE_AUTH_HEADER, key);
    const body = Buffer.from(job.data.body, "base64");
    const direct = directHandlers.get(job.data.prefix);
    if (direct) {
      const url = new URL(WORKFLOW_FLOW_ROUTE, `http://127.0.0.1:${config.port}`);
      const response = await direct(new Request(url, { method: "POST", headers, body, signal }));
      return { status: response.status, headers: response.headers, text: await response.text() };
    }
    const route = routes.get(job.data.prefix) ?? WORKFLOW_FLOW_ROUTE;
    return deliverOverHttp(new URL(route, `http://127.0.0.1:${config.port}`), headers, body, signal);
  }

  /**
   * A settle transaction tried again while PostgreSQL is out of reach, up to the claim's heartbeat
   * (as the dispatcher's own settles) or until `signal` ends the claim. Safe to repeat: its fenced
   * complete matches nothing once a try has committed, and the transaction then sends nothing.
   */
  function settleSurvivingRestarts<R>(signal: AbortSignal, work: (db: IDatabase) => Promise<R>): Promise<R> {
    return retryOnConnectionLoss(() => inTransaction(pool, work), {
      forMs: config.heartbeatSeconds * 1000,
      signal,
      unref: true,
    });
  }

  /** Fenced complete of `job` and send of its continuation, in one transaction. */
  async function continueMessage(job: Job<JobData>, timeoutSeconds: number, signal: AbortSignal): Promise<void> {
    // A try that committed before its reply was lost returns false here: no wake is announced,
    // and the continuation is fetched at the next poll.
    const sent = await settleSurvivingRestarts(signal, async (db) => {
      const done = await boss.complete(job.name, job, null, { db });
      // The claim was lost: whoever holds the message now delivers it.
      if (done.affected === 0) return false;
      await boss.send(job.name, continuationOf(job, timeoutSeconds), {
        db,
        singletonKey: job.data.key,
        ...(timeoutSeconds > 0 ? { startAfter: timeoutSeconds } : {}),
        ...(job.groupId ? { group: { id: job.groupId } } : {}),
      });
      return true;
    });
    if (sent) announce(job.name, timeoutSeconds);
  }

  /** A refused delivery touched no run: park it in the DLQ, fenced by the claim. */
  async function deadLetter(job: Job<JobData>, signal: AbortSignal): Promise<void> {
    await settleSurvivingRestarts(signal, async (db) => {
      const done = await boss.complete(job.name, job, null, { db });
      if (done.affected === 0) return;
      await boss.send(deadLetterQueueName(job.name), job.data, { db, singletonKey: job.data.key });
    });
  }

  /**
   * The run has consumed the wakes it had: recovery may treat it as parked
   * again (vendor `createRecoverableRunsList`). A wake stored during this
   * delivery sent its own job, so the run stays covered. Best effort, as
   * upstream: a flag left set costs the run one recovery delivery.
   */
  async function clearWakePending(runId: string): Promise<void> {
    await pool
      .query("UPDATE workflow.workflow_runs SET wake_pending = false WHERE id = $1 AND wake_pending", [runId])
      .catch(() => undefined);
  }

  /** Throwing makes the dispatcher fail the job, fenced by its claim. */
  async function handleJob(job: Job<JobData>, signal: AbortSignal): Promise<JobOutcome> {
    const delivery = telemetry.deliveryStarted({
      queue: job.name,
      messageId: job.data.messageId,
      ...(job.data.runId !== undefined && { runId: job.data.runId }),
      deliveryCount: job.retryCount + 1 + job.data.deliveryOffset,
      kind: kindOf(job.data),
      ...(job.retryCount === 0 && job.data.availableAt !== undefined && { availableAt: job.data.availableAt }),
      ...(job.data.traceCarrier !== undefined && { traceCarrier: job.data.traceCarrier }),
    });
    let outcome: { job: JobOutcome; delivery: DeliveryOutcome };
    try {
      outcome = await delivery.run(() => deliverJob(job, signal));
    } catch (error) {
      const lastAttempt = job.retryCount >= FLOW_RETRY.retryLimit;
      const failed = error instanceof DeliveryRefusedError ? "refused" : "retried";
      delivery.end(lastAttempt ? "dead_lettered" : failed, error);
      throw error;
    }
    delivery.end(outcome.delivery);
    return outcome.job;
  }

  async function deliverJob(
    job: Job<JobData>,
    signal: AbortSignal,
  ): Promise<{ job: JobOutcome; delivery: DeliveryOutcome }> {
    if (job.data.v !== MESSAGE_FORMAT) {
      throw new Error(`unknown message format ${String(job.data.v)}`);
    }
    const sentKey = await authKey.current();
    let response = await deliver(job, signal, sentKey);
    if (isQueueAuthRefusal(response)) {
      const reloaded = await authKey.reload();
      // A rotation since the send: the new key is accepted at once, no retry backoff needed.
      // Once only, so a refusal never loops.
      if (reloaded !== sentKey) response = await deliver(job, signal, reloaded);
    }
    if (isQueueAuthRefusal(response)) {
      if (job.retryCount + 1 >= AUTH_REFUSALS_BEFORE_DLQ) {
        await deadLetter(job, signal);
        return { job: "settled", delivery: "dead_lettered" };
      }
      throw new DeliveryRefusedError("delivery refused: the app did not accept the queue key");
    }
    if (response.status < 200 || response.status >= 300) {
      throw new Error(`delivery answered ${response.status}`);
    }
    const timeoutSeconds = readTimeoutSeconds(response.text);
    if (timeoutSeconds === undefined) {
      if (job.data.orchestrator && job.data.runId) await clearWakePending(job.data.runId);
      return { job: "complete", delivery: "completed" };
    }
    await continueMessage(job, timeoutSeconds, signal);
    return { job: "settled", delivery: "completed" };
  }

  return {
    queueAuthMode: "loopback" as const,
    queue,
    queueBatch,
    createQueueHandler: ((prefix, handler) =>
      guardLiveDeliveries(
        pool,
        config.schema,
        localWorld.createQueueHandler(prefix, handler),
        delivering,
      )) as typeof localWorld.createQueueHandler,
    getDeploymentId: async () => ownDeploymentId,
    ensureQueues,
    /** In-process delivery for a prefix, skipping HTTP; wins over a route. */
    registerHandler: (prefix: QueuePrefix, handler: DirectHandler): void => {
      directHandlers.set(prefix, handler);
    },
    registerRoute: (prefix: QueuePrefix, path: string): void => {
      routes.set(prefix, parseQueueRoute(path));
    },
    async startConsuming(): Promise<void> {
      if (dispatcher) return;
      await ensureQueues();
      const flows = createDispatcher<JobData>({
        boss,
        queue: ownQueue,
        concurrency: config.concurrency,
        pollIntervalMs: POLL_INTERVAL_MS,
        heartbeatSeconds: config.heartbeatSeconds,
        groupConcurrency: 1,
        maxBatchSize: FETCH_BATCH_MAX,
        handle: handleJob,
        // A failed fetch or settle is retried by the loop or by pg-boss: nothing to add.
        onError: () => undefined,
      });
      dispatcher = flows;
      flows.start();
      if (config.useListenNotify) {
        wakeListener = createWakeListener({
          hub: listenHubFor(pool),
          channel: notifyChannel(config.schema),
          // Every pg-boss queue of the schema shares the channel: only this one wakes the flows.
          onWake: (name) => {
            if (name === ownQueue) flows.wake();
          },
          onReconnect: () => flows.wake(),
        });
        await wakeListener.start();
      }
      try {
        if (purgeTask) {
          purgeWorkerId = await boss.work(purgeQueueName(config.jobPrefix), { batchSize: 1 }, async ([job]) => {
            if (job) await purgeTask(job.data);
          });
        }
        if (retentionSweep) {
          await createRetentionQueue(boss, retentionSweep.name);
          // Never unscheduled: a process without retention leaves another's schedule alone.
          await boss.schedule(retentionSweep.name, retentionSweep.cron);
          sweepWorkerId = await boss.work(retentionSweep.name, { batchSize: 1 }, async () => retentionSweep.run());
        }
      } catch (error) {
        // A half-started consumer would make the next start() return early, without its workers.
        await stopConsuming(0);
        throw error;
      }
    },
    stopConsuming,
  } satisfies Queue & Record<string, unknown>;
}

export type PgBossQueue = ReturnType<typeof createPgBossQueue>;
