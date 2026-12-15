import { createServer, type IncomingHttpHeaders, type Server } from "node:http";
import type { QueuePayload, QueuePrefix, ValidQueueName } from "@workflow/world";
import type { Pool } from "pg";
import type { Job, PgBoss } from "pg-boss";
import { afterAll, afterEach, assert, beforeAll, describe, expect, test, vi } from "vitest";
import { resolveConfig, type WorldConfig } from "../src/config.js";
import { deliveryHeaders, type JobData, MESSAGE_FORMAT } from "../src/queue/message.js";
import { deadLetterQueueName, flowQueueName, purgeQueueName } from "../src/queue/names.js";
import { type AuthKeyReader, createPgBossQueue, type PgBossQueue } from "../src/queue/queue.js";
import { portOf } from "./support/net.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

interface Delivery {
  at: number;
  url: string;
  headers: IncomingHttpHeaders;
}

interface Scripted {
  status: number;
  body: unknown;
  headers?: Record<string, string>;
}

const QUEUE_NAME = "__wkf_workflow_test" as ValidQueueName;
const PREFIX = "__wkf_workflow_" as QueuePrefix;
// A body outside the payload union on purpose: the queue carries bodies it never parses.
// oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see above
const PAYLOAD = { probe: true } as unknown as QueuePayload;
/** A message of a single-orchestrator run (spec 10): the only kind that hands off. */
const ORCHESTRATOR_PAYLOAD: QueuePayload = { runId: "wrun_handoff", runSpecVersion: 10 };
const SPEC8_PAYLOAD: QueuePayload = { runId: "wrun_spec8", runSpecVersion: 8 };

let pgc: RunningPostgres;
let pool: Pool;
let boss: PgBoss;
let server: Server | undefined;
let queue: PgBossQueue | undefined;
let prefixes = 0;
const noop = (): void => undefined;

beforeAll(async () => {
  pgc = await startPostgres();
  pool = testPool(pgc.url);
  // The production default: NOTIFY wakes workers, polling is the fallback.
  boss = await startBoss(pgc.url, { useListenNotify: true });
});

afterEach(async () => {
  await queue?.stopConsuming();
  queue = undefined;
  server?.closeAllConnections();
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

afterAll(async () => {
  await boss?.stop({ graceful: false });
  await pool?.end();
  await pgc?.stop();
});

/** Each test gets its own job prefix, so its queues start empty and absent. */
function testConfig(overrides: Partial<WorldConfig> = {}): WorldConfig {
  return resolveConfig({ DATABASE_URL: pgc.url }, { jobPrefix: `t${++prefixes}_`, ...overrides });
}

function authKeyStub(): AuthKeyReader & { reload: ReturnType<typeof vi.fn> } {
  return {
    current: async () => "test-key",
    reload: vi.fn<() => Promise<string>>(async () => "test-key"),
  };
}

function newQueue(config: WorldConfig, authKey: AuthKeyReader = authKeyStub()): PgBossQueue {
  queue = createPgBossQueue({ boss, pool, config, authKey });
  return queue;
}

async function eventually<T>(read: () => Promise<T>, done: (value: T) => boolean, ms = 20_000): Promise<T> {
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

/** Fake app: answers each delivery with the next scripted response, records it. */
async function startApp(
  responses: Scripted[],
  setup: (queue: PgBossQueue) => void = () => undefined,
  authKey: AuthKeyReader = authKeyStub(),
): Promise<{ deliveries: Delivery[]; done: Promise<void>; config: WorldConfig }> {
  const deliveries: Delivery[] = [];
  let resolveDone: () => void = noop;
  const done = new Promise<void>((resolve) => {
    resolveDone = resolve;
  });
  server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      deliveries.push({ at: Date.now(), url: req.url ?? "", headers: req.headers });
      const next = responses[Math.min(deliveries.length, responses.length) - 1];
      res.writeHead(next.status, { "content-type": "application/json", ...next.headers });
      res.end(JSON.stringify(next.body));
      if (deliveries.length === responses.length) resolveDone();
    });
  });
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  const port = portOf(server);
  const config = testConfig({ port });
  const q = newQueue(config, authKey);
  setup(q);
  await q.startConsuming();
  return { deliveries, done, config };
}

const header = (d: Delivery, name: string) => d.headers[name];

test("a redelivery keeps messageId and increments delivery-count", async () => {
  const app = await startApp([
    { status: 500, body: { error: "boom" } },
    { status: 200, body: { ok: true } },
  ]);
  await queue?.queue(QUEUE_NAME, PAYLOAD);
  await app.done;
  const [first, second] = app.deliveries;
  expect(header(second, "x-vqs-message-id")).toBe(header(first, "x-vqs-message-id"));
  expect(header(first, "x-vqs-message-delivery-count")).toBe("1");
  expect(header(second, "x-vqs-message-delivery-count")).toBe("2");
  expect(header(second, "x-vqs-message-attempt")).toBe("2");
  expect(header(first, "x-workflow-auth")).toBe("test-key");
  expect(first.url).toBe("/.well-known/workflow/v1/flow");
});

test("timeoutSeconds continues the same message", async () => {
  const app = await startApp([
    { status: 200, body: { timeoutSeconds: 1 } },
    { status: 200, body: { ok: true } },
  ]);
  const { messageId } = (await queue?.queue(QUEUE_NAME, PAYLOAD)) ?? {};
  await app.done;
  const [first, second] = app.deliveries;
  expect(header(first, "x-vqs-message-id")).toBe(messageId);
  expect(header(second, "x-vqs-message-id")).toBe(messageId);
  expect(header(second, "x-vqs-message-delivery-count")).toBe("2");
  expect(second.at - first.at).toBeGreaterThanOrEqual(1000);
});

test("a continuation after a retry keeps counting deliveries", async () => {
  const app = await startApp([
    { status: 500, body: { error: "boom" } },
    { status: 200, body: { timeoutSeconds: 1 } },
    { status: 200, body: { ok: true } },
  ]);
  await queue?.queue(QUEUE_NAME, PAYLOAD);
  await app.done;
  expect(app.deliveries.map((d) => header(d, "x-vqs-message-delivery-count"))).toEqual(["1", "2", "3"]);
  expect(header(app.deliveries[2], "x-vqs-message-attempt")).toBe("3");
});

test("timeoutSeconds 0 on a spec 8 message is an ordinary counted delivery", async () => {
  const app = await startApp([
    { status: 200, body: { timeoutSeconds: 0 } },
    { status: 200, body: { ok: true } },
  ]);
  await queue?.queue(QUEUE_NAME, SPEC8_PAYLOAD);
  await app.done;
  expect(header(app.deliveries[1], "x-vqs-message-attempt")).toBe("2");
});

test("timeoutSeconds 0 is a handoff not counted as an attempt", async () => {
  const app = await startApp([
    { status: 200, body: { timeoutSeconds: 0 } },
    { status: 200, body: { ok: true } },
  ]);
  await queue?.queue(QUEUE_NAME, ORCHESTRATOR_PAYLOAD);
  await app.done;
  const [, second] = app.deliveries;
  expect(header(second, "x-vqs-message-delivery-count")).toBe("2");
  expect(header(second, "x-vqs-message-attempt")).toBe("1");
});

test("queue() with a live idempotencyKey returns without a second job", async () => {
  const config = testConfig();
  const q = newQueue(config);
  const first = await q.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "k1", delaySeconds: 60 });
  const second = await q.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "k1" });
  expect(first.messageId).toMatch(/^msg_/);
  expect(second.messageId).toBeNull();
  expect(await boss.findJobs(flowQueueName(config.jobPrefix), { key: "k1" })).toHaveLength(1);
});

test("queue() on a fresh database creates the queues before sending", async () => {
  const config = testConfig();
  const flows = flowQueueName(config.jobPrefix);
  expect(await boss.getQueue(flows)).toBeNull();
  const { messageId } = await newQueue(config).queue(QUEUE_NAME, PAYLOAD, { delaySeconds: 60 });
  expect(messageId).toMatch(/^msg_/);
  expect(await boss.getQueue(flows)).toMatchObject({
    policy: "exclusive",
    deadLetter: deadLetterQueueName(flows),
  });
  expect(await boss.getQueue(deadLetterQueueName(flows))).not.toBeNull();
  expect(await boss.getQueue(purgeQueueName(config.jobPrefix))).toMatchObject({ policy: "exclusive" });
});

test("a message pinned to another deployment lands in that deployment queue", async () => {
  const config = testConfig({ deploymentId: "v1" });
  const q = newQueue(config);
  await q.queue(QUEUE_NAME, PAYLOAD, { deploymentId: "v2@main", delaySeconds: 60 });
  await q.queue(QUEUE_NAME, PAYLOAD, { deploymentId: "v1", delaySeconds: 60 });
  expect(await boss.findJobs(flowQueueName(config.jobPrefix, "v2@main"))).toHaveLength(1);
  expect(await boss.findJobs(flowQueueName(config.jobPrefix, "v1"))).toHaveLength(1);
});

test("a message for an unpinned run lands in the unpinned queue from a pinned World", async () => {
  const config = testConfig({ deploymentId: "v1" });
  await newQueue(config).queue(QUEUE_NAME, PAYLOAD, { deploymentId: "postgres", delaySeconds: 60 });
  expect(await boss.findJobs(flowQueueName(config.jobPrefix))).toHaveLength(1);
  expect(await boss.findJobs(flowQueueName(config.jobPrefix, "v1"))).toHaveLength(0);
});

test("only spec >= 9 orchestrator messages carry a group", async () => {
  const config = testConfig();
  const q = newQueue(config);
  await q.queue(QUEUE_NAME, SPEC8_PAYLOAD, { idempotencyKey: "spec8", delaySeconds: 60 });
  await q.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "step", delaySeconds: 60 });
  await q.queue(QUEUE_NAME, ORCHESTRATOR_PAYLOAD, { idempotencyKey: "spec10", delaySeconds: 60 });
  const flows = flowQueueName(config.jobPrefix);
  const groupOf = async (key: string) => (await boss.findJobs(flows, { key }))[0]?.groupId ?? null;
  expect(await groupOf("spec8")).toBeNull();
  expect(await groupOf("step")).toBeNull();
  expect(await groupOf("spec10")).toBe("wrun_handoff");
});

test("a lock handoff wake is sent beside the run's queued backstop timer, in the run's group", async () => {
  const runId = "wrun_lockwaiter";
  const app = await startApp([{ status: 200, body: {} }]);
  const q = queue;
  assert(q, "the queue is started");
  const flows = flowQueueName(app.config.jobPrefix);
  // The waiter's backstop timer (65 s near the head of the line), then the wake the release hands it.
  const timerKey = "lock:corr_1:1";
  await q.queue(QUEUE_NAME, { runId, runSpecVersion: 11 }, { idempotencyKey: timerKey, delaySeconds: 65 });
  const wake = await q.queue(QUEUE_NAME, { runId, runSpecVersion: 11 }, { specVersion: 11 });
  expect(wake.messageId).not.toBeNull();
  const started = Date.now();
  await app.done;
  expect(Date.now() - started).toBeLessThan(2_000);
  const jobs = await boss.findJobs(flows, { data: { runId } });
  expect(jobs.map((j) => j.groupId)).toEqual([runId, runId]);
  const timer = jobs.find((j) => j.singletonKey === timerKey);
  expect(timer?.state).toBe("created");
});

test("queueBatch returns one result per message in input order, null for a live key", async () => {
  const config = testConfig();
  const q = newQueue(config);
  await q.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "live", delaySeconds: 60 });
  const results = await q.queueBatch(QUEUE_NAME, [
    { message: PAYLOAD, opts: { idempotencyKey: "a", delaySeconds: 60 } },
    { message: PAYLOAD, opts: { idempotencyKey: "live", delaySeconds: 60 } },
    { message: PAYLOAD, opts: { idempotencyKey: "b", delaySeconds: 60 } },
  ]);
  expect(results).toHaveLength(3);
  expect(results[0]).toEqual({ messageId: expect.stringMatching(/^msg_/) });
  expect(results[1]).toEqual({ messageId: null });
  expect(results[2]).toEqual({ messageId: expect.stringMatching(/^msg_/) });
  expect(results[0]?.messageId).not.toBe(results[2]?.messageId);
  expect(await boss.findJobs(flowQueueName(config.jobPrefix))).toHaveLength(3);
});

test("a queue auth refusal reloads the key and dead-letters the job on the third refusal", async () => {
  const authKey = authKeyStub();
  const refusal: Scripted = {
    status: 401,
    body: { code: "QUEUE_AUTH_REFUSED" },
    headers: { "x-workflow-auth-refused": "1" },
  };
  const app = await startApp([refusal, refusal, refusal], undefined, authKey);
  await queue?.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "refused" });
  await app.done;
  const flows = flowQueueName(app.config.jobPrefix);
  const dead = await eventually(
    () => boss.findJobs(deadLetterQueueName(flows)),
    (jobs) => jobs.length === 1,
  );
  expect(dead[0]?.data).toMatchObject({ key: "refused", v: MESSAGE_FORMAT });
  const [original] = await eventually(
    () => boss.findJobs(flows, { key: "refused" }),
    (jobs) => jobs[0]?.state === "completed",
  );
  expect(original?.retryCount).toBe(2);
  expect(authKey.reload).toHaveBeenCalledTimes(3);
  expect(app.deliveries).toHaveLength(3);
});

test("a refusal with a changed key is resent at once and completes in the same attempt", async () => {
  let key = "old-key";
  const authKey = {
    current: async () => key,
    reload: vi.fn<() => Promise<string>>(async () => {
      key = "new-key";
      return key;
    }),
  };
  const refusal: Scripted = {
    status: 401,
    body: { code: "QUEUE_AUTH_REFUSED" },
    headers: { "x-workflow-auth-refused": "1" },
  };
  const app = await startApp([refusal, { status: 200, body: { ok: true } }], undefined, authKey);
  await queue?.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "rotated" });
  await app.done;
  const [job] = await eventually(
    () => boss.findJobs(flowQueueName(app.config.jobPrefix), { key: "rotated" }),
    (jobs) => jobs[0]?.state === "completed",
  );
  expect(job?.retryCount).toBe(0);
  expect(app.deliveries.map((d) => header(d, "x-workflow-auth"))).toEqual(["old-key", "new-key"]);
});

test("a refusal with an unchanged key is not resent", async () => {
  const refusal: Scripted = {
    status: 401,
    body: { code: "QUEUE_AUTH_REFUSED" },
    headers: { "x-workflow-auth-refused": "1" },
  };
  const app = await startApp([refusal, { status: 200, body: { ok: true } }]);
  await queue?.queue(QUEUE_NAME, PAYLOAD, { idempotencyKey: "same-key" });
  await app.done;
  const [job] = await eventually(
    () => boss.findJobs(flowQueueName(app.config.jobPrefix), { key: "same-key" }),
    (jobs) => jobs[0]?.state === "completed",
  );
  // The second delivery came from pg-boss's retry, not from a resend.
  expect(job?.retryCount).toBe(1);
});

test("an unknown message format is retried, not lost", async () => {
  const app = await startApp([{ status: 200, body: {} }]);
  const flows = flowQueueName(app.config.jobPrefix);
  await boss.send(flows, { v: 2, queueName: QUEUE_NAME }, { singletonKey: "future" });
  const [job] = await eventually(
    () => boss.findJobs(flows, { key: "future" }),
    (jobs) => (jobs[0]?.retryCount ?? 0) >= 1,
  );
  expect(["created", "retry", "active"]).toContain(job?.state);
  expect(app.deliveries).toHaveLength(0);
});

test("an in-process handler receives the auth header", async () => {
  const seen: Headers[] = [];
  const config = testConfig({ port: 1 });
  const q = newQueue(config);
  q.registerHandler(PREFIX, async (request) => {
    seen.push(request.headers);
    return Response.json({ ok: true });
  });
  await q.startConsuming();
  const { messageId } = await q.queue(QUEUE_NAME, PAYLOAD);
  await eventually(
    async () => seen.length,
    (n) => n === 1,
  );
  expect(seen[0]?.get("x-workflow-auth")).toBe("test-key");
  expect(seen[0]?.get("x-vqs-message-id")).toBe(messageId);
});

test("a registered route receives the delivery instead of the flow route", async () => {
  const app = await startApp([{ status: 200, body: { ok: true } }], (q) =>
    q.registerRoute(PREFIX, "/api/custom/queue"),
  );
  await queue?.queue(QUEUE_NAME, PAYLOAD);
  await app.done;
  expect(app.deliveries[0]?.url).toBe("/api/custom/queue");
});

test("a delayed message is delivered on time while NOTIFY is active", async () => {
  const app = await startApp([{ status: 200, body: { ok: true } }]);
  const sentAt = Date.now();
  await queue?.queue(QUEUE_NAME, PAYLOAD, { delaySeconds: 1 });
  await app.done;
  expect(app.deliveries[0].at - sentAt).toBeLessThan(5_000);
}, 40_000);

test("an existing flow queue takes the configured expiry and heartbeat", async () => {
  const first = testConfig();
  await newQueue(first).ensureQueues();
  const next = resolveConfig(
    { DATABASE_URL: pgc.url },
    { jobPrefix: first.jobPrefix, expireInSeconds: 7200, heartbeatSeconds: 45 },
  );
  await newQueue(next).ensureQueues();
  const stored = await boss.getQueue(flowQueueName(first.jobPrefix));
  expect(stored?.expireInSeconds).toBe(7200);
  expect(stored?.heartbeatSeconds).toBe(45);
});

test("a consuming queue opens no pg-boss worker", async () => {
  const work = vi.spyOn(boss, "work");
  await startApp([{ status: 200, body: { ok: true } }]);
  expect(work).not.toHaveBeenCalled();
  work.mockRestore();
});

test("a delayed message sent by this process is delivered within 300 ms of its due time", async () => {
  const app = await startApp([{ status: 200, body: { ok: true } }]);
  const sentAt = Date.now();
  await queue?.queue(QUEUE_NAME, PAYLOAD, { delaySeconds: 1 });
  await app.done;
  expect(app.deliveries[0].at - (sentAt + 1_000)).toBeLessThan(300);
}, 20_000);

test("an aborted dispatcher signal interrupts the HTTP delivery", async () => {
  const deliveries: number[] = [];
  server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      deliveries.push(Date.now());
      // The first delivery never gets an answer: only its job's expiry can end it.
      if (deliveries.length > 1) res.end(JSON.stringify({ ok: true }));
    });
  });
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  const port = portOf(server);
  const q = newQueue(testConfig({ port, expireInSeconds: 1 }));
  await q.startConsuming();
  await q.queue(QUEUE_NAME, PAYLOAD);
  await eventually(
    async () => deliveries.length,
    (n) => n >= 2,
    15_000,
  );
  expect(deliveries[1] - deliveries[0]).toBeGreaterThanOrEqual(900);
}, 30_000);

test("a start that failed to register the purge worker registers it on the next start", async () => {
  const config = testConfig({ port: 1 });
  queue = createPgBossQueue({ boss, pool, config, authKey: authKeyStub(), purgeTask: async () => undefined });
  const work = vi.spyOn(boss, "work").mockRejectedValueOnce(new Error("database blip"));
  await expect(queue.startConsuming()).rejects.toThrow("database blip");
  await queue.startConsuming();
  const purgeCalls = work.mock.calls.filter(([name]) => name === purgeQueueName(config.jobPrefix));
  expect(purgeCalls).toHaveLength(2);
  work.mockRestore();
});

/** A job of a fresh queue, claimed as a worker would claim it, and the delivery it would get. */
interface ClaimedDelivery {
  q: PgBossQueue;
  job: Job<JobData>;
  request: (headers?: Headers) => Request;
}

/** The headers of `job`'s delivery, without the ones naming its pg-boss job. */
const withoutJobHeaders = (job: Job<JobData>): Headers =>
  deliveryHeaders({ retryCount: job.retryCount, data: job.data });

async function claimedDelivery(): Promise<ClaimedDelivery> {
  const config = testConfig();
  const q = newQueue(config);
  await q.queue(QUEUE_NAME, PAYLOAD);
  const [job] = await boss.fetch<JobData>(flowQueueName(config.jobPrefix));
  if (!job) throw new Error("no job to claim");
  const request = (headers: Headers = deliveryHeaders(job)): Request => {
    headers.set("x-workflow-auth", "test-key");
    return new Request("http://127.0.0.1/.well-known/workflow/v1/flow", {
      method: "POST",
      headers,
      body: Buffer.from(job.data.body, "base64"),
    });
  };
  return { q, job, request };
}

describe("the active-job check", () => {
  const inner = vi.fn<() => Promise<undefined>>(async () => undefined);

  afterEach(() => {
    inner.mockClear();
    delete process.env.WORKFLOW_QUEUE_AUTH;
    delete process.env.WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS;
  });

  test("a delivery of an active job reaches the handler", async () => {
    const { q, request } = await claimedDelivery();
    const response = await q.createQueueHandler(PREFIX, inner)(request());
    expect(response.status).toBe(200);
    expect(inner).toHaveBeenCalledTimes(1);
  });

  test("a replay after the job completed is refused with 409 and never reaches the handler", async () => {
    const { q, job, request } = await claimedDelivery();
    await boss.complete(job.name, job.id);
    const response = await q.createQueueHandler(PREFIX, inner)(request());
    expect(response.status).toBe(409);
    expect(await response.json()).toMatchObject({ code: "DELIVERY_NOT_ACTIVE" });
    expect(inner).not.toHaveBeenCalled();
  });

  test("a delivery without job headers is refused", async () => {
    const { q, job, request } = await claimedDelivery();
    const response = await q.createQueueHandler(PREFIX, inner)(request(withoutJobHeaders(job)));
    expect(response.status).toBe(409);
    expect(inner).not.toHaveBeenCalled();
  });

  test("a delivery at another retry count is refused", async () => {
    const { q, job, request } = await claimedDelivery();
    const nextRetry = deliveryHeaders({ ...job, retryCount: job.retryCount + 1 });
    const response = await q.createQueueHandler(PREFIX, inner)(request(nextRetry));
    expect(response.status).toBe(409);
    expect(inner).not.toHaveBeenCalled();
  });

  test("WORKFLOW_QUEUE_AUTH=off lets a delivery without job headers through", async () => {
    const { q, job, request } = await claimedDelivery();
    process.env.WORKFLOW_QUEUE_AUTH = "off";
    const response = await q.createQueueHandler(PREFIX, inner)(request(withoutJobHeaders(job)));
    expect(response.status).toBe(200);
    expect(inner).toHaveBeenCalledTimes(1);
  });

  test("WORKFLOW_QUEUE_AUTH=off with dynamic workflows on still refuses a delivery without a live job", async () => {
    const { q, job, request } = await claimedDelivery();
    process.env.WORKFLOW_QUEUE_AUTH = "off";
    process.env.WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS = "TRUE";
    const response = await q.createQueueHandler(PREFIX, inner)(request(withoutJobHeaders(job)));
    expect(response.status).toBe(409);
    expect(inner).not.toHaveBeenCalled();
  });

  test("a delivery of its own queue reaches the handler without a check query", async () => {
    const config = testConfig({ port: 1 });
    const q = newQueue(config);
    const checks = vi.spyOn(pool, "query");
    q.registerHandler(PREFIX, q.createQueueHandler(PREFIX, inner));
    await q.startConsuming();
    await q.queue(QUEUE_NAME, PAYLOAD);
    await eventually(
      async () => inner.mock.calls.length,
      (n) => n === 1,
    );
    const checkQueries = checks.mock.calls.filter(([sql]) => sql.includes("state = 'active'"));
    checks.mockRestore();
    expect(checkQueries).toHaveLength(0);
  });
});
