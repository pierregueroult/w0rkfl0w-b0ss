import { createServer, type Server } from "node:http";
import { metrics, SpanStatusCode } from "@opentelemetry/api";
import type { AnyEventRequest, ValidQueueName } from "@workflow/world";
import type { Pool } from "pg";
import { ulid } from "ulid";
import { afterAll, afterEach, beforeAll, expect, test, vi } from "vitest";
import type { WorldConfig } from "../src/config.js";
import { migrate } from "../src/migrate.js";
import { deadLetterQueueName, flowQueueName } from "../src/queue/names.js";
import { createTelemetry } from "../src/telemetry.js";
import { createWorld, type PgBossWorld } from "../src/world.js";
import { portOf } from "./support/net.js";
import { type RunningPostgres, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";
import { installTestTelemetry, type TestTelemetry } from "./support/telemetry.js";

const SCHEMA = "workflow_pgboss";
const WORKFLOW = "observed";
const QUEUE = `__wkf_workflow_${WORKFLOW}` as ValidQueueName;
const TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
const PARENT_SPAN_ID = "b7ad6b7169203331";

const otel: TestTelemetry = installTestTelemetry();

const deliveriesWithOutcome = (outcome: string) =>
  otel.counter("workflow_pgboss.deliveries", { "workflow_pgboss.delivery.outcome": outcome });
const recoveredRunsWithResult = (result: string) =>
  otel.counter("workflow_pgboss.recovery.runs", { "workflow_pgboss.recovery.result": result });
let pgc: RunningPostgres;
let pool: Pool;
let server: Server | undefined;
const worlds: PgBossWorld[] = [];
let prefixes = 0;

beforeAll(async () => {
  pgc = await startPostgres();
  await migrate({ connectionString: pgc.url, schema: SCHEMA });
  pool = testPool(pgc.url);
});

afterEach(async () => {
  await Promise.all(worlds.splice(0).map(async (w) => w.close?.()));
  server?.closeAllConnections();
  await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
  server = undefined;
});

afterAll(async () => {
  await pool?.end();
  await pgc?.stop();
});

/** Fake app: answers every delivery with `respond`'s status and headers, and counts them. */
async function startApp(respond: () => { status: number; headers?: Record<string, string> }) {
  const app = { port: 0, deliveries: 0 };
  server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      app.deliveries++;
      const { status, headers } = respond();
      res.writeHead(status, { "content-type": "application/json", ...headers });
      res.end(status === 200 ? "{}" : '{"error":"no"}');
    });
  });
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  app.port = portOf(server);
  return app;
}

function newWorld(overrides: Partial<WorldConfig> = {}): PgBossWorld {
  const world = createWorld({
    connectionString: pgc.url,
    jobPrefix: `t${++prefixes}_`,
    recoveryIntervalSeconds: 3600,
    ...overrides,
  });
  worlds.push(world);
  return world;
}

async function eventually(check: () => Promise<boolean> | boolean, ms = 15_000): Promise<void> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  // oxlint-enable no-await-in-loop
}

/** A started run with no job: what recovery picks up. */
async function stuckRun(world: PgBossWorld): Promise<string> {
  const create = (runId: string, data: AnyEventRequest) =>
    (world.events.create as (runId: string, data: AnyEventRequest) => Promise<unknown>)(runId, data);
  const runId = `wrun_${ulid()}`;
  await create(runId, {
    eventType: "run_created",
    specVersion: 8,
    eventData: { deploymentId: "dpl_telemetry", workflowName: WORKFLOW, input: new Uint8Array([1]) },
  });
  await create(runId, { eventType: "run_started", specVersion: 8 });
  await pool.query(`UPDATE workflow.workflow_runs SET updated_at = now() - interval '2 hours' WHERE id = $1`, [runId]);
  return runId;
}

const deliverySpans = (runId: string) =>
  otel.spans.filter((s) => s.name === "workflow_pgboss.deliver" && s.attributes["workflow.run_id"] === runId);

test("sent and delivered messages are counted, timed and traced", async () => {
  const app = await startApp(() => ({ status: 200 }));
  const world = newWorld({ port: app.port });
  await world.start();
  const runId = `wrun_${ulid()}`;
  const before = {
    orchestrator: await otel.counter("workflow_pgboss.messages.sent", {
      "workflow_pgboss.message.kind": "orchestrator",
    }),
    step: await otel.counter("workflow_pgboss.messages.sent", { "workflow_pgboss.message.kind": "step" }),
    completed: await otel.counter("workflow_pgboss.deliveries", { "workflow_pgboss.delivery.outcome": "completed" }),
    duration: await otel.histogramCount("workflow_pgboss.delivery.duration"),
    lag: await otel.histogramCount("workflow_pgboss.delivery.lag", { "workflow_pgboss.message.kind": "step" }),
  };

  await world.queue(QUEUE, { runId });
  await world.queueBatch?.(QUEUE, [{ message: { runId, stepId: "step_1" } }]);
  await eventually(() => deliverySpans(runId).filter((s) => s.ended).length === 2);

  expect(await otel.counter("workflow_pgboss.messages.sent", { "workflow_pgboss.message.kind": "orchestrator" })).toBe(
    before.orchestrator + 1,
  );
  expect(await otel.counter("workflow_pgboss.messages.sent", { "workflow_pgboss.message.kind": "step" })).toBe(
    before.step + 1,
  );
  expect(await otel.counter("workflow_pgboss.deliveries", { "workflow_pgboss.delivery.outcome": "completed" })).toBe(
    before.completed + 2,
  );
  expect(await otel.histogramCount("workflow_pgboss.delivery.duration")).toBe(before.duration + 2);
  expect(await otel.histogramCount("workflow_pgboss.delivery.lag", { "workflow_pgboss.message.kind": "step" })).toBe(
    before.lag + 1,
  );
  const [span] = deliverySpans(runId);
  expect(span?.attributes).toMatchObject({
    "messaging.system": "pg-boss",
    "messaging.destination.name": flowQueueName(world.config.jobPrefix),
    "workflow_pgboss.delivery.count": 1,
  });
  expect(typeof span?.attributes["messaging.message.id"]).toBe("string");
  expect(span?.status.code).toBe(SpanStatusCode.UNSET);
});

test("a failed delivery counts as retried and its span is an error", async () => {
  const app = await startApp(() => ({ status: 500 }));
  const world = newWorld({ port: app.port });
  await world.start();
  const runId = `wrun_${ulid()}`;
  const lag = () =>
    otel.histogramCount("workflow_pgboss.delivery.lag", { "workflow_pgboss.message.kind": "orchestrator" });
  const before = {
    retried: await otel.counter("workflow_pgboss.deliveries", { "workflow_pgboss.delivery.outcome": "retried" }),
    lag: await lag(),
  };

  await world.queue(QUEUE, { runId });
  await eventually(() => deliverySpans(runId).filter((s) => s.ended).length >= 2);

  expect(
    await otel.counter("workflow_pgboss.deliveries", { "workflow_pgboss.delivery.outcome": "retried" }),
  ).toBeGreaterThanOrEqual(before.retried + 2);
  // A retry waited for its backoff, not for a worker: only the first delivery has a lag.
  expect(await lag()).toBe(before.lag + 1);
  expect(deliverySpans(runId)[0]?.status.code).toBe(SpanStatusCode.ERROR);
});

test("the last attempt of a failing delivery counts as dead-lettered", async () => {
  const app = await startApp(() => ({ status: 500 }));
  const world = newWorld({ port: app.port });
  await world.start();
  const runId = `wrun_${ulid()}`;
  const before = await otel.counter("workflow_pgboss.deliveries", {
    "workflow_pgboss.delivery.outcome": "dead_lettered",
  });

  await world.queue(QUEUE, { runId }, { delaySeconds: 3600 });
  // The job has used all but its last retry.
  await pool.query(
    `UPDATE ${SCHEMA}.job SET retry_count = retry_limit, start_after = now() WHERE data->>'runId' = $1`,
    [runId],
  );
  await eventually(() => deliverySpans(runId).some((s) => s.ended));

  expect(
    await otel.counter("workflow_pgboss.deliveries", { "workflow_pgboss.delivery.outcome": "dead_lettered" }),
  ).toBe(before + 1);
});

test("a refused delivery counts as refused", async () => {
  const app = await startApp(() => ({ status: 401, headers: { "x-workflow-auth-refused": "1" } }));
  const world = newWorld({ port: app.port });
  await world.start();
  const runId = `wrun_${ulid()}`;
  const before = {
    refused: await deliveriesWithOutcome("refused"),
    deadLettered: await deliveriesWithOutcome("dead_lettered"),
  };

  await world.queue(QUEUE, { runId });
  // Refused twice, then parked in the dead-letter queue on the third refusal.
  await eventually(() => deliverySpans(runId).filter((s) => s.ended).length === 3);

  expect(await deliveriesWithOutcome("refused")).toBe(before.refused + 2);
  expect(await deliveriesWithOutcome("dead_lettered")).toBe(before.deadLettered + 1);
  expect(deliverySpans(runId)[0]?.status.code).toBe(SpanStatusCode.ERROR);
});

test("a message's trace carrier parents its delivery span", async () => {
  const app = await startApp(() => ({ status: 200 }));
  const world = newWorld({ port: app.port });
  await world.start();
  const traced = `wrun_${ulid()}`;
  const garbled = `wrun_${ulid()}`;

  await world.queue(QUEUE, {
    runId: traced,
    traceCarrier: { traceparent: `00-${TRACE_ID}-${PARENT_SPAN_ID}-01` },
  });
  await world.queue(QUEUE, { runId: garbled, traceCarrier: { traceparent: "not a traceparent" } });
  const failing = `wrun_${ulid()}`;
  await world.queue(QUEUE, { runId: failing, traceCarrier: { traceparent: "throw" } });
  await eventually(() => [traced, garbled, failing].every((id) => deliverySpans(id).some((s) => s.ended)));

  expect(deliverySpans(traced)[0]).toMatchObject({ traceId: TRACE_ID, parentSpanId: PARENT_SPAN_ID });
  expect(deliverySpans(garbled)[0]?.parentSpanId).toBeUndefined();
  // A propagator that throws costs the span its parent, never the delivery.
  expect(deliverySpans(failing)[0]).toMatchObject({ parentSpanId: undefined, ended: true });
  expect(deliverySpans(failing)[0]?.attributes["workflow_pgboss.delivery.outcome"]).toBe("completed");
});

test("recovery counts the runs it recovers and, once each, the runs it gives up", async () => {
  const app = await startApp(() => ({ status: 200 }));
  const world = newWorld({ port: app.port });
  await stuckRun(world);
  const givenUp = await stuckRun(world);
  const deadLetters = deadLetterQueueName(flowQueueName(world.config.jobPrefix));
  await Promise.all(
    ["k0", "k1"].map((key) =>
      pool.query(`INSERT INTO ${SCHEMA}.job (name, data) VALUES ($1, $2)`, [deadLetters, { runId: givenUp, key }]),
    ),
  );
  const before = {
    recovered: await recoveredRunsWithResult("recovered"),
    gaveUp: await recoveredRunsWithResult("gave_up"),
  };

  expect(await world.recoverRuns()).toMatchObject({ recovered: 1, gaveUp: 1, skipped: false });
  await world.recoverRuns();

  expect(await recoveredRunsWithResult("recovered")).toBe(before.recovered + 1);
  expect(await recoveredRunsWithResult("gave_up")).toBe(before.gaveUp + 1);
});

test("without the OpenTelemetry API every instrument is a no-op", async () => {
  const telemetry = createTelemetry(() => Promise.reject(new Error("Cannot find package @opentelemetry/api")));
  await telemetry.ready;
  telemetry.messageSent("step");
  telemetry.runsRecovered(1);
  telemetry.runGivenUp();
  const delivery = telemetry.deliveryStarted({
    queue: "q",
    messageId: "msg_1",
    deliveryCount: 1,
    kind: "step",
    availableAt: Date.now(),
  });
  await expect(delivery.run(async () => 42)).resolves.toBe(42);
  delivery.end("retried", new Error("boom"));
  expect(telemetry.enabled).toBe(false);
});

test("a meter provider that throws leaves the instruments as no-ops instead of failing the World", async () => {
  const api = await import("@opentelemetry/api");
  const getMeter = vi.spyOn(metrics, "getMeter").mockImplementation(() => {
    throw new Error("a provider that fails");
  });
  try {
    const telemetry = createTelemetry(async () => api);
    await expect(telemetry.ready).resolves.toBeUndefined();
    expect(telemetry.enabled).toBe(false);
  } finally {
    getMeter.mockRestore();
  }
});
