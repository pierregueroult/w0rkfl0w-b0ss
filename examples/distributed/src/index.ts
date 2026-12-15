import { Hono } from "hono";
import { getRun, start } from "workflow/api";
import { getWorld } from "workflow/runtime";
import { fulfillOrder, type Order } from "../workflows/fulfill-order.js";
import { reserveStock } from "../workflows/reserve-stock.js";

const RUN_ID = /^wrun_[0-9A-Za-z]{1,64}$/;
const MAX_QUANTITY = 30;
const MAX_TEXT_LENGTH = 200;
const BAD_ORDER = 'Expected {"orderId": "<id>", "item": "<item>", "quantity": <1-30>}';

type CheckableWorld = { healthCheck: () => Promise<{ ok: boolean; reason?: string }> };

/** Whether the World has its own health check, as workflow-world-pgboss does. */
function hasHealthCheck(world: object): world is CheckableWorld {
  return "healthCheck" in world && typeof world.healthCheck === "function";
}

/** A trimmed string of 1 to MAX_TEXT_LENGTH characters, or undefined. */
function boundedText(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const text = value.trim();
  return text !== "" && text.length <= MAX_TEXT_LENGTH ? text : undefined;
}

function parseOrder(body: unknown): Order | undefined {
  if (typeof body !== "object" || body === null) return undefined;
  const orderId = boundedText("orderId" in body ? body.orderId : undefined);
  const item = boundedText("item" in body ? body.item : undefined);
  const quantity = "quantity" in body ? body.quantity : undefined;
  if (!orderId || !item || typeof quantity !== "number") return undefined;
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > MAX_QUANTITY) return undefined;
  return { orderId, item, quantity };
}

const app = new Hono();

app.post("/api/runs", async (c) => {
  const order = parseOrder(await c.req.json().catch(() => undefined));
  if (!order) return c.json({ error: BAD_ORDER }, 400);
  const run = await start(fulfillOrder, [order]);
  return c.json({ runId: run.runId }, 201);
});

/** Same body; the run queues for the shop's one stock behind experimental_lock(). */
app.post("/api/stock-reservations", async (c) => {
  const order = parseOrder(await c.req.json().catch(() => undefined));
  if (!order) return c.json({ error: BAD_ORDER }, 400);
  const run = await start(reserveStock, [order]);
  return c.json({ runId: run.runId }, 201);
});

app.get("/api/runs/:id", async (c) => {
  const runId = c.req.param("id");
  if (!RUN_ID.test(runId)) return c.json({ error: "Invalid run id" }, 400);

  const run = getRun<unknown>(runId);
  if (!(await run.exists)) return c.json({ error: "Run not found" }, 404);

  const status = await run.status;
  return c.json({
    runId,
    status,
    ...(status === "completed" ? { result: await run.returnValue } : {}),
  });
});

/** 200 once the World reaches its database and finds its schema migrated. */
app.get("/api/health", async (c) => {
  const world = await getWorld();
  const health = hasHealthCheck(world) ? await world.healthCheck() : { ok: true };
  return c.json(health, health.ok ? 200 : 503);
});

export default app;
