import { Hono } from "hono";
import { getRun, start } from "workflow/api";
import { getWorld } from "workflow/runtime";
import { bookSuite } from "../workflows/book-suite.js";
import { prepareStay, type Stay } from "../workflows/prepare-stay.js";

const RUN_ID = /^wrun_[0-9A-Za-z]{1,64}$/;
const MAX_NIGHTS = 30;

type CheckableWorld = { healthCheck: () => Promise<{ ok: boolean; reason?: string }> };

/** Whether the World has its own health check, as workflow-world-pgboss does. */
function hasHealthCheck(world: object): world is CheckableWorld {
  return "healthCheck" in world && typeof world.healthCheck === "function";
}

function parseStay(body: unknown): Stay | undefined {
  if (typeof body !== "object" || body === null) return undefined;
  const customer = "customer" in body ? body.customer : undefined;
  const nights = "nights" in body ? body.nights : undefined;
  if (typeof customer !== "string" || typeof nights !== "number") return undefined;
  const name = customer.trim();
  if (name === "" || name.length > 200 || !Number.isInteger(nights) || nights < 1 || nights > MAX_NIGHTS) {
    return undefined;
  }
  return { customer: name, nights };
}

const app = new Hono();

app.post("/api/runs", async (c) => {
  const stay = parseStay(await c.req.json().catch(() => undefined));
  if (!stay) return c.json({ error: 'Expected {"customer": "<name>", "nights": <1-30>}' }, 400);
  const run = await start(prepareStay, [stay]);
  return c.json({ runId: run.runId }, 201);
});

/** Same body; the run queues for the hotel's one suite behind experimental_lock(). */
app.post("/api/suite-runs", async (c) => {
  const stay = parseStay(await c.req.json().catch(() => undefined));
  if (!stay) return c.json({ error: 'Expected {"customer": "<name>", "nights": <1-30>}' }, 400);
  const run = await start(bookSuite, [stay]);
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
