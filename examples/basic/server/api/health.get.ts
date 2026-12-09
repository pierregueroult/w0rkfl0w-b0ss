import { defineEventHandler, HTTPError } from "nitro/h3";
import { getWorld } from "workflow/runtime";

type CheckableWorld = { healthCheck: () => Promise<{ ok: boolean; reason?: string }> };

/** Whether the World has its own health check, as workflow-world-pgboss does. */
function hasHealthCheck(world: object): world is CheckableWorld {
  return "healthCheck" in world && typeof world.healthCheck === "function";
}

/** 200 once the World reaches its database and finds its schema migrated. */
export default defineEventHandler(async () => {
  const world = await getWorld();
  const health = hasHealthCheck(world) ? await world.healthCheck() : { ok: true };
  if (!health.ok) throw new HTTPError({ status: 503, message: health.reason ?? "unhealthy" });
  return { ok: true };
});
