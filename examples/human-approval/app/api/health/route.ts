import { NextResponse } from "next/server";
import { getWorld } from "workflow/runtime";

type CheckableWorld = { healthCheck: () => Promise<{ ok: boolean; reason?: string }> };

/** Whether the World has its own health check, as workflow-world-pgboss does. */
function hasHealthCheck(world: object): world is CheckableWorld {
  return "healthCheck" in world && typeof world.healthCheck === "function";
}

export const dynamic = "force-dynamic";

/** 200 once the World reaches its database and finds its schema migrated. */
export async function GET() {
  const world = await getWorld();
  const health = hasHealthCheck(world) ? await world.healthCheck() : { ok: true };
  return NextResponse.json(health, { status: health.ok ? 200 : 503 });
}
