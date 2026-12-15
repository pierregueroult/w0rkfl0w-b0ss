import type { PgBoss } from "pg-boss";

/**
 * The queue of the retention sweep (see vendor retention-sweep.ts), ticked by
 * a pg-boss schedule. `exclusive`, so a tick queued while another waits or
 * runs is dropped; no retry, as the next tick sweeps again; the expiry covers
 * the sweep's 60 s budget plus its last batch.
 */
export async function createRetentionQueue(boss: PgBoss, name: string): Promise<void> {
  await boss.createQueue(name, { policy: "exclusive", retryLimit: 0, expireInSeconds: 120 });
}
