import type { PgBoss } from "pg-boss";

/**
 * The queue of the run purge backstop (see vendor retention.ts). `exclusive`
 * so the `purge:<runId>` key dedupes; 25 attempts with exponential backoff
 * capped near e^10 s spread a failing purge over about 3 days, like the
 * Graphile backoff it replaces.
 */
export async function createPurgeQueue(boss: PgBoss, name: string): Promise<void> {
  await boss.createQueue(name, {
    policy: "exclusive",
    retryLimit: 25,
    retryDelay: 2,
    retryBackoff: true,
    retryDelayMax: 22_026,
  });
}
