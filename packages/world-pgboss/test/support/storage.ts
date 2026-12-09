import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { Pool } from "pg";
import { migrate } from "../../src/vendor/world-postgres/migrator.js";

const here = dirname(fileURLToPath(import.meta.url));
export const MIGRATIONS = join(here, "..", "..", "src", "vendor", "world-postgres", "drizzle", "migrations");

/** A pool whose late connection errors (container shutdown) never surface as uncaught. */
export function testPool(url: string, max = 16): Pool {
  const pool = new Pool({ connectionString: url, max });
  pool.on("error", () => undefined);
  return pool;
}

/** Storage migrations only, with the copied upstream migrator. */
export async function migrateStorage(url: string): Promise<void> {
  const pool = testPool(url, 1);
  try {
    await migrate(pool, { migrationsFolder: MIGRATIONS });
  } finally {
    await pool.end();
  }
}
