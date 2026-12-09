import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { escapeIdentifier, Pool } from "pg";
import { PgBoss } from "pg-boss";
import type { WorldConfig } from "./config.js";
import { MIGRATIONS_SCHEMA, MIGRATIONS_TABLE, migrate as migrateStorage } from "./vendor/world-postgres/migrator.js";

const MIGRATIONS_FOLDER = join(
  dirname(fileURLToPath(import.meta.url)),
  "vendor",
  "world-postgres",
  "drizzle",
  "migrations",
);

const MIGRATE_LOCK = "workflow-world-pgboss:migrate";
export const MIGRATE_COMMAND = "npx workflow-world-pgboss migrate";

/** The database lacks a migration this version of the World needs. */
export class SchemaNotReadyError extends Error {
  constructor(missing: string) {
    super(`The workflow database is not ready (${missing}): run \`${MIGRATE_COMMAND}\``);
    this.name = "SchemaNotReadyError";
  }
}

function lastStorageMigration(): number {
  const journal: { entries: { when: number }[] } = JSON.parse(
    readFileSync(join(MIGRATIONS_FOLDER, "meta", "_journal.json"), "utf8"),
  );
  const last = journal.entries.at(-1);
  if (last === undefined) throw new Error("The storage migration journal is empty");
  return last.when;
}

function keyTable(schema: string): string {
  return `${escapeIdentifier(schema)}.queue_auth_key`;
}

/**
 * Creates or upgrades everything the World stores: the storage tables, the
 * pg-boss schema, then the queue key table inside it. Concurrent callers are
 * serialized by one advisory lock, so each step runs once.
 */
export async function migrate(config: Pick<WorldConfig, "connectionString" | "schema">): Promise<void> {
  const pool = new Pool({ connectionString: config.connectionString, max: 2 });
  pool.on("error", () => undefined);
  try {
    const lock = await pool.connect();
    try {
      await lock.query("SELECT pg_advisory_lock(hashtext($1))", [MIGRATE_LOCK]);
      try {
        await migrateStorage(pool, { migrationsFolder: MIGRATIONS_FOLDER });
        await migrateBoss(config);
        await lock.query(
          `CREATE TABLE IF NOT EXISTS ${keyTable(config.schema)} (id int PRIMARY KEY, key text NOT NULL)`,
        );
      } finally {
        await lock.query("SELECT pg_advisory_unlock(hashtext($1))", [MIGRATE_LOCK]);
      }
    } finally {
      lock.release();
    }
  } finally {
    await pool.end();
  }
}

async function migrateBoss(config: Pick<WorldConfig, "connectionString" | "schema">): Promise<void> {
  const boss = new PgBoss({
    connectionString: config.connectionString,
    schema: config.schema,
    migrate: true,
    supervise: false,
    schedule: false,
    max: 1,
  });
  boss.on("error", () => undefined);
  await boss.start();
  await boss.stop({ graceful: false });
}

/**
 * Throws {@link SchemaNotReadyError} unless the last storage migration and the
 * queue key table exist. pg-boss checks its own schema in `start()`.
 */
export async function assertSchemaReady(pool: Pool, schema: string): Promise<void> {
  const { rows } = await pool.query<{ migrations: string | null; keys: string | null }>(
    "SELECT to_regclass($1) AS migrations, to_regclass($2) AS keys",
    [`"${MIGRATIONS_SCHEMA}"."${MIGRATIONS_TABLE}"`, keyTable(schema)],
  );
  const found = rows[0];
  if (!found?.migrations) throw new SchemaNotReadyError("no storage migrations");
  const applied = await pool.query(`SELECT 1 FROM "${MIGRATIONS_SCHEMA}"."${MIGRATIONS_TABLE}" WHERE created_at = $1`, [
    lastStorageMigration(),
  ]);
  if (applied.rowCount === 0) throw new SchemaNotReadyError("a storage migration is missing");
  if (!found.keys) throw new SchemaNotReadyError("no queue key table");
}
