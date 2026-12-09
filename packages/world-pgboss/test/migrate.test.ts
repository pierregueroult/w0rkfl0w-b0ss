import { execFile, execFileSync } from "node:child_process";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterAll, afterEach, assert, beforeAll, beforeEach, expect, test } from "vitest";
import type { Pool } from "pg";
import { assertSchemaReady, migrate, SchemaNotReadyError } from "../src/migrate.js";
import { startPostgres, type RunningPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

const run = promisify(execFile);
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const SCHEMA = "workflow_pgboss";

let server: RunningPostgres;
let database = 0;
let url: string;
let pool: Pool;

/** Every test gets its own database on the shared server. */
async function freshDatabase(): Promise<string> {
  const admin = testPool(server.url, 1);
  const name = `migrate_${++database}`;
  try {
    await admin.query(`CREATE DATABASE ${name}`);
  } finally {
    await admin.end();
  }
  const target = new URL(server.url);
  target.pathname = `/${name}`;
  return target.toString();
}

async function fingerprint(): Promise<unknown> {
  const tables = await pool.query(
    `SELECT table_schema, table_name FROM information_schema.tables
     WHERE table_schema IN ('workflow', 'workflow_drizzle', $1)
     ORDER BY 1, 2`,
    [SCHEMA],
  );
  const migrations = await pool.query("SELECT count(*)::int AS n FROM workflow_drizzle.workflow_migrations");
  const version = await pool.query(`SELECT version FROM ${SCHEMA}.version`);
  return { tables: tables.rows, migrations: migrations.rows, version: version.rows };
}

beforeAll(async () => {
  server = await startPostgres();
  execFileSync("pnpm", ["build"], { cwd: root, stdio: "ignore" });
});

afterAll(async () => {
  await server?.stop();
});

beforeEach(async () => {
  url = await freshDatabase();
  pool = testPool(url, 2);
});

afterEach(async () => {
  await pool?.end();
});

test("migrate is idempotent", async () => {
  await migrate({ connectionString: url, schema: SCHEMA });
  const before = await fingerprint();
  await migrate({ connectionString: url, schema: SCHEMA });
  expect(await fingerprint()).toEqual(before);
});

test("two concurrent migrations both succeed", async () => {
  const env = { ...process.env, WORKFLOW_PGBOSS_DATABASE_URL: url };
  const cli = join(root, "dist", "cli.js");
  const results = await Promise.allSettled([
    run("node", [cli, "migrate"], { env }),
    run("node", [cli, "migrate"], { env }),
  ]);
  expect(results.map((r) => r.status)).toEqual(["fulfilled", "fulfilled"]);
  await expect(assertSchemaReady(pool, SCHEMA)).resolves.toBeUndefined();
});

test("the cli exits 1 with one line when the database is unreachable", async () => {
  const env = {
    ...process.env,
    WORKFLOW_PGBOSS_DATABASE_URL: "postgres://nobody:secret@127.0.0.1:1/none",
  };
  const error = await run("node", [join(root, "dist", "cli.js"), "migrate"], { env }).then(
    () => undefined,
    (e: { code: number; stderr: string }) => e,
  );
  expect(error?.code).toBe(1);
  expect(error?.stderr.trim().split("\n")).toHaveLength(1);
  expect(error?.stderr).not.toContain("secret");
});

test("rotate-key writes a new key, and refuses when the key comes from the environment", async () => {
  await migrate({ connectionString: url, schema: SCHEMA });
  const cli = join(root, "dist", "cli.js");
  const env = { ...process.env, WORKFLOW_PGBOSS_DATABASE_URL: url };
  const read = async () =>
    (await pool.query<{ key: string }>(`SELECT key FROM ${SCHEMA}.queue_auth_key WHERE id = 1`)).rows[0]?.key;
  const before = await read();
  await run("node", [cli, "rotate-key"], { env });
  const after = await read();
  expect(after).toMatch(/^[A-Za-z0-9_-]{43}$/);
  expect(after).not.toBe(before);
  const fixed = { ...env, WORKFLOW_PGBOSS_QUEUE_AUTH_KEY: "e".repeat(43) };
  const error = await run("node", [cli, "rotate-key"], { env: fixed }).then(
    () => undefined,
    (e: { code: number; stderr: string }) => e,
  );
  expect(error?.code).toBe(1);
  expect(error?.stderr).toContain("WORKFLOW_PGBOSS_QUEUE_AUTH_KEY");
  expect(error?.stderr).not.toContain("e".repeat(43));
  expect(await read()).toBe(after);
});

test("an existing pgboss schema survives migrate", async () => {
  await pool.query("CREATE SCHEMA pgboss");
  await pool.query("CREATE TABLE pgboss.witness (id int)");
  await pool.query("INSERT INTO pgboss.witness VALUES (1)");
  await migrate({ connectionString: url, schema: SCHEMA });
  const { rows } = await pool.query("SELECT id FROM pgboss.witness");
  expect(rows).toEqual([{ id: 1 }]);
});

test("assertSchemaReady fails on an empty database with the migrate command in the message", async () => {
  const error = await assertSchemaReady(pool, SCHEMA).then(
    () => undefined,
    (e: unknown) => e,
  );
  expect(error).toBeInstanceOf(SchemaNotReadyError);
  assert(error instanceof Error);
  expect(error.message).toContain("npx workflow-world-pgboss migrate");
});

test("assertSchemaReady fails when the key table is missing", async () => {
  await migrate({ connectionString: url, schema: SCHEMA });
  await pool.query(`DROP TABLE ${SCHEMA}.queue_auth_key`);
  await expect(assertSchemaReady(pool, SCHEMA)).rejects.toBeInstanceOf(SchemaNotReadyError);
});

test("assertSchemaReady fails when the last storage migration is missing", async () => {
  await migrate({ connectionString: url, schema: SCHEMA });
  await pool.query(
    `DELETE FROM workflow_drizzle.workflow_migrations
     WHERE created_at = (SELECT max(created_at) FROM workflow_drizzle.workflow_migrations)`,
  );
  await expect(assertSchemaReady(pool, SCHEMA)).rejects.toBeInstanceOf(SchemaNotReadyError);
});

test("assertSchemaReady passes after migrate", async () => {
  await migrate({ connectionString: url, schema: SCHEMA });
  await expect(assertSchemaReady(pool, SCHEMA)).resolves.toBeUndefined();
});
