import { generateQueueAuthKey, verifyQueueAuthKey } from "@workflow/utils";
import { Pool, type QueryResult } from "pg";
import { afterAll, afterEach, beforeAll, expect, test } from "vitest";
import { type DatabaseQueueAuthKey, registerDatabaseQueueAuthKey, rotateQueueAuthKey } from "../src/auth-key.js";
import { LISTEN_APPLICATION_NAME } from "../src/listen-hub.js";
import { migrate } from "../src/migrate.js";
import { type RunningPostgres, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

const SCHEMA = "workflow_pgboss";

let pgc: RunningPostgres;
let pool: Pool;
let other: Pool;
const opened: DatabaseQueueAuthKey[] = [];

beforeAll(async () => {
  pgc = await startPostgres();
  await migrate({ connectionString: pgc.url, schema: SCHEMA });
  pool = testPool(pgc.url);
  other = testPool(pgc.url);
});

afterEach(async () => {
  await Promise.all(opened.splice(0).map((key) => key.close()));
});

afterAll(async () => {
  await other?.end();
  await pool?.end();
  await pgc?.stop();
});

async function register(target: Pool, options?: { fixedKey?: string }): Promise<DatabaseQueueAuthKey> {
  const key = await registerDatabaseQueueAuthKey(target, SCHEMA, options);
  opened.push(key);
  return key;
}

async function storedKey(): Promise<string | undefined> {
  const { rows } = await pool.query<{ key: string }>(`SELECT key FROM ${SCHEMA}.queue_auth_key WHERE id = 1`);
  return rows[0]?.key;
}

async function eventually(check: () => Promise<boolean>, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`condition not met within ${ms} ms`);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  // oxlint-enable no-await-in-loop
}

test("a rotation is seen by a running process within 2 s", async () => {
  const running = await register(pool);
  const old = await running.current();
  await rotateQueueAuthKey(other, SCHEMA);
  const rotated = await storedKey();
  expect(rotated).not.toBe(old);
  await eventually(async () => (await running.current()) === rotated, 2_000);
  expect(await verifyQueueAuthKey(old)).toBe(false);
  expect(await verifyQueueAuthKey(rotated)).toBe(true);
});

test("a process reads the key again when its LISTEN connection comes back", async () => {
  const running = await register(pool);
  // Written without a NOTIFY: only the reconnect can tell the process.
  const silent = generateQueueAuthKey();
  await other.query(`UPDATE ${SCHEMA}.queue_auth_key SET key = $1 WHERE id = 1`, [silent]);
  await other.query(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1`, [
    LISTEN_APPLICATION_NAME,
  ]);
  await eventually(async () => (await running.current()) === silent, 5_000);
});

test("an env key is used and never written to the database", async () => {
  const fixedKey = generateQueueAuthKey();
  const before = await storedKey();
  const running = await register(pool, { fixedKey });
  expect(await running.current()).toBe(fixedKey);
  expect(await running.reload()).toBe(fixedKey);
  expect(await verifyQueueAuthKey(fixedKey)).toBe(true);
  expect(await storedKey()).toBe(before);
});

test("two Worlds of one process keep both key sources", async () => {
  const first = await register(pool, { fixedKey: generateQueueAuthKey() });
  const second = await register(other, { fixedKey: generateQueueAuthKey() });
  expect(await verifyQueueAuthKey(await first.current())).toBe(true);
  expect(await verifyQueueAuthKey(await second.current())).toBe(true);
  await second.close();
  expect(await verifyQueueAuthKey(await second.current())).toBe(false);
  expect(await verifyQueueAuthKey(await first.current())).toBe(true);
});

/** The one form of `query` the key reader uses: a statement and its values. */
type Query = (text: string, values?: unknown[]) => Promise<QueryResult>;

/** Replaces `target.query` with `wrap(original)`: answers can be delayed or refused. */
function wrapQuery(target: Pool, wrap: (original: Query) => Query): void {
  // Bound before the replacement: the wrapper must reach the pool's own query, not itself.
  const bound = target.query.bind(target);
  const original: Query = (text, values) => bound(text, values);
  Object.defineProperty(target, "query", { value: wrap(original), writable: true, configurable: true });
}

test("a rotation notified while a read is in flight is read again", async () => {
  // Answers arrive late: a read can start before the commit and land after its NOTIFY.
  const late = new Pool({ connectionString: pgc.url, max: 2 });
  wrapQuery(late, (query) => async (...args) => {
    const result = await query(...args);
    await new Promise((resolve) => setTimeout(resolve, 300));
    return result;
  });
  try {
    const running = await register(late);
    await new Promise((resolve) => setTimeout(resolve, 1_100));
    // A read of the old key, in flight while the rotation commits and notifies.
    const inFlight = running.reload();
    await new Promise((resolve) => setTimeout(resolve, 50));
    await rotateQueueAuthKey(other, SCHEMA);
    const rotated = await storedKey();
    await inFlight;
    await eventually(async () => (await running.current()) === rotated, 2_000);
  } finally {
    await Promise.all(opened.splice(0).map((key) => key.close()));
    await late.end();
  }
});

test("a read that fails after a rotation is tried again", async () => {
  const flaky = new Pool({ connectionString: pgc.url, max: 2 });
  let failing = false;
  wrapQuery(flaky, (query) => async (...args) => {
    if (failing) throw new Error("the database is away");
    return query(...args);
  });
  try {
    const running = await register(flaky);
    failing = true;
    await rotateQueueAuthKey(other, SCHEMA);
    const rotated = await storedKey();
    await new Promise((resolve) => setTimeout(resolve, 300));
    failing = false;
    await eventually(async () => (await running.current()) === rotated, 5_000);
  } finally {
    await Promise.all(opened.splice(0).map((key) => key.close()));
    await flaky.end();
  }
});
