import { Pool } from "pg";
import type { PgBoss } from "pg-boss";
import { afterAll, beforeAll, expect, test } from "vitest";
import { LISTEN_APPLICATION_NAME, listenHubFor } from "../src/listen-hub.js";
import { createWakeListener, notifyChannel, type WakeListener } from "../src/queue/wake-listener.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";
import { testPool } from "./support/storage.js";

const SCHEMA = "workflow_pgboss";

let pgc: RunningPostgres;
let pool: Pool;
let boss: PgBoss;
const listeners: WakeListener[] = [];
const hubPools: Pool[] = [];
let queues = 0;
const noop = (): void => undefined;

beforeAll(async () => {
  pgc = await startPostgres();
  pool = testPool(pgc.url);
  boss = await startBoss(pgc.url, { useListenNotify: false });
});

afterAll(async () => {
  await Promise.all(listeners.map((l) => l.close()));
  await Promise.all(hubPools.map((p) => p.end()));
  await boss?.stop({ graceful: false });
  await pool?.end();
  await pgc?.stop();
});

async function notifyQueue(): Promise<string> {
  const name = `wake_${++queues}`;
  await boss.createQueue(name, { notify: true });
  return name;
}

function listen(onWake: (queue: string) => void, onReconnect: () => void = () => undefined): WakeListener {
  // A pool per listener: each gets its own hub, so one test's connection is not another's.
  const hubPool = new Pool({ connectionString: pgc.url, max: 1 });
  hubPools.push(hubPool);
  const listener = createWakeListener({
    hub: listenHubFor(hubPool),
    channel: notifyChannel(SCHEMA),
    onWake,
    onReconnect,
  });
  listeners.push(listener);
  return listener;
}

function waitFor<T>(register: (resolve: (value: T) => void) => void, ms: number): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`nothing within ${ms} ms`)), ms);
    register((value) => {
      clearTimeout(timer);
      resolve(value);
    });
  });
}

test("a pg-boss send on a notify queue wakes the listener with the queue name", async () => {
  const name = await notifyQueue();
  let wake: (queue: string) => void = noop;
  const woken = waitFor<string>((resolve) => (wake = resolve), 2_000);
  await listen((queue) => wake(queue)).start();
  await boss.send(name, {});
  expect(await woken).toBe(name);
});

test("the channel matches the one pg-boss listens on", async () => {
  const listening = await startBoss(pgc.url, { useListenNotify: true });
  try {
    const { rows } = await pool.query<{ query: string }>(
      `SELECT query FROM pg_stat_activity WHERE datname = current_database() AND query ILIKE 'LISTEN%'`,
    );
    expect(rows.map((r) => r.query)).toContain(`LISTEN "${notifyChannel(SCHEMA)}"`);
  } finally {
    await listening.stop({ graceful: false });
  }
});

test("a terminated listener reconnects and asks for a fetch", async () => {
  const name = await notifyQueue();
  let reconnected: () => void = noop;
  let wake: (queue: string) => void = noop;
  const listener = listen(
    (queue) => wake(queue),
    () => reconnected(),
  );
  await listener.start();
  const back = waitFor<void>((resolve) => (reconnected = resolve), 5_000);
  await pool.query(
    `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
      WHERE datname = current_database() AND application_name = $1`,
    [LISTEN_APPLICATION_NAME],
  );
  await back;
  const woken = waitFor<string>((resolve) => (wake = resolve), 2_000);
  await boss.send(name, {});
  expect(await woken).toBe(name);
});

test("close() ends the connection and stops reconnecting", async () => {
  const listener = listen(() => undefined);
  await listener.start();
  const before = await listenerBackends();
  await listener.close();
  await new Promise((resolve) => setTimeout(resolve, 1_500));
  expect(await listenerBackends()).toBe(before - 1);
});

async function listenerBackends(): Promise<number> {
  const { rows } = await pool.query<{ n: number }>(
    `SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND application_name = $1`,
    [LISTEN_APPLICATION_NAME],
  );
  return rows[0]?.n ?? 0;
}
