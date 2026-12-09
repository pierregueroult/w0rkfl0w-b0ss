import { Pool } from "pg";
import { afterAll, afterEach, beforeAll, expect, test } from "vitest";
import { LISTEN_APPLICATION_NAME, type ListenHub, listenHubFor } from "../src/listen-hub.js";
import { type RunningPostgres, startPostgres } from "./support/postgres.js";
import { startSilencingProxy } from "./support/silencing-proxy.js";
import { testPool } from "./support/storage.js";

let pgc: RunningPostgres;
let admin: Pool;
const opened: { close(): Promise<void> }[] = [];
const pools: Pool[] = [];
let channels = 0;

beforeAll(async () => {
  pgc = await startPostgres();
  admin = testPool(pgc.url);
});

afterEach(async () => {
  await Promise.all(opened.splice(0).map((s) => s.close()));
  await Promise.all(pools.splice(0).map((p) => p.end()));
});

afterAll(async () => {
  await admin?.end();
  await pgc?.stop();
});

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function newPool(url = pgc.url): Pool {
  const pool = new Pool({ connectionString: url, max: 2 });
  pools.push(pool);
  return pool;
}

function newChannel(): string {
  return `hub_${++channels}`;
}

/** Collects the payloads a subscription hears. */
async function subscribe(hub: ListenHub, channel: string, events: string[] = []) {
  const subscription = await hub.subscribe(channel, {
    onNotification: (payload) => events.push(payload),
    onDisconnect: () => events.push("<down>"),
    onReconnect: () => events.push("<up>"),
  });
  opened.push(subscription);
  return { subscription, events };
}

async function eventually(check: () => boolean | Promise<boolean>, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  // oxlint-disable no-await-in-loop -- a polling loop: one check, then the pause
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await pause(20);
  }
  // oxlint-enable no-await-in-loop
}

async function listeningBackends(): Promise<number> {
  const { rows } = await admin.query<{ n: string }>(
    `SELECT count(*) AS n FROM pg_stat_activity WHERE application_name = $1`,
    [LISTEN_APPLICATION_NAME],
  );
  return Number(rows[0]?.n);
}

test("two channels share one connection and each gets its own notifications", async () => {
  const hub = listenHubFor(newPool());
  const [a, b] = [newChannel(), newChannel()];
  const first = await subscribe(hub, a);
  const second = await subscribe(hub, b);
  await admin.query(`SELECT pg_notify($1, 'to-a'), pg_notify($2, 'to-b')`, [a, b]);
  await eventually(() => first.events.length > 0 && second.events.length > 0);
  expect(first.events).toEqual(["to-a"]);
  expect(second.events).toEqual(["to-b"]);
  expect(await listeningBackends()).toBe(1);
});

test("closing the last subscription ends the connection", async () => {
  const hub = listenHubFor(newPool());
  const one = await subscribe(hub, newChannel());
  const two = await subscribe(hub, newChannel());
  await one.subscription.close();
  expect(await listeningBackends()).toBe(1);
  await two.subscription.close();
  await eventually(async () => (await listeningBackends()) === 0, 3_000);
});

test("a terminated connection reports a disconnect then a reconnect to every subscriber, which hear again", async () => {
  const hub = listenHubFor(newPool());
  const [a, b] = [newChannel(), newChannel()];
  const first = await subscribe(hub, a);
  const second = await subscribe(hub, b);
  await admin.query(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1`, [
    LISTEN_APPLICATION_NAME,
  ]);
  await eventually(() => first.events.includes("<up>") && second.events.includes("<up>"));
  expect(first.events).toEqual(["<down>", "<up>"]);
  expect(second.events).toEqual(["<down>", "<up>"]);
  await admin.query(`SELECT pg_notify($1, 'again-a'), pg_notify($2, 'again-b')`, [a, b]);
  await eventually(() => first.events.includes("again-a") && second.events.includes("again-b"));
});

test("a connection that goes silent is noticed by the heartbeat and reopened", async () => {
  const proxy = await startSilencingProxy(pgc.url);
  try {
    const hub = listenHubFor(newPool(proxy.url), { heartbeatMs: 300, timeoutMs: 300 });
    const channel = newChannel();
    const { events } = await subscribe(hub, channel);
    proxy.silence();
    await eventually(() => events.includes("<up>"), 5_000);
    await admin.query(`SELECT pg_notify($1, 'after')`, [channel]);
    await eventually(() => events.includes("after"), 2_000);
  } finally {
    await Promise.all(opened.splice(0).map((s) => s.close()));
    await proxy.close();
  }
}, 20_000);

test("closing the last subscription during a reconnect leaves no connection open", async () => {
  const proxy = await startSilencingProxy(pgc.url, { connectDelayMs: 800 });
  try {
    const hub = listenHubFor(newPool(proxy.url));
    const { subscription, events } = await subscribe(hub, newChannel());
    await admin.query(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1`, [
      LISTEN_APPLICATION_NAME,
    ]);
    await eventually(() => events.includes("<down>"), 3_000);
    // The retry starts 1 s after the drop and its connect is held 0.8 s: close in between.
    await pause(1_300);
    await subscription.close();
    await pause(1_500);
    expect(await listeningBackends()).toBe(0);
  } finally {
    await proxy.close();
  }
}, 20_000);

test("a first subscription rejects when the database is unreachable", async () => {
  const hub = listenHubFor(newPool("postgres://nobody:nothing@127.0.0.1:1/none"), { timeoutMs: 500 });
  await expect(hub.subscribe(newChannel(), { onNotification: () => undefined })).rejects.toThrow(/ECONNREFUSED/);
});
