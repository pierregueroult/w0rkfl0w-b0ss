import type { Job, PgBoss, Queue, SendOptions } from "pg-boss";
import { afterAll, afterEach, assert, beforeAll, expect, test, vi } from "vitest";
import { createDispatcher, type Dispatcher, type DispatcherOptions, type JobOutcome } from "../src/queue/dispatcher.js";
import { type RunningPostgres, startBoss, startPostgres } from "./support/postgres.js";

interface Data {
  n: number;
}

let pgc: RunningPostgres;
let boss: PgBoss;
let dispatcher: Dispatcher | undefined;
let queues = 0;

beforeAll(async () => {
  pgc = await startPostgres();
  boss = await startBoss(pgc.url, { useListenNotify: false });
});

afterEach(async () => {
  vi.restoreAllMocks();
  await dispatcher?.stop(1_000);
  dispatcher = undefined;
});

afterAll(async () => {
  await boss?.stop({ graceful: false });
  await pgc?.stop();
});

async function newQueue(options: Omit<Queue, "name"> = {}): Promise<string> {
  const name = `d${++queues}`;
  await boss.createQueue(name, { heartbeatSeconds: 10, retryLimit: 5, retryDelay: 0, ...options });
  return name;
}

function start(
  queue: string,
  handle: (job: Job<Data>, signal: AbortSignal) => Promise<JobOutcome>,
  options: Partial<DispatcherOptions<Data>> = {},
): Dispatcher {
  dispatcher = createDispatcher<Data>({
    boss,
    queue,
    concurrency: 5,
    pollIntervalMs: 500,
    heartbeatSeconds: 10,
    handle,
    onError: () => undefined,
    ...options,
  });
  dispatcher.start();
  return dispatcher;
}

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const noop = (): void => undefined;
const activeTimeouts = () => process.getActiveResourcesInfo().filter((r) => r === "Timeout").length;

/** Sends a job and returns its id; pg-boss answers null when it sent nothing. */
async function sendJob(queue: string, data: Data, options?: SendOptions): Promise<string> {
  const id = await boss.send(queue, data, options);
  if (id === null) throw new Error(`no job sent to ${queue}`);
  return id;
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

test("never runs more than concurrency jobs at once and runs them all", async () => {
  const queue = await newQueue();
  await Promise.all(Array.from({ length: 10 }, (_, n) => boss.send(queue, { n })));
  let running = 0;
  let peak = 0;
  let done = 0;
  start(
    queue,
    async () => {
      peak = Math.max(peak, ++running);
      await pause(100);
      running--;
      done++;
      return "complete";
    },
    { concurrency: 3 },
  );
  await eventually(() => done === 10);
  expect(peak).toBe(3);
});

test("a long job does not hold back the others", async () => {
  const queue = await newQueue();
  const finished: number[] = [];
  const startedAt = Date.now();
  start(queue, async (job) => {
    await pause(job.data.n === 0 ? 3_000 : 10);
    finished.push(Date.now() - startedAt);
    return "complete";
  });
  await boss.send(queue, { n: 0 });
  await pause(50);
  dispatcher?.wake();
  await boss.send(queue, { n: 1 });
  await boss.send(queue, { n: 2 });
  dispatcher?.wake();
  await eventually(() => finished.length >= 2, 2_000);
  expect(finished.slice(0, 2).every((ms) => ms < 1_500)).toBe(true);
});

test("an idle dispatcher fetches at most twice per second whatever its concurrency", async () => {
  const queue = await newQueue();
  const fetch = vi.spyOn(boss, "fetch");
  start(queue, async () => "complete", { concurrency: 50 });
  await pause(3_000);
  expect(fetch.mock.calls.filter(([name]) => name === queue).length).toBeLessThanOrEqual(7);
});

test("one wake triggers one fetch", async () => {
  const queue = await newQueue();
  const fetch = vi.spyOn(boss, "fetch");
  start(queue, async () => "complete", { pollIntervalMs: 10_000 });
  await eventually(() => fetch.mock.calls.length === 1);
  for (let i = 0; i < 10; i++) dispatcher?.wake();
  await pause(300);
  expect(fetch.mock.calls.length).toBe(2);
});

test("a failing handler fails the job, which is delivered again with the next retryCount", async () => {
  const queue = await newQueue();
  const seen: number[] = [];
  start(
    queue,
    async (job) => {
      seen.push(job.retryCount);
      if (job.retryCount === 0) throw new Error("boom");
      return "complete";
    },
    { pollIntervalMs: 100 },
  );
  const id = await sendJob(queue, { n: 1 });
  await eventually(async () => (await boss.getJobById(queue, id))?.state === "completed");
  expect(seen).toEqual([0, 1]);
});

test("a job whose claim is lost has its signal aborted at the next heartbeat", async () => {
  const queue = await newQueue();
  let held: Job<Data> | undefined;
  let aborted = false;
  start(queue, (job, signal) => {
    held = job;
    return new Promise<JobOutcome>((resolve) => {
      signal.addEventListener("abort", () => {
        aborted = true;
        resolve("settled");
      });
    });
  });
  await boss.send(queue, { n: 1 });
  dispatcher?.wake();
  await eventually(() => held !== undefined);
  const job = held;
  assert(job !== undefined);
  await boss.fail(queue, { id: job.id, retryCount: job.retryCount });
  await eventually(() => aborted, 7_000);
}, 15_000);

test("a job past its expiry has its signal aborted", async () => {
  const queue = await newQueue({ expireInSeconds: 1 });
  let abortedAfter: number | undefined;
  start(queue, (_job, signal) => {
    const startedAt = Date.now();
    return new Promise<JobOutcome>((resolve) => {
      signal.addEventListener("abort", () => {
        abortedAfter = Date.now() - startedAt;
        resolve("settled");
      });
    });
  });
  await boss.send(queue, { n: 1 });
  dispatcher?.wake();
  await eventually(() => abortedAfter !== undefined, 5_000);
  expect(abortedAfter).toBeGreaterThanOrEqual(900);
});

test("wakeAt delivers a delayed job within 150 ms of its start_after", async () => {
  const queue = await newQueue();
  let deliveredAt: number | undefined;
  start(
    queue,
    async () => {
      deliveredAt = Date.now();
      return "complete";
    },
    { pollIntervalMs: 10_000 },
  );
  const sentAt = Date.now();
  await boss.send(queue, { n: 1 }, { startAfter: 1 });
  dispatcher?.wakeAt(sentAt + 1_000);
  await eventually(() => deliveredAt !== undefined, 5_000);
  assert(deliveredAt !== undefined);
  expect(deliveredAt - (sentAt + 1_000)).toBeLessThan(150);
});

test("a settled outcome is not completed again", async () => {
  const queue = await newQueue();
  const complete = vi.spyOn(boss, "complete");
  let handled = false;
  start(queue, async () => {
    handled = true;
    return "settled";
  });
  await boss.send(queue, { n: 1 });
  dispatcher?.wake();
  await eventually(() => handled);
  await pause(200);
  expect(complete).not.toHaveBeenCalled();
});

test("stop waits for active jobs, then aborts them after the timeout and returns", async () => {
  const queue = await newQueue();
  let started = false;
  let aborted = false;
  const d = start(queue, async (_job, signal) => {
    started = true;
    signal.addEventListener("abort", () => (aborted = true));
    // Ignores its signal on purpose.
    await pause(60_000);
    return "complete";
  });
  await boss.send(queue, { n: 1 });
  d.wake();
  await eventually(() => started);
  const stoppingAt = Date.now();
  await d.stop(1_000);
  dispatcher = undefined;
  const took = Date.now() - stoppingAt;
  expect(took).toBeGreaterThanOrEqual(1_000);
  expect(took).toBeLessThan(7_000);
  expect(aborted).toBe(true);
}, 15_000);

test("stop processes the jobs of a fetch already in flight", async () => {
  const queue = await newQueue();
  const id = await sendJob(queue, { n: 1 });
  const realFetch = boss.fetch.bind(boss);
  let release: () => void = noop;
  const gate = new Promise<void>((resolve) => (release = resolve));
  // fetch is generic and overloaded: no single stand-in fits every overload.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see above
  const fetchThenWait = (async (name: string, options: object) => {
    const jobs = await realFetch(name, options);
    await gate;
    return jobs;
  }) as typeof boss.fetch;
  vi.spyOn(boss, "fetch").mockImplementationOnce(fetchThenWait);
  let handled = false;
  const d = start(queue, async () => {
    handled = true;
    return "complete";
  });
  await pause(200);
  const stopping = d.stop(5_000);
  dispatcher = undefined;
  release();
  await stopping;
  expect(handled).toBe(true);
  expect((await boss.getJobById(queue, id))?.state).toBe("completed");
});

test("a fetch error backs off instead of spinning", async () => {
  const queue = await newQueue();
  const fetch = vi.spyOn(boss, "fetch").mockRejectedValue(new Error("database down"));
  const errors: unknown[] = [];
  start(queue, async () => "complete", { pollIntervalMs: 100, onError: (e: unknown) => errors.push(e) });
  await pause(2_000);
  expect(fetch.mock.calls.length).toBeLessThanOrEqual(6);
  expect(errors.length).toBe(fetch.mock.calls.length);
});

test("a job of a free group starts at once while another group is busy", async () => {
  const queue = await newQueue();
  const started = new Map<number, number>();
  start(
    queue,
    async (job) => {
      started.set(job.data.n, Date.now());
      await pause(job.data.n < 2 ? 2_000 : 10);
      return "complete";
    },
    { concurrency: 2, groupConcurrency: 1, pollIntervalMs: 10_000 },
  );
  const sentAt = Date.now();
  await boss.send(queue, { n: 0 }, { group: { id: "g" } });
  await boss.send(queue, { n: 1 }, { group: { id: "g" } });
  await boss.send(queue, { n: 2 }, { group: { id: "h" } });
  dispatcher?.wake();
  await eventually(() => started.has(2), 2_000);
  expect((started.get(2) ?? Number.NaN) - sentAt).toBeLessThan(300);
  expect(started.has(1)).toBe(false);
});

test("a later wakeAt is kept while an earlier one is pending", async () => {
  const queue = await newQueue();
  const delivered = new Map<number, number>();
  start(
    queue,
    async (job) => {
      delivered.set(job.data.n, Date.now());
      return "complete";
    },
    { pollIntervalMs: 10_000 },
  );
  const sentAt = Date.now();
  await boss.send(queue, { n: 1 }, { startAfter: 1 });
  dispatcher?.wakeAt(sentAt + 1_000);
  await boss.send(queue, { n: 2 }, { startAfter: 2 });
  dispatcher?.wakeAt(sentAt + 2_000);
  await eventually(() => delivered.has(2), 5_000);
  expect((delivered.get(2) ?? Number.NaN) - (sentAt + 2_000)).toBeLessThan(150);
});

test("stop leaves no timer behind once its jobs are done", async () => {
  const queue = await newQueue();
  const d = start(queue, async () => "complete");
  await pause(100);
  const before = activeTimeouts();
  await d.stop(60_000);
  dispatcher = undefined;
  // Its heartbeat and its idle sleep are gone, and nothing replaced them.
  expect(activeTimeouts()).toBeLessThanOrEqual(before - 2);
});

test("one fetch claims at most maxBatchSize jobs", async () => {
  const queue = await newQueue();
  await Promise.all(Array.from({ length: 6 }, (_, n) => boss.send(queue, { n })));
  const fetch = vi.spyOn(boss, "fetch");
  const done: number[] = [];
  start(
    queue,
    async (job) => {
      done.push(job.data.n);
      return "complete";
    },
    { concurrency: 10, maxBatchSize: 2 },
  );
  await eventually(() => done.length === 6, 5_000);
  const sizes = fetch.mock.calls.map(([, opts]) => opts?.batchSize ?? Number.NaN);
  fetch.mockRestore();
  expect(Math.max(...sizes)).toBe(2);
});

test("a job whose heartbeat is shorter than the dispatcher setting is touched in time", async () => {
  const queue = await newQueue({ heartbeatSeconds: 10 });
  await boss.send(queue, { n: 1 });
  const touch = vi.spyOn(boss, "touch");
  let release: () => void = noop;
  const held = new Promise<void>((resolve) => (release = resolve));
  // The process setting says 60 s; the job row says 10 s and must be touched every 5 s.
  start(queue, async () => (await held, "complete"), { heartbeatSeconds: 60 });
  await pause(6_000);
  release();
  expect(touch).toHaveBeenCalled();
}, 20_000);

test("the expiry timer of a stuck handler does not keep the process alive after stop", async () => {
  const queue = await newQueue({ expireInSeconds: 3_600 });
  const expiries: NodeJS.Timeout[] = [];
  const realSetTimeout = globalThis.setTimeout;
  vi.spyOn(globalThis, "setTimeout").mockImplementation((fn: () => void, ms?: number) => {
    const timer = realSetTimeout(fn, ms);
    if (ms === 3_600_000) expiries.push(timer);
    return timer;
  });
  await boss.send(queue, { n: 1 });
  let started = false;
  const d = start(queue, async () => {
    started = true;
    return new Promise<JobOutcome>(() => undefined);
  });
  await eventually(() => started);
  await d.stop(100);
  dispatcher = undefined;
  expect(expiries).toHaveLength(1);
  expect(expiries[0]?.hasRef()).toBe(false);
}, 20_000);

test("a job its group held back starts as soon as the group frees, not at the next poll", async () => {
  const queue = await newQueue();
  const started = new Map<number, number>();
  const ended = new Map<number, number>();
  const d = start(
    queue,
    async (job) => {
      started.set(job.data.n, Date.now());
      if (job.data.n === 1) await pause(300);
      ended.set(job.data.n, Date.now());
      return "complete";
    },
    { pollIntervalMs: 10_000, groupConcurrency: 1 },
  );
  await boss.send(queue, { n: 1 }, { group: { id: "run-a" } });
  d.wake();
  await eventually(() => started.has(1));
  await boss.send(queue, { n: 2 }, { group: { id: "run-a" } });
  d.wake();
  await eventually(() => started.has(2), 5_000);
  expect((started.get(2) ?? Number.NaN) - (ended.get(1) ?? Number.NaN)).toBeLessThan(150);
}, 20_000);

/** Spies `complete`: the first call is held `holdMs`, the calls `failing` reject, the rest go through. */
function spyComplete(holdMs: number, failing: number[] = []) {
  const real = boss.complete.bind(boss);
  let calls = 0;
  return vi.spyOn(boss, "complete").mockImplementation(async (...args) => {
    const call = ++calls;
    if (call === 1) await pause(holdMs);
    if (failing.includes(call)) throw new Error("database blip");
    return real(...args);
  });
}

async function states(queue: string, ids: string[]): Promise<(string | undefined)[]> {
  return Promise.all(ids.map(async (id) => (await boss.getJobById(queue, id))?.state));
}

test("jobs finishing while a complete is in flight are completed in one statement", async () => {
  const queue = await newQueue();
  const ids = await Promise.all([0, 1, 2, 3].map((n) => sendJob(queue, { n })));
  const complete = spyComplete(150);
  start(queue, async (job) => {
    if (job.data.n > 0) await pause(50);
    return "complete";
  });
  await eventually(async () => (await states(queue, ids)).every((s) => s === "completed"));
  expect(complete).toHaveBeenCalledTimes(2);
});

test("a failed grouped complete reports the failure and leaves its jobs claimed", async () => {
  const queue = await newQueue();
  const ids = await Promise.all([0, 1, 2, 3].map((n) => sendJob(queue, { n })));
  spyComplete(150, [2]);
  const errors: unknown[] = [];
  start(
    queue,
    async (job) => {
      if (job.data.n > 0) await pause(50);
      return "complete";
    },
    { onError: (error) => errors.push(error) },
  );
  await eventually(async () => (await states(queue, ids.slice(0, 1)))[0] === "completed");
  await eventually(() => errors.length > 0);
  await pause(200);
  expect(await states(queue, ids.slice(1))).toEqual(["active", "active", "active"]);
});

test("an onError that throws does not stall the later completes", async () => {
  const queue = await newQueue();
  const ids = await Promise.all([0, 1].map((n) => sendJob(queue, { n })));
  spyComplete(0, [1]);
  start(
    queue,
    async (job) => {
      if (job.data.n > 0) await pause(100);
      return "complete";
    },
    {
      onError: () => {
        throw new Error("broken error sink");
      },
    },
  );
  await eventually(async () => (await states(queue, ids.slice(1)))[0] === "completed", 3_000);
});
