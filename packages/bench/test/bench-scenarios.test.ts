import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { type BenchPostgres, startBenchPostgres } from "../lib/postgres.js";
import { stopAllServers } from "../lib/server.js";
import { WORLDS, type WorldUnderTest } from "../lib/worlds.js";
import { measure, recoveryMsOf, SCENARIOS, type ScenarioResult } from "../scenarios.js";

let postgres: BenchPostgres;

beforeAll(async () => {
  postgres = await startBenchPostgres();
});

afterAll(async () => {
  await stopAllServers();
  await postgres?.stop();
});

test("the recovery time is read on the database clock", () => {
  // The fault ends at host time 1000 and the database runs 5000 ms ahead: a run completed at
  // database time 7000 completed 1000 ms after the fault.
  expect(recoveryMsOf(1000, 5000, [6500, 7000])).toBe(1000);
  expect(recoveryMsOf(1000, 5000, [])).toBe(0);
});

/**
 * world-postgres leaves a dead worker's jobs locked for hours: `crash-recovery` measures that
 * gap (L2) but cannot complete on it in a test's time.
 */
const scenariosOf = (world: string) =>
  Object.keys(SCENARIOS).filter((name) => world === "pgboss" || name !== "crash-recovery");

const RESTART = "postgres-restart";

/** Runs scenario `name` with two runs and checks what every scenario reports. */
async function runScenario(name: string, world: WorldUnderTest): Promise<ScenarioResult> {
  const result = await SCENARIOS[name]({ postgres, world }, { runs: 2, timeoutMs: 90_000 });
  // idle-cost starts no run: it watches an idle server for `runs` seconds.
  const runs = name === "idle-cost" ? 0 : 2;
  expect(result).toMatchObject({ scenario: name, world: world.name, complete: true, runs, completed: runs });
  expect(result.latency.n).toBe(runs);
  expect(result.peakConnections).toBeGreaterThan(0);
  expect(result.peakRssKb).toBeGreaterThan(0);
  expect(result.observerCommits).toBeGreaterThan(0);
  return result;
}

describe.each(WORLDS)("$name", (world) => {
  const steady = scenariosOf(world.name).filter((name) => name !== RESTART);
  test.each(steady)(
    "%s completes every run and reports PostgreSQL activity",
    async (name) => {
      const result = await runScenario(name, world);
      expect(result.pg.xactCommit).toBeGreaterThan(0);
    },
    180_000,
  );

  // A restart resets the cumulative counters: postgres-restart reports none rather than a wrong delta.
  test(`${RESTART} completes every run and reports no PostgreSQL commit count`, async () => {
    const result = await runScenario(RESTART, world);
    expect(result.pg.xactCommit).toBeNaN();
  }, 180_000);
});

test("a scenario that runs out of time reports itself incomplete without throwing", async () => {
  const result = await SCENARIOS["start-latency"]({ postgres, world: WORLDS[0] }, { runs: 2, timeoutMs: 1 });
  expect(result.complete).toBe(false);
  expect(result.completed).toBeLessThan(2);
}, 120_000);

test("a scenario whose body throws reports the error instead of crashing the process", async () => {
  const failing = measure(
    "start-latency",
    { postgres, world: WORLDS[0] },
    { runs: 1, timeoutMs: 20_000 },
    1,
    async () => {
      await new Promise((resolve) => setTimeout(resolve, 600));
      throw new Error("body failed");
    },
  );
  await expect(failing).rejects.toThrow(/start-latency on pgboss: body failed/);
  await new Promise((resolve) => setTimeout(resolve, 1_000));
}, 120_000);

test("timer-resume reports the wake-up delay, with the end-to-end time aside", async () => {
  const result = await SCENARIOS["timer-resume"]({ postgres, world: WORLDS[0] }, { runs: 2, timeoutMs: 60_000 });
  expect(result.complete).toBe(true);
  expect(result.latency.n).toBe(2);
  expect(result.extra?.endToEndP50Ms).toBeGreaterThan(result.latency.p50);
}, 120_000);

test("a start the server refuses counts as not started instead of losing the round", async () => {
  const result = await measure(
    "start-latency",
    { postgres, world: WORLDS[0] },
    { runs: 2, timeoutMs: 20_000 },
    1,
    async (run) => {
      const runIds = await run.startMany(2, "workflows/missing.ts", "missing", () => []);
      return { runs: 2, outcome: await run.waitFor(runIds) };
    },
  );
  expect(result).toMatchObject({ complete: false, completed: 0, failedStarts: 2 });
  expect(result.error).toMatch(/HTTP/);
}, 120_000);

test("idle-cost reports transactions per second and no latency", async () => {
  const result = await SCENARIOS["idle-cost"]({ postgres, world: WORLDS[0] }, { runs: 3, timeoutMs: 60_000 });
  expect(result.complete).toBe(true);
  expect(result.latency.n).toBe(0);
  expect(result.wallMs).toBeGreaterThanOrEqual(3_000);
  // The idle window only: fewer commits than the whole measure, start and stop included.
  expect(result.extra?.xactPerSecond).toBeGreaterThan(0);
  expect((result.extra?.xactPerSecond ?? Number.NaN) * 3).toBeLessThan(result.pg.xactCommit);
}, 120_000);

test("fan-out reports runs per second", async () => {
  const result = await SCENARIOS["fan-out"]({ postgres, world: WORLDS[0] }, { runs: 2, timeoutMs: 90_000 });
  expect(result.complete).toBe(true);
  expect(result.extra?.runsPerSecond).toBeGreaterThan(0);
}, 120_000);
