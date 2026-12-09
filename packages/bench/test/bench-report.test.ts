import { expect, test } from "vitest";
import { type BenchEnv, renderReport } from "../report.js";
import type { ScenarioResult } from "../scenarios.js";

const env: BenchEnv = {
  cpu: "Test CPU 9000",
  cores: 8,
  memoryGb: 16,
  node: "v24.0.0",
  postgres: "PostgreSQL 17.0",
  commit: "abc1234",
  worlds: { pgboss: "workflow-world-pgboss 0.0.0", postgres: "@workflow/world-postgres 5.5.3" },
  profile: "quick",
  rounds: 3,
  command: "pnpm bench:quick",
};

function result(world: string, p50: number, overrides: Partial<ScenarioResult> = {}): ScenarioResult {
  return {
    scenario: "start-latency",
    world,
    complete: true,
    runs: 20,
    completed: 20,
    wallMs: 1000,
    latency: { n: 20, p50, p95: p50 * 2, max: p50 * 3 },
    cpuMs: 500,
    peakRssKb: 200 * 1024,
    peakConnections: 10,
    pg: {
      xactCommit: 100,
      xactRollback: 0,
      tupInserted: 50,
      tupUpdated: 30,
      tupDeleted: 20,
      schemaBytes: { workflow: 8192 },
    },
    observerCommits: 5,
    clockOffsetMs: 0,
    failedStarts: 0,
    ...overrides,
  };
}

test("the report gives the environment, one row per world with the median and range of its complete rounds, and the incomplete runs", () => {
  const markdown = renderReport(
    [
      result("pgboss", 100),
      result("pgboss", 140),
      result("pgboss", 120),
      result("postgres", 90),
      result("postgres", 10, { complete: false, completed: 12 }),
      result("postgres", 99),
    ],
    env,
  );
  expect(markdown).toContain("Test CPU 9000");
  expect(markdown).toContain("PostgreSQL 17.0");
  expect(markdown).toContain("abc1234");
  expect(markdown).toContain("@workflow/world-postgres 5.5.3");
  expect(markdown).toContain("pnpm bench:quick");
  expect(markdown).toContain("## start-latency");
  expect(markdown).toMatch(/\| pgboss \| 120 \(100-140\) \|/);
  expect(markdown).toMatch(/\| postgres \| 95 \(90-99\) \|/);
  expect(markdown).toMatch(/\| pgboss \|.*\| 100 \|/);
  expect(markdown).toContain("incomplete: start-latency on postgres, round 2: 12/20 runs completed");
});

test("a single round shows the value alone", () => {
  const markdown = renderReport([result("pgboss", 100)], { ...env, rounds: 1 });
  expect(markdown).toMatch(/\| pgboss \| 100 \|/);
  expect(markdown).toContain("No incomplete scenario.");
});

test("an incomplete round shows its error, and CPU is labelled as the servers' own", () => {
  const markdown = renderReport(
    [result("pgboss", 100, { complete: false, completed: 3, error: "invoke addition: HTTP 500" })],
    env,
  );
  expect(markdown).toContain(
    "incomplete: start-latency on pgboss, round 1: 3/20 runs completed (invoke addition: HTTP 500)",
  );
  expect(markdown).toContain("server CPU ms");
});

test("idle-cost shows transactions per second, and no latency column", () => {
  const markdown = renderReport(
    [
      result("pgboss", 0, {
        scenario: "idle-cost",
        runs: 0,
        completed: 0,
        latency: { n: 0, p50: Number.NaN, p95: Number.NaN, max: Number.NaN },
        extra: { xactPerSecond: 1.5 },
      }),
    ],
    { ...env, rounds: 1 },
  );
  const table = markdown.slice(markdown.indexOf("## idle-cost"));
  expect(table).toMatch(/\| world \| transactions\/s \|/);
  expect(table).toMatch(/\| pgboss \| 1\.5 \|/);
  expect(markdown).toContain("- idle-cost:");
  expect(markdown).toContain("- fan-out:");
});
