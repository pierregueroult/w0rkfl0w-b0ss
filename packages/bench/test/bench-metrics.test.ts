import { expect, test } from "vitest";
import { deltaPg, type PgSample, parseCpuTime, percentile, summarize } from "../lib/metrics.js";

const oneToHundred = Array.from({ length: 100 }, (_, i) => i + 1);

test("percentile uses the nearest rank", () => {
  expect(percentile(oneToHundred, 50)).toBe(50);
  expect(percentile(oneToHundred, 95)).toBe(95);
  expect(percentile(oneToHundred, 100)).toBe(100);
  expect(percentile([7], 95)).toBe(7);
});

test("summarize gives count, p50, p95 and max, whatever the input order", () => {
  expect(summarize(oneToHundred.toReversed())).toEqual({ n: 100, p50: 50, p95: 95, max: 100 });
});

test("summarize of no values is NaN, not zero", () => {
  expect(summarize([])).toEqual({ n: 0, p50: Number.NaN, p95: Number.NaN, max: Number.NaN });
});

test("deltaPg subtracts every counter and every schema size", () => {
  const before: PgSample = {
    connections: 3,
    startedAt: 1_000,
    xactCommit: 100,
    xactRollback: 1,
    tupInserted: 10,
    tupUpdated: 20,
    tupDeleted: 30,
    schemaBytes: { workflow: 1000, workflow_pgboss: 500 },
  };
  const after: PgSample = {
    connections: 9,
    startedAt: 1_000,
    xactCommit: 150,
    xactRollback: 3,
    tupInserted: 15,
    tupUpdated: 26,
    tupDeleted: 37,
    schemaBytes: { workflow: 4000, workflow_pgboss: 500, graphile_worker: 800 },
  };
  expect(deltaPg(before, after)).toEqual({
    xactCommit: 50,
    xactRollback: 2,
    tupInserted: 5,
    tupUpdated: 6,
    tupDeleted: 7,
    schemaBytes: { workflow: 3000, workflow_pgboss: 0, graphile_worker: 800 },
  });
});

test("parseCpuTime reads the macOS and Linux ps formats, days included", () => {
  expect(parseCpuTime("0:00.12")).toBeCloseTo(120);
  expect(parseCpuTime("1:02.50")).toBeCloseTo(62_500);
  expect(parseCpuTime("01:02:03")).toBe(3_723_000);
  expect(parseCpuTime("1-02:03:04")).toBe(93_784_000);
});

test("deltaPg gives no counters across a PostgreSQL restart, which resets them", () => {
  const counters = { xactRollback: 0, tupInserted: 0, tupUpdated: 0, tupDeleted: 0 };
  const before: PgSample = { connections: 3, startedAt: 1_000, xactCommit: 900, ...counters, schemaBytes: { a: 10 } };
  const after: PgSample = { connections: 3, startedAt: 2_000, xactCommit: 40, ...counters, schemaBytes: { a: 30 } };
  expect(deltaPg(before, after)).toEqual({
    xactCommit: Number.NaN,
    xactRollback: Number.NaN,
    tupInserted: Number.NaN,
    tupUpdated: Number.NaN,
    tupDeleted: Number.NaN,
    schemaBytes: { a: 20 },
  });
});
