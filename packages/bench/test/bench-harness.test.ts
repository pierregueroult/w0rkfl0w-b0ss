import { createServer } from "node:net";
import { Pool } from "pg";
import { afterAll, beforeAll, expect, test } from "vitest";
import { measureClockOffset, samplePostgres, waitForRuns } from "../lib/metrics.js";
import { type BenchPostgres, portOf, startBenchPostgres } from "../lib/postgres.js";
import { listeningPort, spawnServer, stopAllServers } from "../lib/server.js";
import { WORLDS } from "../lib/worlds.js";

let postgres: BenchPostgres;

beforeAll(async () => {
  postgres = await startBenchPostgres();
});

afterAll(async () => {
  // A failing test may leave its servers running: stop them before the database goes.
  await stopAllServers();
  await postgres?.stop();
});

test.each(WORLDS)(
  "$name runs a workflow to completion on a fresh database, then stops",
  async (world) => {
    const url = await postgres.createDatabase(`harness_${world.name}`);
    await world.setup(url);
    const pool = new Pool({ connectionString: url, max: 2 });
    const server = await spawnServer(world, url);
    try {
      const runId = await server.invoke("workflows/addition.ts", "addition", [1, 2]);
      const outcome = await waitForRuns(pool, [runId], 30_000);
      expect(outcome.completed).toBe(1);
      expect(outcome.runs[0].status).toBe("completed");
      expect(outcome.latenciesMs[0]).toBeGreaterThan(0);
      expect((await samplePostgres(pool)).connections).toBeGreaterThan(0);
    } finally {
      await server.stop();
      await pool.end();
    }
    expect(() => process.kill(server.pid, 0)).toThrow(/ESRCH/);
  },
  120_000,
);

test("the control channel is read only from complete lines", () => {
  expect(listeningPort('{"state":"listening","info":{"port":41')).toBeUndefined();
  expect(listeningPort('{"state":"other"}\n{"state":"listening","info":{"port":4123}}\n')).toBe(4123);
});

test("a server starts even when the inherited PORT is taken", async () => {
  const [world] = WORLDS;
  const url = await postgres.createDatabase("harness_port");
  await world.setup(url);
  const blocker = createServer();
  await new Promise<void>((resolve) => blocker.listen(0, "0.0.0.0", resolve));
  const previous = process.env.PORT;
  process.env.PORT = String(portOf(blocker));
  try {
    const server = await spawnServer(world, url);
    expect(server.port).not.toBe(Number(process.env.PORT));
    await server.stop();
  } finally {
    if (previous === undefined) delete process.env.PORT;
    else process.env.PORT = previous;
    blocker.close();
  }
}, 120_000);

test("a failed run ends the wait but is not counted as completed", async () => {
  const [world] = WORLDS;
  const url = await postgres.createDatabase("harness_failed");
  await world.setup(url);
  const pool = new Pool({ connectionString: url, max: 2 });
  const server = await spawnServer(world, url);
  try {
    const runId = await server.invoke("workflows/hooks.ts", "registerUntilTerminal", [`failing-${Date.now()}`, true]);
    const outcome = await waitForRuns(pool, [runId], 30_000);
    expect(outcome).toMatchObject({ completed: 0, failed: 1, latenciesMs: [] });
  } finally {
    await server.stop();
    await pool.end();
  }
}, 120_000);

test("stopAllServers stops every server still running, as Ctrl-C does", async () => {
  const [world] = WORLDS;
  const url = await postgres.createDatabase("harness_stop_all");
  await world.setup(url);
  const servers = [await spawnServer(world, url), await spawnServer(world, url)];
  await stopAllServers();
  for (const server of servers) expect(() => process.kill(server.pid, 0)).toThrow(/ESRCH/);
}, 120_000);

test("run latencies are corrected for the offset between the host and database clocks", async () => {
  const [world] = WORLDS;
  const url = await postgres.createDatabase("harness_clock");
  await world.setup(url);
  const pool = new Pool({ connectionString: url, max: 2 });
  const server = await spawnServer(world, url);
  try {
    const offsetMs = await measureClockOffset(pool);
    expect(Math.abs(offsetMs)).toBeLessThan(5_000);
    const runId = await server.invoke("workflows/addition.ts", "addition", [1, 2]);
    const raw = await waitForRuns(pool, [runId], 30_000);
    const shifted = await waitForRuns(pool, [runId], 30_000, 1_000);
    expect(shifted.latenciesMs[0] - raw.latenciesMs[0]).toBeCloseTo(1_000);
  } finally {
    await server.stop();
    await pool.end();
  }
}, 120_000);
