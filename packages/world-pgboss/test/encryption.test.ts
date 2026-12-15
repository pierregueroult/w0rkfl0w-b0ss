import { randomBytes } from "node:crypto";
import { fileURLToPath } from "node:url";
import { importKey } from "@workflow/core/encryption";
import { hydrateWorkflowReturnValue } from "@workflow/core/serialization";
import { isEncryptedData } from "@workflow/core/serialization-format";
import { createFetcher, startServer } from "@workflow/world-testing/dist/src/util.mjs";
import { afterAll, beforeAll, expect, test, vi } from "vitest";
import { migrate } from "../src/migrate.js";
import { createWorld } from "../src/world.js";
import { type RunningPostgres, startPostgres } from "./support/postgres.js";

// End to end over a real database: a World configured only through
// WORKFLOW_PGBOSS_ENCRYPTION_KEYS stores a run's payloads encrypted, and a
// separate World with the same key list decrypts them.
const WORLD_ENTRY = fileURLToPath(new URL("../dist/index.js", import.meta.url));
const DAY_MS = 24 * 60 * 60 * 1000;

let pgc: RunningPostgres;

beforeAll(async () => {
  pgc = await startPostgres();
  await migrate({ connectionString: pgc.url, schema: "workflow_pgboss" });
});

afterAll(async () => {
  await pgc?.stop();
});

async function runAddition(from: Date) {
  const entries = [{ id: "k1", from: from.toISOString(), key: randomBytes(32).toString("base64") }];
  const keys = JSON.stringify(entries);
  const server = await startServer({
    world: WORLD_ENTRY,
    env: { WORKFLOW_PGBOSS_DATABASE_URL: pgc.url, WORKFLOW_PGBOSS_ENCRYPTION_KEYS: keys },
  }).then(createFetcher);
  const { runId } = await server.invoke("workflows/addition.ts", "addition", [1, 2]);
  const run = await vi.waitFor(
    async () => {
      const current = await server.getRun(runId);
      expect(current.status).toBe("completed");
      return current;
    },
    { interval: 200, timeout: 25_000 },
  );
  return { run, entries };
}

test(
  "a run of a World with an encryption key list completes with its input and output encrypted",
  { timeout: 60_000 },
  async () => {
    const { run, entries } = await runAddition(new Date(Date.now() - 60_000));
    expect(isEncryptedData(run.input)).toBe(true);
    expect(isEncryptedData(run.output)).toBe(true);
    const reader = createWorld({ connectionString: pgc.url, encryptionKeys: entries });
    try {
      const raw = await reader.getEncryptionKeyForRun?.(run.runId);
      if (!raw) throw new Error("expected a key for an encrypted run");
      expect(await hydrateWorkflowReturnValue(run.output, run.runId, await importKey(raw))).toBe(3);
    } finally {
      await reader.close?.();
    }
  },
);

test("a run created before the first key's from is stored in clear", { timeout: 60_000 }, async () => {
  const { run } = await runAddition(new Date(Date.now() + DAY_MS));
  expect(isEncryptedData(run.output)).toBe(false);
  expect(await hydrateWorkflowReturnValue(run.output, run.runId, undefined)).toBe(3);
});

test("a World without keys has no getEncryptionKeyForRun", async () => {
  const world = createWorld({ connectionString: pgc.url });
  try {
    expect("getEncryptionKeyForRun" in world).toBe(false);
  } finally {
    await world.close?.();
  }
});

test("a World given its own key callback uses it", async () => {
  const key = new Uint8Array(32).fill(5);
  const world = createWorld({ connectionString: pgc.url, getEncryptionKeyForRun: async () => key });
  try {
    expect(await world.getEncryptionKeyForRun?.("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV")).toEqual(key);
  } finally {
    await world.close?.();
  }
});
