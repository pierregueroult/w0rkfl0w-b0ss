import { fileURLToPath } from "node:url";
import { createTestSuite } from "@workflow/world-testing";
import { afterAll, beforeAll } from "vitest";
import { migrate } from "../../src/migrate.js";
import { type RunningPostgres, startPostgres } from "./postgres.js";

const WORLD_ENTRY = fileURLToPath(new URL("../../dist/index.js", import.meta.url));

/** The official suite against the built World, on a fresh database, at `specVersion` (undefined: the default). */
export function runConformance(specVersion: string | undefined): void {
  let pgc: RunningPostgres;
  const previous = process.env.WORKFLOW_SPEC_VERSION;

  beforeAll(async () => {
    if (specVersion === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
    else process.env.WORKFLOW_SPEC_VERSION = specVersion;
    pgc = await startPostgres();
    process.env.WORKFLOW_PGBOSS_DATABASE_URL = pgc.url;
    await migrate({ connectionString: pgc.url, schema: "workflow_pgboss" });
  });

  afterAll(async () => {
    if (previous === undefined) delete process.env.WORKFLOW_SPEC_VERSION;
    else process.env.WORKFLOW_SPEC_VERSION = previous;
    delete process.env.WORKFLOW_PGBOSS_DATABASE_URL;
    await pgc?.stop();
  });

  createTestSuite(WORLD_ENTRY);
}
