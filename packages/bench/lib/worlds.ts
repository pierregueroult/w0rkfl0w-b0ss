import { execFile } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { migrate } from "workflow-world-pgboss";

const run = promisify(execFile);
const require = createRequire(import.meta.url);

export interface WorldUnderTest {
  name: "pgboss" | "postgres";
  /** Absolute path given to `WORKFLOW_TARGET_WORLD`. */
  entry: string;
  env(url: string): Record<string, string>;
  /** Installs the world's schema on an empty database, as its documentation says. */
  setup(url: string): Promise<void>;
}

export const PGBOSS: WorldUnderTest = {
  name: "pgboss",
  get entry() {
    return require.resolve("workflow-world-pgboss");
  },
  env: (url) => ({ WORKFLOW_PGBOSS_DATABASE_URL: url }),
  setup: (url) => migrate({ connectionString: url, schema: "workflow_pgboss" }),
};

/** The baseline: the published world-postgres, set up with its own `bin/setup.js`. */
export const POSTGRES: WorldUnderTest = {
  name: "postgres",
  get entry() {
    return require.resolve("@workflow/world-postgres");
  },
  env: (url) => ({ WORKFLOW_POSTGRES_URL: url }),
  async setup(url) {
    // `exports` hides package.json: the entry is <package>/dist/index.js.
    const packageDir = dirname(dirname(require.resolve("@workflow/world-postgres")));
    await run(process.execPath, [join(packageDir, "bin", "setup.js")], {
      env: { ...process.env, WORKFLOW_POSTGRES_URL: url },
    });
  },
};

export const WORLDS: WorldUnderTest[] = [PGBOSS, POSTGRES];
