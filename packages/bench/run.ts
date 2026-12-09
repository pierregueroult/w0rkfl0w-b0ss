import { execFileSync } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { cpus, totalmem } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { Pool } from "pg";
import { type BenchPostgres, startBenchPostgres } from "./lib/postgres.js";
import { stopAllServers } from "./lib/server.js";
import { WORLDS, type WorldUnderTest } from "./lib/worlds.js";
import { type BenchEnv, renderReport } from "./report.js";
import { SCENARIOS, type ScenarioResult } from "./scenarios.js";

const require = createRequire(import.meta.url);
const BENCH_DIR = fileURLToPath(new URL(".", import.meta.url));
const ROOT = join(BENCH_DIR, "..", "..");
const SCENARIO_TIMEOUT_MS = 600_000;

interface Profile {
  rounds: number;
  runs: Record<string, number>;
}

const PROFILES: Record<string, Profile> = {
  quick: {
    rounds: 1,
    runs: {
      "start-latency": 20,
      throughput: 100,
      "throughput-3-workers": 100,
      "timer-resume": 10,
      "hook-resume": 10,
      "suspended-load": 200,
      retries: 10,
      "idle-cost": 5,
      "fan-out": 20,
      "crash-recovery": 50,
      "postgres-restart": 50,
    },
  },
  full: {
    rounds: 3,
    runs: {
      "start-latency": 50,
      throughput: 500,
      "throughput-3-workers": 500,
      "timer-resume": 30,
      "hook-resume": 30,
      "suspended-load": 2000,
      retries: 30,
      "idle-cost": 20,
      "fan-out": 100,
      "crash-recovery": 200,
      "postgres-restart": 200,
    },
  },
};

function log(line: string): void {
  process.stderr.write(`${line}\n`);
}

function pickList<T extends string>(value: string | undefined, known: readonly T[], what: string): T[] {
  if (!value) return [...known];
  const names: readonly string[] = known;
  const isKnown = (v: string): v is T => names.includes(v);
  const picked = value.split(",").map((v) => v.trim());
  const unknown = picked.filter((v) => !isKnown(v));
  if (unknown.length > 0) throw new Error(`unknown ${what}: ${unknown.join(", ")} (known: ${known.join(", ")})`);
  return picked.filter(isKnown);
}

function git(args: string[]): string {
  return execFileSync("git", args, { cwd: ROOT, encoding: "utf8" }).trim();
}

async function packageVersion(packageJson: string): Promise<string> {
  const manifest: unknown = JSON.parse(await readFile(packageJson, "utf8"));
  if (typeof manifest !== "object" || manifest === null || !("name" in manifest) || !("version" in manifest)) {
    throw new Error(`${packageJson} has no name or version`);
  }
  return `${String(manifest.name)} ${String(manifest.version)}`;
}

async function describeEnv(
  postgres: BenchPostgres,
  profile: string,
  rounds: number,
  argv: string[],
): Promise<BenchEnv> {
  const admin = new Pool({ connectionString: postgres.adminUrl, max: 1 });
  const { rows } = await admin.query<{ server_version: string }>("SHOW server_version");
  await admin.end();
  const dirty = git(["status", "--porcelain"]) === "" ? "" : "-dirty";
  return {
    cpu: cpus()[0]?.model ?? "unknown",
    cores: cpus().length,
    memoryGb: Math.round(totalmem() / 1024 ** 3),
    node: process.version,
    postgres: `PostgreSQL ${rows[0].server_version}`,
    commit: `${git(["rev-parse", "--short", "HEAD"])}${dirty}`,
    worlds: {
      pgboss: await packageVersion(join(ROOT, "packages", "world-pgboss", "package.json")),
      // `exports` hides its package.json: the entry is <package>/dist/index.js.
      postgres: await packageVersion(
        join(dirname(dirname(require.resolve("@workflow/world-postgres"))), "package.json"),
      ),
    },
    profile,
    rounds,
    command: `pnpm --filter @workflow-world-pgboss/bench exec tsx run.ts ${argv.join(" ")}`,
  };
}

function failedResult(scenario: string, world: WorldUnderTest, runs: number, error: string): ScenarioResult {
  return {
    scenario,
    world: world.name,
    complete: false,
    runs,
    completed: 0,
    wallMs: Number.NaN,
    latency: { n: 0, p50: Number.NaN, p95: Number.NaN, max: Number.NaN },
    cpuMs: Number.NaN,
    peakRssKb: Number.NaN,
    peakConnections: Number.NaN,
    pg: {
      xactCommit: Number.NaN,
      xactRollback: Number.NaN,
      tupInserted: Number.NaN,
      tupUpdated: Number.NaN,
      tupDeleted: Number.NaN,
      schemaBytes: {},
    },
    observerCommits: 0,
    clockOffsetMs: Number.NaN,
    failedStarts: 0,
    error,
  };
}

/** After Ctrl-C: the servers, then PostgreSQL, then exit with 130, each step even when the one before fails. */
async function stopEverythingAndExit(postgres: BenchPostgres): Promise<void> {
  try {
    await stopAllServers();
  } finally {
    try {
      await postgres.stop();
    } finally {
      process.exit(130);
    }
  }
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const { values } = parseArgs({
    args: argv,
    options: {
      profile: { type: "string", default: "quick" },
      worlds: { type: "string" },
      scenarios: { type: "string" },
    },
  });
  const profileName = pickList(values.profile, Object.keys(PROFILES), "profile")[0];
  const profile = PROFILES[profileName];
  const worldNames = pickList(
    values.worlds,
    WORLDS.map((w) => w.name),
    "world",
  );
  const worlds = WORLDS.filter((w) => worldNames.includes(w.name));
  const scenarios = pickList(values.scenarios, Object.keys(SCENARIOS), "scenario");

  log(`starting PostgreSQL (profile ${profileName}, ${profile.rounds} round(s))`);
  const postgres = await startBenchPostgres();
  let interrupted = false;
  process.once("SIGINT", () => {
    interrupted = true;
    log("interrupted: stopping servers and PostgreSQL");
    void stopEverythingAndExit(postgres);
  });

  try {
    const env = await describeEnv(postgres, profileName, profile.rounds, argv);
    const results: ScenarioResult[] = [];
    for (let round = 1; round <= profile.rounds; round++) {
      // Alternate the order each round, so neither world always runs on a warm machine.
      const ordered = round % 2 === 1 ? worlds : worlds.toReversed();
      for (const scenario of scenarios) {
        for (const world of ordered) {
          if (interrupted) return;
          const runs = profile.runs[scenario];
          log(`round ${round}/${profile.rounds}: ${scenario} on ${world.name} (${runs} runs)`);
          try {
            // oxlint-disable-next-line no-await-in-loop -- one scenario at a time: they share the machine they measure
            const result = await SCENARIOS[scenario]({ postgres, world }, { runs, timeoutMs: SCENARIO_TIMEOUT_MS });
            log(`  ${result.completed}/${result.runs} completed, p50 ${result.latency.p50.toFixed(0)} ms`);
            results.push(result);
          } catch (error) {
            const message = (error instanceof Error ? error.message : String(error)).split("\n")[0];
            log(`  failed: ${message}`);
            results.push(failedResult(scenario, world, runs, message));
          }
        }
      }
    }
    const stem = `${new Date().toISOString().slice(0, 10)}-${env.commit}-${profileName}`;
    const directory = join(BENCH_DIR, "results");
    await mkdir(directory, { recursive: true });
    await writeFile(join(directory, `${stem}.json`), `${JSON.stringify({ env, results }, null, 2)}\n`);
    await writeFile(join(directory, `${stem}.md`), renderReport(results, env));
    log(`report written to packages/bench/results/${stem}.md`);
  } finally {
    if (!interrupted) await postgres.stop();
  }
}

main().catch((error: unknown) => {
  log(error instanceof Error ? (error.stack ?? error.message) : String(error));
  process.exitCode = 1;
});
