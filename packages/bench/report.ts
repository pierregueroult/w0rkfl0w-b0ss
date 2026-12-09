import type { ScenarioResult } from "./scenarios.js";

export interface BenchEnv {
  cpu: string;
  cores: number;
  memoryGb: number;
  node: string;
  postgres: string;
  commit: string;
  /** World name to the package and version measured. */
  worlds: Record<string, string>;
  profile: string;
  rounds: number;
  command: string;
}

interface Column {
  title: string;
  value: (r: ScenarioResult) => number | undefined;
  digits?: number;
}

const COLUMNS: Column[] = [
  { title: "p50 ms", value: (r) => (r.latency.n > 0 ? r.latency.p50 : undefined) },
  { title: "p95 ms", value: (r) => (r.latency.n > 0 ? r.latency.p95 : undefined) },
  { title: "end-to-end p50 ms", value: (r) => r.extra?.endToEndP50Ms },
  { title: "runs/s", value: (r) => r.extra?.runsPerSecond, digits: 1 },
  { title: "transactions/s", value: (r) => r.extra?.xactPerSecond, digits: 1 },
  { title: "server CPU ms", value: (r) => r.cpuMs },
  { title: "RSS max MB", value: (r) => r.peakRssKb / 1024 },
  { title: "connections max", value: (r) => r.peakConnections },
  { title: "transactions", value: (r) => r.pg.xactCommit },
  { title: "rows written", value: (r) => r.pg.tupInserted + r.pg.tupUpdated + r.pg.tupDeleted },
  {
    title: "growth KB",
    value: (r) => {
      const sizes = Object.values(r.pg.schemaBytes);
      return sizes.length === 0 ? undefined : sizes.reduce((a, b) => a + b, 0) / 1024;
    },
  },
  { title: "suspended", value: (r) => r.extra?.suspended },
];

function median(sorted: number[]): number {
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

/** `median (min-max)` over the rounds, the value alone when they agree, `-` when there is none. */
function cell(values: (number | undefined)[], digits = 0): string {
  const known = values.filter((v): v is number => v !== undefined && Number.isFinite(v)).toSorted((a, b) => a - b);
  if (known.length === 0) return "-";
  const format = (v: number) => v.toFixed(digits);
  const [low, high] = [format(known[0]), format(known[known.length - 1])];
  return low === high ? format(median(known)) : `${format(median(known))} (${low}-${high})`;
}

function groupBy<T>(items: T[], key: (item: T) => string): Map<string, T[]> {
  const groups = new Map<string, T[]>();
  for (const item of items) groups.set(key(item), [...(groups.get(key(item)) ?? []), item]);
  return groups;
}

function scenarioTable(results: ScenarioResult[]): string[] {
  const visible = COLUMNS.filter((c) => results.some((r) => c.value(r) !== undefined));
  const lines = [
    `| world | ${visible.map((c) => c.title).join(" | ")} |`,
    `|---|${visible.map(() => "---").join("|")}|`,
  ];
  for (const [world, rounds] of groupBy(results, (r) => r.world)) {
    // An incomplete round measured only the runs that finished: it is listed below, never averaged in.
    const complete = rounds.filter((r) => r.complete);
    lines.push(`| ${world} | ${visible.map((c) => cell(complete.map(c.value), c.digits)).join(" | ")} |`);
  }
  return lines;
}

function incompleteLines(results: ScenarioResult[]): string[] {
  const lines: string[] = [];
  for (const rounds of groupBy(results, (r) => `${r.scenario}\u0000${r.world}`).values()) {
    rounds.forEach((r, i) => {
      if (!r.complete) {
        const cause = r.error ? ` (${r.error})` : "";
        lines.push(
          `- incomplete: ${r.scenario} on ${r.world}, round ${i + 1}: ${r.completed}/${r.runs} runs completed${cause}`,
        );
      }
    });
  }
  return lines.length > 0 ? lines : ["No incomplete scenario."];
}

/** The Markdown report of a bench run: environment, one table per scenario, incomplete runs, how to reproduce. */
export function renderReport(results: ScenarioResult[], env: BenchEnv): string {
  const lines = [
    `# Benchmark: ${env.profile} profile, ${env.rounds} round(s) per world`,
    "",
    "## Environment",
    "",
    `- Machine: ${env.cpu}, ${env.cores} cores, ${env.memoryGb} GB`,
    `- Node ${env.node}, ${env.postgres}`,
    `- Commit ${env.commit}`,
    ...Object.entries(env.worlds).map(([name, version]) => `- World \`${name}\`: ${version}`),
    "",
    "Each cell is the median of the complete rounds, with the range (min-max) when they differ.",
    "",
    "- Latencies run from `created_at` (database clock) to `completed_at` (server clock), corrected for the",
    "  offset between the two clocks. hook-resume starts at the resume call; timer-resume is the wake-up delay",
    "  (the step after the sleep starts, minus the wait's `resume_at` read while the run sleeps), with the",
    "  end-to-end time minus the sleep beside it.",
    "- idle-cost: one started server and no run; transactions/s counts the database commits of the idle",
    "  window only, start and stop left out.",
    "- fan-out: runs of `parallelStepsWorkflow` (parallel steps in one run), started at most 20 at a time.",
    "- server CPU ms covers the application servers only, not PostgreSQL.",
    "- Transactions and rows written run from before the servers start to after they exit, start and stop",
    "  included; the harness polling is taken out, a few constant sampling commits remain. A PostgreSQL",
    "  restart resets them, so postgres-restart reports none.",
  ];
  for (const [scenario, rows] of groupBy(results, (r) => r.scenario)) {
    lines.push("", `## ${scenario}`, "", ...scenarioTable(rows));
  }
  lines.push("", "## Incomplete scenarios", "", ...incompleteLines(results));
  lines.push("", "## Reproduce", "", "```sh", "pnpm install && pnpm build", env.command, "```", "");
  return lines.join("\n");
}
