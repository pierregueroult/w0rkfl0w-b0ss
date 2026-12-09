import { type ChildProcess, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";
import type { WorldUnderTest } from "./worlds.js";

const require = createRequire(import.meta.url);
const START_TIMEOUT_MS = 60_000;
const STOP_TIMEOUT_MS = 10_000;
const OUTPUT_TAIL_BYTES = 16_384;

/** The world-testing app: the same workflows and HTTP API whatever the world. */
const SERVER_PATH = join(dirname(require.resolve("@workflow/world-testing")), "server.mjs");

export interface BenchServer {
  pid: number;
  port: number;
  /** Starts `workflow` of `file` with `args`; returns the run id. */
  invoke(file: string, workflow: string, args: unknown[], signal?: AbortSignal): Promise<string>;
  resumeHook(token: string, payload: unknown, signal?: AbortSignal): Promise<void>;
  /** The last output lines, for a failure report. */
  output(): string;
  stop(): Promise<void>;
  /** SIGKILL: the process dies mid-work, as in a crash, and its jobs stay claimed. */
  kill(): Promise<void>;
}

/** Every server started and not yet stopped, so an interrupted run can stop them all. */
const liveServers = new Map<ChildProcess, () => Promise<void>>();

export async function stopAllServers(): Promise<void> {
  await Promise.all(Array.from(liveServers.values(), (stop) => stop()));
}

function exited(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve) => child.once("exit", () => resolve()));
}

/** The port of the first complete `listening` line of the control channel, if any. */
export function listeningPort(buffered: string): number | undefined {
  const complete = buffered.slice(0, buffered.lastIndexOf("\n") + 1);
  const line = complete.split("\n").find((l) => l.includes('"listening"'));
  return line ? portOfListeningLine(line) : undefined;
}

function portOfListeningLine(line: string): number {
  const message: unknown = JSON.parse(line);
  const info = typeof message === "object" && message !== null && "info" in message ? message.info : undefined;
  const port = typeof info === "object" && info !== null && "port" in info ? info.port : undefined;
  if (typeof port !== "number") throw new Error(`no port in the listening line: ${line}`);
  return port;
}

async function readListeningPort(control: Readable, child: ChildProcess, output: () => string): Promise<number> {
  let buffered = "";
  return new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => fail(new Error("the server did not start in time")), START_TIMEOUT_MS);
    function fail(error: Error): void {
      clearTimeout(timer);
      reject(new Error(`${error.message}\n${output()}`));
    }
    control.on("data", (chunk: Buffer) => {
      buffered += chunk.toString();
      const port = listeningPort(buffered);
      if (port === undefined) return;
      clearTimeout(timer);
      resolve(port);
    });
    child.once("exit", (code) => fail(new Error(`the server exited with code ${code}`)));
  });
}

/** Starts the world-testing app on `world`, bound to the database at `url`. */
export async function spawnServer(
  world: WorldUnderTest,
  url: string,
  env: Record<string, string> = {},
): Promise<BenchServer> {
  const dataDir = await mkdtemp(join(tmpdir(), "bench-server-"));
  const child = spawn(process.execPath, [SERVER_PATH], {
    stdio: ["ignore", "pipe", "pipe", "pipe"],
    env: {
      ...process.env,
      PORT: "0",
      ...world.env(url),
      ...env,
      WORKFLOW_TARGET_WORLD: world.entry,
      CONTROL_FD: "3",
      WORKFLOW_LOCAL_DATA_DIR: dataDir,
    },
  });
  let tail = "";
  const keep = (chunk: Buffer) => {
    tail = (tail + chunk.toString()).slice(-OUTPUT_TAIL_BYTES);
  };
  child.stdout?.on("data", keep);
  child.stderr?.on("data", keep);
  const output = () => tail;
  liveServers.set(child, stop);

  async function stop(): Promise<void> {
    liveServers.delete(child);
    child.kill("SIGTERM");
    const timer = setTimeout(() => child.kill("SIGKILL"), STOP_TIMEOUT_MS);
    await exited(child);
    clearTimeout(timer);
    await rm(dataDir, { recursive: true, force: true });
  }

  let port: number;
  let pid: number;
  try {
    const control = child.stdio[3];
    if (!(control instanceof Readable)) throw new Error("the control channel is not readable");
    port = await readListeningPort(control, child, output);
    if (child.pid === undefined) throw new Error("the server has no pid");
    pid = child.pid;
  } catch (error) {
    await stop();
    throw error;
  }
  const base = `http://127.0.0.1:${port}`;

  return {
    pid,
    port,
    async invoke(file, workflow, args, signal) {
      const response = await fetch(`${base}/invoke`, {
        method: "POST",
        signal,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ file, workflow, args }),
      });
      if (!response.ok) throw new Error(`invoke ${workflow}: HTTP ${response.status}`);
      const body: unknown = await response.json();
      if (typeof body !== "object" || body === null || !("runId" in body) || typeof body.runId !== "string") {
        throw new Error(`invoke ${workflow}: no run id in the response`);
      }
      return body.runId;
    },
    async resumeHook(token, payload, signal) {
      const response = await fetch(`${base}/hooks/${encodeURIComponent(token)}`, {
        method: "POST",
        signal,
        headers: { "content-type": "application/json" },
        body: JSON.stringify(payload),
      });
      if (!response.ok) throw new Error(`resume hook: HTTP ${response.status}`);
    },
    output,
    stop,
    async kill() {
      child.kill("SIGKILL");
      await exited(child);
      await stop();
    },
  };
}
