import type { Job, JobAttempt, PgBoss } from "pg-boss";
import { retryOnConnectionLoss } from "../vendor/world-postgres/transport-errors.js";

/** `settled`: the handler already completed or moved the job itself (continuation, DLQ). */
export type JobOutcome = "complete" | "settled";

export interface DispatcherOptions<T> {
  boss: PgBoss;
  queue: string;
  /** Jobs this process runs at once. */
  concurrency: number;
  /** Fallback poll while nothing wakes the dispatcher. */
  pollIntervalMs: number;
  /** The queue's heartbeat: claims are refreshed every half of it, in one statement. */
  heartbeatSeconds: number;
  groupConcurrency?: number;
  /** Most jobs one fetch claims, so that processes sharing the queue share its backlog. */
  maxBatchSize?: number;
  /** Throwing fails the job, fenced by its claim; the signal ends when the claim does. */
  handle(job: Job<T>, signal: AbortSignal): Promise<JobOutcome>;
  /**
   * Fetch, heartbeat and settle errors; the dispatcher never throws them. A settle that lost its
   * connection is tried again for up to `heartbeatSeconds` before it is reported.
   */
  onError(error: unknown): void;
}

export interface Dispatcher {
  start(): void;
  /** Fetch as soon as possible; a burst of wakes costs one fetch. */
  wake(): void;
  /** A job becomes due at `dueAtMs` (host clock): fetch then rather than at the next poll. */
  wakeAt(dueAtMs: number): void;
  /** Stops fetching, waits for active jobs up to `timeoutMs`, then aborts them and returns. */
  stop(timeoutMs: number): Promise<void>;
  activeCount(): number;
}

const MAX_BACKOFF_MS = 5_000;
/** How long `stop()` waits for aborted handlers to return before giving up on them. */
const ABORT_GRACE_MS = 5_000;
/** A due time read on the host may come a little before the database's: look again shortly. */
const DUE_RETRY_MS = 25;
const DUE_RETRIES = 8;

interface ActiveJob {
  attempt: JobAttempt;
  controller: AbortController;
  done: Promise<void>;
}

function attemptKey(attempt: JobAttempt): string {
  return `${attempt.id}:${attempt.retryCount}`;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Resolves with `work` or after `ms`, whichever comes first, and leaves no timer behind. */
async function within(work: Promise<void>, ms: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  try {
    await Promise.race([work, new Promise<void>((resolve) => (timer = setTimeout(resolve, ms)))]);
  } finally {
    clearTimeout(timer);
  }
}

/** Due times ahead, earliest first; a bounded list, since the poll covers anything dropped. */
const MAX_DUE_TIMES = 1_000;

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * One fetch loop per queue and process, in place of pg-boss `work()` workers: a
 * single fetch at a time takes as many jobs as there are free slots, each job
 * runs on its own, and every settle is fenced by `{ id, retryCount }`.
 */
export function createDispatcher<T extends object>(options: DispatcherOptions<T>): Dispatcher {
  const { boss, queue, concurrency } = options;
  const active = new Map<string, ActiveJob>();
  /** Read by the fetch loop, flipped by start() and stop(). */
  const state = { running: false };
  let loop: Promise<void> | undefined;
  let heartbeat: NodeJS.Timeout | undefined;
  let heartbeatMs = Number.POSITIVE_INFINITY;
  let wakeRequested = false;
  let lastFetchFull = false;
  /** Due times announced by `wakeAt`, sorted, earliest first. */
  const dues: number[] = [];
  /** A due time just passed whose fetch came back empty: looked at again shortly. */
  let retryAt: number | undefined;
  let dueRetries = 0;
  let interrupt: (() => void) | undefined;
  /** Ends the settle retries of a stop() whose handlers outlived its timeout. */
  let settleRetries = new AbortController();

  /**
   * Runs a settle again while PostgreSQL is out of reach (a restart, a failover), so the job does
   * not wait for its claim to expire. Safe to repeat: every settle is fenced by its attempt, so a
   * try that committed before its reply was lost makes the next one a no-op. Bounded by the
   * heartbeat: by then the claim has lapsed and pg-boss retries the job anyway.
   */
  function settleSurvivingRestarts<R>(operation: () => Promise<R>): Promise<R> {
    return retryOnConnectionLoss(operation, {
      forMs: options.heartbeatSeconds * 1000,
      signal: settleRetries.signal,
      unref: true,
    });
  }

  function rouse(): void {
    const resume = interrupt;
    interrupt = undefined;
    resume?.();
  }

  /** Sleeps until `ms` elapse or something rouses the loop. */
  function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        interrupt = undefined;
        resolve();
      }, ms);
      interrupt = () => {
        clearTimeout(timer);
        resolve();
      };
    });
  }

  function nextDue(): number | undefined {
    const first = dues[0];
    if (first === undefined) return retryAt;
    return retryAt === undefined ? first : Math.min(first, retryAt);
  }

  function idleDelay(): number {
    const due = nextDue();
    if (due === undefined) return options.pollIntervalMs;
    return Math.max(0, Math.min(options.pollIntervalMs, due - Date.now()));
  }

  /** Drops the due times that have passed; true when one did. */
  function takeDue(): boolean {
    const now = Date.now();
    let taken = false;
    if (retryAt !== undefined && retryAt <= now) {
      retryAt = undefined;
      taken = true;
    }
    while (dues[0] !== undefined && dues[0] <= now) {
      dues.shift();
      taken = true;
      dueRetries = 0;
    }
    return taken;
  }

  /** Finished attempts waiting for the next grouped `complete`, and whether one is in flight. */
  let finished: { attempt: JobAttempt; done: () => void }[] = [];
  let completing = false;

  /**
   * One `complete` at a time, for every attempt that finished meanwhile: a lone job goes at once,
   * a burst costs one statement and one connection instead of one each.
   */
  async function completeFinished(): Promise<void> {
    if (completing) return;
    completing = true;
    while (finished.length > 0) {
      const batch = finished;
      finished = [];
      try {
        // oxlint-disable-next-line no-await-in-loop -- one complete at a time: the next batch gathers meanwhile
        await settleSurvivingRestarts(() =>
          boss.complete(
            queue,
            batch.map((entry) => entry.attempt),
          ),
        );
      } catch (error) {
        // The claims stay until they expire; pg-boss then retries the jobs.
        reportQuietly(error);
      } finally {
        for (const entry of batch) entry.done();
      }
    }
    completing = false;
  }

  /** A throwing error sink must not stall the grouped completes behind it. */
  function reportQuietly(error: unknown): void {
    try {
      options.onError(error);
    } catch {
      // Nothing left to tell: the claims expire and pg-boss retries the jobs.
    }
  }

  function complete(attempt: JobAttempt): Promise<void> {
    return new Promise<void>((done) => {
      finished.push({ attempt, done });
      void completeFinished();
    });
  }

  async function settle(job: Job<T>, claimed: ActiveJob): Promise<void> {
    let outcome: JobOutcome;
    try {
      outcome = await options.handle(job, claimed.controller.signal);
    } catch (error) {
      try {
        const message = errorMessage(error);
        await settleSurvivingRestarts(() => boss.fail(queue, claimed.attempt, { message }));
      } catch (failError) {
        // The claim stays until it expires; pg-boss then retries the job.
        options.onError(failError);
      }
      return;
    }
    if (outcome === "complete") await complete(claimed.attempt);
  }

  function launch(job: Job<T>): void {
    const controller = new AbortController();
    const entry: ActiveJob = {
      attempt: { id: job.id, retryCount: job.retryCount },
      controller,
      done: Promise.resolve(),
    };
    const expiry = setTimeout(
      () => controller.abort(new Error(`job ${job.id} expired after ${job.expireInSeconds}s`)),
      job.expireInSeconds * 1000,
    );
    // Only useful while the process runs: a handler stuck past stop() must not hold the exit.
    expiry.unref();
    // The job row carries its own heartbeat, copied at insert: a shorter one sets the pace.
    if (job.heartbeatSeconds) scheduleHeartbeat(job.heartbeatSeconds * 500);
    // Keyed by attempt: a retry of the same job may start while the lost attempt winds down.
    const key = attemptKey(entry.attempt);
    active.set(key, entry);
    entry.done = settle(job, entry).finally(() => {
      clearTimeout(expiry);
      active.delete(key);
      // A full fetch says more jobs may be waiting, and a finished grouped job may free the next
      // message of its group: the freed slot looks now rather than at the next poll.
      if (lastFetchFull || job.groupId) rouse();
    });
  }

  /** Refreshes the claims every `ms`, or keeps a faster pace already set. */
  function scheduleHeartbeat(ms: number): void {
    if (!state.running || (heartbeat !== undefined && heartbeatMs <= ms)) return;
    if (heartbeat) clearInterval(heartbeat);
    heartbeatMs = ms;
    heartbeat = setInterval(() => void refreshClaims(), ms);
  }

  async function refreshClaims(): Promise<void> {
    const held = [...active.values()].filter((a) => !a.controller.signal.aborted);
    if (held.length === 0) return;
    let settled: string[] | undefined;
    try {
      settled = (
        await boss.touch(
          queue,
          held.map((a) => a.attempt),
        )
      ).settled;
    } catch (error) {
      // A heartbeat that could not run says nothing about the claims.
      options.onError(error);
      return;
    }
    if (settled === undefined) return;
    const refreshed = new Set(settled);
    // `settled` names ids, not attempts: of two attempts of one job, only the newest can hold it.
    const newest = new Map<string, number>();
    for (const a of held) newest.set(a.attempt.id, Math.max(newest.get(a.attempt.id) ?? -1, a.attempt.retryCount));
    for (const a of held) {
      const lost = !refreshed.has(a.attempt.id) || newest.get(a.attempt.id) !== a.attempt.retryCount;
      if (lost && active.has(attemptKey(a.attempt))) {
        a.controller.abort(new Error(`job ${a.attempt.id} is no longer claimed by this process`));
      }
    }
  }

  async function run(): Promise<void> {
    let failures = 0;
    // oxlint-disable no-await-in-loop -- the fetch loop: each fetch, sleep and backoff waits for the previous one
    while (state.running) {
      const free = concurrency - active.size;
      if (free <= 0) {
        lastFetchFull = true;
        await sleep(options.pollIntervalMs);
        continue;
      }
      wakeRequested = false;
      const requested = Math.min(free, options.maxBatchSize ?? free);
      const dueWake = takeDue();
      let jobs: Job<T>[];
      try {
        jobs = await boss.fetch<T>(queue, {
          batchSize: requested,
          ...(options.groupConcurrency !== undefined && { groupConcurrency: options.groupConcurrency }),
        });
        failures = 0;
      } catch (error) {
        options.onError(error);
        failures++;
        await delay(Math.min(options.pollIntervalMs * 2 ** failures, MAX_BACKOFF_MS));
        continue;
      }
      // Claimed jobs run even when stop() came during the fetch: left alone, they would wait for expiry.
      for (const job of jobs) launch(job);
      lastFetchFull = jobs.length >= requested;
      if (dueWake) {
        if (jobs.length === 0 && dueRetries < DUE_RETRIES) {
          dueRetries++;
          retryAt = Date.now() + DUE_RETRY_MS;
        } else {
          dueRetries = 0;
        }
      }
      if (!state.running) break;
      // A short fetch that still got jobs may have had others given back (groupConcurrency):
      // look once more before sleeping; an empty fetch ends the burst.
      if (jobs.length > 0 || wakeRequested) continue;
      await sleep(idleDelay());
    }
    // oxlint-enable no-await-in-loop
  }

  return {
    start() {
      if (state.running) return;
      state.running = true;
      settleRetries = new AbortController();
      scheduleHeartbeat(options.heartbeatSeconds * 500);
      loop = run();
    },
    wake() {
      wakeRequested = true;
      rouse();
    },
    wakeAt(dueAtMs) {
      const at = dues.findIndex((due) => due > dueAtMs);
      if (at === -1) dues.push(dueAtMs);
      else dues.splice(at, 0, dueAtMs);
      if (dues.length > MAX_DUE_TIMES) dues.pop();
      // Only an earlier due time changes how long the loop sleeps.
      if (dues[0] === dueAtMs) rouse();
    },
    async stop(timeoutMs) {
      state.running = false;
      rouse();
      await loop;
      loop = undefined;
      const allDone = () => Promise.all([...active.values()].map((a) => a.done)).then(() => undefined);
      await within(allDone(), timeoutMs);
      if (active.size > 0) {
        settleRetries.abort();
        for (const a of active.values()) a.controller.abort(new Error("the dispatcher is stopping"));
        await within(allDone(), ABORT_GRACE_MS);
      }
      if (heartbeat) clearInterval(heartbeat);
      heartbeat = undefined;
      heartbeatMs = Number.POSITIVE_INFINITY;
    },
    activeCount: () => active.size,
  };
}
