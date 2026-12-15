import { hostname } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { experimental_lock } from "workflow";
import type { Stay } from "./prepare-stay.js";

export interface SuiteHold {
  worker: string;
  /** Epoch milliseconds, read inside the step that runs under the lock. */
  start: number;
  end: number;
}

/** The hotel has one suite: every booking queues for the same key. */
const SUITE_KEY = "suite";

/** Long enough that runs on two workers would overlap without the lock. */
const HOLD_MS = 1_500;

/** Holds the suite (a lock at concurrency 1), prepares it, then gives it back. */
export async function bookSuite(stay: Stay) {
  "use workflow";

  const slot = await experimental_lock(SUITE_KEY, { concurrency: 1, lease: "5m" });
  try {
    const hold = await prepareSuite(stay);
    return { customer: stay.customer, nights: stay.nights, fencingToken: slot.fencingToken, hold };
  } finally {
    await slot.release();
  }
}

async function prepareSuite(_stay: Stay): Promise<SuiteHold> {
  "use step";
  const start = Date.now();
  await delay(HOLD_MS);
  return { worker: hostname(), start, end: Date.now() };
}
