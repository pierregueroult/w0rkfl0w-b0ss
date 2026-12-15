import { hostname } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { experimental_lock } from "workflow";
import type { Order } from "./fulfill-order.js";

export interface StockHold {
  worker: string;
  /** Epoch milliseconds, read inside the step that runs under the lock. */
  start: number;
  end: number;
}

/** The shop keeps one stock of the item: every order queues for the same key. */
const STOCK_KEY = "stock";

/** Long enough that runs on two workers would overlap without the lock. */
const HOLD_MS = 1_500;

/** Holds the stock (a lock at concurrency 1), takes the items out of it, then gives it back. */
export async function reserveStock(order: Order) {
  "use workflow";

  const slot = await experimental_lock(STOCK_KEY, { concurrency: 1, lease: "5m" });
  try {
    const hold = await takeFromStock(order);
    return { orderId: order.orderId, quantity: order.quantity, fencingToken: slot.fencingToken, hold };
  } finally {
    await slot.release();
  }
}

async function takeFromStock(_order: Order): Promise<StockHold> {
  "use step";
  const start = Date.now();
  await delay(HOLD_MS);
  return { worker: hostname(), start, end: Date.now() };
}
