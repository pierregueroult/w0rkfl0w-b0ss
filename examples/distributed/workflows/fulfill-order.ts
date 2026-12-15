import { hostname } from "node:os";
import { setTimeout as delay } from "node:timers/promises";

export interface Order {
  orderId: string;
  item: string;
  quantity: number;
}

export interface StepTrace {
  step: string;
  worker: string;
}

/** Long enough (about 4 s per step) to kill the worker that holds the run. */
const STEP_WORK_MS = 4_000;

/** Four slow steps: each records the worker that ran it, so a failover shows in the result. */
export async function fulfillOrder(order: Order) {
  "use workflow";

  const trace: StepTrace[] = [];
  trace.push(await checkStock(order));
  trace.push(await reserveItems(order));
  trace.push(await chargePayment(order));
  trace.push(await sendConfirmation(order));
  return { orderId: order.orderId, item: order.item, quantity: order.quantity, trace };
}

async function work(step: string): Promise<StepTrace> {
  await delay(STEP_WORK_MS);
  return { step, worker: hostname() };
}

async function checkStock(_order: Order): Promise<StepTrace> {
  "use step";
  return work("checkStock");
}

async function reserveItems(_order: Order): Promise<StepTrace> {
  "use step";
  return work("reserveItems");
}

async function chargePayment(_order: Order): Promise<StepTrace> {
  "use step";
  return work("chargePayment");
}

async function sendConfirmation(_order: Order): Promise<StepTrace> {
  "use step";
  return work("sendConfirmation");
}
