import { hostname } from "node:os";
import { setTimeout as delay } from "node:timers/promises";

export interface Stay {
  customer: string;
  nights: number;
}

export interface StepTrace {
  step: string;
  worker: string;
}

/** Long enough (about 4 s per step) to kill the worker that holds the run. */
const STEP_WORK_MS = 4_000;

/** Four slow steps: each records the worker that ran it, so a failover shows in the result. */
export async function prepareStay(stay: Stay) {
  "use workflow";

  const trace: StepTrace[] = [];
  trace.push(await checkAvailability(stay));
  trace.push(await reserveRoom(stay));
  trace.push(await chargeDeposit(stay));
  trace.push(await sendConfirmation(stay));
  return { customer: stay.customer, nights: stay.nights, trace };
}

async function work(step: string): Promise<StepTrace> {
  await delay(STEP_WORK_MS);
  return { step, worker: hostname() };
}

async function checkAvailability(_stay: Stay): Promise<StepTrace> {
  "use step";
  return work("checkAvailability");
}

async function reserveRoom(_stay: Stay): Promise<StepTrace> {
  "use step";
  return work("reserveRoom");
}

async function chargeDeposit(_stay: Stay): Promise<StepTrace> {
  "use step";
  return work("chargeDeposit");
}

async function sendConfirmation(_stay: Stay): Promise<StepTrace> {
  "use step";
  return work("sendConfirmation");
}
