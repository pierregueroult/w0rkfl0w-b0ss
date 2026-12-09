import { defineEventHandler, HTTPError } from "nitro/h3";
import { start } from "workflow/api";
import { onboardCustomer } from "../../workflows/onboard-customer";

const MAX_NAME_LENGTH = 200;

export default defineEventHandler(async (event) => {
  const body: { name?: unknown } | undefined = await event.req.json().catch(() => undefined);
  const name = body?.name;
  if (typeof name !== "string" || name.trim() === "" || name.length > MAX_NAME_LENGTH) {
    throw new HTTPError({ status: 400, message: 'Expected a JSON body {"name": "<customer name>"}' });
  }
  const run = await start(onboardCustomer, [name.trim()]);
  return { runId: run.runId };
});
