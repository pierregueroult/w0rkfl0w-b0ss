import { defineEventHandler, HTTPError } from "nitro/h3";
import { start } from "workflow/api";
import { placeOrder } from "../../workflows/place-order";

const MAX_ORDER_ID_LENGTH = 200;

export default defineEventHandler(async (event) => {
  const body: { orderId?: unknown } | undefined = await event.req.json().catch(() => undefined);
  const orderId = body?.orderId;
  if (typeof orderId !== "string" || orderId.trim() === "" || orderId.length > MAX_ORDER_ID_LENGTH) {
    throw new HTTPError({ status: 400, message: 'Expected a JSON body {"orderId": "<order id>"}' });
  }
  const run = await start(placeOrder, [orderId.trim()]);
  return { runId: run.runId };
});
