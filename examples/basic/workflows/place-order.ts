import { sleep } from "workflow";

export interface PlacedOrder {
  orderId: string;
  paymentId: string;
}

/** Three steps and a durable pause: the run survives a restart at any point. */
export async function placeOrder(orderId: string) {
  "use workflow";

  const order = await chargePayment(orderId);
  await reserveItems(order);
  await sleep("3s");
  const sentAt = await sendReceipt(order);

  return { orderId: order.orderId, paymentId: order.paymentId, receiptSentAt: sentAt };
}

async function chargePayment(orderId: string): Promise<PlacedOrder> {
  "use step";
  return { orderId, paymentId: crypto.randomUUID() };
}

async function reserveItems(_order: PlacedOrder): Promise<void> {
  "use step";
  // A real app would take the items out of its stock here. A thrown error is retried.
}

async function sendReceipt(_order: PlacedOrder): Promise<string> {
  "use step";
  return new Date().toISOString();
}
