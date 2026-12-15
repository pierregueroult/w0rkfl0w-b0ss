import { NextResponse } from "next/server";
import { start } from "workflow/api";
import { boundedText, readJson } from "@/lib/validation";
import { purchaseApproval } from "@/workflows/purchase-approval";

const MAX_AMOUNT = 1_000_000;

/** Asks for an approval: starts a run that waits for the decision. */
export async function POST(request: Request) {
  const body = await readJson(request);
  const orderId = boundedText(body?.orderId, 200);
  const amount = body?.amount;
  if (!orderId || typeof amount !== "number" || !Number.isFinite(amount) || amount <= 0 || amount > MAX_AMOUNT) {
    return NextResponse.json(
      { error: 'Expected {"orderId": "<order id>", "amount": <positive number>}' },
      { status: 400 },
    );
  }
  const requestId = crypto.randomUUID();
  const run = await start(purchaseApproval, [{ requestId, orderId, amount }]);
  return NextResponse.json({ requestId, runId: run.runId }, { status: 201 });
}
