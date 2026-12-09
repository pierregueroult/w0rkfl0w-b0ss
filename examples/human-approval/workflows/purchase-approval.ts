import { createHook } from "workflow";

export interface PurchaseRequest {
  requestId: string;
  customer: string;
  amount: number;
}

export interface Decision {
  approved: boolean;
  approver: string;
}

export interface RecordedDecision extends Decision {
  requestId: string;
  customer: string;
  amount: number;
  decidedAt: string;
}

/** The hook token of a request: the decision route resumes the hook by it. */
export function approvalToken(requestId: string): string {
  return `approval:${requestId}`;
}

/** Waits, without holding any process, for a person to approve or reject a purchase. */
export async function purchaseApproval(request: PurchaseRequest) {
  "use workflow";

  const hook = createHook<Decision>({ token: approvalToken(request.requestId) });
  // Registers the hook now; another run holding the token means a duplicate request.
  const conflict = await hook.getConflict();
  if (conflict) {
    return { requestId: request.requestId, status: "duplicate" as const, runId: conflict.runId };
  }

  await notifyApprovers(request);
  const decision = await hook;
  const recorded = await recordDecision(request, decision);
  return { status: "decided" as const, ...recorded };
}

async function notifyApprovers(_request: PurchaseRequest): Promise<void> {
  "use step";
  // A real app would send an e-mail or a chat message with a link to decide.
}

async function recordDecision(request: PurchaseRequest, decision: Decision): Promise<RecordedDecision> {
  "use step";
  // A real app would write the decision to its own tables here.
  return {
    requestId: request.requestId,
    customer: request.customer,
    amount: request.amount,
    approved: decision.approved,
    approver: decision.approver,
    decidedAt: new Date().toISOString(),
  };
}
