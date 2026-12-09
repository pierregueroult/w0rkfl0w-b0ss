import { NextResponse } from "next/server";
import { getHookByToken } from "workflow/api";
import { HookNotFoundError } from "workflow/errors";
import { isApprover } from "@/lib/approver-auth";
import { isRequestId } from "@/lib/validation";
import { approvalToken } from "@/workflows/purchase-approval";

/** Whether the request still waits for a decision. Approvers only. */
export async function GET(request: Request, context: { params: Promise<{ requestId: string }> }) {
  if (!isApprover(request)) {
    return NextResponse.json({ error: "Approver token missing or wrong" }, { status: 401 });
  }
  const { requestId } = await context.params;
  if (!isRequestId(requestId)) {
    return NextResponse.json({ error: "Invalid request id" }, { status: 400 });
  }
  try {
    const hook = await getHookByToken(approvalToken(requestId));
    return NextResponse.json({ requestId, pending: true, runId: hook.runId });
  } catch (error) {
    if (HookNotFoundError.is(error)) return NextResponse.json({ requestId, pending: false });
    throw error;
  }
}
