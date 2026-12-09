import { NextResponse } from "next/server";
import { resumeHook } from "workflow/api";
import { HookNotFoundError } from "workflow/errors";
import { isApprover } from "@/lib/approver-auth";
import { boundedText, isRequestId, readJson } from "@/lib/validation";
import { approvalToken, type Decision } from "@/workflows/purchase-approval";

/** Approves or rejects a request. Only a caller holding APPROVER_TOKEN may decide. */
export async function POST(request: Request, context: { params: Promise<{ requestId: string }> }) {
  if (!isApprover(request)) {
    return NextResponse.json({ error: "Approver token missing or wrong" }, { status: 401 });
  }
  const { requestId } = await context.params;
  if (!isRequestId(requestId)) {
    return NextResponse.json({ error: "Invalid request id" }, { status: 400 });
  }
  const body = await readJson(request);
  if (typeof body?.approved !== "boolean") {
    return NextResponse.json({ error: 'Expected {"approved": true|false, "approver"?: "<name>"}' }, { status: 400 });
  }
  const decision: Decision = {
    approved: body.approved,
    approver: boundedText(body.approver, 100) ?? "approver",
  };
  try {
    const hook = await resumeHook<Decision>(approvalToken(requestId), decision);
    return NextResponse.json({ requestId, runId: hook.runId });
  } catch (error) {
    if (HookNotFoundError.is(error)) {
      return NextResponse.json({ error: "No pending approval for this request" }, { status: 404 });
    }
    throw error;
  }
}
