import { NextResponse } from "next/server";
import { getRun } from "workflow/api";
import { isRunId } from "@/lib/validation";

/** The run's status, and its result once completed. */
export async function GET(_request: Request, context: { params: Promise<{ runId: string }> }) {
  const { runId } = await context.params;
  if (!isRunId(runId)) return NextResponse.json({ error: "Invalid run id" }, { status: 400 });

  const run = getRun<unknown>(runId);
  if (!(await run.exists)) return NextResponse.json({ error: "Run not found" }, { status: 404 });

  const status = await run.status;
  return NextResponse.json({
    runId,
    status,
    ...(status === "completed" ? { result: await run.returnValue } : {}),
  });
}
