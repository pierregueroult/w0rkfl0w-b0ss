import { defineEventHandler, getRouterParam, HTTPError } from "nitro/h3";
import { getRun } from "workflow/api";

const RUN_ID = /^wrun_[0-9A-Za-z]{1,64}$/;

export default defineEventHandler(async (event) => {
  const runId = getRouterParam(event, "id") ?? "";
  if (!RUN_ID.test(runId)) throw new HTTPError({ status: 400, message: "Invalid run id" });

  const run = getRun<unknown>(runId);
  if (!(await run.exists)) throw new HTTPError({ status: 404, message: "Run not found" });

  const status = await run.status;
  return {
    runId,
    status,
    ...(status === "completed" ? { result: await run.returnValue } : {}),
  };
});
