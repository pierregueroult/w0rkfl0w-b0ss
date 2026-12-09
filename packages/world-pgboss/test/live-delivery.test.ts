import type { Pool } from "pg";
import { expect, test, vi } from "vitest";
import { deliveryToken, guardLiveDeliveries } from "../src/queue/live-delivery.js";

const JOB_ID = "0b7c3bd0-0000-4000-8000-000000000001";

/** A pool that is never reachable: any check that needs the database answers 503. */
const query = vi.fn<() => Promise<never>>(async () => Promise.reject(new Error("unreachable")));
const unreachable: Pick<Pool, "query"> = { query };

function delivery(): Request {
  return new Request("http://127.0.0.1/.well-known/workflow/v1/flow", {
    method: "POST",
    headers: {
      "x-workflow-pgboss-queue": "workflow_flows",
      "x-workflow-pgboss-job": JOB_ID,
      "x-workflow-pgboss-retry": "0",
      "x-vqs-message-id": "msg-1",
    },
    body: "{}",
  });
}

const served = async (): Promise<Response> => new Response("ok");

test("a delivery this process is making is served without a query", async () => {
  const delivering = new Set([deliveryToken("workflow_flows", JOB_ID, 0, "msg-1")]);
  const response = await guardLiveDeliveries(unreachable, "workflow_pgboss", served, delivering)(delivery());
  expect(response.status).toBe(200);
  expect(query).not.toHaveBeenCalled();
});

test("a delivery this process is not making is checked in the database", async () => {
  const delivering = new Set([deliveryToken("workflow_flows", JOB_ID, 1, "msg-1")]);
  const response = await guardLiveDeliveries(unreachable, "workflow_pgboss", served, delivering)(delivery());
  expect(response.status).toBe(503);
  expect(query).toHaveBeenCalledTimes(1);
});
