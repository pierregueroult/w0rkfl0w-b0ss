import { expect, test } from "vitest";
import {
  callerHeaders,
  continuationOf,
  deliveryHeaders,
  deserializeBody,
  type JobData,
  MAX_HANDOFFS,
  serializeBody,
} from "../src/queue/message.js";

function data(overrides: Partial<JobData> = {}): JobData {
  return {
    v: 1,
    queueName: "__wkf_workflow_demo",
    prefix: "__wkf_workflow_",
    messageId: "msg_01J0000000000000000000000",
    key: "key-1",
    body: "",
    deliveryOffset: 0,
    attemptOffset: 0,
    handsOff: false,
    createdAt: "2026-12-08T00:00:00.000Z",
    ...overrides,
  };
}

test("delivery-count is retryCount + 1 + deliveryOffset, attempt subtracts attemptOffset", () => {
  const headers = deliveryHeaders({
    retryCount: 2,
    data: data({ deliveryOffset: 4, attemptOffset: 3 }),
  });
  expect(headers.get("x-vqs-message-delivery-count")).toBe("7");
  expect(headers.get("x-vqs-message-attempt")).toBe("4");
  expect(headers.get("x-vqs-queue-name")).toBe("__wkf_workflow_demo");
  expect(headers.get("x-vqs-message-id")).toBe("msg_01J0000000000000000000000");
  expect(headers.get("x-vqs-message-created-at")).toBe("2026-12-08T00:00:00.000Z");
  expect(headers.get("content-type")).toBe("application/json");
});

test("a continuation after retries keeps counting deliveries", () => {
  const next = continuationOf({ retryCount: 2, data: data() }, 5);
  expect(next.deliveryOffset).toBe(3);
  expect(next.attemptOffset).toBe(0);
  expect(next.key).toBe("key-1");
  expect(deliveryHeaders({ retryCount: 0, data: next }).get("x-vqs-message-delivery-count")).toBe("4");
});

test("timeoutSeconds 0 hands off only for a single-orchestrator message", () => {
  expect(continuationOf({ retryCount: 0, data: data({ handsOff: true }) }, 0).attemptOffset).toBe(1);
  expect(continuationOf({ retryCount: 0, data: data({ handsOff: false }) }, 0).attemptOffset).toBe(0);
  expect(continuationOf({ retryCount: 0, data: data({ handsOff: true }) }, 1).attemptOffset).toBe(0);
});

test("handoffs count again past MAX_HANDOFFS", () => {
  expect(MAX_HANDOFFS).toBe(10_000);
  const capped = data({ handsOff: true, attemptOffset: MAX_HANDOFFS });
  expect(continuationOf({ retryCount: 0, data: capped }, 0).attemptOffset).toBe(MAX_HANDOFFS);
  const below = data({ handsOff: true, attemptOffset: MAX_HANDOFFS - 1 });
  expect(continuationOf({ retryCount: 0, data: below }, 0).attemptOffset).toBe(MAX_HANDOFFS);
});

test("caller headers never carry the auth or invocation headers, whatever the case", () => {
  expect(
    callerHeaders({
      "X-Workflow-Auth": "forged",
      "x-workflow-local-invocation-started-at": "1",
      "X-WORKFLOW-LOCAL-INVOCATION-STARTED-AT": "2",
      "x-trace": "kept",
    }),
  ).toEqual({ "x-trace": "kept" });
  expect(callerHeaders(undefined)).toBeUndefined();
});

test("caller headers cannot override the delivery headers", () => {
  const headers = deliveryHeaders({
    retryCount: 0,
    data: data({ headers: { "x-vqs-message-attempt": "99" } }),
  });
  expect(headers.get("x-vqs-message-attempt")).toBe("1");
});

test("Uint8Array survives the body round trip", () => {
  const value = { a: 1, bytes: new Uint8Array([0, 1, 254, 255]), nested: [new Uint8Array([7])] };
  expect(deserializeBody(serializeBody(value))).toEqual(value);
});

test("a delivery names its pg-boss job and retry count", () => {
  const headers = deliveryHeaders({ id: "job-1", name: "workflow_flows", retryCount: 2, data: data() });
  expect(headers.get("x-workflow-pgboss-queue")).toBe("workflow_flows");
  expect(headers.get("x-workflow-pgboss-job")).toBe("job-1");
  expect(headers.get("x-workflow-pgboss-retry")).toBe("2");
});

test("caller headers never carry the job headers", () => {
  expect(
    callerHeaders({
      "X-Workflow-PgBoss-Queue": "forged",
      "x-workflow-pgboss-job": "forged",
      "x-workflow-pgboss-retry": "0",
    }),
  ).toEqual({});
});
