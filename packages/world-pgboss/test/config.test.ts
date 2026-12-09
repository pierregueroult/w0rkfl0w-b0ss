import { afterAll, beforeAll, describe, expect, test } from "vitest";
import type { PgBoss } from "pg-boss";
import { ConfigError, resolveConfig } from "../src/config.js";
import { deadLetterQueueName, flowQueueName, purgeQueueName } from "../src/queue/names.js";
import { startBoss, startPostgres, type RunningPostgres } from "./support/postgres.js";

const URL = "postgres://user:secret@localhost:5432/app";
const PG_BOSS_NAME = /^[\w.\-/]+$/;

function configErrorOf(fn: () => unknown): ConfigError {
  try {
    fn();
  } catch (error) {
    if (error instanceof ConfigError) return error;
    throw error;
  }
  throw new Error("expected a ConfigError");
}

describe("resolveConfig", () => {
  test("defaults", () => {
    expect(resolveConfig({ DATABASE_URL: URL })).toEqual({
      connectionString: URL,
      schema: "workflow_pgboss",
      jobPrefix: "workflow_",
      deploymentId: undefined,
      mode: "all-in-one",
      concurrency: 50,
      heartbeatSeconds: 30,
      expireInSeconds: 3600,
      monitorIntervalSeconds: 10,
      useListenNotify: true,
      maxPoolSize: 10,
      port: 3000,
      queueAuthKey: undefined,
      recoveryIntervalSeconds: 60,
    });
  });

  test("WORKFLOW_PGBOSS_DATABASE_URL wins over DATABASE_URL", () => {
    const own = "postgres://own@localhost/own";
    expect(resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_DATABASE_URL: own }).connectionString).toBe(own);
  });

  test("refuses a missing connection string", () => {
    expect(configErrorOf(() => resolveConfig({})).variable).toBe("WORKFLOW_PGBOSS_DATABASE_URL");
  });

  test("reads every variable", () => {
    const config = resolveConfig({
      DATABASE_URL: URL,
      WORKFLOW_PGBOSS_SCHEMA: "jobs",
      WORKFLOW_PGBOSS_JOB_PREFIX: "app_",
      WORKFLOW_PGBOSS_DEPLOYMENT_ID: "v1@main",
      WORKFLOW_PGBOSS_MODE: "worker",
      WORKFLOW_PGBOSS_CONCURRENCY: "7",
      WORKFLOW_PGBOSS_HEARTBEAT_SECONDS: "15",
      WORKFLOW_PGBOSS_EXPIRE_SECONDS: "600",
      WORKFLOW_PGBOSS_MONITOR_SECONDS: "5",
      WORKFLOW_PGBOSS_LISTEN_NOTIFY: "0",
      WORKFLOW_PGBOSS_MAX_POOL_SIZE: "4",
      PORT: "8080",
      WORKFLOW_PGBOSS_RECOVERY_SECONDS: "30",
    });
    expect(config).toMatchObject({
      schema: "jobs",
      jobPrefix: "app_",
      deploymentId: "v1@main",
      mode: "worker",
      concurrency: 7,
      heartbeatSeconds: 15,
      expireInSeconds: 600,
      monitorIntervalSeconds: 5,
      useListenNotify: false,
      maxPoolSize: 4,
      port: 8080,
      recoveryIntervalSeconds: 30,
    });
  });

  test("overrides win over the environment", () => {
    expect(resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_MODE: "worker" }, { mode: "producer" }).mode).toBe(
      "producer",
    );
  });

  test("refuses a pool budget under 4 connections", () => {
    expect(configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_MAX_POOL_SIZE: "3" })).variable).toBe(
      "WORKFLOW_PGBOSS_MAX_POOL_SIZE",
    );
  });

  test("refuses the pgboss schema", () => {
    const error = configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_SCHEMA: "pgboss" }));
    expect(error.variable).toBe("WORKFLOW_PGBOSS_SCHEMA");
    expect(error.message).toContain("WORKFLOW_PGBOSS_SCHEMA");
  });

  test("refuses a schema that is not a bare identifier", () => {
    expect(configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_SCHEMA: 'a"; drop' })).variable).toBe(
      "WORKFLOW_PGBOSS_SCHEMA",
    );
  });

  test("refuses a heartbeat under 10 s and an expiry over 14 days", () => {
    expect(
      configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_HEARTBEAT_SECONDS: "9" })).variable,
    ).toBe("WORKFLOW_PGBOSS_HEARTBEAT_SECONDS");
    expect(
      configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_EXPIRE_SECONDS: "1209601" })).variable,
    ).toBe("WORKFLOW_PGBOSS_EXPIRE_SECONDS");
  });

  test("refuses a number that is not a positive integer", () => {
    expect(configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_CONCURRENCY: "5x" })).variable).toBe(
      "WORKFLOW_PGBOSS_CONCURRENCY",
    );
  });

  test("refuses an unknown mode", () => {
    expect(configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_MODE: "both" })).variable).toBe(
      "WORKFLOW_PGBOSS_MODE",
    );
  });

  test("refuses an invalid deploymentId", () => {
    for (const id of ["postgres", "a b", "a/b"]) {
      expect(
        configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_DEPLOYMENT_ID: id })).variable,
      ).toBe("WORKFLOW_PGBOSS_DEPLOYMENT_ID");
    }
  });

  test("refuses a job prefix pg-boss cannot name a queue with", () => {
    expect(configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_JOB_PREFIX: "a b" })).variable).toBe(
      "WORKFLOW_PGBOSS_JOB_PREFIX",
    );
  });

  test("reads a well-formed WORKFLOW_PGBOSS_QUEUE_AUTH_KEY", () => {
    const key = "k".repeat(43);
    expect(resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_QUEUE_AUTH_KEY: key }).queueAuthKey).toBe(key);
  });

  test("refuses a malformed WORKFLOW_PGBOSS_QUEUE_AUTH_KEY without repeating it", () => {
    const error = configErrorOf(() =>
      resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_QUEUE_AUTH_KEY: "leaked-but-short" }),
    );
    expect(error.variable).toBe("WORKFLOW_PGBOSS_QUEUE_AUTH_KEY");
    expect(error.message).not.toContain("leaked-but-short");
  });

  test("the error never prints the connection string", () => {
    const error = configErrorOf(() => resolveConfig({ DATABASE_URL: URL, WORKFLOW_PGBOSS_MODE: "both" }));
    expect(error.message).not.toContain("secret");
  });
});

describe("queue names", () => {
  let pg: RunningPostgres;
  let boss: PgBoss;

  beforeAll(async () => {
    pg = await startPostgres();
    boss = await startBoss(pg.url);
  });

  afterAll(async () => {
    await boss?.stop({ graceful: false });
    await pg?.stop();
  });

  test("names the unpinned, dead-letter and purge queues", () => {
    expect(flowQueueName("workflow_")).toBe("workflow_flows");
    expect(deadLetterQueueName("workflow_flows")).toBe("workflow_flows_dlq");
    expect(purgeQueueName("workflow_")).toBe("workflow_purge");
  });

  test("a deploymentId with @ yields a queue name pg-boss accepts", async () => {
    const name = flowQueueName("workflow_", "v1.2-rc_3@main");
    expect(name).toBe("workflow_v1.2-rc_3/main_flows");
    expect(name).toMatch(PG_BOSS_NAME);
    await boss.createQueue(name);
    await boss.createQueue(deadLetterQueueName(name));
    expect(await boss.getQueue(name)).toMatchObject({ name });
  });

  test("two deploymentIds never share a queue name", () => {
    const ids = ["a@b", "a_b", "a.b", "a-b", "ab"];
    const names = new Set(ids.map((id) => flowQueueName("workflow_", id)));
    expect(names.size).toBe(ids.length);
    expect(names.has(flowQueueName("workflow_"))).toBe(false);
  });
});
