# Architecture

## Components

```
Application (use workflow / use step)
        |
  createWorld()  (packages/world-pgboss/src/world.ts)
   |-- storage   copy of @workflow/world-postgres 5.7.0 (events, runs, steps, hooks, snapshots)
   |-- streamer  copy of the same (stream chunks in a table, NOTIFY as a signal)
   |-- queue     pg-boss: send, fetch, retry, deduplicate, dead-letter
   |-- delivery  HTTP POST to the app's own route on 127.0.0.1
   |-- recovery  periodic sweep of runs left without a job
   |-- auth key  queue key stored in PostgreSQL
        |
   PostgreSQL: schema "workflow" (storage), schema WORKFLOW_PGBOSS_SCHEMA (pg-boss + key)
```

The storage and the streamer are copied files under `packages/world-pgboss/src/vendor/world-postgres/`. Their differences from upstream are listed in [upstream-divergences.md](upstream-divergences.md). Everything else is this package's own code.

## PostgreSQL objects

| Schema                                               | Content                                                                                                                |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `workflow`                                           | storage tables (events, runs, steps, hooks, streams). The name is fixed by the copied storage and is not configurable. |
| `workflow_drizzle`                                   | the storage migrations table (`workflow_migrations`).                                                                  |
| `WORKFLOW_PGBOSS_SCHEMA` (default `workflow_pgboss`) | the pg-boss tables, and `queue_auth_key` (one row, the queue key).                                                     |

The schema name `pgboss` is refused: an upstream migration would drop it (see upstream-divergences.md).

## Queues

pg-boss queues are created at startup, before any send. All are named from `WORKFLOW_PGBOSS_JOB_PREFIX` (default `workflow_`):

| Queue             | Name                                                                                                                       | Role                                                                                  |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| flow queue        | `<prefix>flows`, or `<prefix><deploymentId>_flows` when `WORKFLOW_PGBOSS_DEPLOYMENT_ID` is set (`@` in the id becomes `/`) | every workflow and step message                                                       |
| dead-letter queue | `<flow queue>_dlq`                                                                                                         | messages that failed for good                                                         |
| purge queue       | the SDK's purge task name for the prefix                                                                                   | purge backstop jobs, sent in the transaction that writes a run's terminal event       |
| retention queue   | `<base prefix>retention_sweep`, without the deployment id; created only when retention is set                              | retention sweep ticks, from a pg-boss schedule every 5 minutes; `exclusive`, no retry |

The flow queue uses the pg-boss `exclusive` policy, which allows one live job per key. The key is the message's `idempotencyKey`, or its `messageId` when none is given, so a second send with a live key returns `messageId: null` and creates nothing.

Flow queue settings (`packages/world-pgboss/src/queue/queue.ts`): `retryLimit` 73, `retryDelay` 1 s, exponential backoff, `retryDelayMax` 300 s, `heartbeatSeconds` and `expireInSeconds` from the configuration, and a notify flag from `WORKFLOW_PGBOSS_LISTEN_NOTIFY`.

Messages of a run that uses the single-orchestrator protocol (spec 9 and later) carry `group_id = runId`, and the dispatcher fetches with `groupConcurrency: 1`: at most one orchestrator message of a run is delivered at a time. Other messages carry no group.

## Message flow

1. The SDK calls `world.queue()` or `world.queueBatch()`. The World makes sure pg-boss is started, the schema is ready and the queues exist, then sends the job. `queueBatch` sends all jobs in one transaction.
2. A consuming process (`all-in-one` or `worker`) runs one dispatcher on the flow queue. It fetches up to 5 jobs per call, never more than `WORKFLOW_PGBOSS_CONCURRENCY` at once, and refreshes the heartbeat of every held job in one statement every half of `heartbeatSeconds`.
3. The dispatcher is woken by `LISTEN/NOTIFY` (when enabled), by a send from the same process (including a timer for a delayed message), and by a poll every 500 ms as a fallback.
4. For each job, the World POSTs the message to `http://127.0.0.1:$PORT/.well-known/workflow/v1/flow` with the queue key in `x-workflow-auth`, plus the headers `x-workflow-pgboss-queue`, `x-workflow-pgboss-job` and `x-workflow-pgboss-retry`. If the app registered an in-process handler for the prefix (`registerHandler`), that handler is called instead of HTTP. If it registered a route (`registerRoute`), that route is used.
5. The receiving route (`createQueueHandler`) checks that the headers name a job that is `active` at that retry count with that message id, unless the job is one this process is delivering itself. Otherwise it answers 409 `DELIVERY_NOT_ACTIVE` (or 503 `DELIVERY_CHECK_FAILED` if the check could not run).
6. Outcome of the delivery:
   - 2xx without `timeoutSeconds`: the job is completed.
   - 2xx with `{"timeoutSeconds": n}`: in one transaction, the job is completed (fenced by its claim) and a continuation of the same message is sent with `startAfter = n`. If the claim was lost, nothing is sent.
   - queue key refused: the key is read again; if it changed, the delivery is sent once more at once; otherwise the job fails and is retried. On the third refusal the job is moved to the dead-letter queue.
   - any other status, or a thrown error: the job fails and pg-boss retries it with backoff. After the last retry pg-boss moves it to the dead-letter queue.
7. After a completed delivery of a run's orchestrator, `workflow_runs.wake_pending` is set back to `false`, so recovery can tell that the run is parked.

`deliveryCount` is `retry_count + 1 + deliveryOffset`, where `deliveryOffset` carries the deliveries of earlier jobs of the same logical message. `messageId` stays the same across redeliveries and continuations. A `timeoutSeconds: 0` answer to a single-orchestrator message is a handoff that is not counted as an attempt.

## Delivery over loopback

The World delivers to `127.0.0.1:$PORT` only (`PORT`, default 3000). It has no option for another URL. A worker is therefore the same application image, started with `WORKFLOW_PGBOSS_MODE=worker`, serving its own route. See [deployment.md](deployment.md).

HTTP deliveries use keep-alive connections and no client timeout: only the job's expiry (`WORKFLOW_PGBOSS_EXPIRE_SECONDS`) or a stop of the dispatcher aborts a request.

## Recovery

Consuming processes sweep periodically for non-terminal runs that have no live job. See [guarantees.md](guarantees.md) for the rules and tests.

A sweep selects runs that are `pending` or `running`, not parked on a hook or a wait, last updated more than `WORKFLOW_PGBOSS_RECOVERY_SECONDS` ago, with no job in `created`, `retry` or `active` state in this World's flow queue. It sends each a recovery message with the SDK's `reenqueueActiveRuns`, at most 100 runs per sweep. One sweep at a time per schema and job prefix is enforced by a PostgreSQL advisory lock. A run with 2 or more messages in the dead-letter queue is not recovered again and is reported with `console.error`, once per process.

## Connections

`WORKFLOW_PGBOSS_MAX_POOL_SIZE` (default 10, minimum 4) is the World's budget: 2 connections for pg-boss, 1 for the LISTEN connection, the rest for storage. One LISTEN connection per pool is shared by the queue, the key rotation listener and the storage listeners.

## Shutdown

`close()` stops recovery, stops fetching, waits up to 30 s for active deliveries, then aborts the rest, stops pg-boss gracefully (same timeout), and closes the pools.
