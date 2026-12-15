# Troubleshooting

Each entry gives the symptom, the cause in the code, and what to do.

## `Invalid <VARIABLE>: ...` at startup

A configuration value is rejected (`ConfigError`, `packages/world-pgboss/src/config.ts`). The message names the variable and the reason, never the value. Check the allowed range in [configuration.md](configuration.md). Common cases:

- `WORKFLOW_PGBOSS_DATABASE_URL: required`: neither `WORKFLOW_PGBOSS_DATABASE_URL` nor `DATABASE_URL` is set, or it is empty.
- `WORKFLOW_PGBOSS_SCHEMA`: `"pgboss" is reserved`. Pick another name.
- `WORKFLOW_PGBOSS_HEARTBEAT_SECONDS`: the minimum is 10.
- `WORKFLOW_PGBOSS_MAX_POOL_SIZE`: the minimum is 4.
- `WORKFLOW_PGBOSS_QUEUE_AUTH_KEY`: expected 43 base64url characters.
- `WORKFLOW_PGBOSS_DEPLOYMENT_ID`: invalid characters, too long for the job prefix, or `postgres`.
- `WORKFLOW_PGBOSS_ENCRYPTION_KEYS`: not a JSON array of `{ id, from, key }` (whitespace alone included), an empty list (`[]`: leave the variable unset to store data unencrypted), a key that is not 32 bytes of base64, a duplicate id or `from`. The message names the entry's id. `getEncryptionKeyForRun is also set` means the key list and a callback were both given: keep one.
- `WORKFLOW_PGBOSS_DATA_RETENTION_DAYS` or `WORKFLOW_PGBOSS_METADATA_RETENTION_DAYS`: expected a positive number of days.
- `WORKFLOW_POSTGRES_... is set but not read by this World`: an `@workflow/world-postgres` variable for encryption or retention is set without its `WORKFLOW_PGBOSS_*` counterpart. Rename it.

## `The workflow database is not ready (...): run npx workflow-world-pgboss migrate`

`start()` found a missing schema piece: no pg-boss schema of this version, no storage migrations, a storage migration missing, or no `queue_auth_key` table. Run the migrate command with the same variables as the app, then restart. After an upgrade of this package, run it again. See [deployment.md](deployment.md).

## Runs fail on some workers after an upgrade

During a rolling upgrade from 0.1.0, a run minted at spec 11 by a 0.2.0 process fails on a 0.1.0 worker, whose SDK reads spec 10 at most, and is retried until a 0.2.0 worker takes it. Set `WORKFLOW_SPEC_VERSION=10` on every process until none runs 0.1.0 (see [deployment.md](deployment.md)).

## `migrate` fails with a lock timeout

Migrations `0035` and `0036` wait at most 10 s for their table locks. Run `migrate` again; nothing of the failed migration was applied.

## Runs start but nothing is delivered

- The process never called `world.start()`. The SDK does not call it. A process that only sends is a producer in effect.
- The process runs with `WORKFLOW_PGBOSS_MODE=producer`. A producer never consumes. Start at least one `worker` or `all-in-one` process.
- The consumer delivers to `http://127.0.0.1:$PORT/.well-known/workflow/v1/flow`. If `PORT` differs from the port the app listens on, every delivery fails. Set `PORT` to the app's port.
- Different `WORKFLOW_PGBOSS_SCHEMA`, `WORKFLOW_PGBOSS_JOB_PREFIX` or `WORKFLOW_PGBOSS_DEPLOYMENT_ID` between the process that sends and the process that consumes put messages on different queues. The flow queue is `<prefix>flows`, or `<prefix><deploymentId>_flows`.

## Every delivery is refused (401 `QUEUE_AUTH_REFUSED`), then lands in the dead-letter queue

The app does not accept the queue key the World sends. After 3 refusals the job goes to `<flow queue>_dlq` (see [guarantees.md](guarantees.md)). Causes:

- The app and the World use different keys: `WORKFLOW_PGBOSS_QUEUE_AUTH_KEY` is set on some processes only, or to different values.
- The app reads another database or schema than the World.
- The queue key row was replaced out of band. The World reads the key again at each refusal (at most once per second).

Check the outcome counter `workflow_pgboss.deliveries{outcome="refused"}` ([observability.md](observability.md)).

## Deliveries answer 409 `DELIVERY_NOT_ACTIVE`

The delivery names a job that is not claimed at that retry count: a replayed request, a request that lost its claim, or a request made by something other than this World. It is expected for a replay. If it happens for the World's own deliveries, the job expired or was claimed by another process while the handler was still running: raise `WORKFLOW_PGBOSS_EXPIRE_SECONDS` above your longest step.

A 503 `DELIVERY_CHECK_FAILED` means the database could not answer the check. The queue retries it.

## A step is cut short and runs again

The job outlived `WORKFLOW_PGBOSS_EXPIRE_SECONDS` (default 3600), so the HTTP delivery was aborted and the job retried. Raise it above your longest step. Steps must be idempotent: see "Not guaranteed" in [guarantees.md](guarantees.md).

## A worker died and its runs wait

A dead worker's jobs return after its heartbeat lapses (`WORKFLOW_PGBOSS_HEARTBEAT_SECONDS`, default 30) and the next monitor pass (`WORKFLOW_PGBOSS_MONITOR_SECONDS`, default 10). Wait for at least that long. The recorded default-settings benchmark shows a p95 of 41672 ms ([guarantees.md](guarantees.md)). To shorten it, lower the heartbeat (minimum 10) and the monitor interval. A shorter heartbeat means more claim refreshes.

## A run is stuck with no job

Recovery looks for it every `WORKFLOW_PGBOSS_RECOVERY_SECONDS` (default 60) in every consuming process. Cases:

- The run was updated less than one interval ago: wait.
- No consuming process is running: recovery runs only in `all-in-one` and `worker` modes.
- The run has 2 or more messages in `<flow queue>_dlq`. The log shows `[workflow-world-pgboss] run <id> has no live job and <n> messages in <queue>_dlq: it is not recovered again until they are removed`. Find the cause of the failures (see the refused-delivery entry above, or your handler's errors), fix it, then remove those dead letters. The next sweep recovers the run.
- A log line `recovery sweep failed; retrying next interval` means a sweep hit an error (for example, the database was unreachable). The next sweep retries. It is logged once per streak of failures.

You can run a sweep by hand: `await world.recoverRuns()` returns `{ recovered, gaveUp, skipped }`. `skipped: true` means another process holds the sweep lock.

## Too many connections

One World opens no more than `WORKFLOW_PGBOSS_MAX_POOL_SIZE` connections (default 10; `packages/world-pgboss/test/world.test.ts`: "a started World opens no more connections than maxPoolSize"). N processes use up to N times that. Lower the value (minimum 4) or raise `max_connections`.

## Timers or new jobs wake slowly

- `WORKFLOW_PGBOSS_LISTEN_NOTIFY=0` leaves only the 500 ms poll.
- Behind a pooler that does not keep session state, `LISTEN` does not work. Use a direct or session-mode connection (not tested here). The World still polls every 500 ms, and re-listens when the connection returns.
- A delayed message sent by another process is found by the 500 ms poll: only a process's own sends arm its due-time timer (`announce()` in `packages/world-pgboss/src/queue/queue.ts`).

## `LISTEN <channel> connection lost` in the logs

Written by the copied storage (`[world-postgres] LISTEN ... connection lost` and `connection restored`) when the shared LISTEN connection drops. The connection is reopened with a backoff from 1 s to 30 s, and each subscriber is told, so queue wakes, key rotations and stream chunks catch up. A restart is not needed (`packages/world-pgboss/test/listen-hub.test.ts`).

## `rotate-key` fails

- `the queue key comes from WORKFLOW_PGBOSS_QUEUE_AUTH_KEY: change it there`: the variable is set in the shell that runs the command. Change the variable in the app's processes instead.
- Other failures: the command prints one line, `workflow-world-pgboss: rotate-key failed: <reason>`, and exits 1. A missing key table means `migrate` was not run.

## No metrics appear

`@opentelemetry/api` is not installed, or your app registered no meter provider. Both leave the instruments as no-ops. See [observability.md](observability.md).
