# Configuration

The World reads its configuration from environment variables (`packages/world-pgboss/src/config.ts`), then from the `overrides` argument of `createWorld(overrides)`, which wins. An empty variable counts as unset.

A wrong value throws a `ConfigError` that names the variable. The message never repeats the value, so a password in a connection string stays out of logs.

Integer variables accept a decimal string (`"30"`) and reject anything else. The flag variable accepts `0`, `1`, `true`, `false`.

## Variables read by this package

| Variable                                            | `createWorld` option      | Type                               | Default           | Allowed                                                                                                                                   | Effect                                                                                                                                                                                                                              |
| --------------------------------------------------- | ------------------------- | ---------------------------------- | ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `WORKFLOW_PGBOSS_DATABASE_URL`, then `DATABASE_URL` | `connectionString`        | string                             | none, required    | non-empty                                                                                                                                 | PostgreSQL connection string. The first variable wins when both are set.                                                                                                                                                            |
| `WORKFLOW_PGBOSS_SCHEMA`                            | `schema`                  | string                             | `workflow_pgboss` | bare identifier, `^[A-Za-z_][A-Za-z0-9_]{0,62}$`; `pgboss` (any case) is refused                                                          | Schema of the pg-boss tables and of `queue_auth_key`. The storage schema `workflow` is fixed.                                                                                                                                       |
| `WORKFLOW_PGBOSS_JOB_PREFIX`                        | `jobPrefix`               | string                             | `workflow_`       | letters, digits, `_`, `.`, `-`; at most 82 characters                                                                                     | Prefix of every queue name, and of the runs this World owns. Recovery only looks at runs with this prefix.                                                                                                                          |
| `WORKFLOW_PGBOSS_DEPLOYMENT_ID`                     | `deploymentId`            | string                             | unset             | letters, digits, `.`, `-`, `_`, `@`; not `postgres` (reserved for unpinned runs); short enough that `<prefix><id>_` fits the prefix limit | Pins this World to one deployment: it declares the `deploymentAffinity` capability and consumes only its own flow queue `<prefix><id>_flows`. Unset: it consumes `<prefix>flows`.                                                   |
| `WORKFLOW_PGBOSS_MODE`                              | `mode`                    | `all-in-one`, `producer`, `worker` | `all-in-one`      | one of the three                                                                                                                          | `all-in-one` sends, consumes and recovers. `producer` sends only: `start()` prepares the World but never consumes or recovers. `worker` consumes and recovers.                                                                      |
| `WORKFLOW_PGBOSS_CONCURRENCY`                       | `concurrency`             | integer                            | `50`              | 1 to 1000                                                                                                                                 | Jobs one process delivers at once. Also sizes the live run-events subscriptions: `floor(concurrency / 2)`, or none under 2.                                                                                                         |
| `WORKFLOW_PGBOSS_HEARTBEAT_SECONDS`                 | `heartbeatSeconds`        | integer                            | `30`              | 10 to 1209600 (14 days)                                                                                                                   | pg-boss heartbeat of a held job, refreshed every half of this value. A job whose heartbeat lapses is failed and retried. 10 is pg-boss's minimum.                                                                                   |
| `WORKFLOW_PGBOSS_EXPIRE_SECONDS`                    | `expireInSeconds`         | integer                            | `3600`            | 1 to 1209600                                                                                                                              | How long a job may be held. Past it, the HTTP delivery is aborted and pg-boss expires the job. Set it above your longest inline step.                                                                                               |
| `WORKFLOW_PGBOSS_MONITOR_SECONDS`                   | `monitorIntervalSeconds`  | integer                            | `10`              | 1 to 3600                                                                                                                                 | pg-boss `monitorIntervalSeconds` and `superviseIntervalSeconds`, both set to this value. It bounds how soon after a heartbeat lapses a dead worker's job is failed.                                                                 |
| `WORKFLOW_PGBOSS_LISTEN_NOTIFY`                     | `useListenNotify`         | flag                               | `true`            | `0`, `1`, `true`, `false`                                                                                                                 | Wakes idle workers on a send through `LISTEN/NOTIFY`. When off, workers poll every 500 ms. LISTEN needs a connection that keeps its session. Behind a connection pooler, use session mode or a direct connection (not tested here). |
| `WORKFLOW_PGBOSS_MAX_POOL_SIZE`                     | `maxPoolSize`             | integer                            | `10`              | 4 to 1000                                                                                                                                 | Total connection budget of one World: 2 for pg-boss, 1 for LISTEN, the rest for storage.                                                                                                                                            |
| `PORT`                                              | `port`                    | integer                            | `3000`            | 1 to 65535                                                                                                                                | Port of the app's own HTTP server. The World delivers to `http://127.0.0.1:$PORT`.                                                                                                                                                  |
| `WORKFLOW_PGBOSS_RECOVERY_SECONDS`                  | `recoveryIntervalSeconds` | integer                            | `60`              | 1 to 3600                                                                                                                                 | Interval between recovery sweeps (with a random spread of 20 percent), and the minimum age of a run before a sweep picks it up.                                                                                                     |
| `WORKFLOW_PGBOSS_QUEUE_AUTH_KEY`                    | `queueAuthKey`            | string                             | unset             | 43 base64url characters, as the SDK's `generateQueueAuthKey` writes                                                                       | Replaces the key stored in the database. Every process of the app must use the same value. It is never written to the database, and `rotate-key` refuses to run while it is set. Unset: the key lives in `queue_auth_key`.          |

Example:

```sh
WORKFLOW_TARGET_WORLD=workflow-world-pgboss
WORKFLOW_PGBOSS_DATABASE_URL=postgres://workflow:secret@db.internal:5432/brumelonde
WORKFLOW_PGBOSS_MODE=worker
WORKFLOW_PGBOSS_CONCURRENCY=20
WORKFLOW_PGBOSS_HEARTBEAT_SECONDS=30
WORKFLOW_PGBOSS_MONITOR_SECONDS=10
```

## Variables read from the SDK runtime and the copied storage

These are not `WORKFLOW_PGBOSS_*` options, but the World's behavior depends on them.

| Variable                                      | Read by                                                                                                 | Effect                                                                                                                                                         |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `WORKFLOW_TARGET_WORLD`                       | the SDK runtime                                                                                         | Names the package to load. Set it to `workflow-world-pgboss`.                                                                                                  |
| `WORKFLOW_QUEUE_AUTH`                         | the SDK runtime, and this World's active-job check (`packages/world-pgboss/src/queue/live-delivery.ts`) | `off` disables queue authentication, and with it the active-job check, unless dynamic workflows are on. See [security.md](security.md).                        |
| `WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS`     | the same two                                                                                            | `1` or `true` makes `WORKFLOW_QUEUE_AUTH=off` ineffective.                                                                                                     |
| `WORKFLOW_SPEC_VERSION`                       | `mintedSpecVersion` of `@workflow/world`, called in `packages/world-pgboss/src/world.ts`                | Selects the spec version the World reports. The conformance tests set it to `8` or leave it unset.                                                             |
| `WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS` | the copied storage (`packages/world-pgboss/src/vendor/world-postgres/storage.ts`)                       | Hook retention limit of the World, in days. Default 30. Read when the World is created; a value that is not a positive number throws an error with status 400. |

## Fixed values

These are constants in the code, not options.

| Value                                                                                             | Where                                      |
| ------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| Flow queue retries: `retryLimit` 73, `retryDelay` 1 s, exponential backoff, `retryDelayMax` 300 s | `packages/world-pgboss/src/queue/queue.ts` |
| Refusals of the queue key before dead-lettering: 3                                                | `packages/world-pgboss/src/queue/queue.ts` |
| Fallback poll interval: 500 ms. Jobs per fetch: at most 5                                         | `packages/world-pgboss/src/queue/queue.ts` |
| Wait for active deliveries on `close()`: 30 s                                                     | `packages/world-pgboss/src/world.ts`       |
| Runs recovered per sweep: at most 100. Dead letters before a run is given up: 2                   | `packages/world-pgboss/src/recovery.ts`    |
| Key reload on refusal: at most once per second                                                    | `packages/world-pgboss/src/auth-key.ts`    |

## Command line

`workflow-world-pgboss migrate` and `workflow-world-pgboss rotate-key` read the same variables. See [deployment.md](deployment.md).
