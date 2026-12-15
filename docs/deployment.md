# Deployment

## Migrations

The World never changes the schema at runtime. Run the CLI first, against the same database and schema as the app:

```sh
WORKFLOW_PGBOSS_DATABASE_URL=postgres://workflow:secret@db.internal:5432/brumelonde \
  npx workflow-world-pgboss migrate
```

`migrate` applies, in this order, under one PostgreSQL advisory lock:

1. the storage migrations (schemas `workflow` and `workflow_drizzle`),
2. the pg-boss schema (in `WORKFLOW_PGBOSS_SCHEMA`),
3. the `queue_auth_key` table in that schema.

Properties, each covered by a test in `packages/world-pgboss/test/migrate.test.ts`:

- It is idempotent, and two concurrent runs both succeed.
- It leaves an existing schema named `pgboss` alone.
- On failure it exits with code 1 and prints one line, without the connection string.

Run it on every release of this package, before the new app version starts. A process that starts on a missing or older schema fails in `start()` with an error that names `npx workflow-world-pgboss migrate` (`packages/world-pgboss/test/world.test.ts`: "start() on an unmigrated database fails with the migrate command, then succeeds after migrate"). `healthCheck()` then returns `{ ok: false, reason }` and `readiness()` returns `false`.

In Compose, run it as a one-shot service that the app waits for:

```yaml
migrate:
  command: ["node_modules/.bin/workflow-world-pgboss", "migrate"]
  depends_on:
    postgres:
      condition: service_healthy
app:
  depends_on:
    migrate:
      condition: service_completed_successfully
```

The role that runs `migrate` must be allowed to create schemas and tables. See [security.md](security.md).

Storage migrations `0035` and `0036` (added in 0.2.0) set a `lock_timeout` of 10 s. On a busy database, `migrate` can then fail on a lock timeout, having applied nothing of that migration. Run it again, at a quieter time if it keeps failing.

## Upgrading from 0.1.0 to 0.2.0

0.2.0 mints new runs at spec 11, which a process of 0.1.0 cannot run: a spec 11 run delivered to a 0.1.0 worker fails and is retried until a 0.2.0 worker takes it, or it reaches the dead-letter queue. Upgrade in this order:

1. Run `migrate` with 0.2.0. Its migrations `0035` to `0037` only add columns, tables and indexes, nullable or with defaults, so a 0.1.0 process should keep working on the migrated schema; no test runs one there. A 0.2.0 process refuses to start until the schema is migrated.
2. Roll out 0.2.0 with `WORKFLOW_SPEC_VERSION=10` on every process, so new runs stay at spec 10.
3. Once no 0.1.0 process runs, remove `WORKFLOW_SPEC_VERSION`. New runs are minted at spec 11; runs created at spec 10 keep running.

## Retention

With `WORKFLOW_PGBOSS_DATA_RETENTION_DAYS` or `WORKFLOW_PGBOSS_METADATA_RETENTION_DAYS` set (see [configuration.md](configuration.md)), each consuming process schedules the sweep on the pg-boss queue `<prefix>retention_sweep` and works it. pg-boss keeps one schedule per name and claims each slot once per schema, so several processes give one tick every 5 minutes (`packages/world-pgboss/test/retention.test.ts`: "two consuming Worlds with retention leave one schedule").

A process without retention never removes the schedule, so processes with different settings do not undo each other. To stop the sweep for good, remove the variables from every process, then delete the schedule once:

```sql
DELETE FROM workflow_pgboss.schedule WHERE name = 'workflow_retention_sweep';
```

with your `WORKFLOW_PGBOSS_SCHEMA` and `WORKFLOW_PGBOSS_JOB_PREFIX` in place of the defaults.

## Start the World

The SDK runtime never calls `start()`. Your server does, at boot (Nitro plugin, Next.js `instrumentation.ts`, or your own entry point):

```ts
const world = await getWorld();
await world.start?.();
```

`start()` is idempotent. It checks the schema, loads or creates the queue key, creates the queues, then (unless the mode is `producer`) starts the consumer and recovery.

Probes: `await world.healthCheck()` runs `SELECT 1` and checks the schema (`{ ok: true }` or `{ ok: false, reason }`). `world.readiness()` is `true` once `start()` finished. `examples/distributed` uses `healthCheck()` for a container health check.

## Modes

Set `WORKFLOW_PGBOSS_MODE` per process.

| Mode                   | Sends | Consumes                 | Recovery sweep |
| ---------------------- | ----- | ------------------------ | -------------- |
| `all-in-one` (default) | yes   | yes                      | yes            |
| `producer`             | yes   | no, even after `start()` | no             |
| `worker`               | yes   | yes                      | yes            |

A worker is not a separate program. The workflow and step code lives in the app bundle, so a worker is the same app image started with `WORKFLOW_PGBOSS_MODE=worker`. It delivers each job it claims to its own HTTP server at `127.0.0.1:$PORT`, so it needs that server running, and needs no public port.

Two consequences for container images:

- The app must listen on loopback too. Next.js `next start` listens on `HOSTNAME`, which Docker sets to the container id: start it with `--hostname 0.0.0.0`.
- Keep the full `node_modules`. The SDK loads the World by name at run time (`WORKFLOW_TARGET_WORLD`), which the file trace of Next.js `output: 'standalone'` does not follow.

## Several workers

Run as many `worker` (or `all-in-one`) processes as you need against one database, all with the same schema and job prefix. They share the work and the queue key through PostgreSQL, and need no other coordination.

- Each process takes at most `WORKFLOW_PGBOSS_CONCURRENCY` jobs at once, and at most 5 per fetch, so a backlog spreads over the processes.
- If a worker dies, its jobs return to the queue once its heartbeat lapses (`WORKFLOW_PGBOSS_HEARTBEAT_SECONDS`) and the next monitor pass runs (`WORKFLOW_PGBOSS_MONITOR_SECONDS`). Another process then delivers them. See [guarantees.md](guarantees.md) for what is tested.
- One recovery sweep runs at a time per schema and job prefix, whatever the number of processes.
- Plan connections: each process uses up to `WORKFLOW_PGBOSS_MAX_POOL_SIZE` (default 10). Keep PostgreSQL `max_connections` above processes times that value, plus your own clients.

Reference stack: `examples/distributed` runs one producer and two workers, and kills a worker to show another one finishing its runs.

## Running two versions of the app

Set `WORKFLOW_PGBOSS_DEPLOYMENT_ID` (letters, digits, `.`, `-`, `_`, `@`) to a different value for each version. Each version then consumes its own flow queue, and messages of runs started by another version go to that version's queue. Without the variable, all processes share the unpinned queue.

## Docker Compose

Each example has a `compose.yml` with PostgreSQL 17, a `migrate` service and the app:

- `examples/basic/compose.yml`
- `examples/human-approval/compose.yml`
- `examples/distributed/compose.yml`

`examples/smoke.sh <example>` builds a stack, runs a workflow through its HTTP API, and removes the stack. The examples use the package from the pnpm workspace of this repository.

The example credentials (`workflow:workflow`) are for local use only.

## Rotating the queue key

```sh
npx workflow-world-pgboss rotate-key
```

Running processes pick up the new key at once, and refuse the old one. If you set `WORKFLOW_PGBOSS_QUEUE_AUTH_KEY`, change the value in every process and restart them instead: the command refuses to run in that case. See [security.md](security.md).

## Shutdown

Call `world.close()` when the process stops. It stops recovery and fetching, waits up to 30 s for active deliveries, aborts the remaining ones, stops pg-boss and closes the pools. A job that was aborted is not completed, so pg-boss retries it. Make your container stop timeout longer than 30 s.

## PostgreSQL versions

The tests, the benchmarks and the examples run on PostgreSQL 17 (`postgres:17-alpine` in `packages/world-pgboss/test/support/postgres.ts`, `postgres:17` in the example Compose files, 17.10 in the benchmark results). No other major version is tested. See [compatibility.md](compatibility.md).
