# workflow-world-pgboss

[![npm](https://img.shields.io/npm/v/workflow-world-pgboss)](https://www.npmjs.com/package/workflow-world-pgboss)

A "World" (storage and queue backend) for the [Workflow SDK](https://workflow-sdk.dev) that runs on PostgreSQL and [pg-boss](https://github.com/timgit/pg-boss) 12.41.0. PostgreSQL is the only infrastructure it needs.

- Storage and streaming are a copy of `@workflow/world-postgres` 5.5.3 (see [docs/upstream-divergences.md](docs/upstream-divergences.md)).
- The queue is rewritten on pg-boss: delivery, retries, deduplication, dead-letter queue, recovery of stuck runs.
- Every delivery to the app is authenticated with a queue key kept in PostgreSQL (`queueAuthMode: 'loopback'`).
- Metrics and spans use OpenTelemetry, only when the app registers providers.

Install it from npm (version `0.1.0`):

```sh
npm install workflow-world-pgboss
```

The examples in this repository use it from the pnpm workspace.

## Quick start

1. Create the schema (once per database, and after each upgrade of this package):

   ```sh
   WORKFLOW_PGBOSS_DATABASE_URL=postgres://workflow:workflow@localhost:5432/workflow \
     npx workflow-world-pgboss migrate
   ```

2. Tell the SDK to load this World, and give it the database:

   ```sh
   WORKFLOW_TARGET_WORLD=workflow-world-pgboss
   WORKFLOW_PGBOSS_DATABASE_URL=postgres://workflow:workflow@localhost:5432/workflow
   ```

3. Start the World when your server boots. The SDK runtime never calls `start()` itself:

   ```ts
   import { getWorld } from "workflow/runtime";

   const world = await getWorld();
   await world.start?.();
   ```

Without `start()`, the process can send messages but consumes none.

A full Compose stack (PostgreSQL 17, a one-shot `migrate` service, the app) is in each example.

## Examples

- [examples/basic](examples/basic) - a workflow with three steps and a sleep, on Nitro.
- [examples/human-approval](examples/human-approval) - a workflow that waits on a hook for a decision, on Next.js.
- [examples/distributed](examples/distributed) - one producer and two workers, on Hono.

## Measured comparison with world-postgres

Source: `packages/bench/results/2026-12-09-b955bd6-quick.md`, profile `quick`, 1 round per world, Apple M3 Pro, PostgreSQL 17.10, commit b955bd6. One round is a single sample: ranges are not available, and values move between runs. Reproduce with `pnpm bench:quick`.

| scenario             | metric          | pgboss                         | postgres (`@workflow/world-postgres` 5.5.3) |
| -------------------- | --------------- | ------------------------------ | ------------------------------------------- |
| idle-cost            | transactions/s  | 5.8                            | 103.9                                       |
| idle-cost            | connections max | 6                              | 11                                          |
| throughput           | runs/s          | 43.8                           | 42.2                                        |
| throughput           | p95 ms          | 1661                           | 1996                                        |
| throughput           | connections max | 10                             | 12                                          |
| throughput-3-workers | runs/s          | 69.1                           | 69.4                                        |
| throughput-3-workers | connections max | 30                             | 36                                          |
| timer-resume         | p95 ms          | 17                             | 26                                          |
| start-latency        | p50 ms          | 110                            | 126                                         |
| crash-recovery       | runs completed  | all (p50 636 ms, p95 41672 ms) | 25 of 50                                    |
| postgres-restart     | runs completed  | all (p50 3589 ms, p95 3840 ms) | 23 of 50                                    |

In `crash-recovery` and `postgres-restart`, the file reports the `postgres` world as incomplete ("25/50 runs completed", "23/50 runs completed") and gives no latency for it. Where the two worlds are close (throughput-3-workers runs/s, start-latency), the difference is within what one round can show.

## Documentation

- [Architecture](docs/architecture.md) - components, message flow, queues, schemas.
- [Configuration](docs/configuration.md) - every environment variable and option.
- [Security](docs/security.md) - queue key, replay protection, what is not authenticated.
- [Guarantees](docs/guarantees.md) - what holds, which test proves it, what is not promised.
- [Deployment](docs/deployment.md) - migrations, modes, several workers, Docker Compose.
- [Compatibility](docs/compatibility.md) - pinned versions.
- [Observability](docs/observability.md) - metrics and spans.
- [Troubleshooting](docs/troubleshooting.md)
- [Upstream divergences](docs/upstream-divergences.md) - how the copied storage differs from upstream.

## Development

```sh
pnpm install
pnpm build
pnpm test          # needs Docker (Testcontainers, PostgreSQL 17)
pnpm typecheck
pnpm bench:quick   # quick benchmark profile
```

## License

Apache-2.0. See `LICENSE` and `NOTICE`.
