# workflow-world-pgboss

[![npm](https://img.shields.io/npm/v/workflow-world-pgboss)](https://www.npmjs.com/package/workflow-world-pgboss)

A "World" (storage and queue backend) for the [Workflow SDK](https://workflow-sdk.dev) that runs on PostgreSQL and [pg-boss](https://github.com/timgit/pg-boss) 12.41.0. PostgreSQL is the only infrastructure it needs.

- Storage and streaming are a copy of `@workflow/world-postgres` 5.7.0 (see [docs/upstream-divergences.md](docs/upstream-divergences.md)).
- The queue is rewritten on pg-boss: delivery, retries, deduplication, dead-letter queue, recovery of stuck runs.
- New runs use spec 11, with `experimental_lock()` and rate limits; payload encryption and retention of finished runs are opt-in (see [docs/configuration.md](docs/configuration.md)).
- Every delivery to the app is authenticated with a queue key kept in PostgreSQL (`queueAuthMode: 'loopback'`).
- Metrics and spans use OpenTelemetry, only when the app registers providers.

Install it from npm (version `0.2.0`):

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

Source: `packages/bench/results/2026-12-15-c4b2adb-full.md`, profile `full`, 3 rounds per world, Apple M3 Pro, Node v26.15.0, PostgreSQL 17.10, commit c4b2adb (the World still reports version 0.1.0). The machine was not idle: other containers and applications ran during the measure, so absolute numbers carry that noise. Each cell is the median of the complete rounds, with the range when they differ. Reproduce with `pnpm bench`; `pnpm bench:quick` gives one smaller round (`packages/bench/results/2026-12-15-c4b2adb-quick.md`).

| scenario             | metric          | pgboss                                                    | postgres (`@workflow/world-postgres` 5.7.0)                                                       |
| -------------------- | --------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| idle-cost            | transactions/s  | 7.7 (7.5-8.3)                                             | 101.5 (101.3-101.9)                                                                               |
| idle-cost            | connections max | 6                                                         | 11                                                                                                |
| throughput           | runs/s          | 40.6 (38.1-41.6)                                          | 41.7 (40.7-42.9)                                                                                  |
| throughput           | p95 ms          | 8834 (8650-9227)                                          | 9290 (8945-9359)                                                                                  |
| throughput           | connections max | 10                                                        | 12                                                                                                |
| throughput-3-workers | runs/s          | 67.2 (66.9-74.6)                                          | 70.0 (67.0-70.6)                                                                                  |
| throughput-3-workers | connections max | 30 (30-31)                                                | 36 (36-37)                                                                                        |
| timer-resume         | p95 ms          | 49 (39-51)                                                | 74 (53-178)                                                                                       |
| start-latency        | p50 ms          | 106 (99-121)                                              | 133 (122-153)                                                                                     |
| crash-recovery       | runs completed  | all (p50 1705 (1608-1806) ms, p95 41712 (41424-41962) ms) | round 1: 150/200 runs completed; round 2: 153/200 runs completed; round 3: 150/200 runs completed |
| postgres-restart     | runs completed  | all (p50 6140 (4656-6869) ms, p95 8636 (6120-9205) ms)    | all (p50 6144 (6114-6211) ms, p95 7359 (7329-9292) ms)                                            |

In `crash-recovery`, the `postgres` world leaves about a quarter of the runs unfinished in each round. `postgres-restart` is measured after the fix that retries a settle cut by a lost connection: every `pgboss` round completes with no job left `active` 10 s after the runs, and its latency matches the `postgres` world's (see [docs/guarantees.md](docs/guarantees.md)). Where ranges overlap (throughput runs/s and p95, throughput-3-workers runs/s, postgres-restart latency), the difference is not shown by three rounds.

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
