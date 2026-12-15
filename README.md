# workflow-world-pgboss

[![npm](https://img.shields.io/npm/v/workflow-world-pgboss)](https://www.npmjs.com/package/workflow-world-pgboss)

A "World" (storage and queue backend) for the [Workflow SDK](https://workflow-sdk.dev) that runs on PostgreSQL and [pg-boss](https://github.com/timgit/pg-boss) 12.41.0. PostgreSQL is the only infrastructure it needs.

- Storage and streaming are a copy of `@workflow/world-postgres` 5.7.0 (see [docs/upstream-divergences.md](docs/upstream-divergences.md)).
- The queue is rewritten on pg-boss: delivery, retries, deduplication, dead-letter queue, recovery of stuck runs.
- New runs use spec 11, with `experimental_lock()` and rate limits; payload encryption and retention of finished runs are opt-in (see [docs/configuration.md](docs/configuration.md)).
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

Source: `packages/bench/results/2026-12-15-ee711c4-dirty-full.md`, profile `full`, 3 rounds per world, Apple M3 Pro, Node v26.15.0, PostgreSQL 17.10, commit ee711c4-dirty (the SDK 5.11 change before its commit; the World still reports version 0.1.0). Each cell is the median of the complete rounds, with the range when they differ. Reproduce with `pnpm bench`; `pnpm bench:quick` gives one smaller round (`packages/bench/results/2026-12-15-ee711c4-dirty-quick.md`).

| scenario             | metric          | pgboss                                                                                                                                                     | postgres (`@workflow/world-postgres` 5.7.0)                                                       |
| -------------------- | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| idle-cost            | transactions/s  | 7.7 (7.7-8.4)                                                                                                                                              | 102.1 (101.9-102.4)                                                                               |
| idle-cost            | connections max | 6 (6-7)                                                                                                                                                    | 11                                                                                                |
| throughput           | runs/s          | 39.7 (38.9-41.2)                                                                                                                                           | 39.5 (39.3-42.3)                                                                                  |
| throughput           | p95 ms          | 9309 (8860-9486)                                                                                                                                           | 9788 (9155-9916)                                                                                  |
| throughput           | connections max | 10                                                                                                                                                         | 12                                                                                                |
| throughput-3-workers | runs/s          | 73.8 (71.6-74.5)                                                                                                                                           | 65.5 (59.4-76.7)                                                                                  |
| throughput-3-workers | connections max | 30 (30-31)                                                                                                                                                 | 36                                                                                                |
| timer-resume         | p95 ms          | 47 (36-55)                                                                                                                                                 | 157 (122-163)                                                                                     |
| start-latency        | p50 ms          | 107 (105-112)                                                                                                                                              | 126 (124-136)                                                                                     |
| crash-recovery       | runs completed  | all (p50 1511 (1501-1747) ms, p95 41476 (41431-42060) ms)                                                                                                  | round 1: 150/200 runs completed; round 2: 150/200 runs completed; round 3: 151/200 runs completed |
| postgres-restart     | runs completed  | round 1: 200/200 runs completed (jobs left active); round 2: 200/200 runs completed (jobs left active); round 3: 200/200 runs completed (jobs left active) | all (p50 4294 (4189-10099) ms, p95 5677 (5444-11319) ms)                                          |

In `crash-recovery`, the `postgres` world leaves about a quarter of the runs unfinished in each round. The `postgres-restart` row above was measured before a fix: a `complete` cut by the restart left its job `active` until the claim expired, so the file counted those rounds as incomplete. The World now tries a settle cut by a lost connection again, fenced by its attempt, until the server is back; six full-size rounds of `postgres-restart` on `pgboss` then left no job `active` (see [docs/guarantees.md](docs/guarantees.md)). The table is refreshed with the next full run. Where ranges overlap (throughput runs/s, throughput-3-workers runs/s), the difference is not shown by three rounds.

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
