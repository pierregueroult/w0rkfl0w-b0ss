# Compatibility

Versions are pinned exactly. A change of any version below is an explicit change, followed by a run of the conformance suites.

## Runtime

| Component                          | Version                 | Source                                                                                                                                     |
| ---------------------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Node.js                            | 22.12 or later          | `engines` in `package.json` (pg-boss 12 requires it)                                                                                       |
| Node.js in the recorded benchmarks | v26.15.0                | `packages/bench/results/2026-12-15-ee711c4-dirty-full.md`, `packages/bench/results/2026-12-15-ee711c4-dirty-quick.md`                      |
| PostgreSQL                         | 17                      | the tests (`postgres:17-alpine`, `packages/world-pgboss/test/support/postgres.ts`), the examples (`postgres:17`), the benchmarks (17.10)   |
| pg-boss                            | 12.41.0                 | `dependencies` in `package.json`. 12.42.x (schema version 49, a changed retry backoff) is a separate change, not part of the SDK 5.11 move |
| `pg`                               | 8.23.1                  | `dependencies`                                                                                                                             |
| `drizzle-orm`                      | 0.45.4                  | `dependencies`                                                                                                                             |
| `@opentelemetry/api`               | `^1.9.0`, optional peer | `peerDependencies`; 1.10.0 is installed for the tests                                                                                      |

Only PostgreSQL 17 is tested. Other versions are neither tested nor excluded.

## Workflow SDK

| Package                    | Version | Role                                                                                                   |
| -------------------------- | ------- | ------------------------------------------------------------------------------------------------------ |
| `workflow`                 | 5.11.0  | development dependency, used by the tests and examples                                                 |
| `@workflow/core`           | 5.11.0  | development dependency                                                                                 |
| `@workflow/world`          | 5.5.0   | dependency: the World contract                                                                         |
| `@workflow/world-local`    | 5.7.0   | dependency: header parsing and handler protocol of the queue                                           |
| `@workflow/utils`          | 5.2.1   | dependency: queue key helpers                                                                          |
| `@workflow/errors`         | 5.3.0   | dependency                                                                                             |
| `@workflow/world-testing`  | 5.1.15  | development dependency: the official conformance suite                                                 |
| `@workflow/world-postgres` | 5.7.0   | development dependency, and the source of the copied storage (commit `ec145e285` of `vercel/workflow`) |

Versions come from `package.json` and `pnpm-lock.yaml`. No other SDK version is tested.

## Spec versions

The official conformance suite runs against the built World at spec 8 (`packages/world-pgboss/test/conformance-spec8.test.ts`), spec 10 (`packages/world-pgboss/test/conformance-spec10.test.ts`) and the default, spec 11 (`packages/world-pgboss/test/conformance-spec11.test.ts`). The in-band fence and atomic start hook suites of `@workflow/world` run in `packages/world-pgboss/test/vendor-storage.test.ts`.

New runs are minted at spec 11 unless `WORKFLOW_SPEC_VERSION` selects an earlier one (see [configuration.md](configuration.md)). A process of 0.1.0 reads spec 10 at most: keep `WORKFLOW_SPEC_VERSION=10` until every process runs 0.2.0 (see [deployment.md](deployment.md)).

## Capabilities the World declares

From `packages/world-pgboss/src/world.ts`: `hookRetention`, `atomicStartHook`, `dynamicWorkflowCode`, `hookResumeDedup`, `hookForceClaim`, `inBandFence`, `consumedThrough`, `rateLimits`, `locks`, and `deploymentAffinity` when `WORKFLOW_PGBOSS_DEPLOYMENT_ID` is set.

Not declared, as upstream `@workflow/world-postgres` 5.7.0: `lockTicks` (each lock waiter keeps its own backstop timer), `batchOutcomeBarrier` and `rateEventsInBatch` (no batch write). `maxConcurrency` and `invoke`, which upstream declares, are not declared here, as in 0.1.0. `getEncryptionKeyForRun` is present when encryption keys or a key callback are configured.

## Differences from `@workflow/world-postgres`

The storage is a copy. The only differences are in `retention.ts`, `streamer.ts` and one migration, listed in [upstream-divergences.md](upstream-divergences.md). The queue is this package's own. World-postgres data and queue tables are not migrated: a database that holds runs of `@workflow/world-postgres` is not converted by this package.

`WORKFLOW_PGBOSS_SCHEMA` must not be `pgboss`, because an upstream migration (neutralized here) would drop a schema of that name.

## Packaging

The package is ESM only (`"type": "module"`), with one entry point (`.`) and one binary, `workflow-world-pgboss`. Its version is `0.1.0`, published on npm as `workflow-world-pgboss`.
