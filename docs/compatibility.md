# Compatibility

Versions are pinned exactly. A change of any version below is an explicit change, followed by a run of the conformance suites.

## Runtime

| Component                          | Version                 | Source                                                                                                                                   |
| ---------------------------------- | ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Node.js                            | 22.12 or later          | `engines` in `package.json` (pg-boss 12 requires it)                                                                                     |
| Node.js in the recorded benchmarks | v24.13.0 and v26.15.0   | `packages/bench/results/2026-12-09-e6bbc88-full.md`, `packages/bench/results/2026-12-09-b955bd6-quick.md`                                |
| PostgreSQL                         | 17                      | the tests (`postgres:17-alpine`, `packages/world-pgboss/test/support/postgres.ts`), the examples (`postgres:17`), the benchmarks (17.10) |
| pg-boss                            | 12.41.0                 | `dependencies` in `package.json`                                                                                                         |
| `pg`                               | 8.23.1                  | `dependencies`                                                                                                                           |
| `drizzle-orm`                      | 0.45.4                  | `dependencies`                                                                                                                           |
| `@opentelemetry/api`               | `^1.9.0`, optional peer | `peerDependencies`; 1.10.0 is installed for the tests                                                                                    |

Only PostgreSQL 17 is tested. Other versions are neither tested nor excluded.

## Workflow SDK

| Package                    | Version | Role                                                                                                   |
| -------------------------- | ------- | ------------------------------------------------------------------------------------------------------ |
| `workflow`                 | 5.9.0   | development dependency, used by the tests and examples                                                 |
| `@workflow/core`           | 5.9.0   | development dependency                                                                                 |
| `@workflow/world`          | 5.4.2   | dependency: the World contract                                                                         |
| `@workflow/world-local`    | 5.6.2   | dependency: header parsing and handler protocol of the queue                                           |
| `@workflow/utils`          | 5.2.0   | dependency: queue key helpers                                                                          |
| `@workflow/errors`         | 5.2.2   | dependency                                                                                             |
| `@workflow/world-testing`  | 5.1.9   | development dependency: the official conformance suite                                                 |
| `@workflow/world-postgres` | 5.5.3   | development dependency, and the source of the copied storage (commit `8261dfd4d` of `vercel/workflow`) |

Versions come from `package.json` and `pnpm-lock.yaml`. No other SDK version is tested.

## Spec versions

The official conformance suite runs against the built World at spec 8 (`packages/world-pgboss/test/conformance-spec8.test.ts`) and at the default spec version (`packages/world-pgboss/test/conformance-spec10.test.ts`). The in-band fence and atomic start hook suites of `@workflow/world` run in `packages/world-pgboss/test/vendor-storage.test.ts`.

`WORKFLOW_SPEC_VERSION` selects the spec version (see [configuration.md](configuration.md)).

## Capabilities the World declares

From `packages/world-pgboss/src/world.ts`: `hookRetention`, `atomicStartHook`, `dynamicWorkflowCode`, `hookResumeDedup`, `hookForceClaim`, `inBandFence`, `rateLimits`, and `deploymentAffinity` when `WORKFLOW_PGBOSS_DEPLOYMENT_ID` is set.

## Differences from `@workflow/world-postgres`

The storage is a copy. The only differences are in `retention.ts`, `streamer.ts` and one migration, listed in [upstream-divergences.md](upstream-divergences.md). The queue is this package's own. World-postgres data and queue tables are not migrated: a database that holds runs of `@workflow/world-postgres` is not converted by this package.

`WORKFLOW_PGBOSS_SCHEMA` must not be `pgboss`, because an upstream migration (neutralized here) would drop a schema of that name.

## Packaging

The package is ESM only (`"type": "module"`), with one entry point (`.`) and one binary, `workflow-world-pgboss`. Its version is `0.1.0`, published on npm as `workflow-world-pgboss`.
