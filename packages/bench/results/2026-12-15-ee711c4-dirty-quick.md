# Benchmark: quick profile, 1 round(s) per world

## Environment

- Machine: Apple M3 Pro, 11 cores, 18 GB
- Node v26.15.0, PostgreSQL 17.10
- Commit ee711c4-dirty
- World `pgboss`: workflow-world-pgboss 0.1.0
- World `postgres`: @workflow/world-postgres 5.7.0

Each cell is the median of the complete rounds, with the range (min-max) when they differ.

- Latencies run from `created_at` (database clock) to `completed_at` (server clock), corrected for the
  offset between the two clocks. hook-resume starts at the resume call; timer-resume is the wake-up delay
  (the step after the sleep starts, minus the wait's `resume_at` read while the run sleeps), with the
  end-to-end time minus the sleep beside it.
- idle-cost: one started server and no run; transactions/s counts the database commits of the idle
  window only, start and stop left out.
- fan-out: runs of `parallelStepsWorkflow` (parallel steps in one run), started at most 20 at a time.
- server CPU ms covers the application servers only, not PostgreSQL.
- Transactions and rows written run from before the servers start to after they exit, start and stop
  included; the harness polling is taken out, a few constant sampling commits remain. A PostgreSQL
  restart resets them, so postgres-restart reports none.

## start-latency

| world | p50 ms | p95 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|
| pgboss | 102 | 151 | 680 | 366 | 10 | 640 | 410 | 424 |
| postgres | 135 | 168 | 780 | 371 | 12 | 1060 | 453 | 392 |

## throughput

| world | p50 ms | p95 ms | runs/s | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|---|
| pgboss | 1533 | 2083 | 35.6 | 3530 | 644 | 10 | 3751 | 3410 | 1296 |
| postgres | 1205 | 2109 | 41.2 | 3320 | 711 | 12 | 6372 | 3652 | 1240 |

## throughput-3-workers

| world | p50 ms | p95 ms | runs/s | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|---|
| pgboss | 1413 | 1888 | 45.4 | 6480 | 1097 | 30 | 5891 | 3416 | 1632 |
| postgres | 1091 | 1346 | 63.0 | 5430 | 1168 | 36 | 12675 | 3702 | 1800 |

## timer-resume

| world | p50 ms | p95 ms | end-to-end p50 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|---|
| pgboss | 17 | 28 | 137 | 690 | 328 | 10 | 478 | 310 | 400 |
| postgres | 8 | 22 | 162 | 610 | 328 | 12 | 877 | 358 | 368 |

## hook-resume

| world | p50 ms | p95 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|
| pgboss | 1037 | 1064 | 1160 | 384 | 8 | 813 | 440 | 504 |
| postgres | 1037 | 1090 | 1160 | 346 | 12 | 1472 | 545 | 496 |

## suspended-load

| world | p50 ms | p95 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB | suspended |
|---|---|---|---|---|---|---|---|---|---|
| pgboss | 113 | 125 | 5280 | 866 | 10 | 3578 | 3010 | 2000 | 200 |
| postgres | 109 | 135 | 5830 | 1016 | 12 | 5862 | 3472 | 1560 | 200 |

## idle-cost

| world | transactions/s | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|
| pgboss | 6.0 | 40 | 247 | 6 | 68 | 11 | 32 |
| postgres | 106.3 | 140 | 246 | 11 | 647 | 95 | 24 |

## fan-out

| world | p50 ms | p95 ms | runs/s | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|---|
| pgboss | 462 | 471 | 34.7 | 730 | 380 | 10 | 714 | 550 | 592 |
| postgres | 474 | 491 | 34.7 | 850 | 377 | 12 | 1223 | 602 | 576 |

## crash-recovery

| world | p50 ms | p95 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|
| pgboss | 961 | 41837 | 2600 | 494 | 12 | 2364 | 1794 | 984 |
| postgres | - | - | - | - | - | - | - | - |

## postgres-restart

| world | p50 ms | p95 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|
| pgboss | 4344 | 41429 | 3100 | 341 | 9 | - | - | 912 |
| postgres | 2122 | 2315 | 2290 | 480 | 12 | - | - | 752 |

## retries

| world | p50 ms | p95 ms | server CPU ms | RSS max MB | connections max | transactions | rows written | growth KB |
|---|---|---|---|---|---|---|---|---|
| pgboss | 2376 | 2395 | 690 | 328 | 10 | 593 | 380 | 512 |
| postgres | 2364 | 2383 | 750 | 324 | 12 | 1244 | 439 | 504 |

## Incomplete scenarios

- incomplete: crash-recovery on postgres, round 1: 26/50 runs completed

## Reproduce

```sh
pnpm install && pnpm build
pnpm --filter @workflow-world-pgboss/bench exec tsx run.ts --profile quick
```
