# Upstream divergences

`packages/world-pgboss/src/vendor/world-postgres/` is a copy of `packages/world-postgres/src` from
[vercel/workflow](https://github.com/vercel/workflow) at commit `ec145e285` (`@workflow/world-postgres` 5.7.0)
(Apache-2.0, see `packages/world-pgboss/src/vendor/world-postgres/LICENSE` and `NOTICE`).

Only the files the storage and the streamer import are copied:
`config.ts`, `drizzle/{cbor,index,schema}.ts`, `drizzle/migrations/`,
`encryption.ts`, `invocation-retention.ts`, `locks.ts`, `migrator.ts`,
`retention.ts`, `retention-sweep.ts`, `run-events.ts`, `run-status.ts`,
`snapshots.ts`, `start-hook.ts`, `storage.ts`, `stored-event.ts`,
`streamer.ts`, `transport-errors.ts`, `util.ts`.
The Graphile Worker queue (`queue.ts`, `run-lease.ts`, `job-lease.ts`,
`legacy-job-queues.ts`, `cli.ts`, `message.ts`, `index.ts` and their helpers)
is not copied. `retention-sweep.ts` reaches the Graphile code only through
`retention.ts`, whose import is the first divergence below.

Check the copy against any upstream ref with:

```sh
packages/world-pgboss/scripts/upstream-diff.sh <path to a vercel/workflow clone> <ref>
```

Against `ec145e285` it must print exactly the changes below.

## `retention.ts`

- **What:** the import of `graphileSchemaIdentifier` from `run-lease.ts` is
  replaced by a pg-boss import and `setPurgeBackstopBoss()`.
  `addPurgeBackstop(tx, task, runId)` keeps its signature and sends the same
  job (payload `{ runId }`, key `purge:<runId>`, delay 60 s, 25 attempts) with
  `boss.send(task, ..., { db: fromDrizzle(tx, sql) })`, inside the transaction
  that writes the run's terminal event.
- **Why:** the purge backstop was a Graphile job inserted with SQL. The
  attempts are spread by the purge queue's backoff (about 3 days, like
  Graphile's), and the queue's `exclusive` policy dedupes the key.

## `streamer.ts` (`listenChannel`)

- **What:** `listenChannel(pool, channel, onPayload, options)` keeps its
  signature but subscribes to `listenHubFor(pool)` (`packages/world-pgboss/src/listen-hub.ts`)
  instead of opening a dedicated `pg.Client` per channel. The `connection
  lost` and `connection restored` warnings, `onDisconnect` and `onReconnect`
  are kept; the reconnect delay grows from 1 s up to 30 s instead of staying
  at 1 s, and failed reconnect attempts are no longer logged.
  `LISTEN_RECONNECT_DELAY_MS` stays, for the stream re-read retry.
- **Why:** run-status, run-events and the streamer each held a connection
  outside the pool budget. One connection per pool, shared with the queue's
  wake listener, LISTENs on every channel and adds the listener's keepalive
  and heartbeat.

## `drizzle/migrations/0008_migrate_pgboss_to_graphile.sql`

- **What:** replaced by `SELECT 1`.
- **Why:** upstream copies pending pg-boss jobs and then runs
  `DROP SCHEMA pgboss CASCADE`, which would destroy any pg-boss schema named
  `pgboss` in the database. The migration number is kept so the journal stays
  identical to upstream. This World's pg-boss schema defaults to
  `workflow_pgboss`, and `pgboss` is refused.
