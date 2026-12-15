# Security

## What the World protects

The World delivers each queue message to the app's own route (`/.well-known/workflow/v1/flow`). Two checks decide whether that route runs a delivery:

1. The queue key: the request must carry the app's key in `x-workflow-auth`.
2. The active job: the request must name a pg-boss job that is claimed right now.

The World declares `queueAuthMode: 'loopback'`, the SDK's contract for a World that delivers over the local network. The SDK runtime compares the key in constant time and answers 401 `QUEUE_AUTH_REFUSED` on a mismatch.

## The queue key

- It is a random key in the format of the SDK's `generateQueueAuthKey` (43 base64url characters).
- By default it lives in one row of `<WORKFLOW_PGBOSS_SCHEMA>.queue_auth_key`. The first process to start writes it. Every process of the app reads the same row, so a delivery sent by any of them is accepted by all of them, without configuration.
- A key from `WORKFLOW_PGBOSS_QUEUE_AUTH_KEY` replaces the row. It is checked at startup for its format, never written to the database, and never repeated in an error message.
- Two apps on two databases have different keys: a key of another database is refused (`packages/world-pgboss/test/world.test.ts`, "the key of another database is refused").
- A role without grants on the schema cannot read the table (`packages/world-pgboss/test/world.test.ts`, "a role without grants cannot read the key table").

### Rotation

```sh
npx workflow-world-pgboss rotate-key
```

The command writes a new key and sends a `NOTIFY` on channel `workflow_queue_auth_key` (payload: the schema) in the same transaction. Each running process reads the new key at once, and again whenever its LISTEN connection comes back, since a notification sent while it was down is lost. The old key is refused from then on, with no grace period: a leaked key does not stay valid.

A delivery refused during a rotation reads the key again, and is sent once more at once if the key changed. It succeeds in the same attempt.

`rotate-key` refuses to run while `WORKFLOW_PGBOSS_QUEUE_AUTH_KEY` is set. Change the variable and restart the processes instead.

## Replay protection

Holding the key is not enough to run a delivery. Each delivery also carries `x-workflow-pgboss-queue`, `x-workflow-pgboss-job` and `x-workflow-pgboss-retry`. A caller cannot set these headers or `x-workflow-auth` through message headers. The receiving route runs the handler only if the headers name a job in state `active`, at that retry count, whose message id matches `x-vqs-message-id`. Otherwise it answers 409 `DELIVERY_NOT_ACTIVE`. If the check cannot run, it answers 503 `DELIVERY_CHECK_FAILED` and the queue retries.

A delivery that the process is making itself skips the query: its job is claimed and not yet settled, so the answer would be the same.

The check is turned off only when `WORKFLOW_QUEUE_AUTH=off` and `WORKFLOW_EXPERIMENTAL_DYNAMIC_WORKFLOWS` is not `1` or `true`. With dynamic workflows on, `off` has no effect, because a forged delivery could run stored dynamic code.

Tests: `packages/world-pgboss/test/queue.test.ts`, describe "the active-job check".

## What is not authenticated

- **`resumeHook` does not authenticate its caller.** The SDK's `resumeHook` (from `workflow/api`) resumes whichever hook matches the token it is given. The World does not add a check. Your app must authenticate and authorize the caller before it calls `resumeHook`, and must not expose a route that forwards a token without checking who sent it. `examples/human-approval` shows an app-level check.
- The World does not authenticate your own HTTP routes (start a run, read a run). That is the app's job.
- The queue key proves a delivery comes from this app's queue. It does not protect a message body: the loopback hop is plain HTTP on `127.0.0.1`.
- The World never delivers to another host, so there is no TLS option.

## Database roles

- Use one database per app, with its own role that has rights only on that database. The queue key row, the storage and the queues are then isolated by PostgreSQL itself. `LISTEN/NOTIFY` channels are per database.
- `migrate` creates schemas and tables (`workflow`, `workflow_drizzle`, the pg-boss schema, `queue_auth_key`), so run it with a role that may create them. It takes an advisory lock so that concurrent runs are safe.
- At runtime, the World reads and writes those tables, and `start()` creates the pg-boss queues if they are missing, through pg-boss's `create_queue()` SQL function.
- The minimal grant set for a runtime role with no DDL rights is not tested. No test runs the World under a restricted role, apart from the key-table read check above.
- Do not name the pg-boss schema `pgboss`: the config refuses it.

## What is stored

In PostgreSQL, unencrypted unless encryption keys are set:

- Storage tables (schema `workflow`): events, runs, steps, hooks and stream chunks, including workflow inputs, step arguments and results, hook payloads and errors, as the SDK sends them.
- pg-boss job rows (schema `WORKFLOW_PGBOSS_SCHEMA`): the message body, base64 encoded, with its message id, run id and headers supplied by the caller.
- The queue key, in `queue_auth_key`, unless it comes from the environment.

With `WORKFLOW_PGBOSS_ENCRYPTION_KEYS` (or a `getEncryptionKeyForRun` option), the SDK encrypts workflow inputs and outputs, step inputs and outputs, hook payloads and streams with AES-256-GCM before they reach the World (SDK documentation, `docs/content/docs/v4/errors/runtime-decryption-failed.mdx` of `vercel/workflow`). Each run gets its own key, derived from the root key with HKDF-SHA256 and the run id (vendor `encryption.ts`). Covered by `packages/world-pgboss/test/encryption.test.ts`.

What stays in clear whatever the keys: run, step and hook ids, workflow and step names, statuses, timings, attributes, hook tokens, lock keys and rate limit keys. Do not put secrets or personal data in those.

Key handling:

- The root keys are secrets. Keep them in a secret store, not in versioned files. A malformed list is refused at startup with a message that names the entry's id, never a key (`packages/world-pgboss/test/config.test.ts`).
- Rotate by adding an entry with a later `from`: runs created before it keep their key. Never remove an entry while runs encrypted with it are kept, or their payloads cannot be read.
- Runs created before the first `from` (or under a `key: null` entry) stay in clear, and are not encrypted afterward.

Without keys, use PostgreSQL or disk encryption, and do not put secrets in workflow inputs or step results.

Logs: the World writes no message payload. Its own log lines are the recovery warnings and errors (run id, number of dead letters, error text). Configuration errors never print the value. The CLI replaces the connection string with `<connection string>` in any message.
