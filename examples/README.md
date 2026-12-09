# Examples

Three runnable apps on `workflow-world-pgboss`, each with its own Docker Compose stack
(PostgreSQL 17, a one-shot `migrate` service, the app). All data in them is invented.

| Example                             | Framework             | Shows                                                                                                                                      |
| ----------------------------------- | --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| [`basic`](basic/)                   | Nitro                 | A workflow with three steps and a durable `sleep`, started and read over HTTP                                                              |
| [`human-approval`](human-approval/) | Next.js               | A hook that waits for a person's decision, resumed only by a caller holding an approver secret                                             |
| [`distributed`](distributed/)       | Hono (built by Nitro) | One image in two roles: a `producer` that starts runs and two `worker`s that run them; kill a worker mid-run and the other one finishes it |

## Quick start

```bash
cd examples/basic
docker compose up --build
curl -X POST localhost:3000/api/runs -H 'content-type: application/json' -d '{"name":"Auberge de Marnegrise"}'
curl localhost:3000/api/runs/<runId>
docker compose down -v
```

`human-approval` needs an approver secret first: `cp .env.example .env` and set `APPROVER_TOKEN`.

## How each example gets the World

Each example is a member of this repository's pnpm workspace and depends on the package with
`"workflow-world-pgboss": "workspace:*"`. An app outside this repository installs the published package
instead.

- **Docker**: the build context is the repository root. Each `Dockerfile` installs the example and the
  package from the workspace lockfile, builds the package, then the example. Nothing has to exist on the
  host but Docker.
- **Local run**: `pnpm install && pnpm build` at the repository root, then run the example from its folder.

Versions: `workflow` 5.9.0 (the SDK line this World targets), Nitro 3.0.261103-rc (Nitro v3 has no
stable release yet; this is its `latest` tag, as the SDK's Nitro and Hono guides use), Next.js 16.5.1,
React 19.3.1, Hono 5.0.0, Node.js 22 (`node:22.23.5-bookworm-slim`), pnpm 12.28.0.

## What every app does

- Selects the World with `WORKFLOW_TARGET_WORLD=workflow-world-pgboss` and reads the database URL
  from `WORKFLOW_PGBOSS_DATABASE_URL`. Every `WORKFLOW_PGBOSS_*` variable is described in
  [`src/config.ts`](../src/config.ts).
- Calls `world.start()` at boot (a Nitro plugin, or Next.js `instrumentation.ts`): without it the process
  consumes no message and no run moves.
- Runs `workflow-world-pgboss migrate` before the app starts. In Compose this is the `migrate` service,
  which the app waits for (`condition: service_completed_successfully`). The migration also creates the
  table that holds the queue key every process of the app shares.
- Listens on `PORT` (3000 in the images). A consuming process delivers each message to its own HTTP
  server at `http://127.0.0.1:$PORT`, so the app must listen on the loopback interface too.
- Exposes `GET /api/health`, which answers 200 once the World reaches its database and finds the schema
  migrated. The Compose health checks call it.

## Smoke test

```bash
examples/smoke.sh basic
examples/smoke.sh human-approval
examples/smoke.sh distributed
```

Each run builds and starts the stack under its own Compose project (`smoke-<example>`), drives one run
to completion (timeout 180 s), prints `PASS: <example>` or `FAIL: <example>` with the last logs, and
always removes the stack and its volumes. It exits 0 only on `PASS`. `SMOKE_PORT` (default 3900) sets
the host port. It needs Docker with Compose v2, and curl.

- `basic`: starts a run and waits for it to complete.
- `human-approval`: starts a request, waits for its hook, checks that the public webhook route and a
  wrong approver token are both refused, decides with the right token, and checks the recorded decision.
- `distributed`: stops `worker-2`, starts a run on `worker-1` alone, then six seconds in (in the middle of
  the second step) starts `worker-2` and kills `worker-1`. The run must complete with steps run on
  `worker-2`.
