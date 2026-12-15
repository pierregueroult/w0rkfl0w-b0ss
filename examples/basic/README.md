# basic (Nitro)

A workflow with three steps and a durable `sleep` that places an order of a fictional online shop ([`workflows/place-order.ts`](workflows/place-order.ts)),
on Nitro v3 with `workflow/nitro`, as in the SDK's
[Nitro guide](https://workflow-sdk.dev/docs/getting-started/nitro).

- [`server/plugins/start-world.ts`](server/plugins/start-world.ts) calls `world.start()` at boot.
- `POST /api/runs` with `{"orderId": "<order id>"}` starts a run and returns its `runId`.
- `GET /api/runs/:id` returns the run's `status`, and its `result` once `completed`.
- `GET /api/health` answers 200 when the World reaches a migrated database.

## With Docker Compose

```bash
docker compose up --build
curl -X POST localhost:3000/api/runs -H 'content-type: application/json' -d '{"orderId":"ord_1001"}'
curl localhost:3000/api/runs/<runId>
docker compose down -v
```

`HOST_PORT` changes the published port (default 3000).

## Locally

Needs Node.js 22.22 or later, pnpm and a PostgreSQL database.

```bash
# From the repository root: install the workspace and build the World
pnpm install && pnpm build

cd examples/basic
docker run --rm -d --name workflow-postgres -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=workflow -e POSTGRES_PASSWORD=workflow -e POSTGRES_DB=workflow postgres:17
cp .env.example .env
node --env-file=.env node_modules/workflow-world-pgboss/dist/cli.js migrate

pnpm dev
# or: pnpm build && node --env-file=.env .output/server/index.mjs
```

## Environment

| Variable                       | Value                                                        |
| ------------------------------ | ------------------------------------------------------------ |
| `WORKFLOW_TARGET_WORLD`        | `workflow-world-pgboss` (set in the image)                   |
| `WORKFLOW_PGBOSS_DATABASE_URL` | PostgreSQL connection string                                 |
| `PORT`                         | HTTP port, also where the World delivers its messages (3000) |

See [`.env.example`](.env.example) and, for every other `WORKFLOW_PGBOSS_*` variable, [`src/config.ts`](../../src/config.ts).
