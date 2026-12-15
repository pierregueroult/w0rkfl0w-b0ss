# distributed (Hono, built by Nitro)

One image, two roles, as in the SDK's [Hono guide](https://workflow-sdk.dev/docs/getting-started/hono)
(Nitro builds the Hono app: `routes: { "/**": "./src/index.ts" }`).

- `producer` (`WORKFLOW_PGBOSS_MODE=producer`) serves the HTTP API, starts runs and reads them. It sends
  messages to the queue and consumes none.
- `worker-1` and `worker-2` (`WORKFLOW_PGBOSS_MODE=worker`) consume the queue. Each delivers the messages
  it claims to its own HTTP server at `http://127.0.0.1:$PORT`: a worker runs the same app as the
  producer, without a published port.

The workflow ([`workflows/fulfill-order.ts`](workflows/fulfill-order.ts)) fulfills an order of a fictional online shop. It has four steps of about 4 s each,
and each step records the host that ran it. Kill the worker holding a run: once its job's heartbeat
lapses, the job is retried and the surviving worker finishes the run. The Compose file sets
`WORKFLOW_PGBOSS_HEARTBEAT_SECONDS=10` (the floor) and `WORKFLOW_PGBOSS_MONITOR_SECONDS=2`, so the
takeover takes seconds rather than the default half-minute or more. A step cut off by the kill runs
again: steps must be safe to retry.

A second workflow ([`workflows/reserve-stock.ts`](workflows/reserve-stock.ts)) shows a lock between processes:
the shop keeps one stock of the item, and every reservation holds it with `experimental_lock("stock", { concurrency: 1 })`
while a step of about 1.5 s takes the items out, then releases it. Reservations started together run on both workers,
one at a time; each result records when its step held the stock, where, and the slot's `fencingToken`.
`examples/smoke.sh distributed` starts four and checks that no two holds overlap.

- [`plugins/start-world.ts`](plugins/start-world.ts) calls `world.start()` at boot in every role.
- `POST /api/runs` with `{"orderId": "<id>", "item": "<item>", "quantity": <1-30>}` starts a run and returns its `runId`.
- `POST /api/stock-reservations` with the same body starts a reservation that waits for the stock.
- `GET /api/runs/:id` returns the run's `status`, and its `result` (with each step's worker) once `completed`.
- `GET /api/health` answers 200 when the World reaches a migrated database.

## With Docker Compose

```bash
docker compose up --build
curl -X POST localhost:3000/api/runs -H 'content-type: application/json' -d '{"orderId":"ord_1001","item":"desk lamp","quantity":3}'
docker compose kill worker-1      # within the next ~15 s
curl localhost:3000/api/runs/<runId>
for n in 1 2 3; do curl -X POST localhost:3000/api/stock-reservations -H 'content-type: application/json' -d "{\"orderId\":\"ord_200$n\",\"item\":\"desk lamp\",\"quantity\":$n}"; done
docker compose down -v
```

The run lands on whichever worker claims it first; `examples/smoke.sh distributed` stops `worker-2`
before starting the run, so the run is on `worker-1` when it is killed. `HOST_PORT` changes the published
port (default 3000).

## Locally

Needs Node.js 22.22 or later, pnpm and a PostgreSQL database.

```bash
# From the repository root: install the workspace and build the World
pnpm install && pnpm build

cd examples/distributed
docker run --rm -d --name workflow-postgres -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=workflow -e POSTGRES_PASSWORD=workflow -e POSTGRES_DB=workflow postgres:17
cp .env.example .env
node --env-file=.env node_modules/workflow-world-pgboss/dist/cli.js migrate
pnpm build

# One terminal each: variables set on the command line win over .env
WORKFLOW_PGBOSS_MODE=producer PORT=3000 node --env-file=.env .output/server/index.mjs
WORKFLOW_PGBOSS_MODE=worker PORT=3001 node --env-file=.env .output/server/index.mjs
WORKFLOW_PGBOSS_MODE=worker PORT=3002 node --env-file=.env .output/server/index.mjs
```

## Environment

| Variable                            | Value                                                                  |
| ----------------------------------- | ---------------------------------------------------------------------- |
| `WORKFLOW_PGBOSS_MODE`              | `producer`, `worker`, or `all-in-one` (both, the default)              |
| `WORKFLOW_TARGET_WORLD`             | `workflow-world-pgboss` (set in the image)                             |
| `WORKFLOW_PGBOSS_DATABASE_URL`      | PostgreSQL connection string                                           |
| `WORKFLOW_PGBOSS_HEARTBEAT_SECONDS` | How long a dead worker's job stays claimed (10 to 1209600, default 30) |
| `WORKFLOW_PGBOSS_MONITOR_SECONDS`   | How often expired claims are looked for (default 10)                   |
| `PORT`                              | HTTP port, also where a worker delivers its messages (3000)            |

See [`.env.example`](.env.example) and, for every other `WORKFLOW_PGBOSS_*` variable, [`src/config.ts`](../../src/config.ts).
