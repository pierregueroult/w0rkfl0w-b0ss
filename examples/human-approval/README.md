# human-approval (Next.js)

An order of a fictional online shop that waits for a person's approval ([`workflows/purchase-approval.ts`](workflows/purchase-approval.ts)),
on Next.js with `withWorkflow`, as in the SDK's [Next.js guide](https://workflow-sdk.dev/docs/getting-started/next).

The workflow creates a hook with the token `approval:<requestId>`, awaits `hook.getConflict()` so the hook
is registered before anything else, then suspends until a decision arrives, and records it in a step.
No process is held while it waits.

`resumeHook` does not authenticate its caller: anyone who can call it with the token decides. The
decision route therefore checks `Authorization: Bearer <APPROVER_TOKEN>` first
([`lib/approver-auth.ts`](lib/approver-auth.ts)), and refuses every caller when the variable is unset or
shorter than 16 characters. A hook made with `createHook` (not `createWebhook`) is not reachable through
the public `/.well-known/workflow/v1/webhook/:token` route; the smoke test checks it.

- [`instrumentation.ts`](instrumentation.ts) calls `world.start()` at boot (Node.js runtime only).
- `POST /api/approvals` with `{"orderId": "<order id>", "amount": <number>}` returns `requestId` and `runId`.
- `GET /api/approvals/:requestId` (approver token) returns whether the request still waits for a decision.
- `POST /api/approvals/:requestId/decision` (approver token) with `{"approved": true|false, "approver"?: "<name>"}`
  resumes the hook; 404 when no decision is pending.
- `GET /api/runs/:runId` returns the run's `status`, and its `result` once `completed`.
- `GET /api/health` answers 200 when the World reaches a migrated database.

## With Docker Compose

```bash
cp .env.example .env   # then set APPROVER_TOKEN, e.g. openssl rand -base64 32
docker compose up --build

curl -X POST localhost:3000/api/approvals -H 'content-type: application/json' \
  -d '{"orderId":"ord_3001","amount":1250}'
curl -X POST localhost:3000/api/approvals/<requestId>/decision \
  -H "authorization: Bearer $APPROVER_TOKEN" -H 'content-type: application/json' \
  -d '{"approved":true,"approver":"Camille Vasseur"}'
curl localhost:3000/api/runs/<runId>

docker compose down -v
```

`HOST_PORT` changes the published port (default 3000).

## Locally

Needs Node.js 22.12 or later, pnpm and a PostgreSQL database.

```bash
# From the repository root: install the workspace and build the World
pnpm install && pnpm build

cd examples/human-approval
docker run --rm -d --name workflow-postgres -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=workflow -e POSTGRES_PASSWORD=workflow -e POSTGRES_DB=workflow postgres:17
cp .env.example .env   # then set APPROVER_TOKEN
node --env-file=.env node_modules/workflow-world-pgboss/dist/cli.js migrate

pnpm dev
# or: pnpm build && pnpm start
```

The image runs `next start --hostname 0.0.0.0`: the World delivers each message to
`http://127.0.0.1:$PORT`, so the server must listen on the loopback interface. The app is not built as
`output: "standalone"`: the SDK loads the World by name at run time, which the standalone trace does
not follow.

## Environment

| Variable                       | Value                                                                           |
| ------------------------------ | ------------------------------------------------------------------------------- |
| `APPROVER_TOKEN`               | Secret an approver sends as `Authorization: Bearer ...` (16 characters or more) |
| `WORKFLOW_TARGET_WORLD`        | `workflow-world-pgboss` (set in the image)                                      |
| `WORKFLOW_PGBOSS_DATABASE_URL` | PostgreSQL connection string                                                    |
| `PORT`                         | HTTP port, also where the World delivers its messages (3000)                    |

See [`.env.example`](.env.example) and, for every other `WORKFLOW_PGBOSS_*` variable, [`src/config.ts`](../../src/config.ts).
