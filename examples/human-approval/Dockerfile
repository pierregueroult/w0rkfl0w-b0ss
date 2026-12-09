# syntax=docker/dockerfile:1
# Build context: the repository root (see compose.yml). The image installs this
# example and workflow-world-pgboss from the workspace, builds both, and runs
# the example in place.
FROM node:22.23.5-bookworm-slim AS base
RUN npm install --global pnpm@12.28.0

FROM base AS build
WORKDIR /repo
# Every manifest of the workspace, so the frozen lockfile matches it.
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml tsconfig.base.json ./
COPY packages/world-pgboss/package.json packages/world-pgboss/
COPY packages/bench/package.json packages/bench/
COPY examples/basic/package.json examples/basic/
COPY examples/distributed/package.json examples/distributed/
COPY examples/human-approval/package.json examples/human-approval/
RUN pnpm install --frozen-lockfile --filter "workflow-world-pgboss-example-human-approval..."
COPY packages/world-pgboss/ packages/world-pgboss/
RUN pnpm --filter workflow-world-pgboss build
COPY examples/human-approval/ examples/human-approval/
ENV NEXT_TELEMETRY_DISABLED=1
RUN pnpm --filter workflow-world-pgboss-example-human-approval build

FROM base AS app
COPY --from=build --chown=node:node /repo /repo
WORKDIR /repo/examples/human-approval
USER node
ENV NODE_ENV=production \
    NEXT_TELEMETRY_DISABLED=1 \
    PORT=3000 \
    WORKFLOW_TARGET_WORLD=workflow-world-pgboss
EXPOSE 3000
# The World delivers each message to http://127.0.0.1:$PORT: listen on every interface.
CMD ["node_modules/.bin/next", "start", "--hostname", "0.0.0.0"]
