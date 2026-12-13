# syntax=docker/dockerfile:1
# Build from the repository root: docker build -f apps/admin/Dockerfile .
ARG NODE_IMAGE=node:24.12.0-slim

FROM ${NODE_IMAGE} AS base
ENV PNPM_HOME=/pnpm
ENV PATH=$PNPM_HOME:$PATH
RUN npm install -g pnpm@12.18.0 turbo@2.11.11
WORKDIR /app

FROM base AS prepare
COPY . .
RUN turbo prune @patina/admin --docker

FROM base AS builder
COPY --from=prepare /app/out/json/ ./
RUN --mount=type=cache,id=pnpm-store,target=/pnpm/store \
    pnpm install --frozen-lockfile --store-dir=/pnpm/store
COPY --from=prepare /app/out/full/ ./
RUN pnpm turbo run build --filter=@patina/admin

FROM ${NODE_IMAGE} AS runner
LABEL org.opencontainers.image.source=https://github.com/sezzlee/patina
ENV NODE_ENV=production
ENV PORT=3000
WORKDIR /app
COPY --link --from=builder --chown=1000:1000 /app /app
WORKDIR /app/apps/admin
USER node
EXPOSE 3000
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["node", "-e", "fetch('http://127.0.0.1:' + (process.env.PORT || 3000) + '/health').then((r) => process.exit(r.ok ? 0 : 1), () => process.exit(1))"]
CMD ["node_modules/.bin/srvx", "--prod", "-s", "../client", "dist/server/server.js"]
