# syntax=docker/dockerfile:1.7
# One image for the server and for execution environments. Execution
# environments receive only an agentfs API token: no database or object
# store credentials.
FROM golang:1.27.1-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM ubuntu:24.04 AS runtime
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates fuse3 git ripgrep fd-find findutils curl jq time procps psmisc \
      build-essential pkg-config autoconf automake libtool libacl1-dev \
      python3 fio hyperfine e2fsprogs zfsutils-linux nbd-client kmod attr \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/bin/fdfind /usr/local/bin/fd
COPY --from=node:22-bookworm-slim /usr/local/bin/node /usr/local/bin/node
COPY --from=node:22-bookworm-slim /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
    && npm install -g pnpm@11 typescript@5 >/dev/null 2>&1 && node --version && pnpm --version
COPY --from=build /usr/local/go /usr/local/go
ENV PATH=/usr/local/go/bin:/root/go/bin:$PATH GOTOOLCHAIN=local
COPY --from=build /out/ /usr/local/bin/
WORKDIR /work
