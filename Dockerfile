# syntax=docker/dockerfile:1.7

# --- build stage ---
FROM golang:1.27-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS build
WORKDIR /src

# Cache go.mod/go.sum download separately from source so editing source
# code doesn't bust the module-download layer.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .

# Build EVERY cmd/* binary (cmd/api, cmd/mcp, cmd/a2a, cmd/planning-projector and
# cmd/planning-reports) by
# looping over the cmd/ directories, so a new composition root can never be
# merged with a Dockerfile that silently forgets to build it (CI skips the
# image build on non-main PRs, so the first symptom would otherwise be a
# CrashLoopBackOff on `exec: "/app/<binary>": no such file or directory`).
# Each binary lands in /out/<dirname>.
# BuildKit cache mounts for the module and build caches speed up repeat
# builds in CI without baking the cache into the image layers.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    mkdir -p /out; \
    for d in cmd/*/; do \
        name="$(basename "$d")"; \
        echo "building ${name}"; \
        CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o "/out/${name}" "./cmd/${name}"; \
    done

# --- runtime stage ---
FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b AS runtime
RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates tzdata && \
    addgroup -g 1000 -S app && adduser -u 1000 -S app -G app
WORKDIR /app
# Every binary built above (api, mcp, a2a, planning-projector, planning-reports)
# -> /app/<name>.
COPY --from=build --chown=app:app /out/ ./
# The service's golang-migrate files live under internal/; the chart sets
# MIGRATIONS_PATH=migrations (relative to /app), matching the siblings' layout.
COPY --from=build --chown=app:app /src/internal/adapters/outbound/postgres/migrations ./migrations
# The ANALYTICAL database's own migrations (ADR 0005), applied only by
# planning-projector; ANALYTICS_MIGRATIONS_PATH defaults to this directory.
COPY --from=build --chown=app:app /src/analytics/migrations ./analytics/migrations
USER 1000
# 8080 api, 8090 mcp, 8091 planning-projector admin, 8092 planning-reports, 8093 a2a.
EXPOSE 8080 8090 8091 8092 8093
ENTRYPOINT ["./api"]
