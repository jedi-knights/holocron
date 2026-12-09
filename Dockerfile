# Multi-stage build for the holocrond broker and holocron-registry daemons.
#
# Both binaries are built in one `build` stage; final images select
# between them via `--target holocrond` or `--target holocron-registry`.
#
# The whole workspace is copied rather than an enumerated list of
# modules. That list is what broke this file before: go.work gained
# `bench`, `bench-nats`, `bench-redpanda`, `kv`, `object` and
# `scripts/wire-capture`, the COPY lines did not, and `go build` then
# failed on a workspace whose `use` directives pointed at directories
# that were never copied in. Caching comes from BuildKit cache mounts
# below instead, which survive source changes and do not drift.

FROM golang:1.23-alpine AS build
WORKDIR /src

COPY . .

# GOCACHE and the module cache are mounted rather than baked into
# layers, so a source edit reuses both.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" \
      -o /out/holocrond ./broker/cmd/holocrond \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" \
      -o /out/holocron-registry ./registry/cmd/holocron-registry

# The data directory has to exist in the image, owned by the user the
# final stage runs as. Docker chowns a fresh named volume to match the
# mount point it finds in the image — and creates it owned by root when
# it finds nothing, which leaves holocrond unable to write its own data
# directory.
RUN mkdir -p /data/holocron

# --- holocrond: the broker daemon --------------------------------------
FROM gcr.io/distroless/static:nonroot AS holocrond
COPY --from=build /out/holocrond /usr/local/bin/holocrond
COPY --from=build --chown=nonroot:nonroot /data/holocron /var/lib/holocron
USER nonroot:nonroot
# 9092 wire · 9093 metrics · 9094 inspection API · 9192 Raft
EXPOSE 9092 9093 9094 9192
ENTRYPOINT ["/usr/local/bin/holocrond"]

# --- holocron-registry: the schema-registry daemon ---------------------
FROM gcr.io/distroless/static:nonroot AS holocron-registry
COPY --from=build /out/holocron-registry /usr/local/bin/holocron-registry
USER nonroot:nonroot
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/holocron-registry"]
