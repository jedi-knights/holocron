#!/usr/bin/env bash
# Start a NATS JetStream broker on 127.0.0.1:4222 for the comparative
# benchmarks under ./bench-nats. Safe to run multiple times — if a
# container is already up on the same name, nothing happens.
#
# Usage:
#   scripts/start-nats.sh                    # start
#   scripts/start-nats.sh stop               # stop and remove
#
# Image: nats:2.10 with -js (JetStream) enabled.

set -euo pipefail

NAME=bench-nats
IMAGE=nats:2.10
PORT=4222

cmd=${1:-start}

case "$cmd" in
  start)
    if docker ps --format '{{.Names}}' | grep -q "^${NAME}\$"; then
      echo "already running: ${NAME}"
      exit 0
    fi
    docker run -d --rm \
      --name "$NAME" \
      -p "${PORT}:${PORT}" \
      "$IMAGE" -js
    echo "started ${NAME} on 127.0.0.1:${PORT}"
    ;;
  stop)
    if docker ps --format '{{.Names}}' | grep -q "^${NAME}\$"; then
      docker stop "$NAME" >/dev/null
      echo "stopped ${NAME}"
    else
      echo "not running: ${NAME}"
    fi
    ;;
  *)
    echo "usage: $0 [start|stop]" >&2
    exit 1
    ;;
esac
