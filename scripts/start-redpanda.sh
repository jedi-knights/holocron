#!/usr/bin/env bash
# Start a single-node Redpanda broker on 127.0.0.1:9092 for the
# comparative benchmarks under ./bench-redpanda. Safe to run multiple
# times — a running container of the same name is a no-op.
#
# Usage:
#   scripts/start-redpanda.sh                    # start
#   scripts/start-redpanda.sh stop               # stop and remove
#
# Image: redpandadata/redpanda:v24.2.1 in dev-container mode (minimal
# flags suitable for single-node benchmarks, no extra consumers).

set -euo pipefail

NAME=bench-redpanda
IMAGE=docker.redpanda.com/redpandadata/redpanda:v24.2.1
KAFKA_PORT=9092

cmd=${1:-start}

case "$cmd" in
  start)
    if docker ps --format '{{.Names}}' | grep -q "^${NAME}\$"; then
      echo "already running: ${NAME}"
      exit 0
    fi
    docker run -d --rm \
      --name "$NAME" \
      -p "${KAFKA_PORT}:${KAFKA_PORT}" \
      "$IMAGE" \
      redpanda start \
        --mode dev-container \
        --smp 1 \
        --memory 1G \
        --overprovisioned \
        --kafka-addr "PLAINTEXT://0.0.0.0:${KAFKA_PORT}" \
        --advertise-kafka-addr "PLAINTEXT://127.0.0.1:${KAFKA_PORT}" \
      >/dev/null
    echo "started ${NAME} on 127.0.0.1:${KAFKA_PORT}"
    # Wait for Kafka API to become reachable so the first bench run
    # doesn't race the broker's startup.
    for _ in $(seq 1 30); do
      if nc -z 127.0.0.1 "$KAFKA_PORT" 2>/dev/null; then
        echo "ready"
        exit 0
      fi
      sleep 0.5
    done
    echo "warning: broker did not become ready within 15s" >&2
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
