#!/usr/bin/env bash
# scripts/bench-cross-system-r3.sh — runs the shared bench subset
# against three R=3 clusters sequentially (never all at once; nine
# broker containers on one laptop produce numbers dominated by
# resource contention, not architecture).
#
# Scope matches what docs/bench/vs-nats.md and docs/bench/vs-redpanda.md
# quote plus what docs/bench/vs-cluster.md measures, so the resulting
# docs/bench/vs-cluster-r3.md slots directly alongside them.
#
# The three systems:
#   holocron     — native ./bin/holocrond --cluster (3 processes)
#   nats-r3      — docker compose --profile nats-r3 (JetStream)
#   redpanda-r3  — docker compose --profile redpanda-r3 (Kafka API)
#
# Output: docs/bench/reports/<timestamp>-cross-system-r3/{holocron,nats,redpanda}.txt
#
# NOT published numbers — a laptop snapshot carries the caveats
# documented in docs/bench/vs-cluster.md. Run on a dedicated Linux
# bench target for canonical cross-system comparison.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

BIN="$ROOT/bin/holocrond"
if [[ ! -x "$BIN" ]]; then
  echo "building $BIN"
  make build >&2
fi

STAMP="$(date -u +%Y-%m-%dT%H-%M-%SZ)"
OUT="docs/bench/reports/${STAMP}-cross-system-r3"
mkdir -p "$OUT"

COMPOSE="docker compose -f docker-compose.bench-peers-r3.yml"

# Shared bench subset — single-record publish, batched publish of 100,
# and the percentile-latency harness at 100 B / 1 KiB / 10 KiB (skip
# 100 KiB by default; the vs-cluster run already showed that size fits
# poorly on a laptop's temp disk).
HOLOCRON_BENCHES='BenchmarkProduce_Network|BenchmarkProduceBatch_Network|BenchmarkProduceLinger_Network'
NATS_BENCHES='BenchmarkProduce_Network_NATS|BenchmarkProduceAsync_Network_NATS'
REDPANDA_BENCHES='BenchmarkProduce_Network_Redpanda|BenchmarkProduceAsync_Network_Redpanda'
LATENCY_RE='^(100B|1024B|10240B)$'

PIDS=()
TMPDIRS=()
cleanup_native() {
  for pid in "${PIDS[@]-}"; do
    kill "$pid" 2>/dev/null || true
  done
  sleep 1
  for d in "${TMPDIRS[@]-}"; do
    rm -rf "$d"
  done
  PIDS=()
  TMPDIRS=()
}
trap cleanup_native EXIT

wait_for_port() {
  local host=$1 port=$2 timeout=${3:-120}
  local deadline=$(( $(date +%s) + timeout ))
  until nc -z "$host" "$port" 2>/dev/null; do
    if (( $(date +%s) > deadline )); then
      echo "timeout waiting for ${host}:${port} after ${timeout}s" >&2
      return 1
    fi
    sleep 1
  done
}

# ----- Holocron -----
start_holocron_cluster() {
  local d1 d2 d3
  d1=$(mktemp -d -t holocron-n1-XXXXXXXX)
  d2=$(mktemp -d -t holocron-n2-XXXXXXXX)
  d3=$(mktemp -d -t holocron-n3-XXXXXXXX)
  TMPDIRS+=("$d1" "$d2" "$d3")

  local peers="n1=127.0.0.1:19191=127.0.0.1:19091,n2=127.0.0.1:19192=127.0.0.1:19092,n3=127.0.0.1:19193=127.0.0.1:19093"

  "$BIN" --cluster --node-id=n1 --listen=127.0.0.1:19091 \
    --raft-listen=127.0.0.1:19191 --peers="$peers" --bootstrap \
    --data-dir "$d1" >"$OUT/holocron.n1.log" 2>&1 &
  PIDS+=($!)
  "$BIN" --cluster --node-id=n2 --listen=127.0.0.1:19092 \
    --raft-listen=127.0.0.1:19192 --peers="$peers" \
    --data-dir "$d2" >"$OUT/holocron.n2.log" 2>&1 &
  PIDS+=($!)
  "$BIN" --cluster --node-id=n3 --listen=127.0.0.1:19093 \
    --raft-listen=127.0.0.1:19193 --peers="$peers" \
    --data-dir "$d3" >"$OUT/holocron.n3.log" 2>&1 &
  PIDS+=($!)

  wait_for_port 127.0.0.1 19092 60
  echo ">>> sleeping 5s for Holocron leader election"
  sleep 5
}

run_holocron() {
  local outfile=$1
  echo ">>> bringing up Holocron 3-node cluster"
  start_holocron_cluster

  echo ">>> running Holocron benches → ${outfile}"
  {
    echo "# system=holocron  replicas=3  stamp=${STAMP}"
    echo "# bench: HOLOCRON_BENCH_ADDR=127.0.0.1:19092 go test ./bench -bench ${HOLOCRON_BENCHES} -benchtime=5s -run=^\$ -count=1"
    echo
    HOLOCRON_BENCH_ADDR=127.0.0.1:19092 \
      go test ./bench -bench "$HOLOCRON_BENCHES" -benchtime=5s -run=^$ -count=1 -timeout=30m
    echo
    echo "# latency: HOLOCRON_BENCH_ADDR=127.0.0.1:19092 go test ./bench -run ^TestLatency_Produce_Network\$/${LATENCY_RE} -v -count=1"
    echo
    HOLOCRON_BENCH_ADDR=127.0.0.1:19092 \
      go test ./bench -run "^TestLatency_Produce_Network\$/${LATENCY_RE}" -v -count=1 -timeout=30m
  } 2>&1 | tee "$outfile"

  echo ">>> tearing down Holocron"
  cleanup_native
}

# ----- NATS JetStream R=3 -----
run_nats() {
  local outfile=$1
  echo ">>> bringing up NATS JetStream R=3"
  $COMPOSE --profile nats-r3 up -d --build

  echo ">>> waiting for NATS on 127.0.0.1:4222"
  if ! wait_for_port 127.0.0.1 4222 180; then
    $COMPOSE --profile nats-r3 logs --tail 200 >&2
    $COMPOSE --profile nats-r3 down -v
    return 1
  fi
  echo ">>> sleeping 5s for NATS cluster formation"
  sleep 5

  echo ">>> running NATS benches → ${outfile}"
  {
    echo "# system=nats-jetstream  replicas=3  stamp=${STAMP}"
    echo "# bench: NATS_URL=nats://127.0.0.1:4222 NATS_BENCH_REPLICAS=3 go test ./bench-nats -bench ${NATS_BENCHES} -benchtime=5s -run=^\$ -count=1"
    echo
    NATS_URL=nats://127.0.0.1:4222 NATS_BENCH_REPLICAS=3 \
      go test ./bench-nats -bench "$NATS_BENCHES" -benchtime=5s -run=^$ -count=1 -timeout=30m
    echo
    echo "# latency: NATS_URL=nats://127.0.0.1:4222 NATS_BENCH_REPLICAS=3 go test ./bench-nats -run ^TestLatency_Produce_Network_NATS\$/${LATENCY_RE} -v -count=1"
    echo
    NATS_URL=nats://127.0.0.1:4222 NATS_BENCH_REPLICAS=3 \
      go test ./bench-nats -run "^TestLatency_Produce_Network_NATS\$/${LATENCY_RE}" -v -count=1 -timeout=30m
  } 2>&1 | tee "$outfile"

  echo ">>> tearing down NATS"
  $COMPOSE --profile nats-r3 down -v
}

# ----- Redpanda RF=3 -----
run_redpanda() {
  local outfile=$1
  echo ">>> bringing up Redpanda RF=3"
  $COMPOSE --profile redpanda-r3 up -d --build

  echo ">>> waiting for Redpanda on 127.0.0.1:9092"
  if ! wait_for_port 127.0.0.1 9092 180; then
    $COMPOSE --profile redpanda-r3 logs --tail 200 >&2
    $COMPOSE --profile redpanda-r3 down -v
    return 1
  fi
  echo ">>> sleeping 10s for Redpanda cluster formation"
  sleep 10

  echo ">>> running Redpanda benches → ${outfile}"
  {
    echo "# system=redpanda  replication_factor=3  stamp=${STAMP}"
    echo "# bench: REDPANDA_BROKERS=127.0.0.1:9092 REDPANDA_BENCH_REPLICATION_FACTOR=3 go test ./bench-redpanda -bench ${REDPANDA_BENCHES} -benchtime=5s -run=^\$ -count=1"
    echo
    REDPANDA_BROKERS=127.0.0.1:9092 REDPANDA_BENCH_REPLICATION_FACTOR=3 \
      go test ./bench-redpanda -bench "$REDPANDA_BENCHES" -benchtime=5s -run=^$ -count=1 -timeout=30m
    echo
    echo "# latency: REDPANDA_BROKERS=127.0.0.1:9092 REDPANDA_BENCH_REPLICATION_FACTOR=3 go test ./bench-redpanda -run ^TestLatency_Produce_Network_Redpanda\$/${LATENCY_RE} -v -count=1"
    echo
    REDPANDA_BROKERS=127.0.0.1:9092 REDPANDA_BENCH_REPLICATION_FACTOR=3 \
      go test ./bench-redpanda -run "^TestLatency_Produce_Network_Redpanda\$/${LATENCY_RE}" -v -count=1 -timeout=30m
  } 2>&1 | tee "$outfile"

  echo ">>> tearing down Redpanda"
  $COMPOSE --profile redpanda-r3 down -v
}

# ----- Sequential run -----
run_holocron "$OUT/holocron.txt"
run_nats     "$OUT/nats.txt"
run_redpanda "$OUT/redpanda.txt"

echo
echo "reports written to ${OUT}"
