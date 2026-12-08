#!/usr/bin/env bash
# scripts/bench-single-vs-cluster.sh — runs the shared bench subset
# against a native single `holocrond` and then against a native
# 3-node Raft cluster, capturing per-profile output under
# docs/bench/reports/.
#
# Both profiles run as native host binaries (no Docker). The single
# broker listens on :19092; the cluster listens on :19091/:19092/:19093
# with Raft on :19191/:19192/:19193. Bench client dials :19092 in both
# cases (same wire port — single: the only node, cluster: n2, which
# may or may not be leader).
#
# Native execution avoids the macOS Docker Desktop VM hop, so the
# single-vs-cluster delta reflects Raft overhead on the same hardware
# with no containerization bias on either side.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

BIN="$ROOT/bin/holocrond"
if [[ ! -x "$BIN" ]]; then
  echo "building $BIN"
  make build >&2
fi

STAMP="$(date -u +%Y-%m-%dT%H-%M-%SZ)"
OUT="docs/bench/reports/${STAMP}-single-vs-cluster"
mkdir -p "$OUT"

BENCHES='BenchmarkProduce_Network|BenchmarkProduceBatch_Network|BenchmarkProduceLinger_Network'
LATENCY_TESTS='^TestLatency_Produce_Network$'

PIDS=()
TMPDIRS=()
cleanup() {
  for pid in "${PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  # Give brokers a moment to flush before wiping their data dirs.
  sleep 1
  for d in "${TMPDIRS[@]}"; do
    rm -rf "$d"
  done
  PIDS=()
  TMPDIRS=()
}
trap cleanup EXIT

wait_for_port() {
  local host=$1 port=$2 timeout=${3:-60}
  local deadline=$(( $(date +%s) + timeout ))
  until nc -z "$host" "$port" 2>/dev/null; do
    if (( $(date +%s) > deadline )); then
      echo "timeout waiting for ${host}:${port} after ${timeout}s" >&2
      return 1
    fi
    sleep 1
  done
}

start_single() {
  local d
  d=$(mktemp -d -t holocron-single-XXXXXXXX)
  TMPDIRS+=("$d")
  "$BIN" --data-dir "$d" --listen 127.0.0.1:19092 \
    >"$OUT/single.broker.log" 2>&1 &
  PIDS+=($!)
  wait_for_port 127.0.0.1 19092 60
}

start_cluster() {
  local d1 d2 d3
  d1=$(mktemp -d -t holocron-n1-XXXXXXXX)
  d2=$(mktemp -d -t holocron-n2-XXXXXXXX)
  d3=$(mktemp -d -t holocron-n3-XXXXXXXX)
  TMPDIRS+=("$d1" "$d2" "$d3")

  local peers="n1=127.0.0.1:19191=127.0.0.1:19091,n2=127.0.0.1:19192=127.0.0.1:19092,n3=127.0.0.1:19193=127.0.0.1:19093"

  "$BIN" --cluster --node-id=n1 --listen=127.0.0.1:19091 \
    --raft-listen=127.0.0.1:19191 --peers="$peers" --bootstrap \
    --data-dir "$d1" >"$OUT/cluster.n1.log" 2>&1 &
  PIDS+=($!)
  "$BIN" --cluster --node-id=n2 --listen=127.0.0.1:19092 \
    --raft-listen=127.0.0.1:19192 --peers="$peers" \
    --data-dir "$d2" >"$OUT/cluster.n2.log" 2>&1 &
  PIDS+=($!)
  "$BIN" --cluster --node-id=n3 --listen=127.0.0.1:19093 \
    --raft-listen=127.0.0.1:19193 --peers="$peers" \
    --data-dir "$d3" >"$OUT/cluster.n3.log" 2>&1 &
  PIDS+=($!)

  wait_for_port 127.0.0.1 19092 60
  # Leader election RTTs before first publish succeeds.
  echo ">>> sleeping 5s for cluster leader election"
  sleep 5
}

run_benches() {
  local profile=$1 outfile=$2
  echo ">>> running benches against ${profile} → ${outfile}"
  {
    echo "# profile=${profile}  stamp=${STAMP}"
    echo "# go: $(go version)"
    echo "# bench: HOLOCRON_BENCH_ADDR=127.0.0.1:19092 go test ./bench -bench ${BENCHES} -benchtime=5s -run=^\$ -count=1"
    echo
    HOLOCRON_BENCH_ADDR=127.0.0.1:19092 \
      go test ./bench -bench "$BENCHES" -benchtime=5s -run=^$ -count=1 -timeout=20m
    echo
    echo "# latency: HOLOCRON_BENCH_ADDR=127.0.0.1:19092 go test ./bench -run ${LATENCY_TESTS} -v -count=1"
    echo
    HOLOCRON_BENCH_ADDR=127.0.0.1:19092 \
      go test ./bench -run "$LATENCY_TESTS" -v -count=1 -timeout=20m
  } 2>&1 | tee "$outfile"
}

echo ">>> bringing up single-node profile"
start_single
run_benches single "$OUT/single.txt"
echo ">>> tearing down single"
cleanup

echo ">>> bringing up 3-node cluster profile"
start_cluster
run_benches cluster "$OUT/cluster.txt"
echo ">>> tearing down cluster"
cleanup

echo
echo "reports written to ${OUT}"
