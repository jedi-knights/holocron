.PHONY: build test lint run clean tidy fmt vet broker sdk cli examples bench bench-json bench-latency bench-vs-nats bench-vs-redpanda bench-latency-vs-nats bench-latency-vs-redpanda publish-bench jepsen

BIN_DIR := bin
GO := go

# Module-aware operations across the workspace. The workspace root is not
# itself a module, so plain `./...` won't expand from the root — every
# fmt/vet/test/lint/tidy target iterates per-module. Keep this list in
# sync with go.work.
MODULES := proto sdk broker cli connect kv object registry streams examples bench

build: broker cli

broker:
	$(GO) build -o $(BIN_DIR)/holocrond ./broker/cmd/holocrond

cli:
	$(GO) build -o $(BIN_DIR)/holocronctl ./cli/cmd/holocronctl

test:
	@for m in $(MODULES); do \
		echo "==> test $$m"; \
		(cd $$m && $(GO) test ./...) || exit 1; \
	done

# jepsen runs the fault-injection suite under -race. Tests boot a real
# 3-node hashicorp/raft cluster on loopback TCP, apply nemeses, and
# check per-partition ordering invariants. See docs/jepsen/README.md.
jepsen:
	cd broker && $(GO) test -race -count=1 -run TestJepsen ./internal/cluster/...

fmt:
	@for m in $(MODULES); do \
		(cd $$m && $(GO) fmt ./...) || exit 1; \
	done

vet:
	@for m in $(MODULES); do \
		echo "==> vet $$m"; \
		(cd $$m && $(GO) vet ./...) || exit 1; \
	done

lint: fmt vet
	@command -v staticcheck >/dev/null || { echo "staticcheck not installed: go install honnef.co/go/tools/cmd/staticcheck@latest"; exit 1; }
	@for m in $(MODULES); do \
		echo "==> staticcheck $$m"; \
		(cd $$m && staticcheck ./...) || exit 1; \
	done

tidy:
	@for m in $(MODULES); do \
		echo "==> tidy $$m"; \
		(cd $$m && $(GO) mod tidy); \
	done

run: broker
	./$(BIN_DIR)/holocrond

clean:
	rm -rf $(BIN_DIR)

# bench targets run the suite in ./bench — isolated from the test
# matrix so CI isn't slowed by them. Results are machine-dependent;
# commit a baseline to docs/bench/ only on a canonical hardware target.
bench:
	cd bench && $(GO) test -bench=. -benchtime=5s -run=^$$ ./...

bench-json:
	cd bench && $(GO) test -bench=. -benchtime=5s -benchmem -run=^$$ -json ./...

# Percentile-latency harness — not a go-benchmark; outputs p50/p95/p99
# distributions per scenario. Fast enough for regression-tripwire
# use during development (~2 seconds on a dev laptop).
bench-latency:
	cd bench && $(GO) test -run TestLatency -v -timeout 120s ./...

# Comparative bench against a running NATS JetStream broker. Requires
# Docker — `scripts/start-nats.sh` spins up nats:2.10 -js on
# 127.0.0.1:4222. The bench skips cleanly when no broker is reachable,
# so running without the script-start is safe (just prints "skip").
bench-vs-nats:
	cd bench-nats && $(GO) test -bench=. -benchtime=5s -run=^$$ ./...

# Percentile-latency harness against NATS JetStream — direct peer of
# bench-latency so Holocron and NATS can be read side-by-side.
bench-latency-vs-nats:
	cd bench-nats && $(GO) test -run TestLatency -v -timeout 180s ./...

# Comparative bench against a running Redpanda broker. Requires
# Docker — `scripts/start-redpanda.sh` spins up redpanda:v24.2.1 on
# 127.0.0.1:9092. The bench skips cleanly when no broker is reachable.
bench-vs-redpanda:
	cd bench-redpanda && $(GO) test -bench=. -benchtime=5s -run=^$$ ./...

# Percentile-latency harness against Redpanda — direct peer of
# bench-latency so Holocron and Redpanda can be read side-by-side.
bench-latency-vs-redpanda:
	cd bench-redpanda && $(GO) test -run TestLatency -v -timeout 180s ./...

# publish-bench runs the full bench matrix and writes a dated,
# hardware-tagged report under docs/bench/reports/. For a canonical
# baseline the host must match docs/bench/HARDWARE.md; runs on other
# hosts produce informational snapshots.
publish-bench:
	scripts/publish-bench.sh
