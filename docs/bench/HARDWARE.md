# Canonical bench hardware

The Wave 5 roadmap commits to "published latency and throughput
benchmarks vs. NATS JetStream and Redpanda on controlled hardware,
refreshed per release." For those numbers to be comparable across
releases and cite-able outside the project, the runs need to happen
on a fixed hardware shape with a fixed workload. This document is
that shape.

## Target

A canonical-baseline run must happen on hardware that satisfies all
of the following:

| Property | Required |
|---|---|
| **OS** | Linux (any distro with a 6.x kernel). macOS runs are informational only — Docker on macOS adds a Linux-VM hop that biases comparative numbers against the Docker-hosted brokers (NATS, Redpanda). |
| **Architecture** | `x86_64` (`amd64`). ARM runs should be published as a separate baseline, not as the primary. |
| **CPU** | Modern server or workstation class, ≥ 8 physical cores. No hyperthread-only cores for the pinned bench-runner thread. |
| **Memory** | ≥ 16 GiB, with kernel `swappiness` at zero (`sysctl -w vm.swappiness=0`) to avoid swap-driven noise. |
| **Disk** | NVMe SSD. SATA SSD or network-attached storage will show in the produce histogram and is explicitly out of the baseline shape. |
| **Network** | Loopback only — the benches run brokers and clients on the same host. No external NIC in the data path. |
| **Governor** | CPU frequency governor pinned to `performance` (`cpupower frequency-set -g performance`) for the duration of the run. Default `ondemand`/`schedutil` governors produce a visible first-bench vs steady-state gap. |
| **Containers** | Docker (for `scripts/start-nats.sh` and `scripts/start-redpanda.sh`) running directly on the host kernel — no Docker Desktop VM. |
| **No background load** | No other heavy processes, no interactive shell beyond the runner, no cron jobs due during the window. |

## Reference host

Baselines in `docs/bench/reports/` should include a host name and
spec; the reference shape used for the 1.0 line will be captured
here once a dedicated host is provisioned.

Until then, snapshots committed from developer workstations should
carry a `**Status:** developer snapshot (not canonical)` line in
their frontmatter so readers know not to cite them in comparative
material.

## Procedure

```bash
# 1. Start the comparative brokers.
scripts/start-nats.sh
scripts/start-redpanda.sh

# 2. Pin CPU governor (Linux only).
sudo cpupower frequency-set -g performance

# 3. Run the publish pipeline. Outputs a dated Markdown report under
# docs/bench/reports/ with full hardware + Go + git context.
make publish-bench

# 4. Stop the comparative brokers.
scripts/start-nats.sh stop
scripts/start-redpanda.sh stop

# 5. Commit the report + any release-cut doc that references it.
git add docs/bench/reports/*.md
git commit -m "docs(bench): baseline <date> on <host>"
```

## Non-goals

- **Multi-host distributed benchmarks.** Holocron's throughput story
  today is per-node; cross-host coordination latency is a separate
  shape that's not on the Wave-5 commitment.
- **Cloud-provider baselines.** EC2 / GCE instance classes have their
  own noise profile and are not a stable comparison target across
  years. A dedicated bare-metal host is the long-term anchor.
- **Perf tuning the OS past this spec.** The goal is comparability,
  not peak numbers. Tunings beyond this list (e.g. real-time kernel,
  IRQ affinity) should be published separately and not conflated with
  the baseline.
