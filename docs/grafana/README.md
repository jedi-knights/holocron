# Grafana dashboards and Prometheus rules

Grafana dashboard JSON and Prometheus alerting rules for the Holocron broker. Import the dashboard into any Grafana instance scraping the broker's `/metrics` endpoint; load the alerting rules into the same Prometheus that does the scraping.

## holocron-overview.json

Twelve panels in three rows, built on the throughput/RPC counters exposed by the broker at `GET /metrics` ([`broker/internal/metrics/metrics.go`](../../broker/internal/metrics/metrics.go)). The broker also exposes per-reason error counters (`holocron_produce_errors_total`, `holocron_fetch_errors_total`) and a consumer-lag gauge (`holocron_consumer_lag`), consumed by the alert rules below.

- **Throughput** — records produced/sec, records fetched/sec, bytes produced/sec, bytes fetched/sec (all as `rate()` over the dashboard's `$__rate_interval`).
- **Requests & batch sizes** — produce RPCs/sec, fetch RPCs/sec, and the derived "avg records per RPC" ratios that surface when clients are batching effectively vs. firing one record per call.
- **Cumulative (since broker start)** — raw counter totals as stat panels.

## Prerequisites

The broker must be exposing its `/metrics` endpoint. Standalone-daemon deployments set `--metrics-listen <addr>` (or `HOLOCRON_METRICS_LISTEN=<addr>`) on `holocrond`; embedded brokers call `broker.ListenMetrics(addr)` on the `embed.Broker` directly. Then point a Prometheus scrape at that address and use that Prometheus datasource when importing the dashboard.

Example `prometheus.yml` scrape stanza matching `holocrond --metrics-listen :9093`:

```yaml
scrape_configs:
  - job_name: holocron
    static_configs:
      - targets: ["localhost:9093"]
```

## Importing

1. Open Grafana → **Dashboards** → **New** → **Import**.
2. Upload `holocron-overview.json` (or paste its contents).
3. When prompted, select the Prometheus datasource scraping the broker.
4. Click **Import**.

The dashboard uses a `$datasource` template variable so it works against any Prometheus datasource without editing the JSON.

## Making changes

The JSON is checked in verbatim — after editing in Grafana, export via **Dashboard settings → JSON Model → Copy to clipboard** and overwrite the file. Keep the dashboard `uid` as `holocron-overview` so imports replace the existing dashboard rather than creating a duplicate.

## holocron-alerts.yaml

Prometheus alerting rules matching the scrape config above. Load by adding the file to Prometheus's `rule_files`:

```yaml
rule_files:
  - holocron-alerts.yaml
```

Then reload Prometheus (`SIGHUP` the process, or `curl -X POST .../-/reload` if the lifecycle API is enabled).

Scope today is **reachability + per-RPC error rate + consumer lag**:

- `HolocronBrokerDown` — `up{job="holocron"} == 0` for 1 minute.
- `HolocronBrokerAbsent` — the scrape target is missing from the config entirely for 5 minutes.
- `HolocronProduceErrorRate` — sustained produce errors for any `reason` label (`validation`, `not_leader`, `storage`, `internal`).
- `HolocronFetchErrorRate` — same shape for the fetch path.
- `HolocronConsumerLagExceedsThreshold` — a `(group, topic, partition)` series stays more than 10_000 records behind high water for 15 minutes. Threshold is a tunable; raise or lower per workload.

The `holocron_consumer_lag` gauge is populated at scrape time from the broker's `Groups().List()`, so lag only surfaces for groups with an active session (joined members). A group that committed and then had every member drop will not currently appear — a known gap we'll close once the offset store grows a `ListGroups()` surface.

Latency alerts still need histogram instrumentation that doesn't exist yet. A commented-out `HolocronNoActivity` example is included for deployments where sustained traffic is expected; uncomment and tune the window to match the workload.
