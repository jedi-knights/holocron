# Grafana dashboards

Grafana dashboard JSON files for the Holocron broker. Import these into any Grafana instance scraping the broker's `/metrics` endpoint.

## holocron-overview.json

Twelve panels in three rows, built on the six counters exposed by the broker at `GET /metrics` ([`broker/internal/metrics/metrics.go`](../../broker/internal/metrics/metrics.go)):

- **Throughput** — records produced/sec, records fetched/sec, bytes produced/sec, bytes fetched/sec (all as `rate()` over the dashboard's `$__rate_interval`).
- **Requests & batch sizes** — produce RPCs/sec, fetch RPCs/sec, and the derived "avg records per RPC" ratios that surface when clients are batching effectively vs. firing one record per call.
- **Cumulative (since broker start)** — raw counter totals as stat panels.

## Prerequisites

The broker must be exposing its `/metrics` endpoint. Call `broker.ListenMetrics(addr)` on an `embed.Broker`, then point a Prometheus scrape at that address and use that Prometheus datasource when importing the dashboard.

Example `prometheus.yml` scrape stanza:

```yaml
scrape_configs:
  - job_name: holocron
    static_configs:
      - targets: ["localhost:9093"]
```

## Current limitation

The `/metrics` endpoint is only reachable via the embed API today. A `holocrond --metrics-listen` flag so standalone daemons can expose metrics directly is a tracked follow-on; until it ships, standalone-daemon deployments need to wrap `holocrond` in a small Go program that calls `ListenMetrics` (or wait for the flag).

## Importing

1. Open Grafana → **Dashboards** → **New** → **Import**.
2. Upload `holocron-overview.json` (or paste its contents).
3. When prompted, select the Prometheus datasource scraping the broker.
4. Click **Import**.

The dashboard uses a `$datasource` template variable so it works against any Prometheus datasource without editing the JSON.

## Making changes

The JSON is checked in verbatim — after editing in Grafana, export via **Dashboard settings → JSON Model → Copy to clipboard** and overwrite the file. Keep the dashboard `uid` as `holocron-overview` so imports replace the existing dashboard rather than creating a duplicate.
