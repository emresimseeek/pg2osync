# Metrics and alerts

Expose Prometheus metrics with bearer-token protection, wire Kubernetes probes to `/healthz` and `/readyz`, and alert on stalled, halted, or lagging pipelines.

## Configuration

Bind to `0.0.0.0:9100` inside containers and set `token_env` so `/metrics` requires a bearer token. `/healthz` and `/readyz` stay unauthenticated for kubelet probes.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "0.0.0.0:9100"
token_env = "PG2OSYNC_METRICS_TOKEN"

[sync.products]
table = "public.products"
index = "products"
```

## Command

Start pg2osync with `PG2OSYNC_METRICS_TOKEN` set, then scrape `/metrics` and check health endpoints:

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
export PG2OSYNC_METRICS_TOKEN="replace-with-a-random-token"
pg2osync run -c pg2osync.toml
```

Core Prometheus alert rules:

```yaml
groups:
  - name: pg2osync
    rules:
      - alert: Pg2osyncSourceHalted
        expr: max by (source) (pg2osync_source_state{state="halted"}) == 1
        for: 1m
      - alert: Pg2osyncStalled
        expr: |
          sum without (type) (increase(pg2osync_events_total[5m])) > 0
            and increase(pg2osync_position_confirmed[5m]) == 0
        for: 5m
      - alert: Pg2osyncLagGrowing
        expr: deriv(pg2osync_position_lag[10m]) > 0
        for: 10m
      - alert: Pg2osyncSlotGrowing
        expr: deriv(pg2osync_slot_retained_bytes[30m]) > 0 and pg2osync_slot_retained_bytes > 5e9
        for: 15m
      - alert: Pg2osyncSlotLost
        expr: pg2osync_slot_lost == 1 or pg2osync_slot_wal_status{status="lost"} == 1
      - alert: Pg2osyncRejectedRows
        expr: increase(pg2osync_rejected_total[5m]) > 0
      - alert: Pg2osyncSchemaDrift
        expr: increase(pg2osync_schema_drift_total[1h]) > 0
      - alert: Pg2osyncSinkAuthFailed
        expr: pg2osync_sink_auth_failed == 1
```

Import `deploy/grafana/pg2osync.json` in Grafana, or install it with the Helm chart using `--set grafanaDashboard.enabled=true`.

## Check

Confirm `/metrics` rejects unauthenticated requests (`401`), answers with the bearer token, `/healthz` returns `200`, and `/readyz` returns `200` once the source reaches `streaming` (`503` during `starting`/`loading`):

```sh
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9100/metrics
curl -sf -H "Authorization: Bearer $PG2OSYNC_METRICS_TOKEN" http://127.0.0.1:9100/metrics | grep '^pg2osync_source_state'
curl -sf http://127.0.0.1:9100/healthz
curl -sf http://127.0.0.1:9100/readyz
```

## Details

See [Operations](../operations.md#metrics) for the complete metric list, multi-source `source` labels, `/healthz/<name>`, `/readyz/<name>`, and setting `max_slot_wal_keep_size` on PostgreSQL.
