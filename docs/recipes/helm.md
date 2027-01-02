# Helm chart

Deploy pg2osync on Kubernetes using the official Helm chart with credentials in an existing Secret.

## Configuration

Save this as `my-values.yaml`. Create the Secret `pg2osync-credentials` separately with `PG2OSYNC_SOURCE_URL` (and `PG2OSYNC_TARGET_PASSWORD` if your target requires authentication).

```yaml
config:
  source:
    url_env: PG2OSYNC_SOURCE_URL
    slot_name: pg2osync
    publication: pg2osync_pub
  target:
    url: http://opensearch.search.svc:9200
    username: pg2osync
    password_env: PG2OSYNC_TARGET_PASSWORD
  metrics:
    # 0.0.0.0 lets kubelet probes and Prometheus reach /healthz and /metrics
    bind: 0.0.0.0:9100
  sync:
    products:
      table: public.products
      index: products

logFormat: json
existingSecret: pg2osync-credentials
```

## Command

Lint and render the chart locally before installing from OCI (or from `deploy/helm/pg2osync` in a checkout):

```sh
helm lint deploy/helm/pg2osync
helm template pg2osync deploy/helm/pg2osync -f my-values.yaml

helm install pg2osync oci://ghcr.io/emresimseeek/charts/pg2osync \
  --version 2.1.0 \
  --namespace pg2osync --create-namespace \
  -f my-values.yaml
```

## Check

Wait for the rollout and verify `/healthz` answers `200`. Because `/healthz` only checks process liveness, enable `metrics.serviceMonitor.enabled: true` and alert on `pg2osync_source_state{state="halted"} == 1`, `pg2osync_slot_retained_bytes`, and `pg2osync_position_lag`.

```sh
kubectl -n pg2osync rollout status deployment/pg2osync
kubectl -n pg2osync port-forward svc/pg2osync 9100:9100 &
curl -sf http://127.0.0.1:9100/healthz
```

## Details

See [Kubernetes with Helm](../deployment.md#kubernetes-with-helm) for `configs` (multiple sources), `extraConfig`, `targetCa`, `reloadOnChange: signal`, Prometheus `ServiceMonitor`, and secret managers.
