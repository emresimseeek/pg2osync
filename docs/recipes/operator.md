# Kubernetes operator

Manage pg2osync pipelines declaratively as `Pg2osync` custom resources instead of one Helm release per database.

## Configuration

Save this as `pg2osync-cr.yaml`. Credentials stay in a Secret referenced by `spec.secretRefs`; the operator refuses inline credentials (`url`, `password`, `token`, `api_key`, `master_key`, `secret`) and records the reason in `status.message`.

```yaml
apiVersion: pg2osync.io/v1alpha1
kind: Pg2osync
metadata:
  name: shop
  namespace: pg2osync
spec:
  secretRefs: [pg2osync-credentials]
  config:
    source:
      url_env: PG2OSYNC_SOURCE_URL
      slot_name: pg2osync_shop
      publication: pg2osync_pub
    target:
      url: http://quorix:9200
    metrics:
      bind: 0.0.0.0:9100
    sync:
      products:
        table: public.products
        index: products
```

## Command

Install the CRD, RBAC, and operator Deployment from `deploy/operator`, create the credentials Secret, and apply the `Pg2osync` resource:

```sh
kubectl apply -k deploy/operator

kubectl -n pg2osync create secret generic pg2osync-credentials \
  --from-literal=PG2OSYNC_SOURCE_URL='postgres://postgres:postgres@postgres:5432/appdb'

kubectl apply -f pg2osync-cr.yaml
```

## Check

Check the `Pg2osync` status and Deployment rollout. Because `status.ready` reflects Deployment readiness only, alert on `pg2osync_source_state{state="halted"}`, `pg2osync_position_lag`, and `pg2osync_slot_retained_bytes` from `/metrics` (or enable `spec.serviceMonitor: true`).

```sh
kubectl -n pg2osync get pg2osync shop
kubectl -n pg2osync rollout status deployment/shop
```

Deleting a `Pg2osync` resource removes its Kubernetes objects but does **not** drop the PostgreSQL replication slot. Drop it explicitly when decommissioning:

```sh
kubectl -n pg2osync delete pg2osync shop
psql "$PG2OSYNC_SOURCE_URL" -c "SELECT pg_drop_replication_slot('pg2osync_shop');"
```

## Details

See [Kubernetes operator](../operator.md) for `spec.configs` (multiple sources), `spec.targetCa`, `spec.reloadOnChange`, `spec.serviceMonitor`, RBAC scope, and `v1alpha1` limits.
