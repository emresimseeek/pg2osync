# Quorix sink

[Quorix](https://github.com/emresimseeek/quorix) is a search, vector and
analytics server written in Rust that speaks the OpenSearch REST API. pg2osync
writes to Quorix through the default [OpenSearch sink](opensearch.md) — no
separate sink kind or flag is needed.

## Tested version

| Component | Version | Covered by |
|---|---|---|
| Quorix | `1.2.1` | nightly (`compat-quorix`, full `dev/e2e-test.sh` suite) |

See [Compatibility](../compatibility.md) for the full matrix.

## Configuration

Point `[target]` at the Quorix HTTP endpoint:

```toml
[target]
url = "http://localhost:9200"
# username = "admin"                # when security is enabled on Quorix
# password_env = "QUORIX_PASSWORD"
# tls_verify = true                 # set false only for self-signed dev certs
# sslrootcert = "/etc/pg2osync-ca/ca.crt" # private CA bundle (additive to platform roots)
```

Index naming, `_bulk` writes, the `.pg2osync_meta` checkpoint index, leases,
`TRUNCATE`, mappings and retries behave the same as described in
[OpenSearch sink](opensearch.md).

## Docker Compose example

Quorix sizes its memory from the container limit and takes no JVM heap flags.

```yaml
services:
  postgres:
    image: postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57
    command: ["postgres", "-c", "wal_level=logical", "-c", "max_wal_senders=10", "-c", "max_replication_slots=10"]
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: shop
    ports: ["15433:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U postgres -d shop"]
      interval: 5s
      timeout: 3s
      retries: 20

  quorix:
    image: ghcr.io/emresimseeek/quorix:1.2.1@sha256:8eff60680a4caa39a8e61e2e24028c6f6e07f57c1f805ab48c935443b81330da
    ports: ["127.0.0.1:19200:9200"]
    healthcheck:
      test: ["CMD", "/usr/local/bin/quorix", "health"]
      interval: 10s
      timeout: 5s
      retries: 30

  pg2osync:
    image: ghcr.io/emresimseeek/pg2osync:2.1.0 # x-release-please-version
    environment:
      RUST_LOG: pg2osync=info
      PG2OSYNC_SOURCE_URL: postgres://postgres:postgres@postgres:5432/shop
    volumes:
      - ./pg2osync.toml:/etc/pg2osync/pg2osync.toml:ro
    ports: ["19100:9100"]
    depends_on:
      postgres:
        condition: service_healthy
      quorix:
        condition: service_healthy
```

Set `url = "http://quorix:9200"` under `[target]` in `pg2osync.toml`.

## Kubernetes with cert-manager

When Quorix serves TLS with a certificate issued by a private cert-manager CA,
mount the CA bundle read-only and wire it into `[target] sslrootcert` instead
of setting `tls_verify = false`. Every certificate in the PEM file is trusted
in addition to the platform roots, hostname verification stays enabled, and a
renewed CA takes effect on pod restart.

With the [Helm chart](../deployment.md#private-ca-for-the-target):

```yaml
# cert-manager Certificate creates Secret quorix-tls containing ca.crt
config:
  target:
    url: https://quorix.quorix.svc.cluster.local:9200
    username: pg2osync
    password_env: QUORIX_PASSWORD

targetCa:
  secretName: quorix-tls
  key: ca.crt
```

With the [Kubernetes operator](../operator.md#private-ca-for-the-target)
(`secretName` is mount-only — run `kubectl rollout restart` after the CA itself
changes; use `configMapName`, e.g. with trust-manager, for automatic rollout):

```yaml
apiVersion: pg2osync.io/v1alpha1
kind: Pg2osync
metadata:
  name: shop
  namespace: pg2osync
spec:
  secretRefs: [pg2osync-credentials]
  targetCa:
    secretName: quorix-tls
    key: ca.crt
  config:
    source:
      url_env: PG2OSYNC_SOURCE_URL
    target:
      url: https://quorix.quorix.svc.cluster.local:9200
      username: pg2osync
      password_env: QUORIX_PASSWORD
    sync:
      products:
        table: public.products
        index: products
```

A renewed leaf certificate for Quorix signed by the same CA requires no restart
or ConfigMap change. The certificate presented by Quorix must list
`quorix.quorix.svc.cluster.local` in its `dnsNames` (SAN), because hostname
verification remains enabled.
