# Quorix sink

[Quorix](https://github.com/emresimseeek/quorix) is a search, vector and
analytics server written in Rust that speaks the OpenSearch REST API. pg2osync
writes to Quorix through the default [OpenSearch sink](opensearch.md) — no
separate sink kind or flag is needed.

## Tested version

| Component | Version | Covered by |
|---|---|---|
| Quorix | `1.1.0` | nightly (`compat-quorix`, full `dev/e2e-test.sh` suite) |

See [Compatibility](../compatibility.md) for the full matrix.

## Configuration

Point `[target]` at the Quorix HTTP endpoint:

```toml
[target]
url = "http://localhost:9200"
# username = "admin"                # when security is enabled on Quorix
# password_env = "QUORIX_PASSWORD"
# tls_verify = true                 # set false only for self-signed dev certs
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
    image: ghcr.io/emresimseeek/quorix:1.1.0@sha256:082ced632472bfcf9a7a7d4133943f03584e5637a07c29eb5dbe139ec7748fe9
    ports: ["127.0.0.1:19200:9200"]
    healthcheck:
      test: ["CMD", "/usr/local/bin/quorix", "health"]
      interval: 10s
      timeout: 5s
      retries: 30

  pg2osync:
    image: ghcr.io/emresimseeek/pg2osync:2.0.1 # x-release-please-version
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
