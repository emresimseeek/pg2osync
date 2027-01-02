<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img alt="pg2osync" src="assets/logo.svg" height="64">
  </picture>
</h1>

<p align="center"><strong>Keep your search index in sync with your database, in real time, from one static Rust binary.</strong></p>

<p align="center">
  <a href="https://github.com/emresimseeek/pg2osync/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/emresimseeek/pg2osync/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/emresimseeek/pg2osync/releases/latest"><img alt="Release" src="https://img.shields.io/github/v/release/emresimseeek/pg2osync"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <img alt="Rust 1.95+" src="https://img.shields.io/badge/MSRV-1.95-orange">
</p>

pg2osync reads changes straight from PostgreSQL's WAL or MySQL/MariaDB's binlog and writes them to
OpenSearch, Quorix and Elasticsearch within milliseconds. One static
binary, one TOML file — no Logstash, no Kafka, no Redis, no JVM.

- PostgreSQL 15+, MySQL 8.0+ and MariaDB 10.6+ sources (including TimescaleDB and Supabase; see [compatibility](docs/compatibility.md))
- Consistent initial load followed by live streaming; `kill -9` safe via durable target-side checkpoints
- Nested children, many-to-many junctions, aggregates, parent-child joins and per-row indices kept live
- Projections, row filters, renames, derived IDs, routing and transforms including keyed pseudonyms
- Read-your-writes (`GET /synced`), reconcile, re-snapshot, zero-downtime re-index and quarantine
- `verify`: the running pipeline compares its indices with its tables and repairs what differs (PostgreSQL, off by default)
- Prometheus metrics, Grafana dashboard, JSON logs and OpenTelemetry traces

## Quickstart

Start PostgreSQL, OpenSearch and pg2osync together with a seeded `products` table:

```sh
docker compose -f examples/docker-compose.yml up -d --wait
curl -s 'localhost:19200/products/_search?q=espresso' | jq '.hits.hits[]._source'
docker compose -f examples/docker-compose.yml down -v
```

Output: `{ "id": 1, "name": "espresso machine", "price": "249.00" }`.
The whole configuration is [examples/quickstart/pg2osync.toml](examples/quickstart/pg2osync.toml).

Against your own database, use a [release binary](https://github.com/emresimseeek/pg2osync/releases) (Linux, x86-64/arm64, with `SHA256SUMS` and SPDX SBOM) or the multi-arch container image:

<!-- x-release-please-start-version -->
```sh
docker run --rm -e PG2OSYNC_SOURCE_URL="postgres://user:pass@db/mydb" \
  -v "$PWD/pg2osync.toml:/etc/pg2osync/pg2osync.toml:ro" \
  ghcr.io/emresimseeek/pg2osync:2.2.0 validate
```
<!-- x-release-please-end -->

To build from source (Rust 1.95+): `cargo build --release --locked -p pg2osync`.

## Kubernetes

Install the Helm chart from GitHub Container Registry:

<!-- x-release-please-start-version -->
```sh
helm install pg2osync oci://ghcr.io/emresimseeek/charts/pg2osync \
  --version 2.2.0 \
  --namespace pg2osync --create-namespace \
  -f my-values.yaml
```
<!-- x-release-please-end -->

Plain manifests and the Kubernetes operator are documented in [docs/deployment.md](docs/deployment.md) and [docs/operator.md](docs/operator.md).

## Documentation

- [Documentation site](https://emresimseeek.github.io/pg2osync/) ([source](docs/SUMMARY.md)) — [configuration](docs/configuration.md), [sources](docs/sources/postgresql.md), [sinks](docs/sinks/opensearch.md), [Quorix](docs/sinks/quorix.md), [operations](docs/operations.md)
- [Compatibility matrix](docs/compatibility.md) and [architecture](docs/architecture.md)
- [Updating to 2.1](docs/guides/updating-to-2.1.md), [changelog](CHANGELOG.md) and [releasing](docs/releasing.md)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request. Report security vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## License

Licensed under [Apache-2.0](LICENSE). See [NOTICE](NOTICE) and [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt).
