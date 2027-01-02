# Recipes

Short, complete pages for one task each: source SQL, full `pg2osync.toml` (or Kubernetes manifest), command, resulting document, and check. Every recipe links to the long reference page for details.

## Getting started

- [First sync from PostgreSQL](first-sync-postgresql.md)
- [Sync from MySQL and MariaDB](mysql-mariadb.md)
- [Sync into Quorix](quorix.md)
- [Sync into OpenSearch](opensearch.md)

## Shaping data

- [Embedded tables](embedded-tables.md)
- [Counted tables (`aggregates`)](counted-tables.md)
- [Many-to-many through a junction table](many-to-many.md)
- [Composite keys and `_id` templates](composite-keys.md)
- [Renaming and transforming columns](rename-and-transform.md)
- [Soft delete and row filters](soft-delete-and-filters.md)

## Source setup

- [Partitioned tables and REPLICA IDENTITY](partitions.md)
- [Row-level security and role rights](permissions-and-rls.md)

## Operating

- [Rebuilding an index without a break](rebuild-index.md)
- [Rejected rows](rejected-rows.md)
- [Verify](verify.md)
- [Metrics and alerts](metrics-and-alerts.md)
- [Failover](failover.md)

## Kubernetes

- [Helm chart](helm.md)
- [Kubernetes operator](operator.md)
