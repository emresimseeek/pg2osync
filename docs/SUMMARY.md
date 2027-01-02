# Summary

[What pg2osync is](index.md)

# Setting it up

- [Configuration](configuration.md)
- [Sources]()
  - [PostgreSQL](sources/postgresql.md)
  - [MySQL and MariaDB](sources/mysql.md)
- [Sinks]()
  - [OpenSearch](sinks/opensearch.md)
  - [Quorix](sinks/quorix.md)
  - [Elasticsearch](sinks/elasticsearch.md)
- [Compatibility](compatibility.md)
- [Proxies and connection poolers](proxies.md)
- [Deployment](deployment.md)
- [Kubernetes operator](operator.md)

# Running it

- [Operations](operations.md)
- [What it costs your database](database-impact.md)

# Recipes

- [Overview](recipes/index.md)
- [First sync from PostgreSQL](recipes/first-sync-postgresql.md)
- [Sync from MySQL and MariaDB](recipes/mysql-mariadb.md)
- [Sync into Quorix](recipes/quorix.md)
- [Sync into OpenSearch](recipes/opensearch.md)
- [Embedded tables](recipes/embedded-tables.md)
- [Counted tables](recipes/counted-tables.md)
- [Many-to-many](recipes/many-to-many.md)
- [Partitioned tables and REPLICA IDENTITY](recipes/partitions.md)
- [Row-level security and role rights](recipes/permissions-and-rls.md)
- [Composite keys and `_id` templates](recipes/composite-keys.md)
- [Renaming and transforming columns](recipes/rename-and-transform.md)
- [Soft delete and row filters](recipes/soft-delete-and-filters.md)
- [Rebuilding an index without a break](recipes/rebuild-index.md)
- [Rejected rows](recipes/rejected-rows.md)
- [Verify](recipes/verify.md)
- [Metrics and alerts](recipes/metrics-and-alerts.md)
- [Helm chart](recipes/helm.md)
- [Kubernetes operator](recipes/operator.md)
- [Failover](recipes/failover.md)

# Guides

- [Updating to 2.1](guides/updating-to-2.1.md)
- [Migrating from Logstash](guides/migrating-from-logstash.md)
- [Setting up a managed PostgreSQL](guides/managed-postgres.md)
- [PostgreSQL that you run yourself](guides/self-hosted-postgres.md)
- [Add a source table without a restart](guides/add-a-source-table-without-a-restart.md)
- [Choosing a rebuild](guides/choosing-a-rebuild.md)
- [Rotating a pseudonym key](guides/rotating-a-pseudonym-key.md)

# How it works

- [Architecture](architecture.md)
- [Design decisions](decisions.md)

# Maintaining it

- [Releasing](releasing.md)
