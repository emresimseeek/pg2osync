# Updating to 2.1

This page covers upgrading an existing `2.0.1` deployment to `2.1.0`, checking
for documents earlier versions could leave wrong, and rolling back to `2.0.1`
if needed.

## Before you update

### Removed targets

Meilisearch, Qdrant and PostgreSQL (pgvector) targets were removed after
`2.0.1`. Only OpenSearch, Quorix and Elasticsearch are supported targets
(`[target] flavor = "opensearch"` or `"elasticsearch"`).

- A configuration with `flavor = "meilisearch"`, `"qdrant"` or `"postgres"`
  fails to load in `pg2osync`, `pg2osync validate` and the Kubernetes operator
  with:
  `[target] flavor "<flavor>" was removed after 2.0.1; supported targets are OpenSearch, Quorix and Elasticsearch (flavor = "opensearch" or "elasticsearch"). Stay on 2.0.1 if you need <flavor>`
- `[target] state_dir` and the Helm chart value `persistence` were removed;
  `state_dir` is rejected as an unknown field.
- PostgreSQL and MySQL/MariaDB remain supported as sources. Vector fields
  (`knn_vector`, `dense_vector`, embeddings through ingest pipelines) remain
  supported on OpenSearch, Quorix and Elasticsearch.

If you need Meilisearch, Qdrant or PostgreSQL/pgvector as a target, stay on
`2.0.1`.

### Release binaries

Release archives are built for Linux (`x86_64` and `aarch64`) only. macOS
binaries are no longer published; use the container image or build from source
with `cargo build --release --locked -p pg2osync` (Rust 1.95+).

### PostgreSQL requirements

- **Row-level security (RLS):** `2.1.0` refuses to start when a policy would hide
  rows of a synced, child, junction or aggregate table from the sync role,
  whatever the table's replica identity. Grant the attribute, or take RLS off
  the table:

  ```sql
  ALTER ROLE pg2osync BYPASSRLS;
  ```

  `2.0.1` could leave such rows out without a warning; the
  [one-time reload](#one-time-reload) writes them. A policy added while pg2osync
  runs stops it with error `42501` at the next read it would filter. Under
  `mode = "poll"` policies keep filtering what is synced, and startup warns.
- **Role privileges:** the runtime role needs `LOGIN`, `REPLICATION`,
  `CONNECT`, `USAGE` on each synced schema, and `SELECT` on every synced,
  child, junction and aggregate table (plus `BYPASSRLS` where RLS is used).
  Creating the publication still requires `CREATE` on the database and
  ownership of every published table; otherwise create the publication and slot
  with an administrator role.
- **Tables without a primary key:** synced tables without a primary key must
  set `append_only = true`; an `UPDATE` or `DELETE` on an `append_only` table
  halts the pipeline. Embedded child tables without a primary key work only
  without `max_rows`, `single = true`, `through` or a second level, and have no
  deterministic array order.
- **Replication slot `failover` flag (PostgreSQL 17+):** slots created by
  `2.0.1` have `failover = false`. On PostgreSQL 17 and newer, check the
  current value:

  ```sql
  SELECT slot_name, plugin, failover, synced, active, wal_status
  FROM pg_replication_slots
  WHERE slot_name = 'pg2osync';
  ```

  In `2.1.0`, `[source] slot_failover` is unset by default, so a brand-new slot
  is also created with `failover = false` unless you set
  `slot_failover = true`. Recreating an invalidated slot preserves its previous
  `failover` value unless `slot_failover` overrides it. PostgreSQL 15 and 16 do
  not have this column or option.

### MySQL and MariaDB requirements

- **XA transactions stop the pipeline:** MySQL and MariaDB write an XA
  transaction's rows to the binlog at `XA PREPARE` before `XA COMMIT` or
  `XA ROLLBACK`. If an XA transaction touches any synced or read-back table,
  `2.1.0` stops with a non-retryable error naming the table. Check whether your
  workload runs XA transactions against synced tables before updating.
- **Storage engine for read-backs:** when MySQL GTID commit waiting is not
  available (`gtid_mode` is not `ON`, including anonymous and tagged GTIDs, or
  on MariaDB), every table participating in read-backs (parents with
  `children`/`aggregates`, children, second-level children, `through` junctions
  and aggregate source tables) must use **InnoDB**. `pg2osync validate` refuses
  any non-InnoDB read-back table.
- **Extra privilege on MySQL before 8.0.22:** when GTID waiting is not
  available, `2.1.0` runs `SELECT 1 FROM ... LOCK IN SHARE MODE` for commit
  visibility. MySQL 8.0.22+ and MariaDB 10.6/11.8 need only `SELECT`. MySQL
  versions before 8.0.22 require `SELECT` plus at least one of `LOCK TABLES`,
  `UPDATE` or `DELETE`:

  ```sql
  GRANT SELECT, LOCK TABLES ON `appdb`.* TO 'pg2osync'@'%';
  ```

  `pg2osync validate` probes every read-back table and prints the grant if
  denied.
- **Role privileges:** `SELECT`, `REPLICATION SLAVE` and `REPLICATION CLIENT`,
  plus `LOCK TABLES` on MySQL before 8.0.22 when `gtid_mode` is not `ON`. Both
  `caching_sha2_password` and `mysql_native_password` are supported.
- **Tables without a primary key:** `2.1.0` accepts child and aggregate tables
  without a primary key. Keyless InnoDB read-back tables lock by their
  configured foreign-key column(s) when GTID waiting is unavailable. Synced
  parent tables still need a primary key or `append_only = true`.

### One-time reload

`2.0.1` left no proof that an initial load had finished, so the first start of
`2.1.0` reads every configured table once more, on PostgreSQL and
MySQL/MariaDB. It takes about as long as an initial load.

- Every row in the source is written again and wins over the document in the
  target, also when the row has not changed: its version is the current log
  position, above that of every earlier write. Missing documents come back and
  wrong fields are corrected.
- Nothing is deleted and the target stays searchable.
- `[engine] load_max_rows_per_sec` limits the load on the source.

### Validate

Run the `2.1.0` binary against your configuration before replacing the running
process:

```sh
docker run --rm \
  -e PG2OSYNC_SOURCE_URL="$PG2OSYNC_SOURCE_URL" \
  -e PG2OSYNC_TARGET_PASSWORD="$PG2OSYNC_TARGET_PASSWORD" \
  -v "$PWD/pg2osync.toml:/etc/pg2osync/pg2osync.toml:ro" \
  ghcr.io/emresimseeek/pg2osync:2.1.0 validate -c /etc/pg2osync/pg2osync.toml
```

### Behaviour changes worth knowing

- `on_permanent_rejection = "halt"` (the default) now stops the source
  immediately on the first permanently rejected document instead of retrying
  and reloading the source. The error names the index, document id, target
  error and policy.
- Through PgBouncer the new session timeouts are not applied; nothing has to
  change ([details](../proxies.md#pgbouncer-and-session-settings)).
- `[source] reconnect_max` now counts consecutive failures only. The counter
  resets once a stream has actually started and stayed up for at least 30 s.
- `[target] sslrootcert` is available for private CA bundles on OpenSearch,
  Quorix and Elasticsearch (additive to platform roots; hostname verification
  stays enabled).

## The steps

### Single binary, Docker or systemd

Never run `2.0.1` and `2.1.0` at the same time on the same stream. `2.0.1`
writes its lease document unconditionally without compare-and-swap, so it can
overwrite the lease while `2.1.0` waits.

1. Stop `2.0.1` completely (for Docker, use `docker stop -t 30` so it can flush
   in-flight requests and write its final checkpoint).
2. Confirm no `2.0.1` process is still running for this stream.
3. Start `2.1.0` with the same configuration file and credentials.
4. Expect the first start to wait one full fence window (`18s` at the `5s`
   default) before acquiring the lease, because `2.0.1` leaves no `released`
   lease marker beside the existing checkpoint. Subsequent clean stops write a
   `released` marker and restart immediately.

### Kubernetes with Helm

The chart uses `replicas: 1` and `strategy: Recreate`, which stops the old pod
before starting the new one.

1. Upgrade the release image to `2.1.0` first (do not add `targetCa` yet):

   ```sh
   helm upgrade pg2osync oci://ghcr.io/emresimseeek/charts/pg2osync \
     --version 2.1.0 \
     --namespace pg2osync \
     -f my-values.yaml
   ```

2. If you need a private CA bundle for the target, add `targetCa` only after
   the pod is running `2.1.0`. A `2.0.1` binary rejects `[target] sslrootcert`
   as an unknown field.

### Kubernetes with the operator

Apply changes in this order:

1. Apply the new CRD (`deploy/operator/crd.yaml`).
2. Upgrade the operator image (`pg2osync-operator`) to `2.1.0`. Without
   `spec.resources`, `spec.nodeSelector`, `spec.tolerations` or `spec.affinity`,
   the rendered Deployment does not change, so upgrading the operator alone does
   not replace running pipeline pods.
3. Upgrade the pipeline image (`--pipeline-image` in the operator Deployment,
   or `spec.image` on individual `Pg2osync` resources) to `2.1.0`. The
   Deployment uses `replicas: 1` and `strategy: Recreate`.
4. Only after every pipeline pod runs `2.1.0`, set `spec.targetCa` where a
   private CA bundle is needed.

### Enable `failover` on an existing PostgreSQL 17+ slot

If you use physical standby slot synchronization on PostgreSQL 17 or newer,
enable `failover` on the existing slot without dropping it:

1. Stop pg2osync so the slot is inactive.
2. Run `ALTER_REPLICATION_SLOT` on the primary over a replication connection:

   ```sh
   psql "host=primary.internal dbname=appdb user=admin replication=database" \
     -c "ALTER_REPLICATION_SLOT pg2osync (FAILOVER true);"
   ```

3. Set `slot_failover = true` under `[source]` in `pg2osync.toml` so future
   slot recreations keep the flag enabled.
4. Start pg2osync again.

## After the update

### 1. Wait for `ready`

```sh
curl -s http://127.0.0.1:9100/readyz
```

`200 ready` means the one-time reload has finished: this is the check that the
update worked and that earlier damage is repaired. It is recorded in
`.pg2osync_meta`, so later restarts do not repeat it.

### 2. Restore `number_of_replicas` and `refresh_interval`

`2.0.1` set them to `0` and `"-1"` during loads and could leave them behind
after a crash; `2.1.0` no longer touches them. `validate` and startup print the
exact `PUT` for every affected index, so run what they print. By hand (on a
single-node cluster leave `number_of_replicas` out):

```sh
curl -X PUT "$TARGET_URL/users,orders/_settings" \
  -H 'Content-Type: application/json' \
  -d '{"index":{"number_of_replicas":1,"refresh_interval":null}}'
```

### 3. What earlier versions left wrong

The reload repairs these; nothing else needs to run:

| Issue | Source | What went wrong |
|---|---|---|
| `#297` | PostgreSQL | An update that left a large (TOASTed) column unchanged could write `null` or an old value |
| `#304` | Both | An interrupted initial load could be marked complete, with rows or whole tables missing |
| `#309` | Both | Rows swapping or reusing a document `id` or routing in one transaction could delete the living document |
| `#313` | MySQL/MariaDB | Parents, children and aggregates could be read before the commit was visible; large unsigned and negative `MEDIUMINT` values could decode wrongly |
| `#319` | PostgreSQL | Rows hidden by row-level security were left out (needs `BYPASSRLS` before the reload) |

The reload does not delete. A document whose row is gone, or that was filed
under a wrongly decoded id (`#313`), stays: remove it with
`pg2osync reconcile -c pg2osync.toml --delete` on PostgreSQL. On MySQL/MariaDB,
and for tables `reconcile` refuses (shared indices, `fan_out`, `append_only`),
stop the pipeline and run
`pg2osync reindex -c pg2osync.toml --table <schema.table> --alias <alias>`.

### 4. Check failover slots and new metrics

On PostgreSQL 17+, verify `failover = true` on the primary and, if you run a
physical standby with slot synchronization, verify `synced = true` and a
non-NULL `confirmed_flush_lsn` on the standby:

```sql
SELECT slot_name, failover, synced, active, wal_status, confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_name = 'pg2osync';
```

Add alerts for the new signals exported by `2.1.0`:

- `/readyz` or `/readyz/<name>` returning `503` (use `/healthz` for liveness).
- `pg2osync_recovery_incomplete == 1` (stale-document sweep blocked or pending).
- `pg2osync_waiting_for_commit == 1` for an extended period.
- `pg2osync_sink_auth_failed == 1` or increases in
  `pg2osync_sink_auth_errors_total`.
- `pg2osync_lease_state == 2` (`fenced`) or `3` (`lost`), and
  `pg2osync_lease_waiting == 1`.

See [Operations](../operations.md#metrics) for the full list.

### 5. Rolling back to 2.0.1

Checkpoints use schema version `3` in both `2.0.1` and `2.1.0`, and `2.1.0`
omits the `generation` field while `generation = 0`. `2.0.1` ignores the new
metadata documents in `.pg2osync_meta` (stream state, load manifest and
generation-scoped progress documents) and reads the lease without requiring the
`released` field.

Before going back to `2.0.1`:

1. Wait until the [one-time reload](#one-time-reload) has finished (`/readyz`
   returns `200`). `2.0.1` cannot resume `2.1.0` load manifests or
   generation-scoped progress documents.
2. Stop `2.1.0` completely first. Never run `2.0.1` and `2.1.0` at the same
   time on the same stream.
3. Remove any configuration keys added after `2.0.1`, because `2.0.1` rejects
   unknown fields:
   - `[source]`: `auto_recover_lost_slot`, `slot_failover`,
     `poll_overlap_secs`, `lock_timeout_ms`, `statement_timeout_ms`,
     `maintenance_statement_timeout_ms`,
     `idle_in_transaction_session_timeout_ms`, `application_name`
   - `[target]`: `sslrootcert`

Whether `2.0.1` can resume from the `2.1.0` checkpoint:

- **PostgreSQL at `generation = 0`** (check `continuity: generation=` in
  `pg2osync status`): yes. Documents still carry raw LSN versions, so `2.0.1`
  resumes from the checkpoint directly.
- **PostgreSQL at `generation >= 1`** (after at least one continuity-loss
  recovery): **no**. `2.0.1` does not read stream state and writes raw LSN
  versions that the target rejects as older
  (`version_conflict_engine_exception`). Rolling back requires pointing `2.0.1`
  at fresh target indices (or running `pg2osync reindex`).
- **MySQL and MariaDB:** yes. `2.1.0` stays at `generation = 0` and uses the
  same `base + ((file_index << 32) | offset)` versioning with the `2^40`
  failover margin as `2.0.1`.
