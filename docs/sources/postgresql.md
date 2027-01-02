# PostgreSQL source

pg2osync's primary source. Uses **logical replication** (pgoutput protocol)
for real-time change capture with a chunked initial load running beside the
stream.

## Requirements

- PostgreSQL 15 or newer — 17 runs on every pull request and 15, the floor,
  runs nightly (see [compatibility](../compatibility.md))
- `wal_level = logical` in `postgresql.conf` (restart required) — a managed
  service has its own name for that switch, and `validate` names it for you;
  see [PostgreSQL-derived services](../compatibility.md#postgresql-derived-services)
- Sync user needs:
  - `REPLICATION` privilege (or superuser)
  - `SELECT` on all synced tables (used by backfill and child queries)
  - schema usage rights
  - `BYPASSRLS` where a synced, child, junction or aggregate table uses
    [row-level security](#row-level-security)

`pg2osync setup-sql -c pg2osync.toml` prints the whole script for your config —
role, grants, publication, the `wal_level` change and the restart it needs — so
it can be handed to whoever holds the privileges. By hand it is:

```sql
CREATE USER sync_user WITH REPLICATION PASSWORD '...';
GRANT CONNECT ON DATABASE appdb TO sync_user;
GRANT USAGE ON SCHEMA public TO sync_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO sync_user;
```

Creating the publication additionally requires `CREATE` on the database and
**ownership of every published table** — a PostgreSQL restriction that a grant
cannot work around. If the tables belong to someone else, have a privileged role
create the publication and slot once; `pg2osync validate` prints the exact
statements. See [database impact](../database-impact.md) for the full privilege
matrix and what the tool costs the server.

Verify readiness:

```sh
pg2osync validate -c pg2osync.toml
# ✓ connected to PostgreSQL
# ✓ wal_level = logical
# ✓ table public.users exists
```

## TLS

Every connection — catalog, snapshot, nested-child queries and the replication
stream — honours `[source] sslmode`. It defaults to `prefer`, matching libpq.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
sslmode = "verify-full"
sslrootcert = "/etc/ssl/certs/rds-ca.pem"   # omit to use the Mozilla roots
```

Managed PostgreSQL (RDS with `rds.force_ssl`, Cloud SQL, Supabase, Neon)
refuses unencrypted connections, so `disable` fails there by design. See the
mode table in [configuration](../configuration.md) for what each one actually
verifies.

### Client certificates

A server that authenticates its clients by certificate needs both halves of an
identity, and refuses the connection outright without them:

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
sslmode = "verify-full"
sslrootcert = "/etc/ssl/certs/server-ca.pem"
sslcert = "/etc/ssl/certs/client.crt"
sslkey = "/etc/ssl/private/client.key"
```

On the server side that is a `pg_hba.conf` line such as

```
hostssl all all 0.0.0.0/0 cert clientcert=verify-full
```

with the issuing CA in `ssl_ca_file`. Under `cert` and under
`clientcert=verify-full` the certificate's CN must equal the database role the
URL connects as; a certificate that verifies but names someone else is
rejected. `pg2osync validate` prints the DN the server saw, which is the
quickest way to tell the two failures apart.

## WAL mode (default)

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync"          # optional, this is the default
publication = "pg2osync_pub"    # optional, this is the default
```

The URL must reach PostgreSQL directly: the stream is a replication connection,
and a pooler in transaction mode cannot carry one — see
[Proxies and connection poolers](../proxies.md).

What pg2osync creates automatically on first run:

- `CREATE PUBLICATION pg2osync_pub FOR TABLE <your tables>`
- `CREATE REPLICATION SLOT pg2osync LOGICAL pgoutput`

You can also create them beforehand with `pg2osync bootstrap` — useful when
the sync user can't run DDL and a DBA provisions the objects instead.

### Row identity

- Documents are keyed by the table's **primary key** (`_id = pk`) unless the
  table configures `id`, which derives the id from the row's raw values.
  Composite PKs are supported. A table with no primary key syncs only when
  declared `append_only`: its documents are keyed by a hash of the raw row,
  and an `UPDATE` or `DELETE` on it halts the pipeline. See
  [Append-only tables](../configuration.md#append-only-tables).
- `UPDATE`/`DELETE` events only carry the old row if the table has
  `REPLICA IDENTITY FULL`. Default (`DEFAULT`) is enough as long as you don't
  change primary keys; if PKs can change, set:

```sql
ALTER TABLE users REPLICA IDENTITY FULL;
```

An `id` that references columns outside the key, and any `fan_out` table,
need the same thing for the opposite reason: removing or moving a document
means knowing the id the row *had*, and only the old row says that. Those are
refused at startup without `REPLICA IDENTITY FULL`, naming the `ALTER`.

`FULL` changes what the WAL carries, not what identifies a document: pgoutput
then flags every column as part of the identity, and pg2osync still files a
row under its primary key, read from the catalogue at startup — the same key
the initial load used.

pg2osync reads the actual setting from `pg_class.relreplident` and refuses to
start, reload, validate or resnapshot when a table — or any leaf partition of a
partitioned table — cannot support what your configuration asks of it.

#### Partitioned tables

`ALTER TABLE parent REPLICA IDENTITY FULL` changes only the partitioned table
itself, **not** its existing partitions and **not** partitions created or
attached later. Every leaf partition (including nested sub-partitions) needs the
setting of its own. Set it in two ways:

1. In the job or migration that creates each partition, run
   `ALTER TABLE <partition> REPLICA IDENTITY FULL;` right after `CREATE TABLE
   ... PARTITION OF` or `ALTER TABLE ... ATTACH PARTITION`.
2. Install an event trigger so new and attached partitions inherit `FULL`
   automatically (tested on PostgreSQL 18 for direct, nested and attached
   partitions):

```sql
CREATE OR REPLACE FUNCTION pg2osync_set_partition_replica_identity()
RETURNS event_trigger
LANGUAGE plpgsql
AS $$
DECLARE
  cmd record;
  parent_repl "char";
  part regclass;
BEGIN
  FOR cmd IN
    SELECT objid, command_tag
    FROM pg_event_trigger_ddl_commands()
    WHERE command_tag IN ('CREATE TABLE', 'ALTER TABLE')
      AND object_type = 'table'
  LOOP
    SELECT p.relreplident INTO parent_repl
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    JOIN pg_class p ON p.oid = i.inhparent
    WHERE c.oid = cmd.objid
      AND c.relispartition
      AND c.relkind IN ('r', 'p')
      AND c.relreplident <> 'f'
      AND p.relkind = 'p'
    LIMIT 1;

    IF parent_repl = 'f' THEN
      EXECUTE format('ALTER TABLE %s REPLICA IDENTITY FULL', cmd.objid::regclass);
    END IF;

    -- ATTACH PARTITION reports the parent table as objid, so walk its tree.
    IF cmd.command_tag = 'ALTER TABLE' THEN
      FOR part IN
        SELECT pt.relid::regclass
        FROM pg_partition_tree(cmd.objid) pt
        JOIN pg_class root ON root.oid = cmd.objid
        JOIN pg_class child ON child.oid = pt.relid
        WHERE root.relkind = 'p'
          AND root.relreplident = 'f'
          AND child.relkind IN ('r', 'p')
          AND child.relreplident <> 'f'
      LOOP
        EXECUTE format('ALTER TABLE %s REPLICA IDENTITY FULL', part);
      END LOOP;
    END IF;
  END LOOP;
END;
$$;

CREATE EVENT TRIGGER pg2osync_partition_replica_identity
  ON ddl_command_end
  WHEN TAG IN ('CREATE TABLE', 'ALTER TABLE')
  EXECUTE FUNCTION pg2osync_set_partition_replica_identity();
```

### Column selection

```toml
[sync.users]
table = "public.users"
index = "users_index"
exclude_columns = ["password_hash", "internal_notes"]
# ...or whitelist instead:
# columns = ["id", "name", "email"]
```

Projection applies to the initial load and to live streaming alike, so an
excluded column never reaches the target. The table's `where` predicate is
pushed into the COPY statement and evaluated again on every WAL row, so a row
that does not match is never read and one that stops matching is deleted; see
[Row filters](../configuration.md#row-filters). To store a column under
another name see [Field names](../configuration.md#field-names); projection
and transforms
still refer to the source name. `numeric` arrives as a string to keep its
precision (except inside embedded [`children`](../configuration.md#nested-children),
which PostgreSQL encodes via `to_jsonb` as JSON numbers); `transform = "number"`
converts it if you accept float precision (see [Transforms](../configuration.md#transforms)).
Inside `json` and `jsonb` columns, integers beyond 64 bits lose precision to
`f64` and numbers outside `f64` range fail to decode.

TOASTed columns (very large values) that an UPDATE did not modify arrive as
markers rather than values. pg2osync completes them from the old tuple when the
table has `REPLICA IDENTITY FULL`, and otherwise reads the needed raw columns
back from PostgreSQL inside `BEGIN READ ONLY; SET LOCAL row_security = off;`
after the transaction is visible — never from the target — so the document is
never written with a hole or a stale value in it.

## After a failover

The reads that complete unchanged TOAST values, and the children and aggregates
of a row, go over an ordinary SQL connection, which has to reach the server the
stream reads: pg2osync compares the database, the system identifier and the
timeline of both. The timeline is read from the name of the current WAL file,
which is right from the moment a standby is promoted;
`pg_control_checkpoint()` would show the old one until the next checkpoint.

## Row-level security

The stream carries every change whatever the policies say, but the initial load,
`resnapshot`, `reconcile`, `reindex` and the reads of children, aggregates and
unchanged TOAST values are ordinary queries that policies filter. pg2osync
therefore has to see every row:

- With logical replication it refuses to start when a policy would hide rows of
  a synced, child, junction or aggregate table from its role, and names the
  tables. Either give the role `BYPASSRLS` or disable row-level security on
  them. Superusers, and owners of a table without `FORCE ROW LEVEL SECURITY`,
  are not filtered. `REPLICA IDENTITY FULL` makes no difference.
- Its SQL sessions run with `row_security = off`, so a policy added while it
  runs cannot filter anything: the next read it would filter fails with error
  `42501`, the source halts, and nothing is deleted or left out.
- [Poll mode](#poll-mode-fallback) sends only what a `SELECT` returns, so
  policies narrow what is synced, as a view would: startup warns, and
  `reconcile` counts a row the role cannot see as gone.

## Poll mode (fallback)

For managed databases where you can't enable logical replication (some
RDS/Cloud SQL tiers, shared hosting):

```toml
[source]
mode = "poll"
url_env = "PG2OSYNC_SOURCE_URL"
poll_column = "updated_at"        # timestamp column maintained by triggers/app
poll_interval_secs = 30
```

Limitations:

- **Upsert-only**: a hard delete is invisible to polling, which has no access
  to the replication log. A soft delete it can see: name the predicate in
  [`soft_delete`](../configuration.md#soft-deletes) and the document is removed.
  `pg2osync reconcile --delete` removes index documents whose row is gone; see
  [Reconciling an index](../operations.md#reconciling-an-index-against-its-source).
- **Primary key changes are invisible too.** Polling only ever sees the row as
  it is now, never the key it had before, so the document left behind at the old
  key stays in the index. WAL mode handles this correctly; in poll mode, avoid
  mutable primary keys.
- Rows need a reliably bumped, monotonically increasing timestamp column.
- The latency floor is the poll interval.
- There is no position to resume from, so every start re-runs the initial load.
  WAL checkpoints left by a previous `mode = "wal"` run are ignored on purpose:
  using one would skip rows that changed while the process was down.
- `poll_page_size` (default 5000) bounds how many rows one page reads per
  table; pagination uses a typed `(poll_column, primary_key)` tuple cursor so
  rows sharing a timestamp across a page boundary are never skipped.
- `poll_overlap_secs` (default 5) rewinds temporal (`timestamp`/`timestamptz`)
  watermarks at the start of each cycle so late-committing transactions are
  picked up. Rows that commit later than `poll_overlap_secs` after their
  timestamp are not seen.

## Nested children

Child collections are embedded during the initial load with a single
aggregating join per table, and re-fetched afterwards whenever the parent or one
of its children changes.

Index the child's foreign key. Both paths compare the key in its own type so an
index can be used, but if none exists PostgreSQL still has to scan.

```sql
CREATE INDEX ON public.orders (customer_id);
```

A table with a [second level](../configuration.md#a-second-level) is still read
by one `COPY`, but its rows are held back in chunks of 5,000 while one query per
second-level collection reads that chunk's second level, on a connection of its
own: the reader is mid-`COPY` and cannot answer it. Index the second level's foreign key as
well, and give it `REPLICA IDENTITY FULL` like the first; see
[operations](../operations.md#nested-children-and-replica-identity).

## Timestamps

A `timestamp` or `timestamptz` value is sent as PostgreSQL writes it:
`2025-04-08 00:00:01.5+00`, with a space, and with the offset only for
`timestamptz`. A field mapped `date` refuses that form under its default format,
which wants a `T`, and every such document is a permanent rejection. Without a
mapping the field becomes `text`: nothing fails, but range queries and date
histograms do not work on it. For a `date` field, convert the column with the
[`date`](../configuration.md#transforms) transform:

```toml
[sync.orders.transform]
created_at = { op = "date", from = "%Y-%m-%d %H:%M:%S%.f%#z" }   # timestamptz
shipped_at = { op = "date", from = "%Y-%m-%d %H:%M:%S%.f" }      # timestamp
```

Both keep the fraction of a second: `2025-04-08T00:00:01.500+00:00` and
`2025-04-08T00:00:01.500`. The first reads every offset PostgreSQL writes in whole
minutes. A `date` column needs no transform.

Some values neither format reads: `infinity` and `-infinity`, years BC, years
past 9999, and an offset with seconds (`+01:56:52`), which a named time zone has
for dates before it adopted standard time. Such a value is sent as it is and
counted in `pg2osync_transform_unconverted_total`; the `date` field then refuses
the document, and `on_permanent_rejection` decides whether the pipeline halts
(the default) or sets it aside.

Add the transform before the first load. An index that already holds the other
form has to be rebuilt to change it.

## Truncates and deletes

`TRUNCATE` on a synced table clears the target index. It is ordered against
writes still queued for the target, so a row written just before the truncate
cannot survive it.

Because publications are created with `publish_via_partition_root = true`,
PostgreSQL does not replicate `TRUNCATE` performed directly on an individual
leaf partition ([PostgreSQL 17 `CREATE PUBLICATION`](https://www.postgresql.org/docs/17/sql-createpublication.html):
*"If this is enabled, TRUNCATE operations performed directly on partitions are
not replicated."*). Likewise, `ALTER TABLE ... DETACH PARTITION` and
`DROP TABLE <partition>` emit no row deletes. On a parent table, those documents stay live until removed with `pg2osync
reconcile --delete`. On a composite primary key such as `(id, created_at)`,
`reconcile` compares each document by both its lookup column and rendered
`_id`, so repeated `id` values across partitions are checked individually.
If a live row for the same key renders the same index with a `_id` absent from
the target, `reconcile` leaves that key alone and exits non-zero instead of
deleting on a possible rendering mismatch.
It refuses when the lookup column does not exist (for example `(tenant_id,
item_id)` with no `id` column) or when more than 1,000 documents share one
lookup key value in a single index — delete through the parent before
detaching/dropping/truncating, or rebuild with `pg2osync reindex` onto an
alias. On a partitioned child table, `reconcile --delete` does not rewrite
embedded child arrays, so touch the affected parent rows (or run `pg2osync
reindex` onto an alias) to refresh them.
See [partitioned tables](../recipes/partitions.md#removing-or-truncating-partitions).

`DELETE` needs the row's key, which the default replica identity provides
when the table has one. A table with `REPLICA IDENTITY NOTHING` cannot
replicate updates or deletes at all; pg2osync fails with the exact
`ALTER TABLE` to run. A table with no primary key keeps the default identity
(`d`) but has no key for it to name, and once it is published PostgreSQL
itself rejects an `UPDATE` or `DELETE` on it. Such a table syncs only as
`append_only`; should a change reach the pipeline anyway (under
`REPLICA IDENTITY FULL`), it halts rather than guess.

## Slot hygiene

A replication slot that isn't consumed retains WAL **forever** and will fill
the database disk. Operational rules:

- Monitor with `pg_replication_slots` (`restart_lsn`, `confirmed_flush_lsn`,
  `safe_wal_size`, `wal_status`) or `pg2osync status --max-retained-mb`.
- Decommissioning an environment: always run `pg2osync drop-slot`.
- If a slot was dropped, invalidated, or moved to another timeline or
  `system_identifier` while pg2osync was down, the next start detects the
  loss of continuity, runs a full initial load without emptying the live index,
  and sweeps stale documents whose rows were deleted meanwhile. Tables that
  `reconcile` cannot sweep (`append_only`, `fan_out`, shared non-join index,
  composite key, renamed key, non-PK derived `id`) are flagged in logs and
  `pg2osync status` for manual `pg2osync reindex`.
- Running your own PostgreSQL 17 or 18? See
  [PostgreSQL that you run yourself](../guides/self-hosted-postgres.md).
- On PostgreSQL 17+, `[source] slot_failover = true` sets `failover = true`
  when creating or recreating the logical replication slot; when unset, new
  slots get `failover = false` and recreating an invalidated slot preserves its
  previous value. Set `auto_recover_lost_slot = false` to stop on invalidated
  slots instead of recreating them automatically.
