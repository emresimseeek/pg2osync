# Partitioned tables and REPLICA IDENTITY

Sync a declaratively partitioned PostgreSQL table through its parent table name so changes on every leaf partition land in one index.

## Source SQL

Create the publication with `publish_via_partition_root = true` so PostgreSQL emits partition changes under the parent relation. Set `REPLICA IDENTITY FULL` on the parent table and on every leaf partition (PostgreSQL does not copy it from the parent to existing or new leaves) when using a multi-column `id` template, non-PK `id` placeholders, or unchanged TOAST columns.

```sql
CREATE TABLE public.events (
    id         bigint NOT NULL,
    created_at date NOT NULL,
    kind       text NOT NULL,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE public.events_2026_01 PARTITION OF public.events
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');

CREATE TABLE public.events_2026_02 PARTITION OF public.events
    FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');

ALTER TABLE public.events REPLICA IDENTITY FULL;
ALTER TABLE public.events_2026_01 REPLICA IDENTITY FULL;
ALTER TABLE public.events_2026_02 REPLICA IDENTITY FULL;

CREATE PUBLICATION pg2osync_pub FOR TABLE public.events
    WITH (publish_via_partition_root = true);

INSERT INTO public.events (id, created_at, kind) VALUES
    (1, '2026-01-15', 'signup'),
    (2, '2026-02-03', 'purchase');
```

## Configuration

Point `table` at the partitioned parent, not at individual leaf partitions.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_partitions"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.events]
table = "public.events"
index = "events"
id = "{id}:{created_at}"
```

## Command

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

```json
{
  "_id": "1:2026-01-15",
  "_source": {
    "id": 1,
    "created_at": "2026-01-15",
    "kind": "signup"
  }
}
```

## Future partitions

Partitions created or attached later also start with `REPLICA IDENTITY DEFAULT`, even when the parent has `FULL`. Install an event trigger as a superuser so every new or attached leaf partition gets `REPLICA IDENTITY FULL` automatically:

```sql
CREATE OR REPLACE FUNCTION public.set_partition_replica_identity_full()
RETURNS event_trigger
LANGUAGE plpgsql AS $$
DECLARE
    cmd record;
BEGIN
    FOR cmd IN
        SELECT objid
        FROM pg_event_trigger_ddl_commands()
        WHERE command_tag IN ('CREATE TABLE', 'ALTER TABLE')
          AND object_type = 'table'
    LOOP
        IF EXISTS (
            SELECT 1
            FROM pg_class
            WHERE oid = cmd.objid
              AND relispartition
              AND relkind = 'r'
              AND relreplident <> 'f'
        ) THEN
            EXECUTE format('ALTER TABLE %s REPLICA IDENTITY FULL', cmd.objid::regclass);
        END IF;
    END LOOP;
END;
$$;

CREATE EVENT TRIGGER events_partition_replica_identity
    ON ddl_command_end
    WHEN TAG IN ('CREATE TABLE', 'ALTER TABLE')
    EXECUTE FUNCTION public.set_partition_replica_identity_full();

CREATE TABLE public.events_2026_03 PARTITION OF public.events
    FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');
```

To limit the trigger to one table family or schema, filter `pg_class` by `relnamespace` or `pg_inherits`. Alert on `pg2osync_source_state{state="halted"} == 1` and `pg2osync_slot_retained_bytes` in case a missing identity or stuck stream stalls the slot.

## Removing or truncating partitions

With `publish_via_partition_root = true`, PostgreSQL does not replicate a `TRUNCATE` performed directly on a leaf partition (see the [PostgreSQL 17 `CREATE PUBLICATION` docs](https://www.postgresql.org/docs/17/sql-createpublication.html): *"If this is enabled, TRUNCATE operations performed directly on partitions are not replicated."*). `ALTER TABLE ... DETACH PARTITION` and `DROP TABLE <partition>` do not emit row deletes either, so documents or embedded child arrays from that partition stay in the target until repaired.

Choose one of these sequences:

1. **Before removing a partition (keeps the stream exact):** delete through the parent table while the partition is still attached, then drop, detach, or truncate the empty partition:

```sql
DELETE FROM public.events WHERE created_at >= '2026-01-01' AND created_at < '2026-02-01';
ALTER TABLE public.events DETACH PARTITION public.events_2026_01;
-- or: DROP TABLE public.events_2026_01;
-- or: TRUNCATE public.events_2026_01;
```

2. **After removing or truncating a parent leaf partition:** run `reconcile --delete` to remove documents whose rows are gone from PostgreSQL (leaves rows in other partitions intact):

```sh
pg2osync reconcile -c pg2osync.toml --delete
```

On a composite primary key such as `PRIMARY KEY (id, created_at)`, `reconcile` matches each document by both its lookup column (`id`) and its rendered `_id`, so duplicate `id` values across partitions are checked individually (including templated indices). If a live row for the same key renders the same index with a `_id` that is missing from the target, `reconcile` leaves that key alone and exits non-zero rather than deleting on a possible rendering mismatch. It refuses a table only if the configured `primary_key` column does not exist (for example `(tenant_id, item_id)` with no `id` column), or if more than 1,000 documents share one lookup key value in a single index; in those cases use option 1 before removing the partition, or rebuild onto an alias with `pg2osync reindex`.

3. **After removing or truncating a child leaf partition:** `reconcile --delete` does not rewrite embedded child arrays on live parent documents. Touch the affected parent rows so the stream re-reads their children (or rebuild through an alias with `pg2osync reindex`):

```sql
UPDATE public.parents SET updated_col = updated_col WHERE id IN (/* affected parent keys */);
```

## Check

Verify `publish_via_partition_root` is enabled, check `relreplident` on every leaf partition (`f` for `FULL`), and fetch the document:

```sh
psql "$PG2OSYNC_SOURCE_URL" -c "SELECT pubname, pubviaroot FROM pg_publication WHERE pubname = 'pg2osync_pub';"
psql "$PG2OSYNC_SOURCE_URL" -c "SELECT relname, relreplident FROM pg_class WHERE relispartition AND relkind = 'r' AND relname LIKE 'events_%' ORDER BY relname;"
curl -s http://localhost:9200/events/_doc/1:2026-01-15 | jq '{_id, _source}'
```

## Details

See [PostgreSQL source](../sources/postgresql.md#row-identity) for `REPLICA IDENTITY` requirements and [Architecture](../architecture.md) for how `DETACH PARTITION` is handled.
