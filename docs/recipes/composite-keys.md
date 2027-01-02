# Composite keys and `_id` templates

Build deterministic target document IDs from a composite primary key using an `id` template.

## Source SQL

```sql
CREATE TABLE public.tenant_orders (
    tenant_id text NOT NULL,
    order_id  bigint NOT NULL,
    status    text NOT NULL,
    PRIMARY KEY (tenant_id, order_id)
);

ALTER TABLE public.tenant_orders REPLICA IDENTITY FULL;

INSERT INTO public.tenant_orders (tenant_id, order_id, status) VALUES
    ('acme', 1001, 'paid'),
    ('globex', 1001, 'pending');
```

## Configuration

Use `{column}` placeholders in `id`. Because `primary_key` holds only a single column, an `id` template that names more than one column (or any column outside the primary key) requires `REPLICA IDENTITY FULL` on PostgreSQL; `run` refuses to start otherwise.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_composite"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.tenant_orders]
table = "public.tenant_orders"
index = "tenant_orders"
id = "{tenant_id}:{order_id}"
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
  "_id": "acme:1001",
  "_source": {
    "tenant_id": "acme",
    "order_id": 1001,
    "status": "paid"
  }
}
```

## Check

Fetch both tenants' documents and confirm they do not overwrite each other:

```sh
curl -s http://localhost:9200/tenant_orders/_doc/acme:1001 | jq '{_id, _source}'
curl -s http://localhost:9200/tenant_orders/_doc/globex:1001 | jq '{_id, _source}'
```

## Composite key with a unique `id` column (no `REPLICA IDENTITY FULL`)

When a table has a composite primary key `(tenant_id, id)` and `id` is already unique across tenants (for example a UUID), use `id = "{id}"`. Because `id` matches the single configured `primary_key` (default `"id"`) and is part of the table's primary key, `REPLICA IDENTITY DEFAULT` is enough for inserts, updates, and deletes:

```sql
CREATE TABLE public.tenant_items (
    tenant_id text NOT NULL,
    id        uuid NOT NULL,
    status    text NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

INSERT INTO public.tenant_items (tenant_id, id, status) VALUES
    ('acme', '11111111-1111-1111-1111-111111111111', 'open');
```

```toml
[sync.tenant_items]
table = "public.tenant_items"
index = "tenant_items"
id = "{id}"
```

Update and delete rows to confirm `REPLICA IDENTITY DEFAULT` handles both without halting (`pg2osync_source_state{state="halted"}` stays `0`, and `pg2osync_verify_unjudged_total` counts composite-key documents that `verify` cannot orphan-check):

```sql
UPDATE public.tenant_items SET status = 'closed' WHERE tenant_id = 'acme' AND id = '11111111-1111-1111-1111-111111111111';
DELETE FROM public.tenant_items WHERE tenant_id = 'acme' AND id = '11111111-1111-1111-1111-111111111111';
```

## Details

See [Document ids](../configuration.md#document-ids) for NULL handling and non-key placeholders, and [Verifying the index](../operations.md#verifying-the-index) for how `verify` handles composite keys.
