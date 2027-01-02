# Verify

Continuously compare a running PostgreSQL pipeline's indices against the source tables and repair missing, stale, or extra documents automatically.

> `[verify]` is on `main` after release `2.1.0`; the published `2.1.0` image rejects the `[verify]` section as an unknown field.

## Source SQL

```sql
CREATE TABLE public.products (
    id    bigint PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10, 2) NOT NULL
);

INSERT INTO public.products (id, name, price) VALUES
    (1, 'espresso machine', 249.00),
    (2, 'burr grinder', 129.50);
```

## Configuration

Enable `[verify]` on a PostgreSQL logical-replication pipeline. Set `repair = false` to report differences without writing repairs.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_verify"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[verify]
enabled = true
repair = true
rows_per_sec = 5000
chunk_rows = 5000
pass_interval = "24h"
max_pass_age = "7d"
max_lag = "30s"
max_repairs_per_pass = 1000

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.products]
table = "public.products"
index = "products"
```

## Command

Start the pipeline, simulate damage directly in the target index, and wait for the verify pass to repair it:

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

After a document in `products` is modified or deleted outside pg2osync, the pass restores it to match PostgreSQL:

```json
{
  "_id": "1",
  "_source": {
    "id": 1,
    "name": "espresso machine",
    "price": "249.00"
  }
}
```

## Check

Read `/status` and check the verify metrics on `/metrics`. In production, alert on `pg2osync_verify_repairs_total` rising, `pg2osync_verify_differences_total`, `pg2osync_verify_unjudged_total`, `pg2osync_verify_never_equal_total`, and `time() - pg2osync_verify_last_completed_timestamp_seconds > 7 * 86400`.

```sh
curl -s http://127.0.0.1:9100/status | jq .
curl -s http://127.0.0.1:9100/metrics | grep '^pg2osync_verify_'
curl -s http://localhost:9200/products/_doc/1 | jq '{_id, _source}'
```

## Details

See [Verifying the index](../operations.md#verifying-the-index) for `index.gc_deletes`, empty-table safety, what is left out (MySQL, poll mode, `append_only`, `fan_out`, composite-key orphan checks), and [`[verify]`](../configuration.md#verify) for all options.
