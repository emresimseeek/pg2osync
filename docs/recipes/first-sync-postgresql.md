# First sync from PostgreSQL

Copy a PostgreSQL table into a search index and stream every insert, update, and delete in real time using logical replication.

## Source SQL

Ensure `wal_level = logical` is set on PostgreSQL (requires a restart), then create the table and sample rows:

```sql
CREATE TABLE public.products (
    id    bigint PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10, 2) NOT NULL
);

INSERT INTO public.products (id, name, price) VALUES
    (1, 'espresso machine', 249.00),
    (2, 'burr grinder', 129.50),
    (3, 'gooseneck kettle', 59.90);
```

## Configuration

Save this as `pg2osync.toml`. Set `PG2OSYNC_SOURCE_URL` in your environment instead of putting the password in the file.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.products]
table = "public.products"
index = "products"
```

## Command

Validate the source, rights, and target first, then start the pipeline:

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

PostgreSQL `numeric` values are written as strings to keep decimal precision.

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

Read the document back from the target and check the checkpoint status. In production, alert on `pg2osync_source_state{state="halted"} == 1`, `pg2osync_position_lag`, and `pg2osync_slot_retained_bytes`.

```sh
curl -s http://localhost:9200/products/_doc/1 | jq '{_id, _source}'
pg2osync status -c pg2osync.toml
```

## Details

See [PostgreSQL source](../sources/postgresql.md) for `sslmode`, TOAST columns, timestamps, and slot hygiene, and [Configuration reference](../configuration.md) for all `[sync.<key>]` options.
