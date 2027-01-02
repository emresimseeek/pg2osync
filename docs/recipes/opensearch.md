# Sync into OpenSearch

Write a PostgreSQL table into OpenSearch using the default sink with checkpoint state stored in `.pg2osync_meta`.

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
    (2, 'burr grinder', 129.50);
```

## Configuration

Point `[target] url` at OpenSearch. Add `username`, `password_env`, and `sslrootcert` (instead of `tls_verify = false`) when security and private TLS are enabled.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_opensearch"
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

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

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

Fetch the document and confirm the checkpoint document exists in `.pg2osync_meta`. In production, alert on `pg2osync_sink_errors_total`, `pg2osync_sink_auth_failed`, and `pg2osync_position_confirmed` stalling while `pg2osync_events_total` rises.

```sh
curl -s http://localhost:9200/products/_doc/1 | jq '{_id, _source}'
curl -s http://localhost:9200/.pg2osync_meta/_doc/pg2osync-pg2osync_opensearch | jq ._source
```

## Details

See [OpenSearch sink](../sinks/opensearch.md) for index naming rules, mappings, `TRUNCATE` handling, and why OpenSearch Serverless (`.aoss.amazonaws.com`) is refused.
