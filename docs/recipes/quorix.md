# Sync into Quorix

Write a PostgreSQL table into Quorix using the default OpenSearch sink with no extra sink type or flag.

## Source SQL

Ensure `wal_level = logical` is set on PostgreSQL, then create the table and sample rows:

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

Point `[target] url` at the Quorix HTTP endpoint. Add `username`, `password_env`, and `sslrootcert` when authentication and TLS are enabled on Quorix.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_quorix"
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

Start Quorix `1.3.0`, validate the config, and run pg2osync:

```sh
docker run -d --name quorix -p 127.0.0.1:9200:9200 ghcr.io/emresimseeek/quorix:1.3.0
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

Verify the document in Quorix and confirm the slot checkpoint advanced. In production, alert on `pg2osync_sink_errors_total`, `pg2osync_sink_auth_failed`, and `pg2osync_position_lag`.

```sh
curl -s http://localhost:9200/products/_doc/1 | jq '{_id, _source}'
pg2osync status -c pg2osync.toml
```

## Details

See [Quorix sink](../sinks/quorix.md) for Docker Compose, TLS with a private CA, and tested versions, and [OpenSearch sink](../sinks/opensearch.md) for shared sink behaviour.
