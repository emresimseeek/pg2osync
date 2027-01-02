# Renaming and transforming columns

Reshape column values with built-in transforms and rename fields before indexing, without changing the source schema.

## Source SQL

```sql
CREATE TABLE public.users (
    id     bigint PRIMARY KEY,
    usr_nm text NOT NULL,
    email  text NOT NULL,
    price  numeric(10, 2) NOT NULL,
    tags   text NOT NULL,
    born   text NOT NULL,
    status integer NOT NULL
);

INSERT INTO public.users (id, usr_nm, email, price, tags, born, status) VALUES
    (1, 'ada', 'ada@example.com', 19.50, 'admin, ops , dev', '10/12/1815', 1);
```

## Configuration

Transforms run before `fields` renames, so both `[sync.<key>.transform]` and `[sync.<key>.fields]` reference the source column names. Any `mapping_file` must use the renamed field names.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_transform"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.users]
table = "public.users"
index = "users"

[sync.users.transform]
email = "redact"
price = "number"
tags = { op = "split", by = "," }
born = { op = "date", from = "%d/%m/%Y" }
status = { op = "lookup", map = { "1" = "active", "2" = "closed" }, default = "unknown" }

[sync.users.fields]
usr_nm = "username"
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
    "username": "ada",
    "email": "***",
    "price": 19.5,
    "tags": ["admin", "ops", "dev"],
    "born": "1815-12-10",
    "status": "active"
  }
}
```

## Check

Read the document back and verify `pg2osync_transform_unconverted_total` stays at `0`. In production, alert on `increase(pg2osync_transform_unconverted_total[5m]) > 0` because unconverted values pass through unchanged (except `pseudonym`, which writes `***`).

```sh
curl -s http://localhost:9200/users/_doc/1 | jq '{_id, _source}'
curl -s http://127.0.0.1:9100/metrics | grep pg2osync_transform_unconverted_total
```

## Details

See [Transforms](../configuration.md#transforms) for `hash`, `json`, and `pseudonym` (which takes `key_env` only), and [Field names](../configuration.md#field-names) for rename rules. For PostgreSQL `timestamp`/`timestamptz` mapped as `date`, see [Timestamps](../sources/postgresql.md#timestamps).
