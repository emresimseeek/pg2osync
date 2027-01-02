# Embedded tables

Embed child rows from a one-to-many table as a JSON array inside each parent document, kept up to date when either table changes.

## Source SQL

Index the child table's foreign key so per-transaction re-fetches do not scan the table.

```sql
CREATE TABLE public.customers (
    id   bigint PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE public.orders (
    id          bigint PRIMARY KEY,
    customer_id bigint NOT NULL REFERENCES public.customers(id),
    total       numeric(10, 2) NOT NULL
);

CREATE INDEX orders_customer_id_idx ON public.orders (customer_id);

INSERT INTO public.customers (id, name) VALUES
    (1, 'Ada');

INSERT INTO public.orders (id, customer_id, total) VALUES
    (10, 1, 42.50),
    (11, 1, 19.00);
```

## Configuration

List the child table under `[[sync.<key>.children]]`. The child table is added to the publication automatically.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_embedded"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.customers]
table = "public.customers"
index = "customers"
primary_key = "id"

[[sync.customers.children]]
table = "public.orders"
field = "orders"
foreign_key = "customer_id"
```

## Command

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

Child elements are ordered by the child table's primary key (`id`). PostgreSQL sends `numeric` as text at the top level (`"249.00"`) and encodes child rows with `to_jsonb`, so `numeric` columns inside `orders` arrive as JSON numbers (`42.5`, `19.0`).

If one index mapping or dynamic template covers both levels, choose a type that fits both forms:

- Map as `double` or `scaled_float` (OpenSearch and Elasticsearch coerce numeric strings to numbers by default), or add `transform = "number"` on top-level `numeric` columns so both levels emit JSON numbers.
- Do not map a field as `keyword` or `text` if child rows write JSON numbers and you expect range queries or exact string formatting.

Alert on `pg2osync_rejected_total` (when `on_permanent_rejection = "quarantine"`) or `pg2osync_source_state{state="halted"}` for mapping mismatches, and `pg2osync_transform_unconverted_total` when using `transform = "number"`.

```json
{
  "_id": "1",
  "_source": {
    "id": 1,
    "name": "Ada",
    "orders": [
      {
        "id": 10,
        "customer_id": 1,
        "total": 42.5
      },
      {
        "id": 11,
        "customer_id": 1,
        "total": 19.0
      }
    ]
  }
}
```

## Check

```sh
curl -s http://localhost:9200/customers/_doc/1 | jq '{_id, _source}'
```

## Details

See [Nested children](../configuration.md#nested-children) for `max_rows`, `columns`, `exclude_columns`, `fields`, `single`, `flatten`, and second-level children, and [Nested children and replica identity](../operations.md#nested-children-and-replica-identity) for moving a child row to a different parent.
