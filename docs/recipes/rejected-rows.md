# Rejected rows

Quarantine documents permanently refused by the target mapping instead of halting the whole pipeline, then replay them after fixing the mapping.

## Source SQL

```sql
CREATE TABLE public.orders (
    id     bigint PRIMARY KEY,
    amount text NOT NULL
);

INSERT INTO public.orders (id, amount) VALUES
    (1, '100'),
    (2, 'not-a-number');
```

## Configuration

Create the index `orders` with `amount` mapped as `integer` before starting so row `2` is permanently rejected. Set `on_permanent_rejection = "quarantine"` and bound the store with `max_rejects`.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_rejects"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[engine]
on_permanent_rejection = "quarantine"
max_rejects = 100

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.orders]
table = "public.orders"
index = "orders"
```

## Command

Create the strict mapping, run pg2osync, inspect the quarantine store, fix the row (or rebuild the index with a wider mapping), and replay:

```sh
curl -s -X PUT http://localhost:9200/orders -H 'Content-Type: application/json' \
  -d '{"mappings":{"properties":{"id":{"type":"long"},"amount":{"type":"integer"}}}}'

export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml

pg2osync rejects -c pg2osync.toml
# Fix the bad row (or update the mapping), stop the pipeline, then replay:
psql "$PG2OSYNC_SOURCE_URL" -c "UPDATE public.orders SET amount = '200' WHERE id = 2;"
# (stop the running `pg2osync run` process so it releases the lease)
pg2osync rejects -c pg2osync.toml --replay
pg2osync run -c pg2osync.toml
```

## Resulting document

Row `1` lands while row `2` sits in `.pg2osync_rejects`. After the fix and `--replay`, row `2` reads from the source and lands in `orders`:

```json
{
  "_id": "2",
  "_source": {
    "id": 2,
    "amount": "200"
  }
}
```

## Check

Verify row `2` is indexed and `.pg2osync_rejects` is empty. In production, alert on `increase(pg2osync_rejected_total[5m]) > 0` and `pg2osync_source_state{state="halted"} == 1` (if `max_rejects` is exceeded).

```sh
pg2osync rejects -c pg2osync.toml
curl -s http://localhost:9200/orders/_doc/2 | jq '{_id, _source}'
curl -s http://127.0.0.1:9100/metrics | grep pg2osync_rejected_total
```

## Details

See [Carrying on past one refused document](../operations.md#carrying-on-past-one-refused-document) for `--table`/`--id` on legacy shared-index rejects and how replay protects versions. See [Row-level security and role rights](permissions-and-rls.md) for target permissions on `.pg2osync_rejects`.
