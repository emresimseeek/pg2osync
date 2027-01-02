# Counted tables (`aggregates`)

Embed a live count of matching child rows directly on each parent document without embedding every child row.

## Source SQL

Index the child table's foreign key, and set `REPLICA IDENTITY FULL` on the counted table on PostgreSQL unless `foreign_key` is part of its primary key. Without it, a `DELETE` or an `UPDATE` that moves a row between parents cannot locate the parent to re-count.

```sql
CREATE TABLE public.contacts (
    id   bigint PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE public.deals (
    id          bigint PRIMARY KEY,
    contact_id  bigint NOT NULL REFERENCES public.contacts(id),
    status_type integer NOT NULL
);

CREATE INDEX deals_contact_id_idx ON public.deals (contact_id);
ALTER TABLE public.deals REPLICA IDENTITY FULL;

INSERT INTO public.contacts (id, name) VALUES
    (42, 'Ada'),
    (43, 'Grace');

INSERT INTO public.deals (id, contact_id, status_type) VALUES
    (1, 42, 1),
    (2, 42, 1),
    (3, 42, 0),
    (4, 42, 1);
```

## Configuration

The counted table is added to the publication automatically. Parents with no matching rows carry `0`, never a missing field.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_aggregates"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.contacts]
table = "public.contacts"
index = "contacts"
primary_key = "id"

[[sync.contacts.aggregates]]
field = "open_deals"
table = "public.deals"
foreign_key = "contact_id"
op = "count"
where = "status_type = 1"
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
  "_id": "42",
  "_source": {
    "id": 42,
    "name": "Ada",
    "open_deals": 3
  }
}
```

## Check

Check both a parent with matching deals and one with zero matching deals. In production, enable `[verify]` (available after `2.1.0`) or alert on `pg2osync_source_state{state="halted"}` if a `TRUNCATE` on the counted table requires `pg2osync resnapshot --table public.contacts`.

```sh
curl -s http://localhost:9200/contacts/_doc/42 | jq '{_id, _source}'
curl -s http://localhost:9200/contacts/_doc/43 | jq '{_id, _source}'
```

## Details

See [Aggregates](../configuration.md#aggregates) for supported operations (`count` only), `where` filter syntax, poll-mode refusal, and `TRUNCATE` behaviour.
