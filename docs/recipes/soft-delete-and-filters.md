# Soft delete and row filters

Exclude rows that do not belong in the search index and remove their documents automatically when an update marks them deleted or inactive.

## Source SQL

```sql
CREATE TABLE public.articles (
    id         bigint PRIMARY KEY,
    title      text NOT NULL,
    status     text NOT NULL,
    deleted_at timestamptz
);

INSERT INTO public.articles (id, title, status, deleted_at) VALUES
    (1, 'published guide', 'active', NULL),
    (2, 'old draft', 'draft', NULL),
    (3, 'removed note', 'active', '2026-01-01 12:00:00+00');
```

## Configuration

Use `where` in WAL, binlog, and poll mode. It is pushed into the initial load query and re-evaluated on every streamed change so a row that stops matching is deleted from the index.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_filters"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.articles]
table = "public.articles"
index = "articles"
where = "status = 'active' AND deleted_at IS NULL"
```

`soft_delete` is **poll-mode only** and is refused in WAL or binlog mode. Use it when polling cannot use the `where` subset:

```toml
[source]
mode = "poll"
url_env = "PG2OSYNC_SOURCE_URL"
poll_column = "updated_at"

[sync.articles]
table = "public.articles"
index = "articles"
soft_delete = "deleted_at IS NOT NULL"
```

## Command

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

Only row `1` matches the filter; rows `2` and `3` are absent from the index.

```json
{
  "_id": "1",
  "_source": {
    "id": 1,
    "title": "published guide",
    "status": "active",
    "deleted_at": null
  }
}
```

## Check

Verify row `1` exists, rows `2` and `3` return `404`, and marking row `1` deleted removes it. In production, alert on `pg2osync_verify_differences_total` (available with `[verify]` after `2.1.0`) or run `pg2osync reconcile` to spot stale documents.

```sh
curl -s http://localhost:9200/articles/_doc/1 | jq '{_id, _source}'
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:9200/articles/_doc/2
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:9200/articles/_doc/3
psql "$PG2OSYNC_SOURCE_URL" -c "UPDATE public.articles SET deleted_at = now() WHERE id = 1;"
```

## Details

See [Row filters](../configuration.md#row-filters) for the supported SQL subset and [Soft deletes](../configuration.md#soft-deletes) for poll-mode behaviour.
