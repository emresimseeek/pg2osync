# Many-to-many through a junction table

Embed rows from a related table connected through a junction table and update the parent document when either the junction or the child table changes.

## Source SQL

Give the junction table a primary key on `(book_id, author_id)` to avoid duplicates and cover parent lookups, and add an index led by `author_id` so changed author rows can look up their books quickly. The child table needs a single-column primary key.

```sql
CREATE TABLE public.books (
    id    bigint PRIMARY KEY,
    title text NOT NULL
);

CREATE TABLE public.authors (
    id   bigint PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE public.book_author (
    book_id   bigint NOT NULL REFERENCES public.books(id),
    author_id bigint NOT NULL REFERENCES public.authors(id),
    PRIMARY KEY (book_id, author_id)
);

CREATE INDEX book_author_author_id_idx ON public.book_author (author_id);

INSERT INTO public.books (id, title) VALUES
    (1, 'Notes on the Analytical Engine');

INSERT INTO public.authors (id, name) VALUES
    (7, 'Ada Lovelace');

INSERT INTO public.book_author (book_id, author_id) VALUES
    (1, 7);
```

## Configuration

Set `through` to the junction table, `foreign_key` to the junction column referencing the parent, and `through_key` to the junction column referencing the child. Both `authors` and `book_author` are added to the publication automatically.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_m2m"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.books]
table = "public.books"
index = "books"
primary_key = "id"

[[sync.books.children]]
table = "public.authors"
field = "authors"
through = "public.book_author"
foreign_key = "book_id"
through_key = "author_id"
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
    "title": "Notes on the Analytical Engine",
    "authors": [
      {
        "id": 7,
        "name": "Ada Lovelace"
      }
    ]
  }
}
```

## Check

Verify the embedded array matches the junction rows. Note that PostgreSQL encodes child rows with `to_jsonb`, so any `numeric` column inside `authors` arrives as a JSON number rather than a string. In production, alert on `pg2osync_source_state{state="halted"}` and `pg2osync_rejected_total`.

```sh
curl -s http://localhost:9200/books/_doc/1 | jq '{_id, _source}'
```

## Details

See [Many-to-many through a junction table](../configuration.md#many-to-many-through-a-junction-table) for `max_rows`, `columns`, `fields`, `REPLICA IDENTITY` rules, and one-junction-per-relation limits.
