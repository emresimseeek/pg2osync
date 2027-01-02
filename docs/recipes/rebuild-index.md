# Rebuilding an index without a break

Rebuild an index with a new mapping or layout and switch readers onto it atomically using a second instance, its own replication slot, and an alias flip.

## Source SQL

```sql
CREATE TABLE public.users (
    id   bigint PRIMARY KEY,
    name text NOT NULL
);

INSERT INTO public.users (id, name) VALUES
    (1, 'Ada'),
    (2, 'Grace');
```

## Configuration

Readers query the alias `users`. The running pipeline (`users-v1.toml`) writes to `users_v1` using slot `pg2osync_users_v1`. Create a second config (`users-v2.toml`) pointing at `users_v2` with its own `slot_name`, sharing the same `publication`.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_users_v2"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.users]
table = "public.users"
index = "users_v2"
```

## Command

Point the alias `users` at `users_v1` first if it does not exist yet, then start the second instance, wait until it catches up, stop it briefly to move the alias atomically, restart it, and retire the old instance and slot:

```sh
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:5432/appdb"

# Start the second instance and wait for catch-up
pg2osync run -c users-v2.toml &
v2_pid=$!
pg2osync status -c users-v2.toml --caught-up --timeout 300

# Stop the second instance, move the alias, and start it again
kill "$v2_pid" && wait "$v2_pid"
pg2osync switch-alias -c users-v2.toml --alias users
pg2osync run -c users-v2.toml &

# Stop the old instance, then drop only its slot (not the shared publication)
kill "$v1_pid" && wait "$v1_pid"
pg2osync drop-slot -c users-v1.toml
```

## Resulting document

Readers querying the alias `users` receive the document from `users_v2`:

```json
{
  "_id": "1",
  "_source": {
    "id": 1,
    "name": "Ada"
  }
}
```

## Check

Verify the alias points only to `users_v2`, read a document through the alias, and confirm the old slot is gone. While both slots exist, watch `pg2osync_slot_retained_bytes` and `pg2osync_slot_active` (and `pg2osync_lease_state` during the cutover).

```sh
curl -s http://localhost:9200/_alias/users | jq .
curl -s http://localhost:9200/users/_doc/1 | jq '{_id, _source}'
psql "$PG2OSYNC_SOURCE_URL" -c "SELECT slot_name, active FROM pg_replication_slots;"
```

## Details

See [Choosing a rebuild](../guides/choosing-a-rebuild.md) for when to use `resnapshot`, single-command `reindex`, or a second instance, and [Zero-downtime re-index](../operations.md#zero-downtime-re-index) for the full sequence and `require_alias = true`.
