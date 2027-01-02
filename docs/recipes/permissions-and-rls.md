# Row-level security and role rights

Run pg2osync with a least-privilege PostgreSQL role against a table that enforces row-level security (RLS) without missing rows.

## Source SQL

Run this as a privileged role (table owner or superuser). Creating a publication requires ownership of every published table, so pre-create the publication and slot once. Grant `BYPASSRLS` so initial loads, `resnapshot`, `reconcile`, and child/TOAST reads see every row.

```sql
CREATE TABLE public.tenant_docs (
    id        bigint PRIMARY KEY,
    tenant_id bigint NOT NULL,
    title     text NOT NULL
);

ALTER TABLE public.tenant_docs ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.tenant_docs FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_only ON public.tenant_docs
    USING (tenant_id = 1);

INSERT INTO public.tenant_docs (id, tenant_id, title) VALUES
    (1, 1, 'visible to tenant 1'),
    (2, 2, 'hidden without bypassrls');

CREATE ROLE sync_user LOGIN REPLICATION BYPASSRLS PASSWORD 'sync_pass';
GRANT CONNECT ON DATABASE appdb TO sync_user;
GRANT USAGE ON SCHEMA public TO sync_user;
GRANT SELECT ON public.tenant_docs TO sync_user;

CREATE PUBLICATION pg2osync_pub FOR TABLE public.tenant_docs
    WITH (publish_via_partition_root = true);
SELECT pg_create_logical_replication_slot('pg2osync_rls', 'pgoutput');
```

## Configuration

Connect as `sync_user` so pg2osync never needs table ownership or superuser rights.

```toml
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_rls"
publication = "pg2osync_pub"

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.tenant_docs]
table = "public.tenant_docs"
index = "tenant_docs"
```

## Command

You can also print the full SQL template for any config with `pg2osync setup-sql -c pg2osync.toml`.

```sh
export PG2OSYNC_SOURCE_URL="postgres://sync_user:sync_pass@localhost:5432/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

Row `2` is indexed even though policy `tenant_only` hides it from roles without `BYPASSRLS`.

```json
{
  "_id": "2",
  "_source": {
    "id": 2,
    "tenant_id": 2,
    "title": "hidden without bypassrls"
  }
}
```

## Extra rights for automatic creation and rejected rows

If pg2osync creates the publication and replication slot itself instead of a DBA pre-creating them:

- **PostgreSQL publication:** `CREATE` on the database **and ownership of every published table** (a `GRANT` cannot replace ownership).
- **PostgreSQL slot:** `REPLICATION` attribute (or `rds_replication` membership on RDS/Aurora).
- **Dropping the slot (`drop-slot`):** `REPLICATION`, plus publication ownership if you pass `--publication`.

When `[engine] on_permanent_rejection = "quarantine"` is enabled, the target user also needs these rights on the hidden `.pg2osync_rejects` index:

- Check and create index: `HEAD /.pg2osync_rejects` and `PUT /.pg2osync_rejects`
- Write quarantined documents: `PUT /.pg2osync_rejects/_doc/<id>`
- List and replay rejects (`pg2osync rejects`): `POST /.pg2osync_rejects/_refresh`, `POST /.pg2osync_rejects/_search`, and `DELETE /.pg2osync_rejects/_doc/<id>`

Alert on `pg2osync_rejected_total` (quarantined rows) and `pg2osync_sink_auth_errors_total` / `pg2osync_sink_auth_failed` (missing target rights).

## Check

Confirm `sync_user` has `rolbypassrls` and `rolreplication`, and that row `2` reached the target:

```sh
psql "$PG2OSYNC_SOURCE_URL" -c "SELECT rolname, rolreplication, rolbypassrls FROM pg_roles WHERE rolname = 'sync_user';"
curl -s http://localhost:9200/tenant_docs/_doc/2 | jq '{_id, _source}'
```

## Details

See [Row-level security](../sources/postgresql.md#row-level-security) and [Privileges](../database-impact.md#privileges) for the full privilege matrix and what fails when RLS filters a role.
