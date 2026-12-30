# PostgreSQL that you run yourself

When you operate your own PostgreSQL 17 or 18 instance, pg2osync runs against
it with a least-privilege role and zero DDL from the pipeline. Every command
and parameter context below was verified on PostgreSQL 17.12 and 18.7.

## 1. `postgresql.conf` settings

Add these settings to `postgresql.conf` (or via `ALTER SYSTEM SET`). Parameters
with context `postmaster` require a restart; `sighup` parameters take effect
after `SELECT pg_reload_conf();`.

| Setting | Context | Recommended starting value | Fault it prevents |
|---|---|---|---|
| `wal_level` | restart | `logical` | Without `logical`, PostgreSQL refuses to create logical replication slots and emits no row-level changes |
| `max_slot_wal_keep_size` | reload | e.g. `10GB` (sized to disk headroom) | Caps WAL retained by a stopped or lagging slot. At the default `-1`, an abandoned slot fills the disk and crashes PostgreSQL |
| `max_replication_slots` | restart | `>= 10` (one per pg2osync stream, plus standbys and upgrades/rebuilds) | Prevents slot creation errors when running pipelines, reindexes, or physical standbys side by side |
| `max_wal_senders` | restart | `>= 10` (at least one per active stream plus `pg_basebackup` and standbys) | Prevents `number of requested standby connections exceeds max_wal_senders` during reconnects or concurrent rebuilds |
| `idle_replication_slot_timeout` *(PG 18+)* | reload | e.g. `1d` (must exceed planned maintenance windows) | Automatically invalidates a logical slot left inactive longer than the timeout so forgotten slots cannot hold WAL indefinitely |

```ini
wal_level = logical
max_slot_wal_keep_size = '10GB'
max_replication_slots = 10
max_wal_senders = 10
# PostgreSQL 18+ only:
idle_replication_slot_timeout = '1d'
```

### Standby with a synchronized failover slot (PG 17+)

If you fail over to a physical standby, enable slot synchronization so the
logical slot can survive promotion once it has caught up.

On the **primary** (`sighup`, except `wal_level`, `max_replication_slots`, and
`max_wal_senders` which require restart):

```ini
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
hot_standby_feedback = on
synchronized_standby_slots = 'standby_phys'
```

> Watch out: if a physical slot listed in `synchronized_standby_slots` is
> disconnected, logical decoding on the primary waits for it and logs
> `replication slot "<name>" specified in parameter "synchronized_standby_slots" does not have active_pid`.
> Remove a permanently decommissioned standby from that list promptly.

On the **standby**:

```ini
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
hot_standby = on
hot_standby_feedback = on
sync_replication_slots = on
primary_slot_name = 'standby_phys'
primary_conninfo = 'host=primary.internal port=5432 user=repl password=... dbname=sourcedb'
```

`dbname=` is required in `primary_conninfo` for slot synchronization.

Create the logical slot with `failover => true` (step 3 below). Verified on
PostgreSQL 17:

- Before promotion, wait until the standby shows `synced = t` and a non-NULL
  `confirmed_flush_lsn` matching the primary. A synced slot whose initial sync
  has not caught up (`confirmed_flush_lsn IS NULL`) is dropped on promotion.
- After promotion, `system_identifier` stays the same, `timeline_id` increments
  (e.g. `1` -> `2`), and the slot keeps its `restart_lsn` and
  `confirmed_flush_lsn`.
- **Immediately after promoting the standby**, clear or update
  `synchronized_standby_slots` inherited from the old primary:

  ```sql
  ALTER SYSTEM RESET synchronized_standby_slots;
  SELECT pg_reload_conf();
  ```

  Otherwise the walsender blocks in `WaitForStandbyConfirmation` waiting on a
  dead physical slot from the old primary and the target falls behind silently.
  `pg2osync` checks `pg_stat_activity` for walsenders in that wait event and
  logs a warning.
- When `timeline_id` changes on a versioned target, `pg2osync` reads the live
  timeline via `IDENTIFY_SYSTEM` (and checks its SQL connection against the
  name of the current WAL file; `pg_control_checkpoint()` lags until the next
  checkpoint and is not used), bumps `generation` and
  `version_base`, queues every configured table in `sweeps_due`, and reloads
  cleanly — even if the promoted standby has a lower LSN. Only a
  `system_identifier` change or a non-versioned target halts with
  `/readyz = 503` and prints the rebuild command.

## 2. Create a least-privilege role

Run as a superuser or table-owner admin:

```sql
CREATE ROLE pg2osync WITH LOGIN REPLICATION PASSWORD 'replace-with-secret';
GRANT CONNECT ON DATABASE sourcedb TO pg2osync;
GRANT USAGE ON SCHEMA public TO pg2osync;
GRANT SELECT ON TABLE public.users, public.orders TO pg2osync;
```

What this role does **not** hold: no `SUPERUSER`, no `CREATEDB`, no `CREATEROLE`,
no `CREATE` on the database or schema, and no table ownership. If a synced,
child, junction or aggregate table uses row-level security (RLS), also grant
`BYPASSRLS` (`ALTER ROLE pg2osync BYPASSRLS;`): pg2osync refuses to start when a
policy would hide rows from it
([row-level security](../sources/postgresql.md#row-level-security)).

- `pg_replication_slots`, `pg_publication`, `pg_publication_tables`,
  `pg_publication_rel`, `pg_stats`, `pg_stat_activity`, `pg_control_system()`,
  `pg_advisory_lock()`, and `IDENTIFY_SYSTEM` (over
  the `hostssl <dbname>` line) are all permitted under default PostgreSQL 17/18
  privileges (verified live on 17.12 and 18.7). Note that the `REPLICATION`
  attribute also permits `pg_drop_replication_slot()`; `pg2osync` guards slot
  replacement with database, plugin, and `active` checks plus an advisory lock.
- `pg2osync` opens SQL connections with `lock_timeout = 5s`,
  `statement_timeout = 30s`, `idle_in_transaction_session_timeout = 60s`, and
  `application_name = 'pg2osync'` (or `pg2osync:<source name>`). `COPY`
  reader connections disable `statement_timeout` (`0`), maintenance queries
  (boundary sampling, counts, `reconcile`, and recovery sweeps) use
  `maintenance_statement_timeout_ms` (default `1800000` = 30 min), and the
  replication connection sets no timeouts. All timeout settings and
  `application_name` are configurable under `[source]`.

## 3. Create the publication and slot as an administrator

Because pg2osync's runtime role has no `CREATE` right and does not own the
tables, create both objects once as the table owner or superuser.

PostgreSQL 17:

```sql
CREATE PUBLICATION pg2osync_pub
  FOR TABLE public.users, public.orders
  WITH (
    publish = 'insert, update, delete, truncate',
    publish_via_partition_root = true
  );

SELECT pg_create_logical_replication_slot('pg2osync', 'pgoutput', false, false, true);
```

PostgreSQL 18 (include `publish_generated_columns = 'stored'` when any synced
table has a stored generated column):

```sql
CREATE PUBLICATION pg2osync_pub
  FOR TABLE public.users, public.orders
  WITH (
    publish = 'insert, update, delete, truncate',
    publish_via_partition_root = true,
    publish_generated_columns = 'stored'
  );

SELECT pg_create_logical_replication_slot('pg2osync', 'pgoutput', false, false, true);
```

The fifth argument (`true`) sets `failover = true` on PostgreSQL 17+ so the
slot can be synchronized to standbys. It is safe on standalone servers as well.
Do **not** attach column lists or row filters to the publication: `pg2osync
validate` and `pg2osync run` refuse only settings that lose data silently —
missing `publish` flags (`update`/`delete` are optional when every synced table
is `append_only` with no children or aggregates), `publish_via_partition_root =
false` (when any configured table is partitioned or a partition), column lists,
row filters, or missing `publish_generated_columns = 'stored'` (when stored
generated columns exist). Extra tables published for other consumers only log a
warning. Create a dedicated publication for `pg2osync` rather than running
`ALTER PUBLICATION ... SET TABLE` on a publication shared with other consumers.

When both objects already exist and pass validation, `pg2osync` issues **no DDL**
at startup or runtime.

Check every synced table's replica identity:

- Default (`DEFAULT`) is sufficient for tables with a primary key that never
  changes.
- Tables whose primary key changes, tables with a non-PK derived `id`/`index`/
  `routing`, `fan_out` tables, and child/aggregate tables referenced by a
  non-PK foreign key need:

  ```sql
  ALTER TABLE public.orders REPLICA IDENTITY FULL;
  ```

- Avoid `REPLICA IDENTITY USING INDEX` unless the index covers every primary-key
  column. An index omitting a primary-key column is rejected at startup and on
  live `ALTER TABLE` changes.

## 4. `pg_hba.conf`

Allow SQL and logical replication connections from the pg2osync host over TLS.
PostgreSQL matches logical replication connections against the target **database
name**, not the pseudo-database `replication`, so a single `hostssl <dbname>`
line covers both ordinary queries and `pgoutput` streaming:

```
# TYPE   DATABASE     USER      ADDRESS            METHOD
hostssl  sourcedb     pg2osync  10.0.0.0/24        scram-sha-256
```

With client certificates (mTLS), replace `scram-sha-256` with
`cert clientcert=verify-full` and ensure the certificate CN equals `pg2osync`.
Reload after editing:

```sql
SELECT pg_reload_conf();
```

Verify readiness without touching data:

```sh
pg2osync validate -c pg2osync.toml
```

## 5. What to watch

Run `pg2osync status` (from cron/monitoring too, even when the pipeline is
stopped):

```sh
pg2osync status -c pg2osync.toml --max-retained-mb 10240
```

It reports **both** `retained_wal` (from `restart_lsn`, which actually pins
disk) and `confirmed_lag` (from `confirmed_flush_lsn`), plus `safe_wal_size`,
`wal_status`, and continuity metadata (`system_identifier`, `timeline`, and
whether a stale-document sweep is pending). It exits non-zero if any logical
slot exceeds `--max-retained-mb` on `restart_lsn`, reaches `wal_status` of
`unreserved` or `lost`, or exhausts `safe_wal_size` (`<= 0`).

Direct SQL inspection:

```sql
SELECT slot_name,
       active,
       wal_status,
       invalidation_reason,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS confirmed_lag,
       pg_size_pretty(safe_wal_size) AS safe_wal,
       inactive_since,
       failover,
       synced
FROM pg_replication_slots
WHERE slot_name = 'pg2osync';
```

In Prometheus, alert on:

- `pg2osync_slot_retained_bytes` (from `restart_lsn`) growing continuously
- `pg2osync_slot_confirmed_lag_bytes` (from `confirmed_flush_lsn`) growing
- `pg2osync_slot_safe_wal_size_bytes <= 0` or missing (missing means unlimited)
- `pg2osync_slot_wal_status{status=~"unreserved|lost"} == 1`
- `pg2osync_slot_lost == 1`
- `pg2osync_slot_active == 0` for an active pipeline
- `/readyz` (or `/readyz/<source>`) returning `503` (`slot_lost`,
  `sink_auth_failed`, `lease_fenced`, `lease_lost`, or a non-`streaming` state
  such as `starting`, `loading`, `reconnecting`, `halted`, or `stopped`);
  `/healthz` remains liveness-only
- Source disk usage and `pg_stat_activity` filtered by `application_name LIKE 'pg2osync%'`
  (also watch for `wait_event = 'WaitForStandbyConfirmation'`)

## 6. What to do when the slot is lost

A slot can be invalidated by `max_slot_wal_keep_size`, PostgreSQL 18's
`idle_replication_slot_timeout`, or manual removal.

1. Fix the root cause first (pipeline down, slow target, or too small
   `max_slot_wal_keep_size`).
2. By default (`auto_recover_lost_slot = true`), `pg2osync` detects
   `wal_status = 'lost'`, `invalidation_reason`, missing slots, timeline
   changes, publication membership/OID changes, or a removed table re-added into
   a non-empty index. Every recovery bumps `generation` and stores a new
   `version_base` in `stream-state-<source>-<stream>` (`schema_version = 3`).
   Every continuity loss records its `active_recovery` start position so a
   restart mid-recovery resumes the same generation instead of bumping again,
   while a second slot loss (slot changed, timeline changed, or slot
   `confirmed_flush_lsn`/`restart_lsn` moved past the larger of the recovery's
   start LSN and any checkpoint written in that generation) bumps again:

   ```text
   version_base = old_base + max(checkpoint_lsn, accepted_slot_lsn, current_wal_lsn, highest_handed_lsn) + 2^44
   ```

   Every PostgreSQL writer encodes its external document version as
   `version_base + lsn` (overflow past the signed 64-bit integer limit is
   a hard error, never an unversioned write). Because the new base is strictly
   above every version from the previous generation, a promoted standby or
   restored backup with a **lower LSN** recovers immediately with no WAL wait.
   Continuity losses (not timeline changes) are capped at **one automatic
   recovery per 24 hours** (override deliberately with
   `pg2osync run --allow-recovery -c pg2osync.toml`).

   When allowed, `pg2osync` persists the new `generation` and `version_base`
   before touching any slot, recreates the slot under a PostgreSQL advisory
   lock (using `[source] slot_failover` on PostgreSQL 17+, or preserving the
   invalidated slot's `failover` value when unset), reloads into the live index,
   and sweeps documents with `_version < version_base` using `if_seq_no` and
   `if_primary_term`. The border sweep handles routing changes, `fan_out`, join
   children, and multi-table indices owned by the same stream without querying
   PostgreSQL. If another stream (or a 2.0.1 stream with no `indices` list)
   shares the target index, the sweep is skipped and the table stays in
   `sweeps_due` as blocked (re-evaluated on every start so upgrading the other
   stream heals automatically). Before the first write of a process into any
   index (including polling, hot-add, and template-created indices), `pg2osync`
   resolves aliases to concrete index names, records them in `stream-state-*`
   with `refresh=true`, and ensures `_meta.pg2osync.version_base` is at least
   the stream's base (read, write maximum preserving other `_meta` keys,
   re-read, up to 3 attempts; a concurrent user edit to `_meta` in the exact
   same milliseconds is an accepted limit). Each `_bulk` response's concrete
   `_index` is also claimed before the checkpoint moves, narrowing an in-flight
   alias switch to at most one request (accepted residual window). At startup,
   the owned `indices` set is rebuilt from the resolved configuration (keeping
   previously recorded concrete names as a union if any non-glob name cannot
   resolve); during a run it only grows. `run`, `resnapshot`, and `reindex` all
   claim target indices the same way before writing. Set `auto_recover_lost_slot = false` under `[source]` to
   stop on invalidated slots for manual inspection instead.
3. If automatic recovery is disabled, blocked, or the role lacks permission to
   drop or recreate the slot, `pg2osync` halts instead of retrying forever. Run
   as an administrator before starting `pg2osync`:

   ```sql
   SELECT pg_drop_replication_slot('pg2osync');
   SELECT pg_create_logical_replication_slot('pg2osync', 'pgoutput', false, false, true);
   ```

4. Check `pg2osync status -c pg2osync.toml`. It prints `generation`,
   `version_base`, `sweeps_due`, pending loads, per-slot retained WAL bytes, and
   any blocked sweeps with border and reason (including
   `"index or alias not found"` when a previously claimed target cannot resolve,
   or the conflicting stream id and remediation command when an index is shared).
   `/readyz` returns `503` while self-completing work (initial load, recovery
   load, pending border sweeps) keeps the source in `starting` or `loading`, and
   `200` once streaming resumes even if operator-blocked `sweeps_due` entries
   remain (reported in error logs, in `pg2osync status` and by the metric
   `pg2osync_recovery_incomplete`; set an alert on it).

### Upgrading from 2.0.1 and rolling back

See [Updating to 2.1](updating-to-2.1.md) for the complete upgrade checklist.

Fresh installs start at `generation = 0` and `version_base = 0`: document
versions match 2.0.1 bit-for-bit, no count probe runs, and no sweep runs.
Upgrades from 2.0.1 with a checkpoint but no `load-manifest-*` document cannot
prove the initial load completed (2.0.1 deletes per-table progress documents on
completion), so all configured tables reload once at `generation = 0` with
versioned writes only (no automatic sweep; existing documents are not deleted)
and the recorded pending-table list keeps later restarts from bumping the
generation or reloading again. Neither this reload nor `resnapshot` deletes
documents whose source row is gone; use `reconcile` to remove stale documents.
Let the load finish before going back to `2.0.1`.
**If `stream-state-*` is deleted by hand while target indices are non-empty**,
startup reads `_meta.pg2osync.version_base` from every configured target index.
If any index holds a base `> 0`, it starts at `generation = 1`, sets
`version_base = max_meta_base + 2^44`, and queues every configured table in
`sweeps_due` so stale documents are swept. Only when no target index carries
`_meta.pg2osync.version_base` does it fall back to `generation = 0` /
`version_base = 0`; any existing document whose version is above
`version_base + current_server_lsn` then raises a hard 409 error directing you
to restore metadata or run `pg2osync reindex`.

- **Rollback at `generation = 0` (before the first recovery):** supported.
  Stop the new binary, remove configuration keys added after 2.0.1
  (`[source]`: `auto_recover_lost_slot`, `slot_failover`, `poll_overlap_secs`,
  `lock_timeout_ms`, `statement_timeout_ms`,
  `maintenance_statement_timeout_ms`, `idle_in_transaction_session_timeout_ms`,
  `application_name`; `[target]`: `sslrootcert`), and start 2.0.1. Existing
  documents carry raw LSN versions, so 2.0.1 continues syncing cleanly.
- **Rollback at `generation >= 1` (after a recovery):** requires a **new target
  index** (`pg2osync reindex`). `v2.0.1` has no forward-schema check for
  `stream-state-*` and rejects raw-LSN writes against `version_base`-encoded
  documents as older (`version_conflict_engine_exception`).
- **Checkpoints left by removed 2.0.1 pipelines:** a checkpoint written by 2.0.1
  has no `indices` list, so after a failover another stream sharing the
  checkpoint store cannot prove its target index is exclusive and blocks its
  version-border sweep naming that checkpoint document. Upgrade the other
  pipeline if it is still running; only after confirming that the old pipeline
  is gone for good, delete its stale checkpoint document from the checkpoint
  store (on OpenSearch/Quorix:
  `curl -XDELETE "$TARGET_URL/.pg2osync_meta/_doc/<checkpoint-key>"`) so the
  sweep can finish on the next start.

To reload an already-completed table by hand, rebuild it into a new index and
switch the alias:

```sh
pg2osync reindex -c pg2osync.toml --table public.orders
```

## 7. What to drop when pg2osync is removed

Stop the pipeline first, verify no active reader remains, then clean up:

```sql
SELECT pg_drop_replication_slot('pg2osync');
DROP PUBLICATION IF EXISTS pg2osync_pub;
REVOKE SELECT ON TABLE public.users, public.orders FROM pg2osync;
REVOKE USAGE ON SCHEMA public FROM pg2osync;
REVOKE CONNECT ON DATABASE sourcedb FROM pg2osync;
DROP ROLE pg2osync;
```

Remove the `pg2osync` lines from `pg_hba.conf` and reload PostgreSQL
(`SELECT pg_reload_conf();`). If you added `synchronized_standby_slots` entries
only for pg2osync, leave physical standby slots intact and drop only the
logical slot `pg2osync`.
