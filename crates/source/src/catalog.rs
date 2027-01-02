//! Catalog inspection and management: wal_level checks, publication/slot
//! lifecycle, replica-identity and primary-key discovery.

use crate::error::{Context as _, Result, SourceError};
use crate::lsn::Lsn;
use tokio_postgres::Client;

pub struct TableCatalogInfo {
    pub relreplident: char,
    pub pk_columns: Vec<String>,
    /// Columns covered by the `REPLICA IDENTITY USING INDEX` index when
    /// `relreplident == 'i'`; empty otherwise.
    pub replident_columns: Vec<String>,
}

/// PostgreSQL type names for a column and its matching array type, read from
/// `format_type(atttypid, -1)` / `format_type(typarray, -1)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnType {
    pub scalar: String,
    pub array: String,
    pub oid: u32,
}

/// Fetch the scalar and array SQL type names for `columns` of `schema.table`.
pub async fn column_types(
    client: &Client,
    schema: &str,
    table: &str,
    columns: &[String],
) -> Result<std::collections::HashMap<String, ColumnType>> {
    if columns.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = client
        .query(
            "SELECT a.attname::text, \
                    format_type(a.atttypid, -1), \
                    format_type(t.typarray, -1), \
                    a.atttypid::int4 \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_type t ON t.oid = a.atttypid \
             WHERE n.nspname = $1 AND c.relname = $2 \
               AND a.attname = ANY($3::text[]) \
               AND a.attnum > 0 AND NOT a.attisdropped",
            &[&schema, &table, &columns],
        )
        .await
        .catalog_ctx(|| format!("cannot read column types of {schema}.{table}"))?;
    let mut out = std::collections::HashMap::with_capacity(rows.len());
    for row in rows {
        let name: String = row.get(0);
        out.insert(
            name,
            ColumnType {
                scalar: row.get(1),
                array: row.get(2),
                oid: row.get::<_, i32>(3) as u32,
            },
        );
    }
    Ok(out)
}

/// A managed PostgreSQL, recognised so an error can name the switch that
/// service calls logical replication instead of the one `postgresql.conf` has.
///
/// Detection is fail-open on purpose: an unrecognised server gets the plain
/// message, never a guess about a service it is not running on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedService {
    Rds,
    Aurora,
    Supabase,
}

impl ManagedService {
    /// Aurora exposes the RDS parameter too, so it is decided first: naming
    /// the instance parameter group on a cluster sends the reader to a screen
    /// where the change has no effect.
    fn from_probe(rds_guc: bool, aurora_version: bool, supabase_admin: bool) -> Option<Self> {
        if aurora_version {
            Some(Self::Aurora)
        } else if rds_guc {
            Some(Self::Rds)
        } else if supabase_admin {
            Some(Self::Supabase)
        } else {
            None
        }
    }

    /// How this service turns logical decoding on.
    pub fn wal_level_remedy(self) -> &'static str {
        match self {
            Self::Rds => {
                "on Amazon RDS the server takes no postgresql.conf: set \
                 `rds.logical_replication = 1` in the instance's parameter group \
                 and reboot the instance"
            }
            Self::Aurora => {
                "on Aurora PostgreSQL set `rds.logical_replication = 1` in the DB \
                 *cluster* parameter group — the instance parameter group ignores \
                 it — and reboot the writer"
            }
            Self::Supabase => {
                "Supabase ships `wal_level = logical`, so a server reporting \
                 anything else has it overridden in the project's database settings"
            }
        }
    }

    /// How this service hands out the right to create a replication slot.
    pub fn replication_role_remedy(self) -> &'static str {
        match self {
            Self::Rds | Self::Aurora => {
                "a managed instance grants no REPLICATION attribute directly: \
                 `GRANT rds_replication TO <role>` as the master user instead"
            }
            Self::Supabase => {
                "on Supabase the built-in `postgres` role already has REPLICATION; \
                 connect as it, or have `supabase_admin` grant a role of your own"
            }
        }
    }
}

/// Which managed service this server is, if it is recognisably one.
///
/// One query over catalogs, and every failure — including a catalog a service
/// restricts — reads as "not recognised", so this can never turn a diagnosable
/// problem into a connection error.
pub async fn detect_managed_service(client: &Client) -> Option<ManagedService> {
    let row = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_settings WHERE name = 'rds.logical_replication'),
                    to_regprocedure('aurora_version()') IS NOT NULL,
                    EXISTS(SELECT 1 FROM pg_roles WHERE rolname = 'supabase_admin')",
            &[],
        )
        .await
        .ok()?;
    ManagedService::from_probe(row.get(0), row.get(1), row.get(2))
}

pub async fn check_wal_level(client: &Client) -> Result<()> {
    let level: String = client
        .query_one(
            "SELECT setting FROM pg_settings WHERE name = 'wal_level'",
            &[],
        )
        .await
        .catalog_ctx(|| "cannot read wal_level".into())?
        .get(0);
    if level != "logical" {
        let service = match detect_managed_service(client).await {
            Some(service) => format!("; {}", service.wal_level_remedy()),
            None => String::new(),
        };
        return Err(SourceError::Config(format!(
            "wal_level is '{level}' but must be 'logical'; \
             set `wal_level = logical` in postgresql.conf and restart PostgreSQL{service}"
        )));
    }
    Ok(())
}

/// Fetch replica identity mode, primary-key columns and (for `USING INDEX`)
/// replica-identity index columns for one table.
pub async fn table_info(client: &Client, schema: &str, name: &str) -> Result<TableCatalogInfo> {
    let row = client
        .query_one(
            r#"
            SELECT c.relreplident::text,
                   COALESCE((
                       SELECT array_agg(a.attname ORDER BY k.ord)
                       FROM pg_index i
                       JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                           ON true
                       JOIN pg_attribute a
                           ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                       WHERE i.indrelid = c.oid AND i.indisprimary
                   ), '{}'),
                   COALESCE((
                       SELECT array_agg(a.attname ORDER BY k.ord)
                       FROM pg_index i
                       JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                           ON true
                       JOIN pg_attribute a
                           ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                       WHERE i.indrelid = c.oid AND i.indisreplident
                   ), '{}')
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            "#,
            &[&schema, &name],
        )
        .await
        .catalog_ctx(|| format!("table {schema}.{name} not found or not inspectable"))?;
    let repl: String = row.get::<_, String>(0);
    Ok(TableCatalogInfo {
        // pg_class.relreplident arrives as a 1-byte "char"; via text protocol
        // it surfaces as a single-character string
        relreplident: repl.chars().next().unwrap_or('d'),
        pk_columns: row.get(1),
        replident_columns: row.get(2),
    })
}

/// Whether `column` has a valid, non-partial single-column unique index of its own.
pub async fn column_has_unique_index(
    client: &Client,
    schema: &str,
    name: &str,
    column: &str,
) -> Result<bool> {
    let row = client
        .query_one(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND a.attname = $3
                  AND i.indisunique
                  AND i.indisvalid
                  AND i.indpred IS NULL
                  AND i.indnkeyatts = 1
                  AND i.indexprs IS NULL
            )
            "#,
            &[&schema, &name, &column],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect unique indexes on {schema}.{name}.{column}"))?;
    Ok(row.get(0))
}

/// Warning text when a parent with embedded children or aggregates has a
/// composite primary key and its single declared `primary_key` column is not
/// unique on its own.
pub fn composite_parent_warning(
    table: &str,
    pk_columns: &[String],
    declared_key: &str,
    has_unique_index: bool,
) -> Option<String> {
    if pk_columns.len() <= 1 || has_unique_index {
        return None;
    }
    Some(format!(
        "{table} has composite primary key ({}) and nested children or aggregates; \
         declared key {declared_key:?} has no unique index of its own — harmless when \
         its values are unique across the whole table (for example a UUID or sequence), \
         otherwise children can attach to the wrong document",
        pk_columns.join(", ")
    ))
}

/// Refuse array-typed primary-key columns before loading or streaming.
pub async fn check_no_array_pk(
    client: &Client,
    schema: &str,
    name: &str,
    pk_columns: &[String],
) -> Result<()> {
    if pk_columns.is_empty() {
        return Ok(());
    }
    let rows = client
        .query(
            "SELECT a.attname, format_type(a.atttypid, -1) \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_type t ON t.oid = a.atttypid \
             JOIN pg_type bt ON bt.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END \
             WHERE n.nspname = $1 AND c.relname = $2 \
               AND a.attname = ANY($3) \
               AND a.attnum > 0 AND NOT a.attisdropped \
               AND bt.typcategory = 'A'",
            &[&schema, &name, &pk_columns],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect primary-key types of {schema}.{name}"))?;
    if !rows.is_empty() {
        let cols: Vec<String> = rows
            .into_iter()
            .map(|r| format!("{} ({})", r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect();
        return Err(SourceError::Config(format!(
            "table {schema}.{name} uses array primary-key column(s) [{}], which are not \
             supported as document keys; use a scalar primary key or mark the table append_only",
            cols.join(", ")
        )));
    }
    Ok(())
}

/// Fetch replica identity mode, primary-key columns and (for `USING INDEX`)
/// replica-identity index columns for every leaf partition of `schema.name`
/// (including nested sub-partitions). Returns an empty list for an
/// unpartitioned table or a partitioned table with no leaf partitions yet.
pub async fn leaf_partition_infos(
    client: &Client,
    schema: &str,
    name: &str,
) -> Result<Vec<(String, String, TableCatalogInfo)>> {
    let rows = client
        .query(
            r#"
            SELECT n.nspname::text,
                   c.relname::text,
                   c.relreplident::text,
                   COALESCE((
                       SELECT array_agg(a.attname ORDER BY k.ord)
                       FROM pg_index i
                       JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                           ON true
                       JOIN pg_attribute a
                           ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                       WHERE i.indrelid = c.oid AND i.indisprimary
                   ), '{}'),
                   COALESCE((
                       SELECT array_agg(a.attname ORDER BY k.ord)
                       FROM pg_index i
                       JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                           ON true
                       JOIN pg_attribute a
                           ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                       WHERE i.indrelid = c.oid AND i.indisreplident
                   ), '{}')
            FROM pg_partition_tree(format('%I.%I', $1::text, $2::text)::regclass) pt
            JOIN pg_class c ON c.oid = pt.relid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE pt.isleaf
              AND NOT (n.nspname = $1 AND c.relname = $2)
            ORDER BY n.nspname, c.relname
            "#,
            &[&schema, &name],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect leaf partitions of {schema}.{name}"))?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let repl: String = row.get::<_, String>(2);
        out.push((
            row.get(0),
            row.get(1),
            TableCatalogInfo {
                relreplident: repl.chars().next().unwrap_or('d'),
                pk_columns: row.get(3),
                replident_columns: row.get(4),
            },
        ));
    }
    Ok(out)
}

/// Refuse replica identities that cannot supply the table's primary key on
/// updates and deletes.
///
/// The initial load always keys documents by the primary key; a `USING INDEX`
/// identity whose index omits any primary-key column cannot deliver that key
/// on deletes, and `NOTHING` delivers no key at all.
pub fn check_table_replica_identity(
    schema: &str,
    name: &str,
    info: &TableCatalogInfo,
    append_only: bool,
) -> Result<()> {
    check_table_replica_identity_with_partitions(schema, name, info, &[], append_only)
}

fn replica_identity_problem(
    schema: &str,
    name: &str,
    info: &TableCatalogInfo,
) -> Option<(String, String)> {
    match info.relreplident {
        'n' => Some((
            format!("table {schema}.{name} has REPLICA IDENTITY NOTHING"),
            format!("ALTER TABLE {schema}.{name} REPLICA IDENTITY DEFAULT;"),
        )),
        'i' if !info.pk_columns.is_empty() => {
            let missing: Vec<&str> = info
                .pk_columns
                .iter()
                .filter(|pk| !info.replident_columns.iter().any(|c| c == *pk))
                .map(String::as_str)
                .collect();
            (!missing.is_empty()).then(|| {
                (
                    format!(
                        "table {schema}.{name} has REPLICA IDENTITY USING INDEX covering [{}], \
                         which omits primary key column(s) [{}]",
                        info.replident_columns.join(", "),
                        missing.join(", "),
                    ),
                    format!("ALTER TABLE {schema}.{name} REPLICA IDENTITY DEFAULT;"),
                )
            })
        }
        _ => None,
    }
}

/// Check a table and all of its leaf partitions together, reporting every
/// failing relation with one copyable block of `ALTER TABLE` statements.
pub fn check_table_replica_identity_with_partitions(
    schema: &str,
    name: &str,
    info: &TableCatalogInfo,
    leaves: &[(String, String, TableCatalogInfo)],
    append_only: bool,
) -> Result<()> {
    if append_only {
        return Ok(());
    }
    if leaves.is_empty() {
        return match replica_identity_problem(schema, name, info) {
            None => Ok(()),
            Some((reason, _)) if info.relreplident == 'n' => Err(SourceError::Config(format!(
                "{reason}; deletes and updates cannot be replicated. \
                 Run: ALTER TABLE {schema}.{name} REPLICA IDENTITY DEFAULT"
            ))),
            Some((reason, _)) => Err(SourceError::Config(format!(
                "{reason}: snapshots key documents by primary key while streamed updates/deletes \
                 only carry the identity index. Run: ALTER TABLE {schema}.{name} REPLICA IDENTITY \
                 DEFAULT (or FULL if full before-images are required)"
            ))),
        };
    }
    let mut failing = Vec::new();
    if let Some(problem) = replica_identity_problem(schema, name, info) {
        failing.push(problem);
    }
    for (ls, ln, linfo) in leaves {
        if let Some(problem) = replica_identity_problem(ls, ln, linfo) {
            failing.push(problem);
        }
    }
    if failing.is_empty() {
        return Ok(());
    }
    let details = failing
        .iter()
        .map(|(reason, _)| format!("  - {reason}"))
        .collect::<Vec<_>>()
        .join("\n");
    let alters = failing
        .iter()
        .map(|(_, sql)| sql.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    Err(SourceError::Config(format!(
        "partitioned table {schema}.{name} has relation(s) whose replica identity cannot supply \
         the primary key (changing REPLICA IDENTITY on {schema}.{name} does not change existing \
         or future partitions):\n{details}\nRun:\n{alters}"
    )))
}

/// Return the ancestor `(schema, table)` names of `schema.name` if it is a
/// partition, closest parent first. Returns an empty list for ordinary tables
/// and partition roots.
pub async fn partition_ancestors(
    client: &Client,
    schema: &str,
    name: &str,
) -> Result<Vec<(String, String)>> {
    let rows = client
        .query(
            r#"
            SELECT n.nspname::text, c.relname::text
            FROM pg_partition_ancestors(
                (SELECT c0.oid FROM pg_class c0
                 JOIN pg_namespace n0 ON n0.oid = c0.relnamespace
                 WHERE n0.nspname = $1 AND c0.relname = $2)
            ) WITH ORDINALITY AS a(relid, ord)
            JOIN pg_class c ON c.oid = a.relid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE NOT (n.nspname = $1 AND c.relname = $2)
            ORDER BY a.ord
            "#,
            &[&schema, &name],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect partition ancestors of {schema}.{name}"))?;
    Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// Check replica identity of `schema.name` and every leaf partition behind it.
pub async fn check_replica_identity_with_partitions(
    client: &Client,
    schema: &str,
    name: &str,
    info: &TableCatalogInfo,
    append_only: bool,
) -> Result<()> {
    if append_only {
        return Ok(());
    }
    let leaves = leaf_partition_infos(client, schema, name).await?;
    check_table_replica_identity_with_partitions(schema, name, info, &leaves, append_only)
}

/// The tables whose row level security policies filter what `current_user`
/// reads, as `(schema, table)`, together with that role's name.
///
/// `row_security_active` is PostgreSQL's own answer: it already accounts for
/// superusers, `BYPASSRLS`, ownership and `FORCE ROW LEVEL SECURITY`. A table
/// that does not exist is left to the checks that report it by name.
pub async fn tables_filtered_by_row_security(
    client: &Client,
    tables: &[(String, String)],
) -> Result<(String, Vec<(String, String)>)> {
    let mut role = String::new();
    let mut filtered = Vec::new();
    for (schema, name) in tables {
        let row = client
            .query_opt(
                "SELECT row_security_active(c.oid), current_user::text \
                 FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[schema, name],
            )
            .await
            .catalog_ctx(|| format!("cannot inspect row level security of {schema}.{name}"))?;
        if let Some(row) = row
            && row.get::<_, bool>(0)
        {
            role = row.get(1);
            filtered.push((schema.clone(), name.clone()));
        }
    }
    Ok((role, filtered))
}

/// Refuse to start logical replication when a policy would hide rows.
///
/// The stream carries every change whatever the policies say, while the reads
/// of the initial load, of children, aggregates and unchanged TOAST values run
/// under them: the target would hold a mix, with old hidden rows missing.
pub async fn check_row_security(client: &Client, tables: &[(String, String)]) -> Result<()> {
    let (role, filtered) = tables_filtered_by_row_security(client, tables).await?;
    if filtered.is_empty() {
        return Ok(());
    }
    let names = filtered
        .iter()
        .map(|(schema, name)| format!("{schema}.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    Err(SourceError::Config(format!(
        "row level security hides rows of {names} from role {role:?}: the stream delivers every \
         change, but the initial load and the reads behind it would leave those rows out. Fix \
         with either: ALTER ROLE {} BYPASSRLS; or take row level security off the table \
         (ALTER TABLE ... DISABLE ROW LEVEL SECURITY)",
        quote_ident(&role)
    )))
}

/// Identity of the replication connection from `IDENTIFY_SYSTEM`, checked
/// against the SQL connection used for TOAST read-backs on startup and inside
/// every read-back transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedReadServer {
    pub database: String,
    pub system_identifier: String,
    pub timeline_id: i32,
}

/// Server identity read inside the TOAST read-back `BEGIN READ ONLY`
/// transaction. `system_identifier` is `None` on managed PostgreSQL roles that
/// lack permission for `pg_control_system()`, and `timeline_id` on a server in
/// recovery, which is refused whatever else it says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadGuardRow {
    pub database: String,
    pub in_recovery: bool,
    pub system_identifier: Option<String>,
    pub timeline_id: Option<i32>,
}

/// The timeline the server writes to, as the first eight digits of the name of
/// its current WAL file.
///
/// Not `pg_control_checkpoint()`: a promoted standby records its new timeline
/// there only with its next checkpoint, up to `checkpoint_timeout` later, while
/// `IDENTIFY_SYSTEM` reports it at once. `pg_walfile_name` cannot run during
/// recovery, so there is no answer then.
const WRITE_TIMELINE_SQL: &str = "CASE WHEN pg_is_in_recovery() THEN NULL ELSE \
     ('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::int END";

/// Query `current_database()`, `pg_is_in_recovery()`, the timeline and, when
/// `include_control` is true, `system_identifier` on the current SQL
/// connection.
///
/// Managed PostgreSQL services often deny `pg_control_system()` (`42501`);
/// probing once and falling back to `include_control = false` avoids running
/// another query inside an aborted transaction.
pub async fn query_read_guard(client: &Client, include_control: bool) -> Result<ReadGuardRow> {
    let system_identifier = if include_control {
        "(SELECT system_identifier::text FROM pg_control_system())"
    } else {
        "NULL::text"
    };
    let row = client
        .query_one(
            &format!(
                "SELECT current_database(), pg_is_in_recovery(), {system_identifier}, \
                 {WRITE_TIMELINE_SQL}"
            ),
            &[],
        )
        .await
        .map_err(|e| {
            if e.as_db_error().is_some_and(|db| {
                db.code() == &tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE
            }) {
                SourceError::Refused {
                    context: "cannot read pg_control_system() (42501)".into(),
                    source: Some(Box::new(e)),
                }
            } else {
                SourceError::connect(
                    "cannot verify source SQL connection identity for TOAST read-back",
                    e,
                )
            }
        })?;
    Ok(ReadGuardRow {
        database: row.get(0),
        in_recovery: row.get(1),
        system_identifier: row.get(2),
        timeline_id: row.get(3),
    })
}

fn recovery_error() -> SourceError {
    SourceError::connect(
        "source read-back SQL connection is in recovery (standby); refusing to trust snapshot \
         visibility on a standby because active subtransactions are only tracked in subxip — \
         connect to the primary (retrying in case the server is being promoted)",
        std::io::Error::other("read-back server is in recovery"),
    )
}

/// Verify a [`ReadGuardRow`] matches the replication session. Any mismatch or
/// recovery state returns a transient error so the batch is retried and the
/// position is never confirmed prematurely.
pub fn verify_read_guard(actual: &ReadGuardRow, expected: &ExpectedReadServer) -> Result<()> {
    if actual.in_recovery {
        return Err(recovery_error());
    }
    if actual.database != expected.database {
        return Err(SourceError::connect(
            format!(
                "TOAST read-back SQL connection database {:?} does not match replication stream \
                 database {:?}; refusing to trust row visibility (check admin_url_env or pooler routing)",
                actual.database, expected.database,
            ),
            std::io::Error::other("read-back database mismatch"),
        ));
    }
    if let Some(sys_id) = &actual.system_identifier
        && sys_id != &expected.system_identifier
    {
        return Err(SourceError::connect(
            format!(
                "TOAST read-back SQL connection system_identifier {sys_id} does not match \
                 replication stream {}; refusing to trust row visibility (check admin_url_env or \
                 pooler routing)",
                expected.system_identifier,
            ),
            std::io::Error::other("read-back system_identifier mismatch"),
        ));
    }
    if let Some(tl) = actual.timeline_id
        && tl != expected.timeline_id
    {
        return Err(SourceError::connect(
            format!(
                "TOAST read-back SQL connection timeline {tl} does not match replication stream \
                 {}; refusing to trust row visibility (check admin_url_env or pooler routing)",
                expected.timeline_id,
            ),
            std::io::Error::other("read-back timeline mismatch"),
        ));
    }
    Ok(())
}

/// Confirm the SQL connection used for TOAST read-backs reaches the same
/// database and timeline (and, when `pg_control_system()` is readable, the same
/// cluster) as the replication stream.
pub async fn check_same_server(client: &Client, expected: &ExpectedReadServer) -> Result<()> {
    let actual = match query_read_guard(client, true).await {
        Ok(row) => row,
        Err(SourceError::Refused { .. }) => {
            tracing::warn!(
                target: "pg2osync::catalog",
                "cannot read pg_control_system() (42501); verifying the TOAST read-back server \
                 by database, timeline and transaction visibility, not by system identifier"
            );
            query_read_guard(client, false).await?
        }
        Err(e) => return Err(e),
    };
    verify_read_guard(&actual, expected)
}

/// Reconstruct a 64-bit `xid8` from a 32-bit `xid` and the current snapshot's
/// `xmax` (`xid8`), handling 32-bit wraparound with PostgreSQL's modular
/// signed-distance rule.
pub fn reconstruct_xid8(xid: u32, snap_xmax: u64) -> u64 {
    let xmax_lo = snap_xmax as u32;
    let epoch = snap_xmax >> 32;
    let diff = xid.wrapping_sub(xmax_lo) as i32;
    let adj_epoch = if diff > 0 && xid < xmax_lo {
        epoch + 1
    } else if diff < 0 && xid > xmax_lo {
        epoch.saturating_sub(1)
    } else {
        epoch
    };
    (adj_epoch << 32) | u64::from(xid)
}

/// Check whether transaction `xid` is visible in a fresh snapshot on `client`.
///
/// Uses `pg_visible_in_snapshot(xid8, pg_current_snapshot())` on PostgreSQL 13+
/// and `txid_visible_in_snapshot(bigint, txid_current_snapshot())` on older
/// versions. Must run inside `BEGIN READ ONLY` (READ COMMITTED) *before* the
/// read-back `SELECT`, so if this returns `true` the subsequent statement's
/// snapshot is guaranteed to be at least as new.
pub async fn is_xid_visible(client: &Client, xid: u32, pg13_plus: bool) -> Result<bool> {
    if xid < 3 {
        return Ok(true);
    }
    let xmax_sql = if pg13_plus {
        "SELECT pg_is_in_recovery(), pg_snapshot_xmax(pg_current_snapshot())::text"
    } else {
        "SELECT pg_is_in_recovery(), txid_snapshot_xmax(txid_current_snapshot())::text"
    };
    let row = client
        .query_one(xmax_sql, &[])
        .await
        .map_err(|e| SourceError::connect("cannot read current snapshot xmax", e))?;
    let in_recovery: bool = row.get(0);
    if in_recovery {
        return Err(recovery_error());
    }
    let xmax_str: String = row.get(1);
    let snap_xmax = xmax_str
        .parse::<u64>()
        .map_err(|_| SourceError::protocol(format!("invalid snapshot xmax {xmax_str:?}")))?;
    let full_xid = reconstruct_xid8(xid, snap_xmax);
    let visible: bool = if pg13_plus {
        let full_str = full_xid.to_string();
        client
            .query_one(
                "SELECT pg_visible_in_snapshot($1::text::xid8, pg_current_snapshot())",
                &[&full_str],
            )
            .await
            .map_err(|e| SourceError::connect("cannot check xid8 visibility in snapshot", e))?
            .get(0)
    } else {
        let full_i64 = full_xid as i64;
        client
            .query_one(
                "SELECT txid_visible_in_snapshot($1::bigint, txid_current_snapshot())",
                &[&full_i64],
            )
            .await
            .map_err(|e| SourceError::connect("cannot check txid visibility in snapshot", e))?
            .get(0)
    };
    Ok(visible)
}

/// What the current role can and cannot do, so `validate` can report a
/// privilege problem instead of letting `run` fail halfway through bootstrap.
#[derive(Debug, Clone)]
pub struct Preflight {
    pub publication_exists: bool,
    pub slot_exists: bool,
    /// `REPLICATION` attribute or superuser: required to create a slot and to
    /// open a replication connection at all.
    pub can_replicate: bool,
    /// `CREATE` on the database: required to create a publication.
    pub can_create_in_database: bool,
    /// Tables the role does not own. PostgreSQL requires ownership to publish
    /// a table, and grants cannot substitute for it.
    pub tables_not_owned: Vec<String>,
    /// Tables the role cannot read, which breaks the initial load.
    pub tables_not_readable: Vec<String>,
    /// The managed service this server is, when it is recognisably one, so a
    /// refusal can name the switch that service actually has.
    pub service: Option<ManagedService>,
}

impl Preflight {
    /// Whether `bootstrap` can create what is still missing.
    pub fn can_bootstrap(&self) -> bool {
        (self.publication_exists
            || (self.can_create_in_database && self.tables_not_owned.is_empty()))
            && (self.slot_exists || self.can_replicate)
    }

    /// DDL a privileged role can run so the sync role only has to consume.
    pub fn setup_sql(&self, publication: &str, slot: &str, tables: &[String]) -> Vec<String> {
        let mut sql = Vec::new();
        if !self.publication_exists {
            sql.push(format!(
                "CREATE PUBLICATION {publication} FOR TABLE {} \
                 WITH (publish = 'insert, update, delete, truncate', \
                 publish_via_partition_root = true);",
                tables.join(", ")
            ));
        }
        if !self.slot_exists {
            sql.push(format!(
                "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');"
            ));
        }
        sql
    }
}

/// The whole script a DBA needs, derived from the config rather than copied
/// out of documentation.
///
/// Printed rather than executed: every statement here needs privileges the
/// pipeline's own role should not have, and a script someone can read before
/// running is the difference between a tool that works and one that is
/// pleasant to adopt.
pub fn setup_script(user: &str, tables: &[String], publication: &str, slot: &str) -> String {
    let mut out = String::new();
    let schemas: Vec<&str> = {
        let mut seen: Vec<&str> = tables
            .iter()
            .filter_map(|t| t.split_once('.').map(|(s, _)| s))
            .collect();
        seen.sort_unstable();
        seen.dedup();
        seen
    };

    out.push_str("-- pg2osync source setup. Review before running.\n");
    out.push_str("-- Run as a superuser or the owner of the tables below.\n\n");

    out.push_str("-- 1. Logical decoding. This one needs a RESTART, not a reload,\n");
    out.push_str("--    and it is the step people discover last.\n");
    out.push_str("--    Check first:  SHOW wal_level;\n");
    out.push_str("ALTER SYSTEM SET wal_level = 'logical';\n");
    out.push_str("-- then restart PostgreSQL.\n\n");

    out.push_str("-- 2. A role for the pipeline. REPLICATION is what lets it open\n");
    out.push_str("--    the stream; it does not grant any data access on its own.\n");
    out.push_str(&format!(
        "CREATE ROLE {} WITH LOGIN REPLICATION PASSWORD 'change-me';\n\n",
        quote_ident(user)
    ));
    out.push_str("-- Only where a table below uses row level security: pg2osync has to\n");
    out.push_str("-- read every row, and refuses to start when a policy would hide some.\n");
    out.push_str(&format!(
        "-- ALTER ROLE {} BYPASSRLS;\n\n",
        quote_ident(user)
    ));

    out.push_str("-- 3. Read access. The initial load reads every synced table.\n");
    for schema in &schemas {
        out.push_str(&format!(
            "GRANT USAGE ON SCHEMA {} TO {};\n",
            quote_ident(schema),
            quote_ident(user)
        ));
    }
    for table in tables {
        out.push_str(&format!(
            "GRANT SELECT ON {table} TO {};\n",
            quote_ident(user)
        ));
    }

    out.push_str("\n-- 4. The publication. Publishing a table requires owning it,\n");
    out.push_str("--    which is why this cannot be done by the pipeline's role.\n");
    out.push_str(&format!(
        "CREATE PUBLICATION {publication} FOR TABLE {} \
         WITH (publish_via_partition_root = true);\n\n",
        tables.join(", ")
    ));

    out.push_str("-- 5. The slot. pg2osync creates this itself on first run;\n");
    out.push_str("--    create it here if the pipeline's role may not.\n");
    out.push_str(&format!(
        "-- SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');\n\n"
    ));

    out.push_str("-- 6. Cap what an unread slot can retain, so a stopped pipeline\n");
    out.push_str("--    cannot fill this disk. Past the limit the slot is\n");
    out.push_str("--    invalidated and pg2osync falls back to a full load.\n");
    out.push_str("ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';\n");
    out.push_str("SELECT pg_reload_conf();\n");
    out
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Inspect the current role's privileges against the configured objects.
pub async fn preflight(
    client: &Client,
    publication: &str,
    slot_name: &str,
    qualified_tables: &[String],
) -> Result<Preflight> {
    let row = client
        .query_one(
            "SELECT (r.rolreplication OR r.rolsuper) AS can_replicate,
                    has_database_privilege(current_database(), 'CREATE') AS can_create,
                    EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1) AS pub_exists,
                    EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $2) AS slot_exists,
                    EXISTS(SELECT 1 FROM pg_settings WHERE name = 'rds.logical_replication') AS rds,
                    to_regprocedure('aurora_version()') IS NOT NULL AS aurora,
                    EXISTS(SELECT 1 FROM pg_roles WHERE rolname = 'supabase_admin') AS supabase
             FROM pg_roles r WHERE r.rolname = current_user",
            &[&publication, &slot_name],
        )
        .await
        .catalog_ctx(|| "cannot inspect the current role's privileges".into())?;

    let mut tables_not_owned = Vec::new();
    let mut tables_not_readable = Vec::new();
    for table in qualified_tables {
        // pg_has_role covers membership in the owning role, which is how most
        // deployments grant ownership in practice
        let checks = client
            .query_one(
                "SELECT pg_has_role(c.relowner, 'USAGE') AS owns,
                        has_table_privilege(c.oid, 'SELECT') AS reads
                 FROM pg_class c WHERE c.oid = ($1::text)::regclass",
                &[&table],
            )
            .await
            .catalog_ctx(|| format!("cannot inspect table {table}"))?;
        if !checks.get::<_, bool>("owns") {
            tables_not_owned.push(table.clone());
        }
        if !checks.get::<_, bool>("reads") {
            tables_not_readable.push(table.clone());
        }
    }

    Ok(Preflight {
        publication_exists: row.get("pub_exists"),
        slot_exists: row.get("slot_exists"),
        can_replicate: row.get("can_replicate"),
        can_create_in_database: row.get("can_create"),
        tables_not_owned,
        tables_not_readable,
        service: ManagedService::from_probe(row.get("rds"), row.get("aurora"), row.get("supabase")),
    })
}

/// The generated columns of a table that the replication stream does not
/// carry. No document holds them: a value only a load could write would be lost
/// at the row's next change.
///
/// A virtual column is never carried, a stored one only through a publication
/// with `publish_generated_columns = 'stored'`, which PostgreSQL 18 added.
/// `publication` is `None` for a source that reads the table every time, which
/// has them all.
pub async fn left_out_columns(
    client: &Client,
    schema: &str,
    table: &str,
    publication: Option<&str>,
) -> Result<Vec<String>> {
    let Some(publication) = publication else {
        return Ok(Vec::new());
    };
    let rows = client
        .query(
            // a publication that is not there yet is one pg2osync creates,
            // and it publishes them where the server can
            "SELECT a.attname::text FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 \
               AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated <> '' \
               AND (a.attgenerated = 'v' OR NOT COALESCE( \
                   (SELECT to_jsonb(p) ->> 'pubgencols' = 's' FROM pg_publication p \
                    WHERE p.pubname = $3), \
                   current_setting('server_version_num')::int >= 180000)) \
             ORDER BY a.attnum",
            &[&schema, &table, &publication],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect the generated columns of {schema}.{table}"))?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// Properties of an existing publication, collected before comparing them
/// against what logical replication requires.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PublicationState {
    puballtables: bool,
    pubinsert: bool,
    pubupdate: bool,
    pubdelete: bool,
    pubtruncate: bool,
    pubviaroot: bool,
    /// `None` on PostgreSQL < 18 (where `pg_publication.pubgencols` does not
    /// exist). On 18+, `'s'` publishes stored generated columns and `'n'` omits
    /// them.
    pubgencols: Option<String>,
    /// Tables present in the publication (`schema.table`).
    tables: std::collections::BTreeSet<String>,
    /// Tables in `pg_publication_rel` with an explicit column list (`prattrs`).
    column_lists: Vec<String>,
    /// Tables in `pg_publication_tables` with a row filter (`rowfilter`).
    row_filters: Vec<String>,
    /// Configured tables that contain at least one stored generated column.
    tables_with_stored_gencols: Vec<String>,
    /// Configured tables that are partitioned (`relkind = 'p'`) or partitions
    /// (`relispartition`).
    partitioned_tables: Vec<String>,
    /// True when every configured table is `append_only`, so missing `update`
    /// or `delete` flags on the publication cannot lose data.
    all_append_only: bool,
}

fn validate_publication_state(
    publication: &str,
    configured: &std::collections::BTreeSet<String>,
    state: &PublicationState,
) -> Result<Vec<String>> {
    let pub_ident = quote_ident(publication);
    let mut issues: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let table_list = configured
        .iter()
        .map(|t| {
            let (s, n) = t.split_once('.').unwrap_or(("public", t));
            format!("{}.{}", quote_ident(s), quote_ident(n))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let dedicated_pub = format!("{}_pg2osync", publication);
    let dedicated_ident = quote_ident(&dedicated_pub);

    let missing_tables: Vec<String> = configured.difference(&state.tables).cloned().collect();
    let extra_tables: Vec<String> = state.tables.difference(configured).cloned().collect();
    let shared_with_others = !extra_tables.is_empty() || state.puballtables;

    if !missing_tables.is_empty() {
        let missing_sql = missing_tables
            .iter()
            .map(|t| {
                let (s, n) = t.split_once('.').unwrap_or(("public", t));
                format!("{}.{}", quote_ident(s), quote_ident(n))
            })
            .collect::<Vec<_>>()
            .join(", ");
        if state.puballtables {
            issues.push(format!(
                "publication {publication} is FOR ALL TABLES but does not cover {:?}; \
                 create a dedicated publication: CREATE PUBLICATION {dedicated_ident} FOR TABLE {table_list} \
                 WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true);",
                missing_tables
            ));
        } else {
            issues.push(format!(
                "publication {publication} is missing table(s) {:?}; add them with: \
                 ALTER PUBLICATION {pub_ident} ADD TABLE {missing_sql}; \
                 (or create a dedicated publication {dedicated_ident} for this pipeline)",
                missing_tables
            ));
        }
    }
    if !extra_tables.is_empty() {
        warnings.push(format!(
            "publication {publication} also includes table(s) not in this config ({}); \
             leaving them untouched because other consumers may use them",
            extra_tables.join(", ")
        ));
    }

    let mut missing_ops = Vec::new();
    if !state.pubinsert {
        missing_ops.push("insert");
    }
    if !state.all_append_only && !state.pubupdate {
        missing_ops.push("update");
    }
    if !state.all_append_only && !state.pubdelete {
        missing_ops.push("delete");
    }
    if !state.pubtruncate {
        missing_ops.push("truncate");
    }
    if !missing_ops.is_empty() {
        let needed_ops = if state.all_append_only {
            "insert, truncate"
        } else {
            "insert, update, delete, truncate"
        };
        issues.push(format!(
            "publication {publication} does not publish {}; run: \
             ALTER PUBLICATION {pub_ident} SET (publish = '{needed_ops}');",
            missing_ops.join(", ")
        ));
    }

    if !state.pubviaroot && !state.partitioned_tables.is_empty() {
        issues.push(format!(
            "publication {publication} has publish_via_partition_root = false \
             but table(s) {} are partitioned; run: \
             ALTER PUBLICATION {pub_ident} SET (publish_via_partition_root = true);",
            state.partitioned_tables.join(", ")
        ));
    }

    if let Some(mode) = state.pubgencols.as_deref()
        && mode != "s"
        && !state.tables_with_stored_gencols.is_empty()
    {
        issues.push(format!(
            "publication {publication} has publish_generated_columns = '{}' \
             but table(s) {} contain stored generated columns; run: \
             ALTER PUBLICATION {pub_ident} SET (publish_generated_columns = 'stored');",
            if mode == "n" { "none" } else { mode },
            state.tables_with_stored_gencols.join(", ")
        ));
    }

    let filtered_row_filters: Vec<String> = state
        .row_filters
        .iter()
        .filter(|q| configured.contains(*q))
        .cloned()
        .collect();
    let filtered_col_lists: Vec<String> = state
        .column_lists
        .iter()
        .filter(|q| configured.contains(*q))
        .cloned()
        .collect();
    if !filtered_col_lists.is_empty() {
        let remedy = if shared_with_others {
            format!(
                "create a dedicated publication without column lists: \
                     CREATE PUBLICATION {dedicated_ident} FOR TABLE {table_list} \
                     WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true);"
            )
        } else {
            format!("ALTER PUBLICATION {pub_ident} SET TABLE {table_list};")
        };
        issues.push(format!(
            "publication {publication} uses column list(s) on {}; {remedy}",
            filtered_col_lists.join(", ")
        ));
    }

    if !filtered_row_filters.is_empty() {
        let remedy = if shared_with_others {
            format!(
                "create a dedicated publication without row filters: \
                     CREATE PUBLICATION {dedicated_ident} FOR TABLE {table_list} \
                     WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true);"
            )
        } else {
            format!("ALTER PUBLICATION {pub_ident} SET TABLE {table_list};")
        };
        issues.push(format!(
            "publication {publication} uses row filter(s) on {}; {remedy}",
            filtered_row_filters.join(", ")
        ));
    }

    if !issues.is_empty() {
        return Err(SourceError::Config(format!(
            "{} (drift is never auto-applied)",
            issues.join("\n")
        )));
    }
    Ok(warnings)
}

/// Whether `pg_publication` has `pubgencols` (PostgreSQL 18+).
async fn server_has_pubgencols(client: &Client) -> Result<bool> {
    Ok(client
        .query_one(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_attribute \
                 WHERE attrelid = 'pg_catalog.pg_publication'::regclass \
                   AND attname = 'pubgencols' \
                   AND NOT attisdropped \
             )",
            &[],
        )
        .await
        .catalog_ctx(|| "cannot inspect pg_publication columns".into())?
        .get(0))
}

/// Verify an existing publication publishes every configured table with all
/// operations, `publish_via_partition_root = true`, no column lists, no row
/// filters, and `publish_generated_columns = 'stored'` on PostgreSQL 18+ when
/// any configured table has a stored generated column. Issues no DDL.
pub async fn check_publication(
    client: &Client,
    publication: &str,
    qualified_tables: &[String],
) -> Result<()> {
    check_publication_with_mode(client, publication, qualified_tables, false).await
}

pub async fn check_publication_with_mode(
    client: &Client,
    publication: &str,
    qualified_tables: &[String],
    all_append_only: bool,
) -> Result<()> {
    let has_gencols = server_has_pubgencols(client).await?;
    let pub_sql = if has_gencols {
        "SELECT oid, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot, \
                pubgencols::text \
         FROM pg_publication WHERE pubname = $1"
    } else {
        "SELECT oid, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot, \
                NULL::text \
         FROM pg_publication WHERE pubname = $1"
    };
    let Some(pub_row) = client
        .query_opt(pub_sql, &[&publication])
        .await
        .catalog_ctx(|| format!("cannot read publication {publication}"))?
    else {
        return Err(SourceError::Config(format!(
            "publication {publication} does not exist"
        )));
    };
    let pub_oid: u32 = pub_row.get(0);

    let configured: std::collections::BTreeSet<String> = qualified_tables.iter().cloned().collect();
    let rows = client
        .query(
            "SELECT schemaname, tablename, rowfilter IS NOT NULL \
             FROM pg_publication_tables \
             WHERE pubname = $1",
            &[&publication],
        )
        .await
        .catalog_ctx(|| format!("cannot read the tables of publication {publication}"))?;
    let mut tables = std::collections::BTreeSet::new();
    let mut row_filters = Vec::new();
    for r in rows {
        let s: String = r.get(0);
        let t: String = r.get(1);
        let qualified = format!("{s}.{t}");
        if r.get::<_, bool>(2) && configured.contains(&qualified) {
            row_filters.push(qualified.clone());
        }
        tables.insert(qualified);
    }

    // pg_publication_tables.attnames is populated even without an explicit
    // column list; pg_publication_rel.prattrs is non-NULL only when one was set.
    let col_list_rows = client
        .query(
            "SELECT n.nspname, c.relname \
             FROM pg_publication_rel pr \
             JOIN pg_class c ON c.oid = pr.prrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE pr.prpubid = $1 AND pr.prattrs IS NOT NULL \
             ORDER BY n.nspname, c.relname",
            &[&pub_oid],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect column lists of publication {publication}"))?;
    let column_lists: Vec<String> = col_list_rows
        .into_iter()
        .map(|r| format!("{}.{}", r.get::<_, String>(0), r.get::<_, String>(1)))
        .filter(|q| configured.contains(q))
        .collect();

    let mut tables_with_stored_gencols = Vec::new();
    if has_gencols {
        for qualified in &configured {
            let (s, n) = qualified.split_once('.').unwrap_or(("public", qualified));
            let has_stored: bool = client
                .query_one(
                    "SELECT EXISTS ( \
                         SELECT 1 FROM pg_attribute a \
                         JOIN pg_class c ON c.oid = a.attrelid \
                         JOIN pg_namespace ns ON ns.oid = c.relnamespace \
                         WHERE ns.nspname = $1 AND c.relname = $2 \
                           AND a.attnum > 0 AND NOT a.attisdropped \
                           AND a.attgenerated = 's' \
                     )",
                    &[&s, &n],
                )
                .await
                .catalog_ctx(|| format!("cannot inspect generated columns of {qualified}"))?
                .get(0);
            if has_stored {
                tables_with_stored_gencols.push(qualified.clone());
            }
        }
    }

    let mut partitioned_tables = Vec::new();
    for qualified in &configured {
        let (s, n) = qualified.split_once('.').unwrap_or(("public", qualified));
        let is_partitioned: bool = client
            .query_one(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_class c \
                     JOIN pg_namespace ns ON ns.oid = c.relnamespace \
                     WHERE ns.nspname = $1 AND c.relname = $2 \
                       AND (c.relkind = 'p' OR c.relispartition) \
                 )",
                &[&s, &n],
            )
            .await
            .catalog_ctx(|| format!("cannot inspect partitioning of {qualified}"))?
            .get(0);
        if is_partitioned {
            partitioned_tables.push(qualified.clone());
        }
    }

    let state = PublicationState {
        puballtables: pub_row.get(1),
        pubinsert: pub_row.get(2),
        pubupdate: pub_row.get(3),
        pubdelete: pub_row.get(4),
        pubtruncate: pub_row.get(5),
        pubviaroot: pub_row.get(6),
        pubgencols: pub_row.get(7),
        tables,
        column_lists,
        row_filters,
        tables_with_stored_gencols,
        partitioned_tables,
        all_append_only,
    };
    let warnings = validate_publication_state(publication, &configured, &state)?;
    for warning in warnings {
        tracing::warn!(target: "pg2osync::catalog", "{warning}");
    }
    if !state.pubviaroot {
        tracing::warn!(target: "pg2osync::catalog",
            "publication {publication} has publish_via_partition_root = false; \
             enable it before syncing partitioned tables: \
             ALTER PUBLICATION {} SET (publish_via_partition_root = true);",
            quote_ident(publication));
    }
    Ok(())
}

/// Create the publication covering exactly the configured tables if missing;
/// validate every publication attribute when it exists (without issuing DDL).
///
/// `publish_via_partition_root` makes partitioned tables emit events under the
/// parent relid so they match config entries.
pub async fn ensure_publication(
    client: &Client,
    publication: &str,
    qualified_tables: &[String],
) -> Result<()> {
    ensure_publication_with_mode(client, publication, qualified_tables, false).await
}

pub async fn ensure_publication_with_mode(
    client: &Client,
    publication: &str,
    qualified_tables: &[String],
    all_append_only: bool,
) -> Result<()> {
    let existing: Option<String> = client
        .query_opt(
            "SELECT pubname FROM pg_publication WHERE pubname = $1",
            &[&publication],
        )
        .await
        .catalog_ctx(|| format!("cannot read publication {publication}"))?
        .map(|r| r.get(0));

    match existing {
        None => {
            let table_list = qualified_tables.join(", ");
            let options = if server_has_pubgencols(client).await? {
                "publish = 'insert, update, delete, truncate', \
                 publish_via_partition_root = true, publish_generated_columns = 'stored'"
            } else {
                "publish = 'insert, update, delete, truncate', publish_via_partition_root = true"
            };
            client
                .execute(
                    &format!(
                        "CREATE PUBLICATION {publication} FOR TABLE {table_list} WITH ({options})"
                    ),
                    &[],
                )
                .await
                .catalog_ctx(|| format!("CREATE PUBLICATION {publication} failed"))?;
            tracing::info!(target: "pg2osync::catalog", "created publication {publication}");
        }
        Some(_) => {
            check_publication_with_mode(client, publication, qualified_tables, all_append_only)
                .await?;
            tracing::debug!(target: "pg2osync::catalog", "publication {publication} matches config");
        }
    }
    Ok(())
}

/// Put a table into the publication this pipeline streams, or say what the
/// operator has to run instead.
///
/// Not drift being applied: drift is the publication and the configuration
/// disagreeing about a table nobody asked to change, and it stays an error.
/// This is the configuration asking for a table, which is the same act
/// `CREATE PUBLICATION` performs at bootstrap — the only difference is that
/// the pipeline is already running. PostgreSQL requires ownership of both the
/// publication and the table to do it, and grants cannot substitute, so where
/// the role lacks either the statement is printed rather than attempted: the
/// same shape the setup script uses, for the same reason.
pub async fn add_table_to_publication(
    client: &Client,
    publication: &str,
    qualified_table: &str,
) -> Result<()> {
    let already: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_publication_tables t \
             WHERE t.pubname = $1 AND format('%I.%I', t.schemaname, t.tablename)::regclass \
                 = ($2::text)::regclass)",
            &[&publication, &qualified_table],
        )
        .await
        .catalog_ctx(|| format!("cannot read the tables of publication {publication}"))?
        .get(0);
    // Idempotent for the same reason bootstrap is: a first attempt that added
    // the table and then failed further on must be one the next attempt can
    // get past, and PostgreSQL refuses to add a member twice.
    if already {
        return Ok(());
    }
    let sql = format!("ALTER PUBLICATION {publication} ADD TABLE {qualified_table};");
    let owns_publication: bool = client
        .query_one(
            "SELECT pg_has_role(p.pubowner, 'USAGE') FROM pg_publication p WHERE p.pubname = $1",
            &[&publication],
        )
        .await
        .catalog_ctx(|| format!("cannot read publication {publication}"))?
        .get(0);
    let owns_table: bool = client
        .query_one(
            "SELECT pg_has_role(c.relowner, 'USAGE') FROM pg_class c \
             WHERE c.oid = ($1::text)::regclass",
            &[&qualified_table],
        )
        .await
        .catalog_ctx(|| format!("cannot inspect table {qualified_table}"))?
        .get(0);
    if !owns_publication || !owns_table {
        let missing = match (owns_publication, owns_table) {
            (false, false) => format!("publication {publication} nor table {qualified_table}"),
            (false, true) => format!("publication {publication}"),
            _ => format!("table {qualified_table}"),
        };
        return Err(SourceError::Config(format!(
            "{qualified_table} has to be in publication {publication} before its rows can be \
             streamed, and this role owns neither {missing}. Run as the owner or a superuser: \
             {sql}"
        )));
    }
    client
        .execute(&sql, &[])
        .await
        .catalog_ctx(|| format!("{sql} failed"))?;
    tracing::info!(target: "pg2osync::catalog",
        "added {qualified_table} to publication {publication}");
    Ok(())
}

/// Take a table out of the publication, or say what to run instead.
///
/// A failure here is a warning rather than an error: the section is gone from
/// the configuration either way, so nothing is being indexed from the table.
/// What is left is a publication that names one table more than the file does,
/// which the next start reads as drift — hence the statement to run before it.
pub async fn drop_table_from_publication(
    client: &Client,
    publication: &str,
    qualified_table: &str,
) -> Result<()> {
    let sql = format!("ALTER PUBLICATION {publication} DROP TABLE {qualified_table};");
    client
        .execute(&sql, &[])
        .await
        .catalog_ctx(|| format!("{sql} failed"))?;
    tracing::info!(target: "pg2osync::catalog",
        "removed {qualified_table} from publication {publication}");
    Ok(())
}

/// One replication slot as the server sees it.
#[derive(Debug, Clone)]
pub struct SlotInfo {
    pub name: String,
    pub active: bool,
    /// WAL the slot forbids recycling, measured from `restart_lsn`, in bytes.
    /// This is what actually holds disk space on the primary.
    pub retained_bytes: Option<i64>,
    /// WAL between the server head and `confirmed_flush_lsn`, in bytes.
    pub confirmed_lag_bytes: Option<i64>,
    pub restart_lsn: Option<String>,
    pub confirmed_flush_lsn: Option<String>,
    /// Bytes remaining before the slot risks invalidation; negative once past
    /// `max_slot_wal_keep_size`, `None` when unlimited (`-1`).
    pub safe_wal_size: Option<i64>,
    /// The server's own verdict: `reserved`, `extended`, `unreserved` or
    /// `lost`. A lost slot cannot be resumed from at all, which is worth
    /// naming rather than leaving to be inferred from a large number.
    pub wal_status: String,
}

fn format_bytes(bytes: Option<i64>) -> String {
    let Some(bytes) = bytes else {
        return "unknown".into();
    };
    let sign = if bytes < 0 { "-" } else { "" };
    let units = ["B", "kB", "MB", "GB", "TB"];
    let mut value = (bytes as f64).abs();
    let mut unit = 0;
    while value >= 1024.0 && unit < units.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{sign}{value:.0} {}", units[unit])
}

impl SlotInfo {
    pub fn retained_pretty(&self) -> String {
        format_bytes(self.retained_bytes)
    }

    pub fn confirmed_lag_pretty(&self) -> String {
        format_bytes(self.confirmed_lag_bytes)
    }

    pub fn safe_wal_pretty(&self) -> String {
        match self.safe_wal_size {
            None => "unlimited".into(),
            Some(b) => format_bytes(Some(b)),
        }
    }

    /// Why this slot requires immediate operator attention, if it does.
    pub fn alarm_reason(&self, max_retained_bytes: Option<i64>) -> Option<String> {
        if self.wal_status == "lost" {
            return Some(format!(
                "slot {} has wal_status=lost and can no longer be resumed",
                self.name
            ));
        }
        if self.wal_status == "unreserved" {
            return Some(format!(
                "slot {} has wal_status=unreserved (safe_wal_size={}); WAL it needs may be removed",
                self.name,
                self.safe_wal_pretty()
            ));
        }
        if let Some(safe) = self.safe_wal_size
            && safe <= 0
        {
            return Some(format!(
                "slot {} has exhausted safe_wal_size ({})",
                self.name,
                self.safe_wal_pretty()
            ));
        }
        if let Some(limit) = max_retained_bytes
            && self.retained_bytes.unwrap_or(0) > limit
        {
            return Some(format!(
                "slot {} is holding {} from restart_lsn, over the {} limit",
                self.name,
                self.retained_pretty(),
                format_bytes(Some(limit))
            ));
        }
        None
    }
}

/// Every logical slot on the server, largest retention (`restart_lsn`) first.
///
/// Reporting only the configured slot is what let ten forgotten ones pile up
/// here: each was created by a run with a different `slot_name`, and nothing
/// that anybody looked at ever mentioned them again.
pub async fn all_slots(client: &Client) -> Result<Vec<SlotInfo>> {
    let rows = client
        .query(
            "SELECT slot_name, active, \
                    pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, \
                    pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint, \
                    restart_lsn::text, \
                    confirmed_flush_lsn::text, \
                    safe_wal_size::bigint, \
                    wal_status \
             FROM pg_replication_slots \
             WHERE slot_type = 'logical' \
             ORDER BY 3 DESC NULLS LAST, 1",
            &[],
        )
        .await
        .catalog_ctx(|| "listing replication slots failed".into())?;
    Ok(rows
        .iter()
        .map(|r| SlotInfo {
            name: r.get(0),
            active: r.get(1),
            retained_bytes: r.get(2),
            confirmed_lag_bytes: r.get(3),
            restart_lsn: r.get(4),
            confirmed_flush_lsn: r.get(5),
            safe_wal_size: r.get(6),
            wal_status: r.get::<_, Option<String>>(7).unwrap_or_default(),
        })
        .collect())
}

/// Say something about slots nobody is reading or that are approaching loss.
///
/// An inactive slot pins WAL forever at no cost to us and unbounded cost to the
/// database's disk. Dropping one automatically would be wrong — it may belong
/// to another consumer — so the most this can do is make it impossible to miss.
pub async fn warn_about_idle_slots(client: &Client, configured: &str) {
    let slots = match all_slots(client).await {
        Ok(slots) => slots,
        // this is advice, never a reason to fail a run
        Err(e) => {
            tracing::debug!(target: "pg2osync::catalog", "cannot list slots: {e}");
            return;
        }
    };
    for slot in &slots {
        if let Some(reason) = slot.alarm_reason(None) {
            tracing::warn!(target: "pg2osync::catalog", "{reason}");
        }
    }
    for slot in slots.iter().filter(|s| !s.active) {
        let retained = slot.retained_pretty();
        let confirmed_lag = slot.confirmed_lag_pretty();
        if slot.name == configured {
            if slot.retained_bytes.unwrap_or(0) >= IDLE_SLOT_WARN_BYTES {
                tracing::warn!(target: "pg2osync::catalog",
                    "slot {} was idle and is holding {retained} of WAL (restart_lsn; \
                     confirmed_lag={confirmed_lag}, safe_wal_size={}, wal_status={}); \
                     that is the state that precedes a full disk",
                    slot.name,
                    slot.safe_wal_pretty(),
                    slot.wal_status);
            }
            continue;
        }
        tracing::warn!(target: "pg2osync::catalog",
            "replication slot {} is inactive and holding {retained} of WAL \
             (restart_lsn; confirmed_lag={confirmed_lag}, safe_wal_size={}, wal_status={}). \
             If it is a former slot_name of this pipeline, drop it: \
             SELECT pg_drop_replication_slot('{}');",
            slot.name,
            slot.safe_wal_pretty(),
            slot.wal_status,
            slot.name);
    }
}

/// Big enough that a healthy restart does not trip it, small enough to arrive
/// well before the disk does.
const IDLE_SLOT_WARN_BYTES: i64 = 1024 * 1024 * 1024;

/// Parse a PostgreSQL `TIMELINE_HISTORY` file and prove whether `new_timeline`
/// descends from `old_timeline` with every switch point at or after
/// `checkpoint`.
///
/// Each non-comment line has the form `<parent_tli>\t<switchpoint_lsn>\t...`.
/// Because PostgreSQL's switchpoint is `EndOfLog` (the exclusive end of the
/// last record on the parent timeline) and our checkpoint is `end_lsn` or
/// `wal_end`, every record ending at or before the switchpoint is shared by
/// both timelines. Returns `Ok(min_switch_lsn)` when lineage is proven, or
/// `Err(reason)` otherwise.
pub fn check_timeline_lineage(
    old_timeline: i32,
    new_timeline: i32,
    history_text: &str,
    checkpoint: Lsn,
) -> std::result::Result<Lsn, String> {
    if old_timeline == new_timeline {
        return Ok(checkpoint);
    }
    if new_timeline < old_timeline {
        return Err(format!(
            "timeline moved backwards from {old_timeline} to {new_timeline}"
        ));
    }
    let mut parents: Vec<(i32, Lsn)> = Vec::new();
    for line in history_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut fields = trimmed.split_whitespace();
        let (Some(tl_s), Some(lsn_s)) = (fields.next(), fields.next()) else {
            continue;
        };
        let Ok(tl) = tl_s.parse::<i32>() else {
            continue;
        };
        let Ok(switch_lsn) = lsn_s.parse::<Lsn>() else {
            return Err(format!(
                "invalid switchpoint LSN {lsn_s:?} in timeline history"
            ));
        };
        parents.push((tl, switch_lsn));
    }
    // Check whether old_timeline is an ancestor in this history file and that
    // the switch point leaving old_timeline (and every later switch point) is
    // at or past our checkpoint.
    let Some(pos) = parents.iter().position(|(tl, _)| *tl == old_timeline) else {
        return Err(format!(
            "timeline {old_timeline} is not an ancestor of timeline {new_timeline}"
        ));
    };
    let mut min_switch: Option<Lsn> = None;
    for (_, switch_lsn) in &parents[pos..] {
        if *switch_lsn < checkpoint {
            return Err(format!(
                "timeline {new_timeline} branched from {old_timeline} at {switch_lsn}, \
                 before checkpoint {checkpoint}"
            ));
        }
        min_switch = Some(min_switch.map_or(*switch_lsn, |m| m.min(*switch_lsn)));
    }
    min_switch.ok_or_else(|| {
        format!("timeline {new_timeline} history had no switchpoint leaving {old_timeline}")
    })
}

/// Fetch live `IDENTIFY_SYSTEM` and, when `prev_timeline` differs from the
/// live timeline (and the live timeline > 1), `TIMELINE_HISTORY` over a single
/// gated replication connection without starting replication.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_live_identity_and_history(
    host: &str,
    port: u16,
    user: &str,
    password: &str,
    database: &str,
    slot_name: &str,
    publication: &str,
    tls: &crate::tls::TlsSettings,
    application_name: Option<&str>,
    prev_timeline: Option<i32>,
) -> Result<(ServerIdentity, Lsn, Option<String>)> {
    use pgwire_replication::{ReplicationClient, ReplicationConfig};
    let mut cfg = ReplicationConfig::new(host, user, password, database, slot_name, publication)
        .with_port(port)
        .with_tls(crate::tls::replication_config(tls));
    if let Some(app) = application_name
        && !app.is_empty()
    {
        cfg = cfg.with_application_name(app.to_string());
    }
    let cfg = crate::tls::address_replication(cfg).await?;
    // this connection has no keepalive of its own, so each step has a limit
    let mut client = crate::visibility::answered(async {
        ReplicationClient::connect_gated(cfg)
            .await
            .map_err(|e| SourceError::connect("replication connect_gated failed", e))
    })
    .await?;
    let ident = crate::visibility::answered(async {
        client
            .identify_system()
            .await
            .map_err(|e| SourceError::connect("IDENTIFY_SYSTEM failed", e))
    })
    .await?;
    let need_history =
        prev_timeline.is_some_and(|p| p != ident.timeline as i32) && ident.timeline > 1;
    let history = if need_history {
        let th = crate::visibility::answered(async {
            client.timeline_history(ident.timeline).await.map_err(|e| {
                SourceError::connect(format!("TIMELINE_HISTORY {} failed", ident.timeline), e)
            })
        })
        .await?;
        Some(String::from_utf8_lossy(&th.content).into_owned())
    } else {
        None
    };
    // Dropping (not shutdown()) closes the gate channel so pgwire-replication
    // 0.5.0's serve_gate sends Terminate and exits instead of deadlocking.
    drop(client);
    if let Some(ref db) = ident.dbname
        && db != database
    {
        return Err(SourceError::Config(format!(
            "IDENTIFY_SYSTEM returned database {db:?}, expected {database:?}"
        )));
    }
    Ok((
        ServerIdentity {
            system_identifier: ident.system_id,
            timeline_id: ident.timeline as i32,
        },
        Lsn(ident.xlogpos.0),
        history,
    ))
}

/// Server identity used to detect failovers, restorations, and timelines that
/// invalidate an existing checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerIdentity {
    pub system_identifier: String,
    pub timeline_id: i32,
}

/// Continuity-relevant state of one logical replication slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
    pub plugin: String,
    pub database: Option<String>,
    pub active: bool,
    pub active_pid: Option<i32>,
    pub temporary: bool,
    pub wal_status: String,
    /// Populated on PostgreSQL 17+ when the slot has been invalidated.
    pub invalidation_reason: Option<String>,
    /// Whether the slot was created with `failover = true` (PostgreSQL 17+).
    pub failover: bool,
    pub restart_lsn: Option<Lsn>,
    pub confirmed_flush_lsn: Option<Lsn>,
    pub current_lsn: Option<Lsn>,
}

impl SlotState {
    /// True once PostgreSQL reports the slot unusable (`wal_status = 'lost'`
    /// or `invalidation_reason` set on PostgreSQL 17+).
    pub fn is_lost(&self) -> bool {
        self.wal_status == "lost" || self.invalidation_reason.is_some()
    }
}

async fn server_slot_columns(client: &Client) -> Result<(bool, bool)> {
    let row = client
        .query_one(
            "SELECT \
                 EXISTS ( \
                     SELECT 1 FROM pg_attribute \
                     WHERE attrelid = 'pg_catalog.pg_replication_slots'::regclass \
                       AND attname = 'invalidation_reason' \
                       AND NOT attisdropped \
                 ), \
                 EXISTS ( \
                     SELECT 1 FROM pg_attribute \
                     WHERE attrelid = 'pg_catalog.pg_replication_slots'::regclass \
                       AND attname = 'failover' \
                       AND NOT attisdropped \
                 )",
            &[],
        )
        .await
        .catalog_ctx(|| "cannot inspect pg_replication_slots columns".into())?;
    Ok((row.get(0), row.get(1)))
}

/// Read the continuity fields of `slot_name`, or `None` if it does not exist.
pub async fn slot_continuity_info(client: &Client, slot_name: &str) -> Result<Option<SlotState>> {
    let (has_reason, has_failover) = server_slot_columns(client).await?;
    let reason_col = if has_reason {
        "invalidation_reason"
    } else {
        "NULL::text"
    };
    let failover_col = if has_failover { "failover" } else { "false" };
    let sql = format!(
        "SELECT plugin, database, active, active_pid, temporary, wal_status, {reason_col}, \
                {failover_col}, restart_lsn::text, confirmed_flush_lsn::text, \
                pg_current_wal_lsn()::text \
         FROM pg_replication_slots WHERE slot_name = $1"
    );
    let Some(row) = client
        .query_opt(&sql, &[&slot_name])
        .await
        .catalog_ctx(|| format!("cannot read replication slot {slot_name}"))?
    else {
        return Ok(None);
    };
    let parse_opt = |idx: usize| -> Result<Option<Lsn>> {
        match row.get::<_, Option<String>>(idx) {
            Some(text) => Ok(Some(text.parse::<Lsn>()?)),
            None => Ok(None),
        }
    };
    Ok(Some(SlotState {
        plugin: row.get(0),
        database: row.get(1),
        active: row.get(2),
        active_pid: row.get(3),
        temporary: row.get(4),
        wal_status: row.get::<_, Option<String>>(5).unwrap_or_default(),
        invalidation_reason: row.get(6),
        failover: row.get(7),
        restart_lsn: parse_opt(8)?,
        confirmed_flush_lsn: parse_opt(9)?,
        current_lsn: parse_opt(10)?,
    }))
}

fn slot_advisory_key(database: &str, slot_name: &str) -> i64 {
    // Deterministic FNV-1a 64-bit hash so every instance agrees on the lock id.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in database
        .as_bytes()
        .iter()
        .chain(std::iter::once(&0))
        .chain(slot_name.as_bytes())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash as i64
}

fn validate_slot_owner(slot_name: &str, current_db: &str, state: &SlotState) -> Result<()> {
    if state.plugin != "pgoutput" {
        return Err(SourceError::Config(format!(
            "slot {slot_name} uses plugin '{}', expected pgoutput",
            state.plugin
        )));
    }
    if state.database.as_deref() != Some(current_db) {
        return Err(SourceError::Config(format!(
            "slot {slot_name} belongs to database {:?}, not current database {:?}",
            state.database, current_db
        )));
    }
    Ok(())
}

/// Refuse to read a table beside a stream whose slot does not hold the changes
/// that follow: a row deleted before there is a usable slot is never streamed,
/// and the document read for it would stay.
pub async fn check_slot_follows(client: &Client, slot_name: &str) -> Result<()> {
    let database: String = client
        .query_one("SELECT current_database()", &[])
        .await
        .catalog_ctx(|| "cannot read the current database".into())?
        .get(0);
    let refused = |why: String| {
        SourceError::Config(format!(
            "{why}, so rows deleted while a table is read would keep their documents. Start \
             `pg2osync run`, which loads the tables"
        ))
    };
    match slot_continuity_info(client, slot_name).await? {
        None => Err(refused(format!(
            "replication slot {slot_name} does not exist"
        ))),
        Some(state) if state.is_lost() => Err(refused(format!(
            "replication slot {slot_name} has been invalidated"
        ))),
        Some(state) => {
            validate_slot_owner(slot_name, &database, &state).map_err(|e| refused(e.to_string()))
        }
    }
}

fn slot_create_sql(failover: bool) -> &'static str {
    if failover {
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)"
    } else {
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput')"
    }
}

fn slot_create_hint(slot_name: &str, failover: bool) -> String {
    if failover {
        format!(
            "SELECT pg_create_logical_replication_slot('{slot_name}', 'pgoutput', false, false, true);"
        )
    } else {
        format!("SELECT pg_create_logical_replication_slot('{slot_name}', 'pgoutput');")
    }
}

/// Compute a deterministic fingerprint of a publication's OID + sorted member
/// tables so recreating a publication or changing membership bumps generation (S2).
pub async fn publication_membership_fingerprint(
    client: &Client,
    publication: &str,
) -> Result<Option<String>> {
    let Some(pub_row) = client
        .query_opt(
            "SELECT oid::text FROM pg_publication WHERE pubname = $1",
            &[&publication],
        )
        .await
        .catalog_ctx(|| format!("cannot read publication {publication}"))?
    else {
        return Ok(None);
    };
    let pub_oid: String = pub_row.get(0);
    let rows = client
        .query(
            "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1 \
             ORDER BY schemaname, tablename",
            &[&publication],
        )
        .await
        .catalog_ctx(|| format!("cannot list tables in publication {publication}"))?;
    let mut members = Vec::with_capacity(rows.len() + 1);
    members.push(format!("oid={pub_oid}"));
    for r in rows {
        let schema: String = r.get(0);
        let table: String = r.get(1);
        members.push(format!("{schema}.{table}"));
    }
    Ok(Some(pg2osync_core::stream_state::publication_fingerprint(
        &members,
    )))
}

/// Ensure the logical replication slot exists and is usable.
///
/// Validates plugin and owning database, refuses to drop an active slot, and
/// serializes slot creation/replacement across instances with a PostgreSQL
/// advisory lock, re-reading slot state under the lock before acting.
///
/// Returns `Ok(true)` when the slot was created fresh or replaced, and
/// `Ok(false)` when an existing healthy slot was left untouched (zero DDL).
pub async fn ensure_slot_with_policy(
    client: &Client,
    slot_name: &str,
    auto_recover: bool,
) -> Result<bool> {
    ensure_slot_with_policy_and_failover(client, slot_name, auto_recover, None).await
}

/// Same as [`ensure_slot_with_policy`], applying an explicit `failover` setting
/// on PostgreSQL 17+ when creating or recreating the slot.
pub async fn ensure_slot_with_policy_and_failover(
    client: &Client,
    slot_name: &str,
    auto_recover: bool,
    configured_failover: Option<bool>,
) -> Result<bool> {
    let current_db: String = client
        .query_one("SELECT current_database()", &[])
        .await
        .catalog_ctx(|| "cannot read current_database()".into())?
        .get(0);
    if let Some(state) = slot_continuity_info(client, slot_name).await? {
        validate_slot_owner(slot_name, &current_db, &state)?;
        if !state.is_lost() {
            return Ok(false);
        }
    }

    let lock_key = slot_advisory_key(&current_db, slot_name);
    client
        .execute("SELECT pg_advisory_lock($1)", &[&lock_key])
        .await
        .catalog_ctx(|| format!("acquiring advisory lock for slot {slot_name} failed"))?;

    let result = ensure_slot_locked(
        client,
        slot_name,
        &current_db,
        auto_recover,
        configured_failover,
    )
    .await;
    if let Err(e) = client
        .execute("SELECT pg_advisory_unlock($1)", &[&lock_key])
        .await
    {
        tracing::warn!(target: "pg2osync::catalog",
            "could not release advisory lock for slot {slot_name}: {e}");
    }
    result
}

async fn ensure_slot_locked(
    client: &Client,
    slot_name: &str,
    current_db: &str,
    auto_recover: bool,
    configured_failover: Option<bool>,
) -> Result<bool> {
    let Some(state) = slot_continuity_info(client, slot_name).await? else {
        let failover = configured_failover.unwrap_or(false);
        client
            .execute(slot_create_sql(failover), &[&slot_name])
            .await
            .catalog_ctx(|| format!("creating slot {slot_name} (failover={failover}) failed"))?;
        tracing::info!(target: "pg2osync::catalog",
            "created replication slot {slot_name} (failover={failover})");
        return Ok(true);
    };
    validate_slot_owner(slot_name, current_db, &state)?;
    if !state.is_lost() {
        tracing::info!(target: "pg2osync::catalog",
            "replication slot {slot_name} is now healthy under advisory lock; keeping it");
        return Ok(false);
    }
    if state.active {
        return Err(SourceError::SlotLost(format!(
            "replication slot {slot_name} is invalidated (wal_status={}) but currently active \
             (active_pid={:?}); refusing to drop a slot in use",
            state.wal_status, state.active_pid
        )));
    }
    let reason = state
        .invalidation_reason
        .as_deref()
        .unwrap_or(&state.wal_status);
    let create_hint = slot_create_hint(slot_name, state.failover);
    let remedy = format!("SELECT pg_drop_replication_slot('{slot_name}'); {create_hint}");
    if !auto_recover {
        return Err(SourceError::SlotLost(format!(
            "replication slot {slot_name} was invalidated \
             (wal_status={}, reason={reason}, failover={}) and automatic recovery is disabled \
             (auto_recover_lost_slot = false). Run: {remedy}",
            state.wal_status, state.failover
        )));
    }
    tracing::warn!(target: "pg2osync::catalog",
        "replication slot {slot_name} was invalidated (wal_status={}, reason={reason}, failover={}); \
         recreating it — a full load and stale-document sweep will follow",
        state.wal_status,
        state.failover);
    if let Err(e) = client
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot_name])
        .await
    {
        let err = SourceError::catalog(
            format!(
                "dropping invalidated slot {slot_name} failed; run as a privileged role: {remedy}"
            ),
            e,
        );
        if err.is_timeout() {
            return Err(err);
        }
        return Err(SourceError::SlotLost(format!("{err}")));
    }
    let create_failover = configured_failover.unwrap_or(state.failover);
    if let Err(e) = client
        .execute(slot_create_sql(create_failover), &[&slot_name])
        .await
    {
        let err = SourceError::catalog(
            format!(
                "recreating slot {slot_name} (failover={create_failover}) failed; run as a privileged role: \
                 {create_hint}"
            ),
            e,
        );
        if err.is_timeout() {
            return Err(err);
        }
        return Err(SourceError::SlotLost(format!("{err}")));
    }
    tracing::info!(target: "pg2osync::catalog",
        "recreated replication slot {slot_name} (failover={create_failover})");
    Ok(true)
}

/// Ensure the logical replication slot exists and is usable with automatic
/// recovery enabled.
pub async fn ensure_slot_checked(client: &Client, slot_name: &str) -> Result<bool> {
    ensure_slot_with_policy(client, slot_name, true).await
}

/// Ensure the logical replication slot exists; returns its confirmed_flush_lsn.
pub async fn ensure_slot(client: &Client, slot_name: &str) -> Result<Option<String>> {
    ensure_slot_checked(client, slot_name).await?;
    Ok(None)
}

pub async fn drop_slot(client: &Client, slot_name: &str) -> Result<()> {
    let exists = client
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await
        .catalog_ctx(|| format!("cannot read replication slot {slot_name}"))?;
    if exists.is_none() {
        tracing::info!(target: "pg2osync::catalog", "slot {slot_name} already absent");
        return Ok(());
    }
    client
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot_name])
        .await
        .catalog_ctx(|| format!("dropping slot {slot_name} failed"))?;
    tracing::info!(target: "pg2osync::catalog", "dropped replication slot {slot_name}");
    Ok(())
}

/// Drop the publication if it exists.
///
/// Teardown must be idempotent: a half-finished decommission should be safe to
/// re-run, so a missing publication is success, not an error.
pub async fn drop_publication(client: &Client, publication: &str) -> Result<()> {
    client
        .execute(&format!("DROP PUBLICATION IF EXISTS {publication}"), &[])
        .await
        .catalog_ctx(|| format!("dropping publication {publication} failed"))?;
    tracing::info!(target: "pg2osync::catalog", "dropped publication {publication}");
    Ok(())
}

/// One slot's WAL pressure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotPressure {
    /// `reserved`, `extended`, `unreserved` or `lost`. Anything past
    /// `extended` means the slot is living on borrowed WAL.
    pub wal_status: String,
    /// Populated on PostgreSQL 17+ when the slot has been invalidated.
    pub invalidation_reason: Option<String>,
    /// Bytes that may still be written before this slot risks invalidation.
    /// `None` when `max_slot_wal_keep_size = -1`, where there is no limit to
    /// approach — and no protection either.
    pub safe_wal_size: Option<i64>,
    /// WAL the slot is holding back from `restart_lsn`, which is what actually
    /// pins disk space.
    pub retained_bytes: Option<i64>,
    /// WAL between the server head and `confirmed_flush_lsn`.
    pub confirmed_lag_bytes: Option<i64>,
}

impl SlotPressure {
    /// The slot has been invalidated: it can no longer be used to stream, and
    /// nothing recovers it.
    pub fn lost(&self) -> bool {
        self.wal_status == "lost" || self.invalidation_reason.is_some()
    }

    /// The slot is past the WAL the server promised to keep, so every further
    /// byte written brings invalidation closer.
    ///
    /// This is PostgreSQL's own answer rather than a threshold of ours:
    /// `reserved` means inside `max_slot_wal_keep_size`, anything else means
    /// beyond it. With no limit configured the status stays `reserved`, which
    /// is honest — there is no line to stay behind, and no protection either.
    pub fn straining(&self) -> bool {
        self.wal_status != "reserved"
    }
}

/// Read one slot's pressure. Cheap on purpose: `pg_get_replication_slots` is a
/// shared-memory read under one LWLock, not a catalog scan, so it can be polled
/// as often as a load needs to.
pub async fn slot_pressure(client: &Client, slot_name: &str) -> Result<Option<SlotPressure>> {
    let (has_reason, _) = server_slot_columns(client).await?;
    let reason_col = if has_reason {
        "invalidation_reason"
    } else {
        "NULL::text"
    };
    let sql = format!(
        "SELECT wal_status, {reason_col}, safe_wal_size::bigint, \
                pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, \
                pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint \
         FROM pg_replication_slots WHERE slot_name = $1"
    );
    let row = client
        .query_opt(&sql, &[&slot_name])
        .await
        .catalog_ctx(|| "cannot read replication slot pressure".into())?;
    Ok(row.map(|r| SlotPressure {
        // restart_lsn, not confirmed_flush_lsn: the former is what actually
        // pins WAL, and the two can be far apart during a load
        wal_status: r.get::<_, Option<String>>(0).unwrap_or_default(),
        invalidation_reason: r.get(1),
        safe_wal_size: r.get(2),
        retained_bytes: r.get(3),
        confirmed_lag_bytes: r.get(4),
    }))
}

/// Every logical slot on the server, with what it is holding.
///
/// All of them and not only ours: an abandoned slot from a former `slot_name`
/// pins WAL just as effectively, and it is invisible to anyone who only asks
/// about the name in the config. Reporting it is the difference between an
/// alert that fires and an outage nobody saw coming.
pub async fn all_slot_pressure(client: &Client) -> Result<Vec<(String, bool, SlotPressure)>> {
    let (has_reason, _) = server_slot_columns(client).await?;
    let reason_col = if has_reason {
        "invalidation_reason"
    } else {
        "NULL::text"
    };
    let sql = format!(
        "SELECT slot_name, active, wal_status, {reason_col}, safe_wal_size::bigint, \
                pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, \
                pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint \
         FROM pg_replication_slots WHERE slot_type = 'logical' ORDER BY slot_name"
    );
    let rows = client
        .query(&sql, &[])
        .await
        .catalog_ctx(|| "cannot read replication slots".into())?;
    Ok(rows
        .iter()
        .map(|r| {
            (
                r.get::<_, String>(0),
                r.get::<_, bool>(1),
                SlotPressure {
                    wal_status: r.get::<_, Option<String>>(2).unwrap_or_default(),
                    invalidation_reason: r.get(3),
                    safe_wal_size: r.get(4),
                    retained_bytes: r.get(5),
                    confirmed_lag_bytes: r.get(6),
                },
            )
        })
        .collect())
}

/// Walsender backends currently blocked in `WaitForStandbyConfirmation`,
/// which occurs when a physical slot listed in `synchronized_standby_slots`
/// is missing, inactive, or left over from a former primary after promotion.
pub async fn standby_wait_walsenders(client: &Client) -> Result<Vec<(i32, String)>> {
    let rows = client
        .query(
            "SELECT pid, COALESCE(application_name, '') \
             FROM pg_stat_activity \
             WHERE backend_type = 'walsender' \
               AND wait_event = 'WaitForStandbyConfirmation' \
             ORDER BY pid",
            &[],
        )
        .await
        .catalog_ctx(|| "cannot inspect pg_stat_activity for standby wait".into())?;
    Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// Current confirmed_flush_lsn of a slot, if it exists.
pub async fn confirmed_flush_lsn(client: &Client, slot_name: &str) -> Result<Option<Lsn>> {
    let row = client
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await
        .catalog_ctx(|| format!("cannot read replication slot {slot_name}"))?;
    // a freshly created slot has a NULL confirmed_flush_lsn until first use
    match row.and_then(|r| r.get::<_, Option<String>>(0)) {
        Some(text) => Ok(Some(text.parse::<Lsn>()?)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_setup_script_covers_what_the_pipeline_cannot_do_itself() {
        let script = setup_script(
            "svc",
            &["public.users".into(), "shop.orders".into()],
            "pg2osync_pub",
            "pg2osync_slot",
        );
        assert!(script.contains("wal_level = 'logical'"), "{script}");
        assert!(script.contains("RESTART"), "the step people find last");
        assert!(script.contains("CREATE ROLE \"svc\" WITH LOGIN REPLICATION"));
        assert!(
            script.contains("\n-- ALTER ROLE \"svc\" BYPASSRLS;\n"),
            "offered as a comment, not run for everybody: {script}"
        );
        assert!(script.contains("GRANT SELECT ON public.users TO \"svc\""));
        assert!(script.contains("CREATE PUBLICATION pg2osync_pub FOR TABLE"));
        assert!(script.contains("max_slot_wal_keep_size"));
    }

    #[test]
    fn every_schema_is_granted_once() {
        let script = setup_script(
            "svc",
            &["public.a".into(), "public.b".into(), "shop.c".into()],
            "p",
            "s",
        );
        assert_eq!(
            script.matches("GRANT USAGE ON SCHEMA \"public\"").count(),
            1
        );
        assert_eq!(script.matches("GRANT USAGE ON SCHEMA \"shop\"").count(), 1);
    }

    #[test]
    fn a_role_name_cannot_break_out_of_its_quoting() {
        let script = setup_script("we\"ird", &["public.a".into()], "p", "s");
        assert!(script.contains("\"we\"\"ird\""), "{script}");
    }

    use super::*;

    #[test]
    fn aurora_is_recognised_before_the_rds_parameter_it_also_has() {
        assert_eq!(
            ManagedService::from_probe(true, true, false),
            Some(ManagedService::Aurora)
        );
        assert!(
            ManagedService::Aurora
                .wal_level_remedy()
                .contains("cluster")
        );
    }

    #[test]
    fn each_service_names_its_own_switch() {
        assert_eq!(
            ManagedService::from_probe(true, false, false),
            Some(ManagedService::Rds)
        );
        assert_eq!(
            ManagedService::from_probe(false, false, true),
            Some(ManagedService::Supabase)
        );
        assert!(
            ManagedService::Rds
                .wal_level_remedy()
                .contains("rds.logical_replication")
        );
        assert!(
            ManagedService::Rds
                .replication_role_remedy()
                .contains("rds_replication")
        );
        assert!(
            ManagedService::Supabase
                .replication_role_remedy()
                .contains("postgres")
        );
    }

    #[test]
    fn an_unrecognised_server_keeps_the_plain_message() {
        assert_eq!(ManagedService::from_probe(false, false, false), None);
    }

    #[test]
    fn retention_is_reported_in_units_an_operator_reads_and_alarms_on_restart_and_status() {
        let mk = |retained, confirmed, safe, status: &str| SlotInfo {
            name: "s".into(),
            active: false,
            retained_bytes: retained,
            confirmed_lag_bytes: confirmed,
            restart_lsn: Some("0/10".into()),
            confirmed_flush_lsn: Some("0/20".into()),
            safe_wal_size: safe,
            wal_status: status.into(),
        };
        assert_eq!(
            mk(Some(512), None, Some(1024), "reserved").retained_pretty(),
            "512 B"
        );
        assert_eq!(
            mk(
                Some(3 * 1024 * 1024 * 1024),
                Some(1024),
                Some(-2048),
                "reserved"
            )
            .retained_pretty(),
            "3 GB"
        );
        assert_eq!(
            mk(None, None, None, "reserved").retained_pretty(),
            "unknown"
        );
        assert_eq!(
            mk(None, None, None, "reserved").safe_wal_pretty(),
            "unlimited"
        );
        assert_eq!(
            mk(None, None, Some(-2048), "unreserved").safe_wal_pretty(),
            "-2 kB"
        );

        // Alarm checks restart_lsn (retained_bytes), not confirmed_lag_bytes.
        let healthy = mk(Some(100), Some(10_000), Some(5_000), "reserved");
        assert!(healthy.alarm_reason(Some(500)).is_none());
        let over = mk(Some(1000), Some(100), Some(5_000), "reserved");
        assert!(
            over.alarm_reason(Some(500))
                .expect("over restart limit")
                .contains("restart_lsn")
        );
        assert!(
            mk(Some(0), Some(0), Some(0), "reserved")
                .alarm_reason(None)
                .is_some()
        );
        assert!(
            mk(Some(0), Some(0), None, "unreserved")
                .alarm_reason(None)
                .is_some()
        );
        assert!(
            mk(Some(0), Some(0), None, "lost")
                .alarm_reason(None)
                .is_some()
        );
    }

    #[test]
    fn publication_validation_reports_every_missing_flag_and_filter() {
        let configured: std::collections::BTreeSet<String> =
            ["public.users".to_string()].into_iter().collect();
        let bad = PublicationState {
            puballtables: false,
            pubinsert: true,
            pubupdate: false,
            pubdelete: false,
            pubtruncate: false,
            pubviaroot: false,
            pubgencols: Some("n".into()),
            tables: configured.clone(),
            column_lists: vec!["public.users".into()],
            row_filters: vec!["public.users".into()],
            tables_with_stored_gencols: vec!["public.users".into()],
            partitioned_tables: vec!["public.users".into()],
            all_append_only: false,
        };
        let msg = validate_publication_state("pg2osync_pub", &configured, &bad)
            .expect_err("bad publication must be refused")
            .to_string();
        assert!(
            msg.contains("publish = 'insert, update, delete, truncate'"),
            "{msg}"
        );
        assert!(msg.contains("publish_via_partition_root = true"), "{msg}");
        assert!(
            msg.contains("publish_generated_columns = 'stored'"),
            "{msg}"
        );
        assert!(msg.contains("column list(s)"), "{msg}");
        assert!(msg.contains("row filter(s)"), "{msg}");
        assert!(msg.contains("SET TABLE \"public\".\"users\""), "{msg}");

        // Shared publication with extra tables warns instead of refusing and
        // never recommends SET TABLE (which would drop other consumers' tables).
        let mut shared_tables = configured.clone();
        shared_tables.insert("public.other".to_string());
        let shared_bad_filter = PublicationState {
            puballtables: false,
            pubinsert: true,
            pubupdate: true,
            pubdelete: true,
            pubtruncate: true,
            pubviaroot: true,
            pubgencols: None,
            tables: shared_tables.clone(),
            column_lists: vec![],
            row_filters: vec!["public.users".into()],
            tables_with_stored_gencols: vec![],
            partitioned_tables: vec![],
            all_append_only: false,
        };
        let shared_msg = validate_publication_state("shared_pub", &configured, &shared_bad_filter)
            .expect_err("row filter must still be refused")
            .to_string();
        assert!(
            !shared_msg.contains("SET TABLE"),
            "must not suggest SET TABLE on a shared publication: {shared_msg}"
        );
        assert!(
            shared_msg.contains("CREATE PUBLICATION"),
            "must suggest a dedicated publication: {shared_msg}"
        );

        let shared_ok = PublicationState {
            row_filters: vec![],
            ..shared_bad_filter
        };
        let warnings = validate_publication_state("shared_pub", &configured, &shared_ok)
            .expect("extra tables in shared publication must warn, not refuse");
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("public.other"));

        // Append-only tables allow missing update/delete.
        let append_only_ok = PublicationState {
            puballtables: false,
            pubinsert: true,
            pubupdate: false,
            pubdelete: false,
            pubtruncate: true,
            pubviaroot: false,
            pubgencols: Some("n".into()),
            tables: configured.clone(),
            column_lists: vec![],
            row_filters: vec![],
            tables_with_stored_gencols: vec![],
            partitioned_tables: vec![],
            all_append_only: true,
        };
        assert!(validate_publication_state("pg2osync_pub", &configured, &append_only_ok).is_ok());

        let ok = PublicationState {
            puballtables: false,
            pubinsert: true,
            pubupdate: true,
            pubdelete: true,
            pubtruncate: true,
            pubviaroot: false,
            pubgencols: Some("n".into()),
            tables: configured.clone(),
            column_lists: vec![],
            row_filters: vec![],
            tables_with_stored_gencols: vec![],
            partitioned_tables: vec![],
            all_append_only: false,
        };
        assert!(
            validate_publication_state("pg2osync_pub", &configured, &ok).is_ok(),
            "non-partitioned tables must stay accepted when publish_via_partition_root = false"
        );
    }

    #[test]
    fn slot_owner_rejects_other_database_and_advisory_key_is_stable() {
        let wrong_db = SlotState {
            plugin: "pgoutput".into(),
            database: Some("otherdb".into()),
            active: false,
            active_pid: None,
            temporary: false,
            wal_status: "lost".into(),
            invalidation_reason: Some("wal_removed".into()),
            failover: false,
            restart_lsn: None,
            confirmed_flush_lsn: None,
            current_lsn: None,
        };
        let msg = validate_slot_owner("s", "mydb", &wrong_db)
            .expect_err("slot from another database must be refused")
            .to_string();
        assert!(msg.contains("otherdb") && msg.contains("mydb"), "{msg}");
        assert_eq!(slot_advisory_key("db", "s"), slot_advisory_key("db", "s"));
        assert_ne!(slot_advisory_key("db1", "s"), slot_advisory_key("db2", "s"));
    }

    #[test]
    fn timeline_lineage_requires_successor_after_checkpoint() {
        let hist = "1\t0/5000000\tno recovery target specified\n";
        assert_eq!(
            check_timeline_lineage(1, 2, hist, Lsn(0x4000000)),
            Ok(Lsn(0x5000000))
        );
        // Equality is safe: switchpoint is EndOfLog, so every record ending at
        // 0/5000000 is shared by timeline 1 and timeline 2.
        assert_eq!(
            check_timeline_lineage(1, 2, hist, Lsn(0x5000000)),
            Ok(Lsn(0x5000000))
        );
        assert!(check_timeline_lineage(1, 2, hist, Lsn(0x6000000)).is_err());
        assert!(check_timeline_lineage(3, 2, hist, Lsn(0x1000000)).is_err());
        assert!(check_timeline_lineage(2, 3, hist, Lsn(0x1000000)).is_err());
    }

    #[test]
    fn unrelated_table_filter_and_column_list_are_ignored() {
        let configured = std::collections::BTreeSet::from(["public.users".to_string()]);
        let state = PublicationState {
            puballtables: false,
            pubinsert: true,
            pubupdate: true,
            pubdelete: true,
            pubtruncate: true,
            pubviaroot: false,
            pubgencols: None,
            tables: std::collections::BTreeSet::from([
                "public.users".to_string(),
                "public.other".to_string(),
            ]),
            column_lists: vec!["public.other".to_string()],
            row_filters: vec!["public.other".to_string()],
            tables_with_stored_gencols: vec![],
            partitioned_tables: vec![],
            all_append_only: false,
        };
        let warnings = validate_publication_state("shared_pub", &configured, &state)
            .expect("filters and column lists on unsynced tables must not block startup");
        assert!(warnings.iter().any(|w| w.contains("public.other")));
    }

    #[test]
    fn verify_read_guard_checks_identity_and_allows_managed_pg_without_control_fns() {
        let expected = ExpectedReadServer {
            database: "app".into(),
            system_identifier: "12345".into(),
            timeline_id: 2,
        };
        let full_ok = ReadGuardRow {
            database: "app".into(),
            in_recovery: false,
            system_identifier: Some("12345".into()),
            timeline_id: Some(2),
        };
        assert!(verify_read_guard(&full_ok, &expected).is_ok());

        let managed_ok = ReadGuardRow {
            database: "app".into(),
            in_recovery: false,
            system_identifier: None,
            timeline_id: None,
        };
        assert!(verify_read_guard(&managed_ok, &expected).is_ok());

        let standby = ReadGuardRow {
            in_recovery: true,
            ..full_ok.clone()
        };
        assert!(matches!(
            verify_read_guard(&standby, &expected).unwrap_err(),
            SourceError::Connect { .. }
        ));

        let wrong_db = ReadGuardRow {
            database: "other".into(),
            ..full_ok.clone()
        };
        assert!(matches!(
            verify_read_guard(&wrong_db, &expected).unwrap_err(),
            SourceError::Connect { .. }
        ));

        let wrong_sys = ReadGuardRow {
            system_identifier: Some("99999".into()),
            ..full_ok.clone()
        };
        assert!(matches!(
            verify_read_guard(&wrong_sys, &expected).unwrap_err(),
            SourceError::Connect { .. }
        ));

        let wrong_tl = ReadGuardRow {
            timeline_id: Some(3),
            ..full_ok
        };
        assert!(matches!(
            verify_read_guard(&wrong_tl, &expected).unwrap_err(),
            SourceError::Connect { .. }
        ));
    }

    #[test]
    fn reconstruct_xid8_handles_normal_and_wraparound_epochs() {
        assert_eq!(reconstruct_xid8(999, 1000), 999);
        assert_eq!(reconstruct_xid8(1005, 1000), 1005);
        // xmax already wrapped into epoch 1; xid is from epoch 0.
        assert_eq!(
            reconstruct_xid8(0xFFFF_FFFE, (1u64 << 32) | 5),
            0xFFFF_FFFEu64
        );
        // xid already wrapped into epoch 1; xmax is just before wrap in epoch 0.
        assert_eq!(reconstruct_xid8(5, 0xFFFF_FFFEu64), (1u64 << 32) | 5);
    }

    #[test]
    fn check_table_replica_identity_with_partitions_catches_bad_leaves() {
        let root = TableCatalogInfo {
            relreplident: 'd',
            pk_columns: vec!["id".into(), "k".into()],
            replident_columns: Vec::new(),
        };
        let leaf_ok = TableCatalogInfo {
            relreplident: 'i',
            pk_columns: vec!["id".into(), "k".into()],
            replident_columns: vec!["id".into(), "k".into(), "extra".into()],
        };
        let leaf_nothing = TableCatalogInfo {
            relreplident: 'n',
            pk_columns: vec!["id".into(), "k".into()],
            replident_columns: Vec::new(),
        };
        let leaf_bad_idx = TableCatalogInfo {
            relreplident: 'i',
            pk_columns: vec!["id".into(), "k".into()],
            replident_columns: vec!["id".into()],
        };
        let leaves = vec![
            ("public".into(), "m_ok".into(), leaf_ok),
            ("public".into(), "m_nothing".into(), leaf_nothing),
            ("public".into(), "m_bad_idx".into(), leaf_bad_idx),
        ];
        let err =
            check_table_replica_identity_with_partitions("public", "m", &root, &leaves, false)
                .unwrap_err()
                .to_string();
        assert!(!err.contains("m_ok"), "{err}");
        assert!(
            err.contains(
                "ALTER TABLE public.m_nothing REPLICA IDENTITY DEFAULT;\nALTER TABLE public.m_bad_idx REPLICA IDENTITY DEFAULT;"
            ),
            "{err}"
        );
    }

    #[test]
    fn composite_parent_warning_fires_only_without_unique_index() {
        let pk = vec!["tenant_id".into(), "id".into()];
        assert!(
            composite_parent_warning("public.orders", &pk, "id", true).is_none(),
            "unique single column on composite PK is valid"
        );
        assert!(
            composite_parent_warning("public.orders", &["id".into()], "id", false).is_none(),
            "single-column PK does not warn"
        );
        let msg = composite_parent_warning("public.orders", &pk, "id", false)
            .expect("must warn without unique index");
        assert!(
            msg.contains("tenant_id, id") && msg.contains("\"id\""),
            "{msg}"
        );
    }
}
