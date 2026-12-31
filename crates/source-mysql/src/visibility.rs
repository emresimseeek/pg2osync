//! Commit-visibility guard for MySQL and MariaDB change-triggered reads.
//!
//! The binlog dump thread can deliver a transaction before InnoDB commits it
//! (for example under `rpl_semi_sync_source_wait_point = AFTER_SYNC`, or during
//! group commit). A child/parent/aggregate query run on a second connection in
//! that window sees the pre-commit state and writes an incomplete document with
//! no later event to repair it.
//!
//! - MySQL with an untagged `GTID_LOG_EVENT`: waits with
//!   `WAIT_FOR_EXECUTED_GTID_SET('<uuid>:<gno>', 1)` on the same connection
//!   used for the read-backs until the transaction commits and enters
//!   `@@global.gtid_executed`.
//! - Everything else (MySQL without `gtid_mode = ON`, anonymous or tagged
//!   GTIDs, and MariaDB on both primary and replica): runs ONE locking read
//!   `SELECT 1 FROM t WHERE pk = ? LOCK IN SHARE MODE` on the first InnoDB
//!   row with a primary key in the transaction (autocommit, `READ COMMITTED`,
//!   short `innodb_lock_wait_timeout`). InnoDB holds exclusive locks on every
//!   changed row (including delete-marked and uncommitted rows) until after the
//!   transaction becomes visible in memory, then releases them. No values are
//!   compared: only the return of the statement matters.

use crate::binlog::{RowsKind, RowsRow};
use crate::catalog;
use crate::connection::MySqlConnection;
use crate::error::{MySqlError, Result};
use crate::runner::MySqlSourceConfig;
use crate::typemap::ValueShape;
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Growing pauses while waiting for a decoded commit to become visible
/// (capped at 5s), matching the PostgreSQL source's waiter.
const VISIBILITY_BACKOFF_MS: &[u64] =
    &[5, 10, 20, 40, 80, 150, 300, 600, 1_000, 2_000, 3_000, 5_000];
const VISIBILITY_WARN_INTERVAL: Duration = Duration::from_secs(60);
/// Server-side timeout for each GTID wait call or locking read so shutdown
/// stays responsive and the 60s warning fires on time during long waits.
const WAIT_SLICE_SECS: u64 = 1;
/// Client-side deadline for every query on the admin connection (lock wait +
/// 10s), so a dead socket without TCP RST triggers a reconnect with backoff.
pub const ADMIN_QUERY_TIMEOUT: Duration = Duration::from_secs(WAIT_SLICE_SECS + 10);

const MYSQL_ER_TABLEACCESS_DENIED: u16 = 1142;
const MYSQL_ER_LOCK_WAIT_TIMEOUT: u16 = 1205;
const MYSQL_ER_LOCK_DEADLOCK: u16 = 1213;

/// Result of waiting for a transaction to become visible on the read connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitResult {
    Visible,
    Shutdown,
}

/// Untagged MySQL GTID of the transaction currently being decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxGtid {
    pub uuid: String,
    pub gno: u64,
}

impl TxGtid {
    pub fn as_wait_text(&self) -> String {
        format!("{}:{}", self.uuid, self.gno)
    }

    fn wait_sql(&self, timeout_secs: u64) -> String {
        let gtid = catalog::quote_str(&self.as_wait_text());
        format!("SELECT WAIT_FOR_EXECUTED_GTID_SET({gtid}, {timeout_secs})")
    }
}

/// Outcome of parsing a single `WAIT_FOR_EXECUTED_GTID_SET` scalar result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GtidWaitOutcome {
    Visible,
    TimedOut,
    Failed(String),
}

pub fn parse_gtid_wait_result(gtid: &TxGtid, raw: Option<&str>) -> GtidWaitOutcome {
    match raw.map(str::trim) {
        Some("0") => GtidWaitOutcome::Visible,
        Some("1") => GtidWaitOutcome::TimedOut,
        Some(other) => GtidWaitOutcome::Failed(format!(
            "WAIT_FOR_EXECUTED_GTID_SET({}) returned unexpected value {other:?}",
            gtid.as_wait_text()
        )),
        None => GtidWaitOutcome::Failed(format!(
            "WAIT_FOR_EXECUTED_GTID_SET({}) returned NULL",
            gtid.as_wait_text()
        )),
    }
}

/// Primary key of one InnoDB row modified by the open transaction.
///
/// Running `SELECT 1 FROM schema.table WHERE pk = ... LOCK IN SHARE MODE` on
/// this row blocks until InnoDB has committed the transaction (making it
/// visible) and released its exclusive lock.
#[derive(Debug, Clone)]
pub struct RowLockProbe {
    schema: String,
    table: String,
    pk: Vec<(String, ValueShape, Value)>,
}

impl RowLockProbe {
    /// Extract a lock probe from one decoded row event of an InnoDB table.
    ///
    /// Uses `key_columns` (the table's primary key when present, or the
    /// read-back foreign-key columns on a keyless InnoDB table). Inserts take
    /// the after-image and deletes take the before-image. Updates prefer a
    /// non-null value from the before-image (or a changed column's non-null
    /// value) and fall back to the after-image when the before-image is NULL.
    pub fn build(
        schema: &str,
        table: &str,
        columns: &[String],
        shapes: &[ValueShape],
        key_columns: &[String],
        kind: &RowsKind,
        row: &RowsRow,
    ) -> Option<Self> {
        if key_columns.is_empty() {
            return None;
        }
        let img = match kind {
            RowsKind::Write => row.after.as_ref()?,
            // binlog::parse_rows places DELETE's single image in `after`, while
            // callers/tests may also populate `before`.
            RowsKind::Delete | RowsKind::Update => row.before.as_ref().or(row.after.as_ref())?,
        };
        let mut pk = Vec::with_capacity(key_columns.len());
        for col_name in key_columns {
            let idx = columns.iter().position(|c| c == col_name)?;
            let val = match kind {
                RowsKind::Update => {
                    let b = row.before.as_ref().and_then(|im| im.get(idx)?.as_ref());
                    let a = row.after.as_ref().and_then(|im| im.get(idx)?.as_ref());
                    match (b, a) {
                        (Some(bv), _) if !bv.is_null() => bv.clone(),
                        (_, Some(av)) if !av.is_null() => av.clone(),
                        _ => return None,
                    }
                }
                _ => img.get(idx)?.as_ref()?.clone(),
            };
            if val.is_null() {
                return None;
            }
            let shape = shapes.get(idx).cloned().unwrap_or(ValueShape::Text);
            pk.push((col_name.clone(), shape, val));
        }
        Some(Self {
            schema: schema.to_string(),
            table: table.to_string(),
            pk,
        })
    }

    fn to_sql(&self) -> String {
        let predicate = self
            .pk
            .iter()
            .map(|(col, shape, val)| {
                format!(
                    "{} = {}",
                    catalog::quote_ident(col),
                    sql_literal(shape, val)
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        format!(
            "SELECT 1 FROM {}.{} WHERE {predicate} LOCK IN SHARE MODE",
            catalog::quote_ident(&self.schema),
            catalog::quote_ident(&self.table),
        )
    }

    fn label(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

fn sql_literal(shape: &ValueShape, val: &Value) -> String {
    match val {
        Value::Null => "NULL".into(),
        Value::Bool(b) => if *b { "1" } else { "0" }.into(),
        Value::Number(n) => n.to_string(),
        Value::String(s) if matches!(shape, ValueShape::Bytes) => {
            use base64::Engine as _;
            match base64::engine::general_purpose::STANDARD.decode(s) {
                Ok(bytes) => {
                    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                    format!("X'{hex}'")
                }
                Err(_) => catalog::quote_str(s),
            }
        }
        Value::String(s) => catalog::quote_str(s),
        other => catalog::quote_str(&other.to_string()),
    }
}

/// Configure the read-back session so each `LOCK IN SHARE MODE` probe runs in
/// its own autocommit `READ COMMITTED` statement with a short lock-wait timeout.
pub async fn configure_lock_read_session(admin: &mut MySqlConnection) -> Result<()> {
    for sql in [
        "SET autocommit = 1",
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        &format!("SET SESSION innodb_lock_wait_timeout = {WAIT_SLICE_SECS}"),
    ] {
        admin
            .query_text_rows(sql)
            .await
            .map_err(|e| MySqlError::catalog(format!("session setup failed: {sql}"), e))?;
    }
    Ok(())
}

/// Collect every table participating in change-triggered read-backs: parents,
/// children (both levels), `through` junctions, and aggregate source tables.
fn readback_tables(cfg: &MySqlSourceConfig) -> BTreeSet<(String, String)> {
    fn collect_child(
        spec: &pg2osync_core::children::ChildSpec,
        out: &mut BTreeSet<(String, String)>,
    ) {
        out.insert((spec.schema.clone(), spec.table.clone()));
        if let Some(through) = &spec.through {
            out.insert((through.schema.clone(), through.table.clone()));
        }
        for grand in &spec.children {
            collect_child(grand, out);
        }
    }

    let mut out = BTreeSet::new();
    for (parent, specs) in &cfg.children {
        out.insert(parent.clone());
        for spec in specs {
            collect_child(spec, &mut out);
        }
    }
    for (parent, aggs) in &cfg.aggregates {
        out.insert(parent.clone());
        for agg in aggs {
            out.insert((agg.schema.clone(), agg.table.clone()));
        }
    }
    out
}

/// Verify that commit visibility can be checked when MySQL GTID waiting is not
/// available (MySQL without `gtid_mode = ON`, or any MariaDB server).
///
/// Refuses non-InnoDB read-back tables (keyless InnoDB tables are allowed and
/// lock using the read-back's foreign-key columns) and checks that the account
/// may execute `SELECT ... LOCK IN SHARE MODE` on every read-back table.
pub async fn check_readback_tables_and_privileges(
    cfg: &MySqlSourceConfig,
    admin: &mut MySqlConnection,
) -> Result<()> {
    let support = catalog::gtid_support(admin).await?;
    if !support.mariadb && support.usable {
        return Ok(());
    }
    let tables = readback_tables(cfg);
    if tables.is_empty() {
        return Ok(());
    }
    for (schema, table) in &tables {
        let resolved = catalog::table_schema(admin, schema, table, true).await?;
        if !resolved.is_innodb() {
            return Err(MySqlError::Config(format!(
                "table {schema}.{table} uses storage engine {:?}, not InnoDB; without MySQL \
                 gtid_mode = ON, pg2osync verifies commit visibility with an InnoDB locking read \
                 (`LOCK IN SHARE MODE`) before reading parents, children or aggregates. Convert \
                 {schema}.{table} to InnoDB, or enable gtid_mode = ON on MySQL",
                resolved.engine
            )));
        }
    }
    configure_lock_read_session(admin).await?;
    for (schema, table) in &tables {
        let probe_sql = format!(
            "SELECT 1 FROM {}.{} WHERE 1 = 0 LOCK IN SHARE MODE",
            catalog::quote_ident(schema),
            catalog::quote_ident(table),
        );
        match run_lock_probe_once(admin, &probe_sql, support.mariadb).await {
            Ok(()) => {}
            Err(e) if e.mysql_error_code() == Some(MYSQL_ER_TABLEACCESS_DENIED) => {
                return Err(MySqlError::Config(format!(
                    "cannot run `SELECT ... LOCK IN SHARE MODE` on {schema}.{table}: {e}. Grant \
                     SELECT (and on MySQL before 8.0.22, also LOCK TABLES) with: \
                     GRANT SELECT, LOCK TABLES ON `{schema}`.* TO '<user>'@'%'",
                )));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

struct WaitingGaugeGuard<'a>(Option<&'a AtomicU64>);

impl<'a> WaitingGaugeGuard<'a> {
    fn set(&self) {
        if let Some(g) = self.0 {
            g.store(1, Ordering::Relaxed);
        }
    }
}

impl Drop for WaitingGaugeGuard<'_> {
    fn drop(&mut self) {
        if let Some(g) = self.0 {
            g.store(0, Ordering::Relaxed);
        }
    }
}

async fn wait_shutdown_signal(shutdown: &tokio::sync::watch::Receiver<bool>) {
    let mut rx = shutdown.clone();
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

struct VisibilityWaiter<'a> {
    label: String,
    hint: &'static str,
    gauge: WaitingGaugeGuard<'a>,
    attempt: usize,
    wait_started: Option<tokio::time::Instant>,
    next_warn: Option<tokio::time::Instant>,
}

impl<'a> VisibilityWaiter<'a> {
    fn new(label: String, hint: &'static str, waiting_gauge: Option<&'a AtomicU64>) -> Self {
        Self {
            label,
            hint,
            gauge: WaitingGaugeGuard(waiting_gauge),
            attempt: 0,
            wait_started: None,
            next_warn: None,
        }
    }

    fn mark_waiting(&mut self) {
        let now = tokio::time::Instant::now();
        let started = *self.wait_started.get_or_insert(now);
        let warn_at = *self
            .next_warn
            .get_or_insert(started + VISIBILITY_WARN_INTERVAL);
        self.gauge.set();
        if now >= warn_at {
            tracing::warn!(
                target: "pg2osync::source",
                "still waiting for transaction {} to become visible after {}s ({}); \
                 retrying without reconnecting or confirming position",
                self.label,
                now.saturating_duration_since(started).as_secs(),
                self.hint,
            );
            self.next_warn = Some(now + VISIBILITY_WARN_INTERVAL);
        }
    }

    async fn sleep_or_shutdown(
        &mut self,
        shutdown: &tokio::sync::watch::Receiver<bool>,
    ) -> WaitResult {
        if *shutdown.borrow() {
            return WaitResult::Shutdown;
        }
        self.mark_waiting();
        let delay_ms = VISIBILITY_BACKOFF_MS[self.attempt.min(VISIBILITY_BACKOFF_MS.len() - 1)];
        self.attempt = self.attempt.saturating_add(1);
        tokio::select! {
            biased;
            _ = wait_shutdown_signal(shutdown) => WaitResult::Shutdown,
            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => WaitResult::Visible,
        }
    }
}

/// Wait on `admin` until the transaction identified by `gtid` (on MySQL) or
/// `lock_probe` (when MySQL GTID waiting is unavailable, and always on MariaDB)
/// is committed and visible to subsequent reads on `admin`.
pub async fn wait_for_tx_visible(
    admin: &mut MySqlConnection,
    mariadb: bool,
    gtid: Option<&TxGtid>,
    lock_probe: Option<&RowLockProbe>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&AtomicU64>,
) -> Result<WaitResult> {
    if let Some(gtid) = gtid {
        return wait_for_gtid(admin, gtid, shutdown, waiting_gauge).await;
    }
    let Some(probe) = lock_probe else {
        return Err(MySqlError::Config(
            "cannot verify commit visibility: this transaction has neither a MySQL GTID nor \
             an InnoDB row with a primary key or read-back key column to lock-read. Enable \
             gtid_mode = ON on MySQL or ensure participating tables use InnoDB"
                .into(),
        ));
    };
    wait_for_lock_probe(admin, probe, mariadb, shutdown, waiting_gauge).await
}

/// Wait until the transaction the stream has reached can be read: `gtid` on
/// MySQL, on MariaDB the group whose first event ends at `after`.
pub(crate) async fn wait_until_applicable(
    admin: &mut MySqlConnection,
    visible: &mut crate::position::Visible,
    gtid: Option<&TxGtid>,
    after: u64,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&AtomicU64>,
) -> Result<WaitResult> {
    let lost = |e| MySqlError::connect("cannot ask whether a commit is visible", e);
    if let Some(gtid) = gtid {
        if visible
            .gtid(admin, &gtid.uuid, gtid.gno)
            .await
            .map_err(lost)?
        {
            return Ok(WaitResult::Visible);
        }
        return wait_for_gtid(admin, gtid, shutdown, waiting_gauge).await;
    }
    let mut waiter = VisibilityWaiter::new(
        format!("at binlog coordinate {after}"),
        "check rpl_semi_sync_master_wait_point=AFTER_SYNC or commit stall",
        waiting_gauge,
    );
    while !visible.mariadb(admin, after).await.map_err(lost)? {
        if waiter.sleep_or_shutdown(shutdown).await == WaitResult::Shutdown {
            return Ok(WaitResult::Shutdown);
        }
    }
    Ok(WaitResult::Visible)
}

async fn wait_for_gtid(
    admin: &mut MySqlConnection,
    gtid: &TxGtid,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&AtomicU64>,
) -> Result<WaitResult> {
    let sql = gtid.wait_sql(WAIT_SLICE_SECS);
    let mut waiter = VisibilityWaiter::new(
        gtid.as_wait_text(),
        "check rpl_semi_sync_source_wait_point=AFTER_SYNC or commit stall",
        waiting_gauge,
    );
    loop {
        if *shutdown.borrow() {
            return Ok(WaitResult::Shutdown);
        }
        let row = tokio::select! {
            biased;
            _ = wait_shutdown_signal(shutdown) => return Ok(WaitResult::Shutdown),
            res = admin.query_text_row(&sql) => res.map_err(|e| {
                MySqlError::connect(
                    format!("GTID visibility wait failed for {}", gtid.as_wait_text()),
                    e,
                )
            })?,
        };
        let raw = row.first().and_then(Option::as_deref);
        match parse_gtid_wait_result(gtid, raw) {
            GtidWaitOutcome::Visible => return Ok(WaitResult::Visible),
            GtidWaitOutcome::TimedOut => {
                waiter.mark_waiting();
                if *shutdown.borrow() {
                    return Ok(WaitResult::Shutdown);
                }
            }
            GtidWaitOutcome::Failed(msg) => {
                return Err(MySqlError::connect(
                    msg,
                    std::io::Error::other("gtid visibility wait failed"),
                ));
            }
        }
    }
}

async fn run_lock_probe_once(
    admin: &mut MySqlConnection,
    sql: &str,
    explicit_tx: bool,
) -> Result<()> {
    if explicit_tx {
        // MariaDB documents that LOCK IN SHARE MODE has no effect under
        // autocommit = 1 in InnoDB, so wrap it in an explicit transaction.
        admin.query_text_rows("START TRANSACTION").await?;
    }
    let res = async {
        let mut rows = admin.text_query(sql).await?;
        // Drain cleanly even when one row comes back so the socket stays framed.
        while rows.next().await?.is_some() {}
        Ok::<(), MySqlError>(())
    }
    .await;
    if explicit_tx {
        match res {
            Ok(()) => {
                admin.query_text_rows("COMMIT").await?;
                Ok(())
            }
            Err(e) => {
                let rb = admin.query_text_rows("ROLLBACK").await;
                if matches!(
                    e.mysql_error_code(),
                    Some(MYSQL_ER_LOCK_WAIT_TIMEOUT | MYSQL_ER_LOCK_DEADLOCK)
                ) {
                    // Propagate a dead socket on ROLLBACK so the caller reconnects.
                    rb?;
                }
                Err(e)
            }
        }
    } else {
        res
    }
}

async fn wait_for_lock_probe(
    admin: &mut MySqlConnection,
    probe: &RowLockProbe,
    mariadb: bool,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&AtomicU64>,
) -> Result<WaitResult> {
    let sql = probe.to_sql();
    let mut waiter = VisibilityWaiter::new(
        probe.label(),
        "commit pending or row locked by another transaction",
        waiting_gauge,
    );
    loop {
        if *shutdown.borrow() {
            return Ok(WaitResult::Shutdown);
        }
        let res = tokio::select! {
            biased;
            _ = wait_shutdown_signal(shutdown) => return Ok(WaitResult::Shutdown),
            res = run_lock_probe_once(admin, &sql, mariadb) => res,
        };
        match res {
            Ok(()) => return Ok(WaitResult::Visible),
            Err(e)
                if matches!(
                    e.mysql_error_code(),
                    Some(MYSQL_ER_LOCK_WAIT_TIMEOUT | MYSQL_ER_LOCK_DEADLOCK)
                ) =>
            {
                if waiter.sleep_or_shutdown(shutdown).await == WaitResult::Shutdown {
                    return Ok(WaitResult::Shutdown);
                }
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_gtid_wait_result_distinguishes_visible_timeout_and_failure() {
        let gtid = TxGtid {
            uuid: "3c63db20-a0cd-11f1-bc85-32cf1c33a72f".into(),
            gno: 42,
        };
        assert_eq!(
            parse_gtid_wait_result(&gtid, Some("0")),
            GtidWaitOutcome::Visible
        );
        assert_eq!(
            parse_gtid_wait_result(&gtid, Some("1")),
            GtidWaitOutcome::TimedOut
        );
        assert!(matches!(
            parse_gtid_wait_result(&gtid, None),
            GtidWaitOutcome::Failed(_)
        ));
        assert!(matches!(
            parse_gtid_wait_result(&gtid, Some("2")),
            GtidWaitOutcome::Failed(_)
        ));
    }

    #[test]
    fn lock_probe_requires_non_null_pk_and_uses_before_image_on_update_delete() {
        let cols = vec!["id".into(), "note".into()];
        let shapes = vec![ValueShape::Int, ValueShape::Text];
        let pk = vec!["id".into()];
        let insert = RowsRow {
            before: None,
            after: Some(vec![Some(json!(7)), Some(json!("hi"))]),
        };
        let update = RowsRow {
            before: Some(vec![Some(json!(7)), Some(json!("old"))]),
            after: Some(vec![Some(json!(8)), Some(json!("new"))]),
        };
        let delete = RowsRow {
            before: Some(vec![Some(json!(9)), Some(json!("bye"))]),
            after: None,
        };

        assert!(
            RowLockProbe::build("shop", "t", &cols, &shapes, &[], &RowsKind::Write, &insert)
                .is_none()
        );
        let null_pk = RowsRow {
            before: None,
            after: Some(vec![None, Some(json!("hi"))]),
        };
        assert!(
            RowLockProbe::build("shop", "t", &cols, &shapes, &pk, &RowsKind::Write, &null_pk)
                .is_none()
        );
        assert!(
            RowLockProbe::build("shop", "t", &cols, &shapes, &pk, &RowsKind::Write, &insert)
                .is_some()
        );
        // Updates lock the before-image primary key so PK renames still wait on the row.
        let upd_probe =
            RowLockProbe::build("shop", "t", &cols, &shapes, &pk, &RowsKind::Update, &update)
                .expect("update probe");
        assert_eq!(upd_probe.pk[0].2, json!(7));
        let del_probe =
            RowLockProbe::build("shop", "t", &cols, &shapes, &pk, &RowsKind::Delete, &delete)
                .expect("delete probe");
        assert_eq!(del_probe.pk[0].2, json!(9));

        // binlog::parse_rows puts DELETE's row image in `after` with `before = None`.
        let parsed_delete = RowsRow {
            before: None,
            after: Some(vec![Some(json!(11)), Some(json!("gone"))]),
        };
        let parsed_del_probe = RowLockProbe::build(
            "shop",
            "t",
            &cols,
            &shapes,
            &pk,
            &RowsKind::Delete,
            &parsed_delete,
        )
        .expect("delete probe from parse_rows layout");
        assert_eq!(parsed_del_probe.pk[0].2, json!(11));

        // Unsigned PK keeps its positive value instead of wrapping signed.
        let unsigned_ins = RowsRow {
            before: None,
            after: Some(vec![Some(json!(3_000_000_000u64)), Some(json!("u"))]),
        };
        let u_probe = RowLockProbe::build(
            "shop",
            "t",
            &cols,
            &shapes,
            &pk,
            &RowsKind::Write,
            &unsigned_ins,
        )
        .expect("unsigned probe");
        assert_eq!(u_probe.pk[0].2, json!(3_000_000_000u64));

        // Keyless update with NULL before-image falls back to after-image FK value.
        let null_to_val = RowsRow {
            before: Some(vec![None, Some(json!("old"))]),
            after: Some(vec![Some(json!(42)), Some(json!("new"))]),
        };
        let kl_probe = RowLockProbe::build(
            "shop",
            "t",
            &cols,
            &shapes,
            &pk,
            &RowsKind::Update,
            &null_to_val,
        )
        .expect("keyless update probe");
        assert_eq!(kl_probe.pk[0].2, json!(42));
    }

    #[tokio::test(start_paused = true)]
    async fn visibility_waiter_sets_gauge_and_stops_on_shutdown() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let gauge = AtomicU64::new(0);
        let mut waiter = VisibilityWaiter::new("shop.t".into(), "commit pending", Some(&gauge));
        assert_eq!(waiter.sleep_or_shutdown(&rx).await, WaitResult::Visible);
        assert_eq!(gauge.load(Ordering::Relaxed), 1);
        let _ = tx.send(true);
        assert_eq!(waiter.sleep_or_shutdown(&rx).await, WaitResult::Shutdown);
        drop(waiter);
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
    }
}
