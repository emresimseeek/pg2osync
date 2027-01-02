//! MySQL binlog source streaming into a `core::ChangeEvent` channel.
//!
//! Failure policy: any source error terminates this task; the pipeline rebuilds
//! from the last checkpoint (binlog file + position). MySQL has no server-side
//! position tracking, so there is no feedback protocol — we reconnect from the
//! checkpointed position and replay duplicates harmlessly under idempotent
//! writes.

use crate::binlog::{self, RowsKind};
use crate::catalog::{self, SchemaCache, TableSchema};
use crate::connection::{MySqlConfig, MySqlConnection};
use crate::error::{Context as _, MySqlError, Result};
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use serde_json::{Map, Value};
use std::collections::HashMap;

/// The longest the dump connection may say nothing. A server sends a heartbeat
/// every 100 ms while its binlog is quiet, as it was asked to.
const BINLOG_SILENCE: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct MySqlSourceConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub server_id: u32,
    /// The tables this stream admits and what its decoder needs to know about
    /// each of them, shared rather than owned: a reload puts a table on a
    /// running stream through this handle.
    pub tables: pg2osync_core::tables::SharedTables,
    /// Resume coordinate; None starts from the server's current position.
    pub start_file: Option<String>,
    pub start_pos: u32,
    pub tls: pg2osync_tls::TlsSettings,
    /// Child collections keyed by PARENT (schema, table).
    pub children: HashMap<(String, String), Vec<pg2osync_core::children::ChildSpec>>,
    /// Aggregates over a child table, keyed by PARENT (schema, table). An
    /// aggregate's table is watched exactly as a child's is, and reaches this
    /// runner through the same reverse routing.
    pub aggregates: HashMap<(String, String), Vec<pg2osync_core::aggregate::AggregateSpec>>,
    /// Reverse routing: CHILD (schema, table) -> parent (schema, table).
    pub child_parents: HashMap<(String, String), (String, String)>,
    /// Which transactions have been consumed, so a checkpoint can resume on a
    /// server that never had this one's binlog files. Shared with whoever
    /// renders the checkpoint position: the stream fills it, the checkpoint
    /// reads it as of the position being written.
    pub gtid: Option<std::sync::Arc<std::sync::Mutex<crate::gtid::GtidTracker>>>,
    /// The GTID position to ask the server to resume from, when there is one.
    pub gtid_resume: Option<crate::gtid::GtidPosition>,
    /// Added to every coordinate to make the document version, and never to
    /// the commit position. A failover moves to a different, often lower,
    /// coordinate space, and versions may only go up — so the generation lives
    /// here rather than being applied by whoever consumes the events.
    pub version_base: u64,
    /// Signalled once the binlog dump handshake succeeds so callers can measure
    /// healthy streaming time separately from connection or load time.
    pub on_connected: Option<tokio::sync::watch::Sender<bool>>,
    /// Shared gauge exposed as `pg2osync_waiting_for_commit`.
    pub waiting_for_commit: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
}

impl MySqlSourceConfig {
    fn connection(&self) -> MySqlConfig {
        MySqlConfig {
            host: self.host.clone(),
            port: self.port,
            user: self.user.clone(),
            password: self.password.clone(),
            database: None,
            server_id: self.server_id,
            tls: self.tls.clone(),
        }
    }

    fn is_append_only(&self, schema: &str, table: &str) -> bool {
        self.tables
            .snapshot()
            .append_only
            .contains(&(schema.to_string(), table.to_string()))
    }

    fn keyless_ok(&self, schema: &str, table: &str) -> bool {
        let key = (schema.to_string(), table.to_string());
        self.tables.snapshot().append_only.contains(&key) || self.child_parents.contains_key(&key)
    }
}

/// A table registered by a TABLE_MAP event, with its resolved schema.
struct RegisteredTable {
    schema: String,
    table: String,
    meta: binlog::TableMeta,
    columns: Vec<String>,
    shapes: Vec<crate::typemap::ValueShape>,
    pk_columns: Vec<String>,
    is_innodb: bool,
    append_only: bool,
}

pub struct MySqlSource {
    cfg: MySqlSourceConfig,
}

impl MySqlSource {
    pub fn new(cfg: MySqlSourceConfig) -> Self {
        Self { cfg }
    }

    /// Open an administrative connection for schema queries and snapshots.
    pub async fn admin_connection(&self) -> Result<MySqlConnection> {
        MySqlConnection::connect(&self.cfg.connection())
            .await
            .connect_ctx(|| "mysql admin connection failed".into())
    }

    /// Verify server prerequisites (`log_bin`, `binlog_format`,
    /// `binlog_row_image`), configured tables, and — when MySQL GTID waiting is
    /// unavailable — InnoDB + primary key + `LOCK IN SHARE MODE` privilege on
    /// read-back tables.
    pub async fn bootstrap(&self, admin: &mut MySqlConnection) -> Result<()> {
        catalog::check_prerequisites(admin).await?;
        for (schema, table) in &self.cfg.tables.snapshot().tables {
            let resolved =
                catalog::table_schema(admin, schema, table, self.cfg.keyless_ok(schema, table))
                    .await?;
            tracing::debug!(target: "pg2osync::source",
                "{schema}.{table}: {} columns, pk {:?}",
                resolved.columns.len(), resolved.pk_columns);
        }
        crate::visibility::check_readback_tables_and_privileges(&self.cfg, admin).await?;
        Ok(())
    }

    /// Stream committed row changes until error or shutdown signal fires.
    pub async fn stream(
        &mut self,
        tx: pg2osync_core::EventSender,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let mut admin = self.admin_connection().await?;
        // Every query on the stream's admin connection has a deadline
        // (lock wait + 10s), so a dead socket without TCP RST reconnects
        // with the normal backoff instead of hanging indefinitely.
        admin.set_query_timeout(crate::visibility::ADMIN_QUERY_TIMEOUT);
        let mut schemas = SchemaCache::default();

        let mut conn = MySqlConnection::connect(&self.cfg.connection())
            .await
            .connect_ctx(|| "mysql connect failed".into())?;
        conn.set_query_timeout(crate::visibility::ADMIN_QUERY_TIMEOUT);
        conn.negotiate_checksum().await?;
        // frequent enough that a caller waiting on a position is not left
        // waiting for unrelated traffic, cheap enough to be invisible
        conn.set_heartbeat_period(std::time::Duration::from_millis(100))
            .await?;

        let (mut current_file, start_pos) = match (&self.cfg.start_file, self.cfg.start_pos) {
            (Some(f), p) if p > 0 => (f.clone(), p),
            _ => catalog::master_position(&mut admin).await?,
        };
        // Where the stream is in the current file, tracked rather than read off
        // each event. MariaDB leaves `end_log_pos` at 0 on every event inside a
        // transaction group, filling it in only on the GTID event that opens the
        // group and the XID that closes it: a group's final position is not
        // known until the group is written, and not needing it is what lets the
        // checksums be computed in advance. `binlog_legacy_event_pos` restores
        // the old behaviour and is documented as costing binlog scalability, so
        // tracking the position here is the honest side of that trade. MySQL has
        // no such setting and fills every event in.
        let mut current_pos = start_pos;
        // Every version this stream emits carries the generation, and no
        // position does: a version without it would be one from the previous
        // server's numbering, which the target silently refuses, while a
        // position only ever compares within this server's binlog history.
        let version_base = self.cfg.version_base;
        let version_at = |file: &str, pos: u32| catalog::version(version_base, file, pos);

        // Which command to ask with is the server's decision, not ours: MySQL
        // takes the set in a dump command of its own, MariaDB has no such
        // command and switches on a session variable instead.
        let support = catalog::gtid_support(&mut admin).await?;
        // Verify stream and admin reached the same server before starting the
        // dump: during a failover a proxy or DNS entry can split them, which
        // would read back from the wrong server.
        let admin_id = catalog::server_identity(&mut admin, support.mariadb).await?;
        let stream_id = catalog::server_identity(&mut conn, support.mariadb).await?;
        catalog::verify_same_server(&stream_id, &admin_id)?;
        // Clear the query timeout on the dump socket before streaming: a quiet
        // binlog waits on heartbeats rather than query deadlines.
        conn.clear_query_timeout();
        // Configure autocommit READ COMMITTED with a short lock-wait timeout
        // so locking-read visibility probes stay responsive to shutdown and
        // never hang indefinitely on a single round trip.
        crate::visibility::configure_lock_read_session(&mut admin).await?;
        let tracking = self.cfg.gtid.is_some();
        // What actually decided where the stream starts, which is what the log
        // has to say — a coordinate printed for a stream the GTID position
        // governed would send the next reader looking in the wrong place.
        let mut resumed_by = format!("{current_file}@{start_pos}");
        if support.mariadb && tracking {
            let resume = match &self.cfg.gtid_resume {
                // rendered from the parsed position, never the stored text
                Some(crate::gtid::GtidPosition::MariaDb(pos)) => Some(pos.to_text()),
                _ => None,
            };
            conn.set_maria_gtid_state(resume.as_deref()).await?;
            if let Some(pos) = &resume {
                resumed_by = format!("gtid {pos}");
            }
        }
        let by_gtid = match (&self.cfg.gtid_resume, support.mariadb, tracking) {
            (Some(crate::gtid::GtidPosition::MySql(set)), false, true) => set.encode(),
            _ => None,
        };
        let mut awaiting_initial_rotate =
            by_gtid.is_some() || (support.mariadb && tracking && self.cfg.gtid_resume.is_some());
        match by_gtid {
            Some(sids) => {
                if let Some(position) = &self.cfg.gtid_resume {
                    resumed_by = format!("gtid {}", position.to_text());
                }
                conn.send_binlog_dump_gtid(&sids).await?;
            }
            // The ordinary command, which MariaDB also uses in GTID mode: the
            // coordinate goes over but the server ignores it once
            // `@slave_connect_state` is set, exactly as its own replica does.
            None => conn.send_binlog_dump(&current_file, start_pos).await?,
        }
        tracing::info!(target: "pg2osync::source", "binlog dump from {resumed_by}");

        let mut signalled_connected = false;
        let mut registered: HashMap<u64, RegisteredTable> = HashMap::new();
        let mut pending = pg2osync_core::children::Pending::default();
        let mut current_gtid: Option<crate::visibility::TxGtid> = None;
        let mut lock_probe: Option<crate::visibility::RowLockProbe> = None;
        let mut tx_visible = false;
        let mut visible = crate::position::Visible::default();
        let mut xa_active = false;
        let mut tx_touched_table: Option<String> = None;
        let mut txn_open = false;
        let mut checksum_len: usize = 4;

        loop {
            if *shutdown.borrow() {
                tracing::info!(target: "pg2osync::source", "shutdown requested");
                return Ok(());
            }
            let pkt = tokio::select! {
                pkt = tokio::time::timeout(BINLOG_SILENCE, conn.read_packet()) => pkt
                    .unwrap_or_else(|_| {
                        tracing::warn!(target: "pg2osync::source",
                            "nothing from the source on the binlog connection for {}s: taking \
                             it for gone and connecting again", BINLOG_SILENCE.as_secs());
                        Err(MySqlError::connect(
                            "the binlog connection went silent",
                            std::io::Error::from(std::io::ErrorKind::TimedOut),
                        ))
                    })
                    .connect_ctx(|| "binlog stream failed".into())?,
                _ = wait_shutdown(&shutdown) => return Ok(()),
            };
            let Some((h, body)) = signal_on_first_binlog_packet(
                &pkt,
                checksum_len,
                &mut signalled_connected,
                self.cfg.on_connected.as_ref(),
            )?
            else {
                continue;
            };
            let ev = &pkt[1..];
            let end_pos = match h.event_type {
                // Reports where the stream is without being part of it, and is
                // not in the file at all — so its size must never be counted.
                binlog::T_HEARTBEAT => current_pos.max(h.log_pos),
                // Sent at the head of every dump, describing a file we may have
                // resumed into the middle of: its offset is near that file's
                // start and says nothing about where we are.
                binlog::T_FORMAT_DESCRIPTION | binlog::T_ROTATE => current_pos,
                // Inside a MariaDB transaction group, where nothing states a
                // position. A stated one is authoritative wherever it appears:
                // taking it back is what keeps a counted group from drifting
                // past its own end.
                _ if h.log_pos == 0 => current_pos.saturating_add(h.event_size),
                _ => h.log_pos,
            };
            current_pos = end_pos;

            match h.event_type {
                binlog::T_FORMAT_DESCRIPTION => {
                    // the FDE carries the checksum algorithm in its own last
                    // five bytes, so it has to be read before any stripping:
                    // handing it the stripped body reads a padding byte
                    // instead and settles on a length that then mangles the
                    // tail of every later event
                    let (_, clen) = binlog::parse_fde(&ev[binlog::HEADER_LEN..]);
                    checksum_len = clen;
                }
                binlog::T_ROTATE => {
                    // The server opens every dump with a rotate naming the file
                    // being resumed, which has moved nothing on coordinate
                    // resumes. On a GTID resume after failover the replica may
                    // reuse the same filename at a lower offset, so take the
                    // opening rotate's coordinate once.
                    if let Some(rot) = binlog::parse_rotate(body)
                        && should_apply_rotate(
                            &rot.next_file,
                            &current_file,
                            awaiting_initial_rotate,
                        )
                    {
                        tracing::info!(target: "pg2osync::source",
                            "binlog rotated to {}", rot.next_file);
                        current_file = rot.next_file;
                        current_pos = rot.position as u32;
                        awaiting_initial_rotate = false;
                        // table ids are only valid within one binlog file
                        registered.clear();
                    }
                }
                binlog::T_QUERY => {
                    if let Some(q) = binlog::parse_query(body) {
                        match binlog::query_kind(&q.sql) {
                            Some(binlog::QueryKind::Begin) => {
                                // Keep current_gtid: GTID precedes BEGIN in the group.
                                if !txn_open {
                                    txn_open = true;
                                    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                                        position: catalog::position(&current_file, end_pos),
                                    }))
                                    .await
                                    .map_err(|_| MySqlError::ChannelClosed)?;
                                }
                                lock_probe = None;
                                tx_visible = false;
                                xa_active = false;
                                tx_touched_table = None;
                                continue;
                            }
                            Some(binlog::QueryKind::Commit) => {
                                if flush_visible_pending(
                                    &self.cfg,
                                    &mut pending,
                                    &mut admin,
                                    support.mariadb,
                                    &tx,
                                    Some(version_at(&current_file, end_pos)),
                                    current_gtid.as_ref(),
                                    lock_probe.as_ref(),
                                    &mut tx_visible,
                                    &shutdown,
                                    self.cfg.waiting_for_commit.as_deref(),
                                )
                                .await?
                                    == crate::visibility::WaitResult::Shutdown
                                {
                                    return Ok(());
                                }
                                current_gtid = None;
                                lock_probe = None;
                                tx_visible = false;
                                xa_active = false;
                                tx_touched_table = None;
                                txn_open = false;
                                tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                                    position: Some(catalog::position(&current_file, end_pos)),
                                    commit_ts_micros: i64::from(h.timestamp) * 1_000_000
                                        - 946_684_800_000_000,
                                }))
                                .await
                                .map_err(|_| MySqlError::ChannelClosed)?;
                                continue;
                            }
                            Some(binlog::QueryKind::Rollback) => {
                                pending = pg2osync_core::children::Pending::default();
                                current_gtid = None;
                                lock_probe = None;
                                tx_visible = false;
                                xa_active = false;
                                tx_touched_table = None;
                                txn_open = false;
                                tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                                    position: Some(catalog::position(&current_file, end_pos)),
                                    commit_ts_micros: i64::from(h.timestamp) * 1_000_000
                                        - 946_684_800_000_000,
                                }))
                                .await
                                .map_err(|_| MySqlError::ChannelClosed)?;
                                continue;
                            }
                            Some(binlog::QueryKind::XaStart) => {
                                xa_active = true;
                                tx_touched_table = None;
                                continue;
                            }
                            Some(binlog::QueryKind::XaEnd) => {
                                if let Some(tbl) = &tx_touched_table {
                                    return Err(xa_unsupported_error(tbl));
                                }
                                continue;
                            }
                            Some(binlog::QueryKind::XaPrepare) => {
                                if let Some(tbl) = &tx_touched_table {
                                    return Err(xa_unsupported_error(tbl));
                                }
                                current_gtid = None;
                                lock_probe = None;
                                tx_visible = false;
                                xa_active = false;
                                tx_touched_table = None;
                                continue;
                            }
                            Some(binlog::QueryKind::XaComplete) => {
                                current_gtid = None;
                                lock_probe = None;
                                tx_visible = false;
                                xa_active = false;
                                tx_touched_table = None;
                                continue;
                            }
                            Some(binlog::QueryKind::Ddl) => {
                                // DDL implies commit; resolve any open pending batch first.
                                if flush_visible_pending(
                                    &self.cfg,
                                    &mut pending,
                                    &mut admin,
                                    support.mariadb,
                                    &tx,
                                    Some(version_at(&current_file, end_pos)),
                                    current_gtid.as_ref(),
                                    lock_probe.as_ref(),
                                    &mut tx_visible,
                                    &shutdown,
                                    self.cfg.waiting_for_commit.as_deref(),
                                )
                                .await?
                                    == crate::visibility::WaitResult::Shutdown
                                {
                                    return Ok(());
                                }
                                current_gtid = None;
                                lock_probe = None;
                                tx_visible = false;
                                xa_active = false;
                                tx_touched_table = None;
                                if pending.is_empty() && txn_open {
                                    tx.send(ChangeEvent::Transaction(
                                        TransactionBoundary::Commit {
                                            position: Some(catalog::position(
                                                &current_file,
                                                end_pos,
                                            )),
                                            commit_ts_micros: 0,
                                        },
                                    ))
                                    .await
                                    .map_err(|_| MySqlError::ChannelClosed)?;
                                    txn_open = false;
                                }
                            }
                            None => {}
                        }
                        // TRUNCATE is logged as a statement rather than as row
                        // events, so without reading it here the target would
                        // keep every document of a table the source emptied
                        if let Some((schema, table)) = binlog::truncated_table(&q.sql, &q.database)
                        {
                            match classify_truncate(&self.cfg, &schema, &table) {
                                TruncateAction::ConfiguredParent => {
                                    tx.send(ChangeEvent::TableTruncated {
                                        schema,
                                        table,
                                        version: Some(version_at(&current_file, end_pos)),
                                    })
                                    .await
                                    .map_err(|_| MySqlError::ChannelClosed)?;
                                    continue;
                                }
                                TruncateAction::RefreshParent(parent) => {
                                    let child_key = (schema.clone(), table.clone());
                                    pending.discard_table(&child_key);
                                    tx.send(ChangeEvent::TableTruncated {
                                        schema,
                                        table,
                                        version: Some(version_at(&current_file, end_pos)),
                                    })
                                    .await
                                    .map_err(|_| MySqlError::ChannelClosed)?;
                                    // TRUNCATE is a QUERY event with no XID; wrap
                                    // the refresh in Begin/Commit so the engine
                                    // flushes it and advances the checkpoint even
                                    // when no other transaction follows.
                                    if !txn_open {
                                        tx.send(ChangeEvent::Transaction(
                                            TransactionBoundary::Begin {
                                                position: catalog::position(&current_file, end_pos),
                                            },
                                        ))
                                        .await
                                        .map_err(|_| MySqlError::ChannelClosed)?;
                                    }
                                    refresh_all_parents(
                                        &self.cfg,
                                        &parent,
                                        &mut admin,
                                        &tx,
                                        Some(version_at(&current_file, end_pos)),
                                    )
                                    .await?;
                                    tx.send(ChangeEvent::Transaction(
                                        TransactionBoundary::Commit {
                                            position: Some(catalog::position(
                                                &current_file,
                                                end_pos,
                                            )),
                                            commit_ts_micros: 0,
                                        },
                                    ))
                                    .await
                                    .map_err(|_| MySqlError::ChannelClosed)?;
                                    txn_open = false;
                                    continue;
                                }
                                TruncateAction::Ignored => {
                                    // a truncate we decline to act on is worth naming:
                                    // silence here reads exactly like a decoding fault
                                    tracing::debug!(target: "pg2osync::source",
                                        "TRUNCATE of unconfigured table {schema}.{table} ignored");
                                }
                            }
                        }
                        if let Some((schema, table)) = binlog::dropped_table(&q.sql, &q.database)
                            && self.is_configured(&schema, &table)
                        {
                            // clearing the index would be presumptuous — the
                            // table may be about to be recreated — but leaving
                            // it stale without saying so would be worse
                            tracing::warn!(target: "pg2osync::source",
                                "{schema}.{table} was dropped; its index still holds \
                                 the documents it had and will not be updated again");
                            continue;
                        }
                        // a statement that reached here changed something we
                        // did not act on; naming it is what makes an
                        // unrecognised form diagnosable instead of silent
                        tracing::debug!(target: "pg2osync::source",
                            "statement not acted on, db={:?}: {:?}",
                            q.database,
                            q.sql.chars().take(60).collect::<String>());
                        // DDL changes column layout; drop cached schemas so the
                        // next TABLE_MAP resolves fresh names from the catalog
                        let sql = q.sql.trim_start().to_uppercase();
                        if sql.starts_with("ALTER") || sql.starts_with("RENAME") {
                            tracing::info!(target: "pg2osync::source",
                                "DDL observed; invalidating schema cache");
                            schemas.invalidate_all();
                            registered.clear();
                        }
                    }
                }
                binlog::T_GTID | binlog::T_MARIA_GTID => {
                    if !txn_open {
                        txn_open = true;
                        tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                            position: catalog::position(&current_file, end_pos),
                        }))
                        .await
                        .map_err(|_| MySqlError::ChannelClosed)?;
                    }
                    // Capture MySQL's untagged GTID unconditionally so
                    // change-triggered read-backs can wait on it even when
                    // checkpoint GTID tracking is disabled. MariaDB always uses
                    // the InnoDB locking read instead of MASTER_GTID_WAIT.
                    lock_probe = None;
                    tx_visible = false;
                    tx_touched_table = None;
                    let maria_gtid = if h.event_type == binlog::T_MARIA_GTID {
                        xa_active = binlog::maria_gtid_is_xa_prepare(body);
                        current_gtid = None;
                        binlog::parse_maria_gtid(body)
                    } else {
                        xa_active = false;
                        current_gtid = binlog::parse_mysql_gtid(body)
                            .map(|(uuid, gno)| crate::visibility::TxGtid { uuid, gno });
                        None
                    };
                    if let Some(tracker) = &self.cfg.gtid {
                        // Recorded against the position of the group it opens, so a
                        // checkpoint written for an earlier position never claims
                        // this transaction. The group's own end position is not
                        // known yet; its opening one is enough, because a
                        // checkpoint at or past it means the group was written.
                        let at = catalog::position(&current_file, end_pos);
                        let mut tracker = tracker.lock().expect("not poisoned");
                        if h.event_type == binlog::T_GTID {
                            match &current_gtid {
                                Some(crate::visibility::TxGtid { uuid, gno }) => {
                                    tracker.record_mysql(&at, uuid.clone(), *gno)
                                }
                                None => tracker.mark_incomplete("a GTID event could not be read"),
                            }
                        } else {
                            match maria_gtid {
                                Some((domain, seq_no)) => {
                                    tracker.record_mariadb(&at, domain, h.server_id, seq_no)
                                }
                                None => tracker.mark_incomplete("a GTID event could not be read"),
                            }
                        }
                    }
                    // Nothing of a transaction is applied before it can be read.
                    // Without a GTID there is no cheap way to ask, on MySQL.
                    if h.event_type == binlog::T_MARIA_GTID || current_gtid.is_some() {
                        if crate::visibility::wait_until_applicable(
                            &mut admin,
                            &mut visible,
                            current_gtid.as_ref(),
                            catalog::pack_coordinate(&current_file, end_pos),
                            &shutdown,
                            self.cfg.waiting_for_commit.as_deref(),
                        )
                        .await?
                            == crate::visibility::WaitResult::Shutdown
                        {
                            return Ok(());
                        }
                        tx_visible = true;
                    }
                }
                binlog::T_ANONYMOUS_GTID => {
                    if !txn_open {
                        txn_open = true;
                        tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                            position: catalog::position(&current_file, end_pos),
                        }))
                        .await
                        .map_err(|_| MySqlError::ChannelClosed)?;
                    }
                    current_gtid = None;
                    lock_probe = None;
                    tx_visible = false;
                    xa_active = false;
                    tx_touched_table = None;
                    if let Some(tracker) = &self.cfg.gtid {
                        tracker
                            .lock()
                            .expect("not poisoned")
                            .mark_incomplete("a transaction was written with no GTID");
                    }
                }
                binlog::T_GTID_TAGGED => {
                    if !txn_open {
                        txn_open = true;
                        tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                            position: catalog::position(&current_file, end_pos),
                        }))
                        .await
                        .map_err(|_| MySqlError::ChannelClosed)?;
                    }
                    current_gtid = None;
                    lock_probe = None;
                    tx_visible = false;
                    xa_active = false;
                    tx_touched_table = None;
                    if let Some(tracker) = &self.cfg.gtid {
                        tracker.lock().expect("not poisoned").mark_incomplete(
                            "a tagged GTID arrived, which this reader cannot decode",
                        );
                    }
                }
                binlog::T_XA_PREPARE => {
                    if let Some(tbl) = &tx_touched_table {
                        return Err(xa_unsupported_error(tbl));
                    }
                    current_gtid = None;
                    lock_probe = None;
                    tx_visible = false;
                    xa_active = false;
                    tx_touched_table = None;
                }
                binlog::T_HEARTBEAT => {
                    // Never confirm a position past pending rows or an open
                    // transaction / XA group.
                    if heartbeat_can_confirm(
                        txn_open,
                        pending.is_empty(),
                        xa_active,
                        tx_touched_table.is_some(),
                    ) {
                        tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                            position: Some(catalog::position(&current_file, end_pos)),
                            commit_ts_micros: 0,
                        }))
                        .await
                        .map_err(|_| MySqlError::ChannelClosed)?;
                    }
                }
                binlog::T_XID => {
                    if flush_visible_pending(
                        &self.cfg,
                        &mut pending,
                        &mut admin,
                        support.mariadb,
                        &tx,
                        Some(version_at(&current_file, end_pos)),
                        current_gtid.as_ref(),
                        lock_probe.as_ref(),
                        &mut tx_visible,
                        &shutdown,
                        self.cfg.waiting_for_commit.as_deref(),
                    )
                    .await?
                        == crate::visibility::WaitResult::Shutdown
                    {
                        return Ok(());
                    }
                    current_gtid = None;
                    lock_probe = None;
                    tx_visible = false;
                    xa_active = false;
                    tx_touched_table = None;
                    txn_open = false;
                    // XID closes a transaction: this is the only point where a
                    // position may be acknowledged
                    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                        position: Some(catalog::position(&current_file, end_pos)),
                        commit_ts_micros: i64::from(h.timestamp) * 1_000_000 - 946_684_800_000_000,
                    }))
                    .await
                    .map_err(|_| MySqlError::ChannelClosed)?;
                }
                binlog::T_TABLE_MAP => {
                    let (tid, meta, opt) = binlog::parse_table_map(body)?;
                    if !self.is_configured(&meta.schema, &meta.name) {
                        // A registration outlives the TABLE_MAP that made it,
                        // because the rows that follow are addressed by id
                        // alone. A table that stops being configured under the
                        // running stream — a reload dropping its section —
                        // would otherwise keep being decoded through the entry
                        // it left behind, so the entry goes with it.
                        registered.remove(&tid);
                        tracing::trace!(target: "pg2osync::source",
                            "ignoring unconfigured table {}.{}", meta.schema, meta.name);
                        continue;
                    }
                    // TABLE_MAP optional metadata carries names only when the
                    // server runs binlog_row_metadata=FULL; information_schema
                    // is the portable source of truth
                    let append_only = self.cfg.is_append_only(&meta.schema, &meta.name);
                    let keyless_ok = self.cfg.keyless_ok(&meta.schema, &meta.name);
                    let mut resolved: TableSchema = schemas
                        .get(&mut admin, &meta.schema, &meta.name, keyless_ok)
                        .await?
                        .clone();
                    let mut columns = column_names(&opt, &meta, &resolved);
                    if let Some(drift) = schemas.take_drift(&meta.schema, &meta.name) {
                        report_drift(&tx, &meta.schema, &meta.name, drift).await?;
                    }
                    if columns.len() != meta.columns.len() {
                        // The cached answer predates the statement this
                        // TABLE_MAP already describes. MySQL DDL is not
                        // transactional, so by the time a row event under the
                        // new shape reaches us the statement has committed and
                        // information_schema answers with that shape — reading
                        // it again is what turns a restart into a hiccup.
                        schemas.invalidate(&meta.schema, &meta.name);
                        resolved = schemas
                            .get(&mut admin, &meta.schema, &meta.name, keyless_ok)
                            .await?
                            .clone();
                        let before = columns.len();
                        columns = column_names(&opt, &meta, &resolved);
                        let drift =
                            schemas
                                .take_drift(&meta.schema, &meta.name)
                                .unwrap_or(format!(
                                    "binlog reports {} columns, the catalog had {before}",
                                    meta.columns.len()
                                ));
                        report_drift(&tx, &meta.schema, &meta.name, drift).await?;
                    }
                    if columns.len() != meta.columns.len() {
                        // A shape a fresh catalog read still disagrees with is
                        // history, not a race: the stream is replaying from a
                        // checkpoint written before a DDL that has since
                        // committed, and no read can bring back the layout
                        // those rows were written under. Failing the attempt
                        // here wedged the pipeline — every reconnect resumed
                        // from the same checkpoint and reached the same event,
                        // so nothing after it was ever replicated again, which
                        // costs far more than the rows this skips.
                        tracing::warn!(target: "pg2osync::source",
                            "{}.{}: the binlog describes {} columns and the catalog has {}; \
                             these rows predate a DDL that has already committed and cannot \
                             be decoded, so they are skipped and the stream carries on",
                            meta.schema,
                            meta.name,
                            meta.columns.len(),
                            columns.len());
                        registered.remove(&tid);
                        continue;
                    }
                    // The row image says nothing about whether a string column
                    // holds characters or bytes, nor what an enum ordinal means.
                    // Handing the decoder the declared shape is what keeps a
                    // streamed value equal to the one the load read.
                    let mut meta = meta;
                    for (col, resolved) in meta.columns.iter_mut().zip(&resolved.columns) {
                        col.shape = Some(resolved.shape.clone());
                        col.unsigned = resolved.unsigned;
                    }
                    let shapes: Vec<crate::typemap::ValueShape> =
                        resolved.columns.iter().map(|c| c.shape.clone()).collect();
                    let is_innodb = resolved.is_innodb();
                    registered.insert(
                        tid,
                        RegisteredTable {
                            schema: meta.schema.clone(),
                            table: meta.name.clone(),
                            meta,
                            columns,
                            shapes,
                            pk_columns: resolved.pk_columns.clone(),
                            is_innodb,
                            append_only,
                        },
                    );
                }
                t if binlog::rows_kind_for_type(t).is_some() => {
                    let mut tb = [0u8; 8];
                    tb[..6].copy_from_slice(&body[..6]);
                    let table_id = u64::from_le_bytes(tb);
                    let Some(rt) = registered.get(&table_id) else {
                        continue;
                    };
                    let set = binlog::parse_rows(h.event_type, body, &rt.meta)?;
                    check_row_images(rt, &set, self.cfg.server_id)?;
                    let version = version_at(&current_file, end_pos);
                    let table = (rt.schema.clone(), rt.table.clone());
                    let qualified = format!("{}.{}", rt.schema, rt.table);
                    if xa_active {
                        return Err(xa_unsupported_error(&qualified));
                    }
                    if tx_touched_table.is_none() {
                        tx_touched_table = Some(qualified);
                    }
                    let is_parent_table = self.cfg.children.contains_key(&table)
                        || self.cfg.aggregates.contains_key(&table);
                    if current_gtid.is_none() && lock_probe.is_none() && rt.is_innodb {
                        let key_sets = if !rt.pk_columns.is_empty() {
                            vec![rt.pk_columns.clone()]
                        } else {
                            readback_lock_column_sets(&self.cfg, &table)
                        };
                        'probe: for row in &set.rows {
                            for key_cols in &key_sets {
                                if let Some(probe) = crate::visibility::RowLockProbe::build(
                                    &rt.schema,
                                    &rt.table,
                                    &rt.columns,
                                    &rt.shapes,
                                    key_cols,
                                    &set.kind,
                                    row,
                                ) {
                                    lock_probe = Some(probe);
                                    break 'probe;
                                }
                            }
                        }
                    }
                    if let Some(parent) = self.cfg.child_parents.get(&table).cloned() {
                        name_parents_of_rows(
                            self.cfg
                                .children
                                .get(&parent)
                                .map(Vec::as_slice)
                                .unwrap_or_default(),
                            self.cfg
                                .aggregates
                                .get(&parent)
                                .map(Vec::as_slice)
                                .unwrap_or_default(),
                            &parent,
                            rt,
                            &table,
                            &set.rows,
                            &mut pending,
                        )?;
                    } else if is_parent_table {
                        // a parent row: its document is here, only the arrays are
                        // missing, so it waits for the group's read
                        for row in &set.rows {
                            let ChangeEvent::Row(change) =
                                build_change(rt, &set.kind, row, version)?
                            else {
                                continue;
                            };
                            pending.hold_parent(table.clone(), change);
                        }
                    } else {
                        for row in &set.rows {
                            let change = build_change(rt, &set.kind, row, version)?;
                            tx.send(change)
                                .await
                                .map_err(|_| MySqlError::ChannelClosed)?;
                        }
                    }
                    // Bound pending memory on huge transactions: the server only
                    // writes a transaction to the binlog at its commit, so wait
                    // for InnoDB visibility before flushing mid-group. Position
                    // is still confirmed only when the transaction ends.
                    if pending.len() >= PENDING_FLUSH_ROWS
                        && flush_visible_pending(
                            &self.cfg,
                            &mut pending,
                            &mut admin,
                            support.mariadb,
                            &tx,
                            Some(version),
                            current_gtid.as_ref(),
                            lock_probe.as_ref(),
                            &mut tx_visible,
                            &shutdown,
                            self.cfg.waiting_for_commit.as_deref(),
                        )
                        .await?
                            == crate::visibility::WaitResult::Shutdown
                    {
                        return Ok(());
                    }
                }
                binlog::T_PARTIAL_UPDATE_ROWS => {
                    // the setting that produces these is refused at startup, so
                    // reaching one means it was turned on underneath us
                    return Err(MySqlError::Config(
                        "the server sent a partial JSON update, which is not decoded here; \
                         set binlog_row_value_options to the empty string"
                            .into(),
                    ));
                }
                _ => {}
            }
        }
    }

    fn is_configured(&self, schema: &str, table: &str) -> bool {
        self.cfg.tables.contains(schema, table)
    }
}

/// How many held rows and parent keys resolve in one go.
///
/// Bounds what one transaction can hold before it is resolved in pieces. Rows of
/// tables with no children never reach this: they are their own document and go
/// straight out.
const PENDING_FLUSH_ROWS: usize = 5_000;

fn xa_unsupported_error(table: &str) -> MySqlError {
    MySqlError::Config(format!(
        "XA transaction touched configured table {table}; XA transactions are not supported \
         because MySQL and MariaDB write rows to the binlog at XA PREPARE while the transaction \
         may still be rolled back"
    ))
}

/// Candidate column sets used to lock-read a keyless InnoDB read-back table
/// (child, second-level child, `through` junction, or aggregate source).
fn readback_lock_column_sets(
    cfg: &MySqlSourceConfig,
    table: &(String, String),
) -> Vec<Vec<String>> {
    fn collect_child(
        spec: &pg2osync_core::children::ChildSpec,
        target: &(String, String),
        out: &mut Vec<Vec<String>>,
    ) {
        if spec.schema == target.0 && spec.table == target.1 {
            out.push(vec![spec.foreign_key.clone()]);
        }
        if let Some(through) = &spec.through
            && through.schema == target.0
            && through.table == target.1
        {
            out.push(vec![spec.foreign_key.clone()]);
            out.push(vec![through.through_key.clone()]);
        }
        for grand in &spec.children {
            collect_child(grand, target, out);
        }
    }

    let mut out = Vec::new();
    for specs in cfg.children.values() {
        for spec in specs {
            collect_child(spec, table, &mut out);
        }
    }
    for aggs in cfg.aggregates.values() {
        for agg in aggs {
            if agg.schema == table.0 && agg.table == table.1 {
                out.push(vec![agg.foreign_key.clone()]);
            }
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn flush_visible_pending(
    cfg: &MySqlSourceConfig,
    pending: &mut pg2osync_core::children::Pending,
    admin: &mut MySqlConnection,
    mariadb: bool,
    tx: &pg2osync_core::EventSender,
    version: Option<u64>,
    current_gtid: Option<&crate::visibility::TxGtid>,
    lock_probe: Option<&crate::visibility::RowLockProbe>,
    tx_visible: &mut bool,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_for_commit: Option<&std::sync::atomic::AtomicU64>,
) -> Result<crate::visibility::WaitResult> {
    if pending.is_empty() {
        return Ok(crate::visibility::WaitResult::Visible);
    }
    if !*tx_visible {
        if crate::visibility::wait_for_tx_visible(
            admin,
            mariadb,
            current_gtid,
            lock_probe,
            shutdown,
            waiting_for_commit,
        )
        .await?
            == crate::visibility::WaitResult::Shutdown
        {
            return Ok(crate::visibility::WaitResult::Shutdown);
        }
        *tx_visible = true;
    }
    flush_pending(cfg, pending, admin, tx, version).await?;
    Ok(crate::visibility::WaitResult::Visible)
}

/// The column names a row image is to be read with: the binlog's own where the
/// server runs `binlog_row_metadata = FULL`, and `information_schema`'s
/// otherwise, which is the portable answer.
fn column_names(
    opt: &binlog::OptionalMeta,
    meta: &binlog::TableMeta,
    resolved: &TableSchema,
) -> Vec<String> {
    if opt.column_names.len() == meta.columns.len() {
        opt.column_names.clone()
    } else {
        resolved.column_names()
    }
}

/// Say a table changed shape, in the log and as an event the engine counts.
///
/// The log line names what changed for whoever is reading it; the event is
/// what makes the drift alertable, since the change is never applied and the
/// index keeps the shape it had.
async fn report_drift(
    tx: &pg2osync_core::EventSender,
    schema: &str,
    table: &str,
    detail: String,
) -> Result<()> {
    tracing::warn!(target: "pg2osync::source",
        "{schema}.{table} changed shape: {detail}. Documents already in the index \
         keep the old shape until it is rebuilt");
    tx.send(ChangeEvent::SchemaDrift {
        schema: schema.to_string(),
        table: table.to_string(),
        detail,
    })
    .await
    .map_err(|_| MySqlError::ChannelClosed)
}

/// Note what a group of rows of a watched, non-document table names.
///
/// A child row is not a document: it names a parent to re-read. Naming it
/// rather than emitting it is what lets a thousand children of one parent cost
/// one query and one document.
fn name_parents_of_rows(
    specs: &[pg2osync_core::children::ChildSpec],
    aggregates: &[pg2osync_core::aggregate::AggregateSpec],
    parent: &(String, String),
    rt: &RegisteredTable,
    table: &(String, String),
    rows: &[binlog::RowsRow],
    pending: &mut pg2osync_core::children::Pending,
) -> Result<()> {
    use pg2osync_core::children::Route;
    match pg2osync_core::children::route(specs, &table.0, &table.1) {
        Some(Route::Child(spec)) => {
            // Which half of a many-to-many relation this row is: the junction
            // carries the parent's key, the child only its own, and the
            // junction is asked for the rest at commit.
            let through = spec
                .through
                .as_ref()
                .filter(|_| spec.schema == table.0 && spec.table == table.1);
            for row in rows {
                match through {
                    Some(through) => {
                        let key = row_column(rt, table, row, &through.child_key)?;
                        pending.name_by_child(parent.clone(), &spec.field, key)
                    }
                    None => {
                        for key in parent_keys(rt, table, row, &spec.foreign_key)? {
                            pending.name_parent(parent.clone(), key);
                        }
                    }
                }
            }
        }
        // A second-level row names the intermediate rows it sits in, by its
        // own foreign key and from both images: one moved between two of them
        // has left one element as surely as it joined another, and the two may
        // be in different documents. The intermediate table is asked for
        // their roots at commit.
        Some(Route::Grandchild { parent: via, spec }) => {
            for row in rows {
                for key in parent_keys(rt, table, row, &spec.foreign_key)? {
                    pending.name_by_child(parent.clone(), &via.field, key);
                }
            }
        }
        // A row of a table an aggregate counts names the parents to count
        // again — both of them where the foreign key moved, since the parent
        // the row left is as wrong as the one it joined.
        None => {
            let spec = aggregate_spec(aggregates, table)?;
            for row in rows {
                for key in parent_keys(rt, table, row, &spec.foreign_key)? {
                    pending.name_parent(parent.clone(), key);
                }
            }
        }
    }
    Ok(())
}

/// The aggregate a streamed row counts towards.
fn aggregate_spec<'a>(
    aggregates: &'a [pg2osync_core::aggregate::AggregateSpec],
    table: &(String, String),
) -> Result<&'a pg2osync_core::aggregate::AggregateSpec> {
    aggregates
        .iter()
        .find(|s| s.reads(&table.0, &table.1))
        .ok_or_else(|| {
            MySqlError::protocol(format!(
                "child {}.{} has no matching children entry",
                table.0, table.1
            ))
        })
}

/// One column of a child row, as the value that locates what it belongs to.
///
/// `binlog_row_image = FULL` is a startup requirement, so a delete carries its
/// whole before-image and the column is always there — the case PostgreSQL
/// needs `REPLICA IDENTITY FULL` for, and warns about, cannot arise here.
fn row_column(
    rt: &RegisteredTable,
    table: &(String, String),
    row: &binlog::RowsRow,
    column: &str,
) -> Result<serde_json::Value> {
    let values = row
        .after
        .as_ref()
        .or(row.before.as_ref())
        .ok_or_else(|| MySqlError::protocol("child row carries no image"))?;
    image_column(rt, table, values, column)
}

/// Every parent a child row belongs to in one change, the current one first.
///
/// A row whose foreign key moved belongs to two, and the before-image is the
/// only place the one it left is named. `binlog_row_image = FULL` puts every
/// column in every image, so a NULL here is the value the row holds: a row with
/// no parent on that side, which names nobody rather than halting the stream.
fn parent_keys(
    rt: &RegisteredTable,
    table: &(String, String),
    row: &binlog::RowsRow,
    column: &str,
) -> Result<Vec<serde_json::Value>> {
    let idx = column_position(rt, table, column)?;
    if row.after.is_none() && row.before.is_none() {
        return Err(MySqlError::protocol("child row carries no image"));
    }
    let mut keys: Vec<serde_json::Value> = Vec::new();
    for image in [&row.after, &row.before].into_iter().flatten() {
        if let Some(Some(key)) = image.get(idx)
            && !keys.contains(key)
        {
            keys.push(key.clone());
        }
    }
    Ok(keys)
}

fn column_position(rt: &RegisteredTable, table: &(String, String), column: &str) -> Result<usize> {
    rt.columns.iter().position(|c| c == column).ok_or_else(|| {
        MySqlError::protocol(format!(
            "column {column} missing on {}.{}",
            table.0, table.1
        ))
    })
}

/// The same column read out of one named image, where a NULL is an error: the
/// image it is asked of is the one that has to say where the row belongs.
fn image_column(
    rt: &RegisteredTable,
    table: &(String, String),
    values: &[Option<serde_json::Value>],
    column: &str,
) -> Result<serde_json::Value> {
    let idx = column_position(rt, table, column)?;
    values.get(idx).and_then(|v| v.clone()).ok_or_else(|| {
        MySqlError::protocol(format!(
            "child row of {}.{} carries no {column}; cannot locate its parent",
            table.0, table.1
        ))
    })
}

/// Turn the group's child keys into the parents they belong to, before
/// anything else is resolved.
///
/// One `SELECT DISTINCT` per collection, whatever the transaction touched:
/// against the junction for a many-to-many child's own rows, against the
/// intermediate table for second-level rows. The answer merges into the
/// parents the group already names — so a parent named from two directions is
/// still read once and its collections aggregated once.
async fn resolve_through(
    cfg: &MySqlSourceConfig,
    pending: &mut pg2osync_core::children::Pending,
    conn: &mut MySqlConnection,
) -> Result<()> {
    for ((table, field), child_keys) in pending.take_by_child() {
        let Some(spec) = cfg
            .children
            .get(&table)
            .and_then(|specs| specs.iter().find(|s| s.field == field))
            .cloned()
        else {
            continue;
        };
        for key in crate::children::parents_of_children(&spec, conn, &child_keys).await? {
            pending.name_parent(table.clone(), key);
        }
    }
    Ok(())
}

/// Resolve everything held and emit it.
///
/// One query per child collection and one per parent table, for the whole group,
/// rather than two per changed row.
async fn flush_pending(
    cfg: &MySqlSourceConfig,
    pending: &mut pg2osync_core::children::Pending,
    conn: &mut MySqlConnection,
    tx: &pg2osync_core::EventSender,
    version: Option<u64>,
) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    resolve_through(cfg, pending, conn).await?;
    for table in pending.tables() {
        let (mut emitted, named) = pending.take(&table);
        let specs = cfg.children.get(&table).cloned().unwrap_or_default();
        let missing = pg2osync_core::children::keys_needing_refetch(&emitted, named);
        if !missing.is_empty() {
            let found =
                crate::children::refetch_parents(conn, &table.0, &table.1, &missing).await?;
            for key in missing {
                // a parent that no longer exists emits nothing: the delete of the
                // parent itself is what removes the document
                if let Some(doc) = found.get(&pg2osync_core::children::key_lookup(&key)) {
                    emitted.push(RowChange {
                        schema: table.0.clone(),
                        table: table.1.clone(),
                        kind: RowKind::Insert {
                            pk: key,
                            doc: doc.clone(),
                        },
                        version: None,
                    });
                }
            }
        }
        for spec in &specs {
            let keys: Vec<serde_json::Value> = emitted.iter().map(|r| r.pk().clone()).collect();
            let by_key = crate::children::fetch_many(spec, conn, &keys).await?;
            let mut cut = 0usize;
            let mut duplicates = pg2osync_core::children::Duplicates::default();
            for change in emitted.iter_mut() {
                let key = change.pk().clone();
                let Some(doc) = change.doc_mut() else {
                    continue;
                };
                let (arr, total) = match by_key.get(&pg2osync_core::children::key_lookup(&key)) {
                    Some((arr, total)) => (arr.clone(), *total),
                    None => (serde_json::Value::Array(Vec::new()), 0),
                };
                let applied = pg2osync_core::children::apply_collection(doc, spec, arr, total);
                if applied.truncated {
                    cut += 1;
                }
                duplicates.record(spec, &key, applied.matched);
            }
            if let Some(message) = duplicates.message(spec) {
                tracing::warn!(target: "pg2osync::source", "{message}");
            }
            if cut > 0 {
                tracing::warn!(target: "pg2osync::source",
                    "{cut} document(s) embed only max_rows of {}, and say so in {} and {}",
                    spec.qualified(), spec.truncated_field(), spec.total_field());
            }
            let mut collections: Vec<&mut serde_json::Value> = emitted
                .iter_mut()
                .filter_map(|change| change.doc_mut())
                .filter_map(|doc| doc.get_mut(&spec.field))
                .collect();
            crate::children::attach_second_level(spec, conn, &mut collections).await?;
        }
        let aggregates = cfg.aggregates.get(&table).cloned().unwrap_or_default();
        crate::aggregate::attach_aggregates(conn, &aggregates, &mut emitted).await?;
        for mut change in emitted {
            change.version = version;
            tx.send(ChangeEvent::Row(change))
                .await
                .map_err(|_| MySqlError::ChannelClosed)?;
        }
    }
    pending.clear_seen();
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TruncateAction {
    ConfiguredParent,
    RefreshParent((String, String)),
    Ignored,
}

fn classify_truncate(cfg: &MySqlSourceConfig, schema: &str, table: &str) -> TruncateAction {
    let key = (schema.to_string(), table.to_string());
    // Child, junction and aggregate tables are also listed in `tables` so the
    // stream admits them; check `child_parents` first so their TRUNCATE
    // refreshes the parent instead of being dropped as an unmapped table.
    if let Some(parent) = cfg.child_parents.get(&key) {
        return TruncateAction::RefreshParent(parent.clone());
    }
    if cfg.tables.snapshot().tables.contains(&key) {
        return TruncateAction::ConfiguredParent;
    }
    TruncateAction::Ignored
}

/// Re-read every row of a parent table after one of its child, junction or
/// aggregate tables was truncated, so embedded arrays and counts drop stale rows.
async fn refresh_all_parents(
    cfg: &MySqlSourceConfig,
    table: &(String, String),
    conn: &mut MySqlConnection,
    tx: &pg2osync_core::EventSender,
    version: Option<u64>,
) -> Result<()> {
    let specs = cfg.children.get(table).cloned().unwrap_or_default();
    let aggregates = cfg.aggregates.get(table).cloned().unwrap_or_default();
    if specs.is_empty() && aggregates.is_empty() {
        return Ok(());
    }
    let resolved = catalog::table_schema(conn, &table.0, &table.1, false).await?;
    if resolved.pk_columns.is_empty() {
        return Err(MySqlError::Config(format!(
            "cannot refresh {}.{} after child TRUNCATE: table has no primary key",
            table.0, table.1
        )));
    }
    tracing::warn!(target: "pg2osync::source",
        "child table of {}.{} was truncated; refreshing parent documents in chunks of {}",
        table.0, table.1, PENDING_FLUSH_ROWS);

    let select_cols = resolved
        .columns
        .iter()
        .map(|c| catalog::quote_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let quoted_pks: Vec<String> = resolved
        .pk_columns
        .iter()
        .map(|c| catalog::quote_ident(c))
        .collect();
    let order_by = quoted_pks.join(", ");
    let mut cursor: Option<Vec<String>> = None;

    loop {
        let where_clause = match &cursor {
            Some(vals) => format!(" WHERE {}", crate::load::after_predicate(&quoted_pks, vals)),
            None => String::new(),
        };
        let sql = format!(
            "SELECT {select_cols} FROM {}.{}{where_clause} \
             ORDER BY {order_by} LIMIT {PENDING_FLUSH_ROWS}",
            catalog::quote_ident(&table.0),
            catalog::quote_ident(&table.1),
        );
        let mut rows = conn
            .text_query(&sql)
            .await
            .catalog_ctx(|| format!("parent refresh failed for {}.{}", table.0, table.1))?;
        let mut emitted: Vec<RowChange> = Vec::new();
        let mut last_cursor: Option<Vec<String>> = None;
        while let Some(row) = rows.next().await? {
            last_cursor = crate::load::key_literals(&resolved, &row);
            let (doc, pk) = catalog::build_document(&resolved, &row);
            emitted.push(RowChange {
                schema: table.0.clone(),
                table: table.1.clone(),
                kind: RowKind::Insert { pk, doc },
                version,
            });
        }
        if emitted.is_empty() {
            break;
        }
        let fetched_len = emitted.len();
        for spec in &specs {
            let keys: Vec<Value> = emitted.iter().map(|r| r.pk().clone()).collect();
            let by_key = crate::children::fetch_many(spec, conn, &keys).await?;
            let mut cut = 0usize;
            let mut duplicates = pg2osync_core::children::Duplicates::default();
            for change in emitted.iter_mut() {
                let key = change.pk().clone();
                let Some(doc) = change.doc_mut() else {
                    continue;
                };
                let (arr, total) = match by_key.get(&pg2osync_core::children::key_lookup(&key)) {
                    Some((arr, total)) => (arr.clone(), *total),
                    None => (Value::Array(Vec::new()), 0),
                };
                let applied = pg2osync_core::children::apply_collection(doc, spec, arr, total);
                if applied.truncated {
                    cut += 1;
                }
                duplicates.record(spec, &key, applied.matched);
            }
            if let Some(message) = duplicates.message(spec) {
                tracing::warn!(target: "pg2osync::source", "{message}");
            }
            if cut > 0 {
                tracing::warn!(target: "pg2osync::source",
                    "{cut} document(s) embed only max_rows of {}, and say so in {} and {}",
                    spec.qualified(), spec.truncated_field(), spec.total_field());
            }
            let mut collections: Vec<&mut Value> = emitted
                .iter_mut()
                .filter_map(|change| change.doc_mut())
                .filter_map(|doc| doc.get_mut(&spec.field))
                .collect();
            crate::children::attach_second_level(spec, conn, &mut collections).await?;
        }
        crate::aggregate::attach_aggregates(conn, &aggregates, &mut emitted).await?;
        for change in emitted {
            tx.send(ChangeEvent::Row(change))
                .await
                .map_err(|_| MySqlError::ChannelClosed)?;
        }
        if fetched_len < PENDING_FLUSH_ROWS || last_cursor.is_none() {
            break;
        }
        // Flush intermediate pages without advancing the checkpoint so large
        // parent tables stay bounded in memory.
        tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
            position: None,
            commit_ts_micros: 0,
        }))
        .await
        .map_err(|_| MySqlError::ChannelClosed)?;
        cursor = last_cursor;
    }
    Ok(())
}

/// The event between its 19-byte header and the checksum the server appends.
///
/// Validate one binlog dump packet (OK marker, header, event size, and body
/// past the checksum) before signalling `on_connected` on the first valid
/// event. Writing COM_BINLOG_DUMP alone does not prove the server accepted it:
/// ERR packets arrive afterwards, and a malformed header is not a live stream.
fn signal_on_first_binlog_packet<'a>(
    pkt: &'a [u8],
    checksum_len: usize,
    signalled: &mut bool,
    on_connected: Option<&tokio::sync::watch::Sender<bool>>,
) -> Result<Option<(binlog::EventHeader, &'a [u8])>> {
    if pkt.first() == Some(&0xFF) {
        return Err(MySqlError::protocol(format!(
            "server error: {}",
            String::from_utf8_lossy(pkt.get(9..).unwrap_or(&[]))
        )));
    }
    if pkt.first() != Some(&0x00) {
        return Ok(None);
    }
    let Some(ev) = pkt.get(1..) else {
        return Ok(None);
    };
    let Some(header) = binlog::parse_header(ev) else {
        return Ok(None);
    };
    let size = header.event_size as usize;
    if size < binlog::HEADER_LEN || ev.len() < size {
        return Err(MySqlError::protocol(format!(
            "binlog event type {} declares event_size {size}, but packet has {} bytes",
            header.event_type,
            ev.len()
        )));
    }
    let body = event_body(ev, header.event_type, checksum_len)?;
    if !*signalled {
        *signalled = true;
        if let Some(tx) = on_connected {
            let _ = tx.send(true);
        }
    }
    Ok(Some((header, body)))
}

/// The header alone says nothing about the checksum, so an event can parse a
/// header and still be too short to hold one; slicing it blindly would panic
/// where a corrupt or truncated stream should surface as an error.
fn event_body(ev: &[u8], event_type: u8, checksum_len: usize) -> Result<&[u8]> {
    ev.get(binlog::HEADER_LEN..ev.len().saturating_sub(checksum_len))
        .ok_or_else(|| {
            MySqlError::protocol(format!(
                "binlog event type {event_type} is {} bytes, too short for its header and \
                 {checksum_len}-byte checksum",
                ev.len()
            ))
        })
}

async fn wait_shutdown(shutdown: &tokio::sync::watch::Receiver<bool>) {
    let mut rx = shutdown.clone();
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// `binlog_row_image` is a session's own setting and is only checked at a
/// start. A row written under anything but FULL lacks columns: the document
/// would be replaced without them, and the one an old key or id names could not
/// be told.
fn check_row_images(rt: &RegisteredTable, set: &binlog::RowsRowSet, server_id: u32) -> Result<()> {
    let partial = set.rows.iter().any(|row| {
        [row.before.as_ref(), row.after.as_ref()]
            .into_iter()
            .flatten()
            .any(|image| image.iter().any(Option::is_none))
    });
    if !partial {
        return Ok(());
    }
    Err(MySqlError::Config(format!(
        "{}.{}: a change was logged without some of its columns, so binlog_row_image is not \
         FULL for the session that wrote it. Run: SET GLOBAL binlog_row_image = FULL, set it in \
         my.cnf, and reconnect the writers. The binlog keeps the change as it was logged and it \
         cannot be applied: delete the checkpoint document \
         .pg2osync_meta/_doc/mysql-{server_id} and start again, which loads the tables again",
        rt.schema, rt.table
    )))
}

/// Turn one decoded binlog row into a change event with named columns.
///
/// On an append-only table an insert carries no key — the engine files it
/// under a hash of its content — and an update or delete is an error, because
/// without a key nothing can say which document it is.
fn build_change(
    rt: &RegisteredTable,
    kind: &RowsKind,
    row: &binlog::RowsRow,
    version: u64,
) -> Result<ChangeEvent> {
    if rt.append_only && !matches!(kind, RowsKind::Write) {
        let what = match kind {
            RowsKind::Update => "an UPDATE",
            _ => "a DELETE",
        };
        return Err(MySqlError::Config(format!(
            "{}.{}: {what} arrived on an append-only table; nothing can say which \
             document it is",
            rt.schema, rt.table
        )));
    }
    // Deletes carry only the before-image; inserts and updates carry an after-
    // image whose values are the new row state.
    let (values, key_values) = match kind {
        RowsKind::Delete => {
            let before = row
                .before
                .as_ref()
                .or(row.after.as_ref())
                .ok_or_else(|| MySqlError::protocol("delete event carries no row image"))?;
            (before, before)
        }
        _ => {
            let after = row
                .after
                .as_ref()
                .ok_or_else(|| MySqlError::protocol("row event carries no after image"))?;
            (after, after)
        }
    };

    let doc = document(&rt.columns, values);
    let pk = if rt.append_only {
        Value::Null
    } else {
        primary_key(&rt.columns, key_values, &rt.pk_columns)?
    };

    let kind = match kind {
        RowsKind::Write => RowKind::Insert {
            pk,
            doc: Value::Object(doc),
        },
        RowsKind::Update => RowKind::Update {
            pk,
            // binlog_row_image=FULL is a startup prerequisite, so the before
            // image is present and carries the key the row is moving away from
            previous_pk: row
                .before
                .as_ref()
                .and_then(|before| primary_key(&rt.columns, before, &rt.pk_columns).ok()),
            doc: Value::Object(doc),
            // binlog_row_image=FULL is a startup prerequisite, so every
            // column of the new row is present: nothing to complete
            unchanged_toast_columns: vec![],
            // and the before-image is the whole row it replaced, which is what
            // lets a derived id find the document the row used to own
            before: row
                .before
                .as_ref()
                .map(|before| Value::Object(document(&rt.columns, before))),
        },
        RowsKind::Delete => RowKind::Delete {
            pk,
            // the delete's only image *is* the before-image
            before: Some(Value::Object(document(&rt.columns, values))),
        },
    };
    Ok(ChangeEvent::Row(RowChange {
        schema: rt.schema.clone(),
        table: rt.table.clone(),
        kind,
        // The row event's own end position, which is finer than the commit's:
        // two updates of one row inside a transaction order correctly against
        // each other, and a later transaction is always higher.
        version: Some(version),
    }))
}

fn document(columns: &[String], values: &[Option<Value>]) -> Map<String, Value> {
    let mut doc = Map::new();
    for (name, value) in columns.iter().zip(values) {
        // a column absent from the row image is unknown, not null: leaving it
        // out keeps the previously indexed value intact on upsert
        if let Some(v) = value {
            doc.insert(name.clone(), v.clone());
        }
    }
    doc
}

fn primary_key(
    columns: &[String],
    values: &[Option<Value>],
    pk_columns: &[String],
) -> Result<Value> {
    let mut key = Map::new();
    for pk in pk_columns {
        let idx = columns.iter().position(|c| c == pk).ok_or_else(|| {
            MySqlError::protocol(format!("primary key column {pk} not present in binlog row"))
        })?;
        let value = values.get(idx).and_then(|v| v.clone()).ok_or_else(|| {
            MySqlError::protocol(format!("primary key column {pk} missing from row image"))
        })?;
        key.insert(pk.clone(), value);
    }
    Ok(if key.len() == 1 {
        key.into_iter().next().expect("single entry").1
    } else {
        Value::Object(key)
    })
}

/// Whether a `T_HEARTBEAT` may emit a position-advancing `Commit`.
///
/// An open transaction (`txn_open`) may already have recorded its GTID at its
/// opening event before any configured table row arrives, so confirming past
/// it would checkpoint an unwritten transaction.
fn heartbeat_can_confirm(
    txn_open: bool,
    pending_empty: bool,
    xa_active: bool,
    touched_table: bool,
) -> bool {
    !txn_open && pending_empty && !xa_active && !touched_table
}

/// Whether a `T_ROTATE` event should replace `current_file` and `current_pos`.
fn should_apply_rotate(next_file: &str, current_file: &str, awaiting_initial_rotate: bool) -> bool {
    awaiting_initial_rotate || next_file != current_file
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table() -> RegisteredTable {
        RegisteredTable {
            schema: "shop".into(),
            table: "orders".into(),
            meta: binlog::TableMeta {
                schema: "shop".into(),
                name: "orders".into(),
                columns: vec![],
            },
            columns: vec!["id".into(), "total".into()],
            shapes: vec![
                crate::typemap::ValueShape::Int,
                crate::typemap::ValueShape::Int,
            ],
            pk_columns: vec!["id".into()],
            is_innodb: true,
            append_only: false,
        }
    }

    fn kid_item() -> (RegisteredTable, (String, String)) {
        let rt = RegisteredTable {
            table: "kid_item".into(),
            columns: vec!["id".into(), "parent_id".into()],
            ..table()
        };
        (rt, ("shop".into(), "kid_item".into()))
    }

    fn moved(from: Option<i64>, to: Option<i64>) -> binlog::RowsRow {
        binlog::RowsRow {
            before: Some(vec![Some(json!(10)), from.map(|p| json!(p))]),
            after: Some(vec![Some(json!(10)), to.map(|p| json!(p))]),
        }
    }

    #[test]
    fn a_child_moved_to_another_parent_names_the_one_it_left_too() {
        let (rt, t) = kid_item();
        assert_eq!(
            parent_keys(&rt, &t, &moved(Some(1), Some(2)), "parent_id").unwrap(),
            vec![json!(2), json!(1)],
            "the parent the row left still embeds it until it is re-read"
        );
        assert_eq!(
            parent_keys(&rt, &t, &moved(Some(2), Some(2)), "parent_id").unwrap(),
            vec![json!(2)],
            "one parent is named once"
        );
    }

    /// shop.orders <- kid_item <- kid_option, where kid_option also carries
    /// a column named like the intermediate's own foreign key.
    fn options_route() -> (
        Vec<pg2osync_core::children::ChildSpec>,
        RegisteredTable,
        (String, String),
    ) {
        use pg2osync_core::children::ChildSpec;
        let mut items = ChildSpec::new("shop.kid_item", "items", "parent_id", "id").unwrap();
        items.order_by = vec!["id".into()];
        let mut options = ChildSpec::new("shop.kid_option", "options", "item_id", "id").unwrap();
        options.order_by = vec!["id".into()];
        items.children.push(options);
        let rt = RegisteredTable {
            table: "kid_option".into(),
            columns: vec!["id".into(), "parent_id".into(), "item_id".into()],
            ..table()
        };
        (vec![items], rt, ("shop".into(), "kid_option".into()))
    }

    #[test]
    fn a_second_level_row_names_the_intermediate_rows_it_moved_between() {
        let (specs, rt, t) = options_route();
        let root = ("shop".to_string(), "orders".to_string());
        let mut pending = pg2osync_core::children::Pending::default();
        let moved = binlog::RowsRow {
            before: Some(vec![Some(json!(5)), Some(json!(99)), Some(json!(10))]),
            after: Some(vec![Some(json!(5)), Some(json!(99)), Some(json!(11))]),
        };
        let deleted = binlog::RowsRow {
            before: Some(vec![Some(json!(6)), Some(json!(99)), Some(json!(12))]),
            after: None,
        };
        name_parents_of_rows(&specs, &[], &root, &rt, &t, &[moved, deleted], &mut pending)
            .expect("routed");
        assert!(
            pending.named.is_empty(),
            "a second-level row names no document, and never by the intermediate's parent_id"
        );
        let taken = pending.take_by_child();
        assert_eq!(taken.len(), 1);
        let ((table, field), keys) = &taken[0];
        assert_eq!(table, &root);
        assert_eq!(field, "items", "held under the collection it nests in");
        assert_eq!(
            keys,
            &vec![json!(11), json!(10), json!(12)],
            "both images of the move, and a delete's before-image"
        );
    }

    #[test]
    fn the_intermediate_row_still_names_its_root() {
        let (specs, _, _) = options_route();
        let (rt, t) = kid_item();
        let root = ("shop".to_string(), "orders".to_string());
        let mut pending = pg2osync_core::children::Pending::default();
        name_parents_of_rows(
            &specs,
            &[],
            &root,
            &rt,
            &t,
            &[moved(Some(1), Some(2))],
            &mut pending,
        )
        .expect("routed");
        assert_eq!(pending.named[&root], vec![json!(2), json!(1)]);
        assert!(pending.take_by_child().is_empty());
    }

    #[test]
    fn a_child_with_no_parent_names_nobody() {
        let (rt, t) = kid_item();
        let inserted = binlog::RowsRow {
            before: None,
            after: Some(vec![Some(json!(10)), None]),
        };
        assert_eq!(
            parent_keys(&rt, &t, &inserted, "parent_id").unwrap(),
            Vec::<serde_json::Value>::new()
        );
        let deleted = binlog::RowsRow {
            before: Some(vec![Some(json!(10)), None]),
            after: None,
        };
        assert_eq!(
            parent_keys(&rt, &t, &deleted, "parent_id").unwrap(),
            Vec::<serde_json::Value>::new()
        );
    }

    #[test]
    fn a_child_that_had_no_parent_names_the_one_it_joined() {
        let (rt, t) = kid_item();
        assert_eq!(
            parent_keys(&rt, &t, &moved(None, Some(2)), "parent_id").unwrap(),
            vec![json!(2)]
        );
        assert_eq!(
            parent_keys(&rt, &t, &moved(Some(1), None), "parent_id").unwrap(),
            vec![json!(1)],
            "a detached row belongs to no parent, and the one it left still embeds it"
        );
        let deleted = binlog::RowsRow {
            before: Some(vec![Some(json!(10)), Some(json!(1))]),
            after: None,
        };
        assert_eq!(
            parent_keys(&rt, &t, &deleted, "parent_id").unwrap(),
            vec![json!(1)]
        );
    }

    #[test]
    fn an_append_only_insert_carries_no_key_and_an_update_is_refused() {
        let rt = RegisteredTable {
            pk_columns: vec![],
            append_only: true,
            ..table()
        };
        let row = binlog::RowsRow {
            before: None,
            after: Some(vec![Some(json!(1)), Some(json!("5.00"))]),
        };
        let ChangeEvent::Row(change) = build_change(&rt, &RowsKind::Write, &row, 900).unwrap()
        else {
            panic!("expected a row change");
        };
        // the engine mints the id from the document, so a key here would only
        // be something for the load and the stream to disagree about
        assert_eq!(change.pk(), &Value::Null);
        let RowKind::Insert { doc, .. } = &change.kind else {
            panic!("expected an insert");
        };
        assert_eq!(doc["total"], json!("5.00"));

        let updated = binlog::RowsRow {
            before: Some(vec![Some(json!(1)), Some(json!("5.00"))]),
            after: Some(vec![Some(json!(1)), Some(json!("9.00"))]),
        };
        let err = build_change(&rt, &RowsKind::Update, &updated, 900)
            .expect_err("no key, so no document to replace");
        assert_eq!(
            err.to_string(),
            "shop.orders: an UPDATE arrived on an append-only table; nothing can say which \
             document it is"
        );
        let err = build_change(&rt, &RowsKind::Delete, &updated, 900)
            .expect_err("no key, so no document to remove");
        assert!(err.to_string().contains("a DELETE arrived"), "{err}");
    }

    #[test]
    fn update_uses_after_image_and_named_columns() {
        let row = binlog::RowsRow {
            before: Some(vec![Some(json!(1)), Some(json!("5.00"))]),
            after: Some(vec![Some(json!(1)), Some(json!("9.00"))]),
        };
        let ChangeEvent::Row(change) =
            build_change(&table(), &RowsKind::Update, &row, 900).unwrap()
        else {
            panic!("expected a row change");
        };
        assert_eq!(change.pk(), &json!(1));
        let RowKind::Update {
            doc,
            previous_pk,
            before,
            ..
        } = &change.kind
        else {
            panic!("expected an update");
        };
        assert_eq!(doc["total"], json!("9.00"));
        assert_eq!(previous_pk, &Some(json!(1)), "the key did not move");
        assert_eq!(
            before,
            &Some(json!({"id": 1, "total": "5.00"})),
            "binlog_row_image=FULL means the whole old row is always there"
        );
    }

    #[test]
    fn a_changed_key_reports_where_the_row_moved_from() {
        let row = binlog::RowsRow {
            before: Some(vec![Some(json!(1)), Some(json!("5.00"))]),
            after: Some(vec![Some(json!(2)), Some(json!("5.00"))]),
        };
        let ChangeEvent::Row(change) =
            build_change(&table(), &RowsKind::Update, &row, 900).unwrap()
        else {
            panic!("expected a row change");
        };
        let RowKind::Update {
            pk, previous_pk, ..
        } = &change.kind
        else {
            panic!("expected an update");
        };
        assert_eq!(pk, &json!(2), "the row lives at its new key");
        assert_eq!(previous_pk, &Some(json!(1)));
    }

    #[test]
    fn delete_takes_its_key_from_the_before_image() {
        let row = binlog::RowsRow {
            before: Some(vec![Some(json!(42)), Some(json!("1.00"))]),
            after: None,
        };
        let ChangeEvent::Row(change) =
            build_change(&table(), &RowsKind::Delete, &row, 900).unwrap()
        else {
            panic!("expected a row change");
        };
        assert!(matches!(change.kind, RowKind::Delete { .. }));
        assert_eq!(change.pk(), &json!(42));
        let RowKind::Delete { before, .. } = &change.kind else {
            unreachable!("checked above")
        };
        assert_eq!(
            before,
            &Some(json!({"id": 42, "total": "1.00"})),
            "a delete's only image is the row as it was"
        );
    }

    #[test]
    fn an_event_too_short_for_its_checksum_is_an_error_not_a_panic() {
        let header_only = [0u8; binlog::HEADER_LEN];
        let err = event_body(&header_only, binlog::T_QUERY, 4).expect_err("too short");
        assert!(err.to_string().contains("too short"), "{err}");

        let mut with_checksum = header_only.to_vec();
        with_checksum.extend_from_slice(&[1, 2, 3, 4]);
        assert!(
            event_body(&with_checksum, binlog::T_QUERY, 4)
                .expect("fits")
                .is_empty()
        );
        assert!(
            event_body(&header_only, binlog::T_QUERY, 0)
                .expect("no checksum")
                .is_empty()
        );
    }

    #[test]
    fn missing_key_column_is_an_error() {
        let row = binlog::RowsRow {
            before: None,
            after: Some(vec![None, Some(json!("1.00"))]),
        };
        assert!(build_change(&table(), &RowsKind::Write, &row, 900).is_err());
    }

    #[test]
    fn on_connected_waits_for_first_valid_binlog_packet_and_ignores_err() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let mut signalled = false;
        // Non-OK marker (EOF) keeps on_connected false.
        let mut eof_pkt = vec![0xFE];
        eof_pkt.extend_from_slice(&[0u8; binlog::HEADER_LEN + 4]);
        assert!(
            signal_on_first_binlog_packet(&eof_pkt, 4, &mut signalled, Some(&tx))
                .unwrap()
                .is_none()
        );
        assert!(!*rx.borrow());

        // Truncated/non-event packet keeps on_connected false.
        assert!(
            signal_on_first_binlog_packet(&[0x00, 0x01], 4, &mut signalled, Some(&tx))
                .unwrap()
                .is_none()
        );
        assert!(!*rx.borrow());

        // ERR packet from the server after COM_BINLOG_DUMP fails without signalling.
        let mut err_pkt = vec![0xFF, 0xD4, 0x04, b'#', b'H', b'Y', b'0', b'0', b'0'];
        err_pkt.extend_from_slice(b"Could not find first log file");
        let err = signal_on_first_binlog_packet(&err_pkt, 4, &mut signalled, Some(&tx))
            .err()
            .expect("ERR packet must fail");
        assert!(
            err.to_string().contains("Could not find first log file"),
            "{err}"
        );
        assert!(!*rx.borrow());

        // 19-byte header with event_size = 0 fails without signalling.
        let mut zero_size = vec![0x00];
        zero_size.extend_from_slice(&[0u8; binlog::HEADER_LEN]);
        zero_size[5] = binlog::T_HEARTBEAT;
        assert!(
            signal_on_first_binlog_packet(&zero_size, 4, &mut signalled, Some(&tx)).is_err(),
            "event_size=0 must be rejected"
        );
        assert!(!*rx.borrow());

        // Header declaring 23 bytes without trailing checksum bytes fails without signalling.
        let mut short_body = vec![0x00];
        short_body.extend_from_slice(&[0u8; binlog::HEADER_LEN]);
        short_body[5] = binlog::T_HEARTBEAT;
        short_body[10..14].copy_from_slice(&23u32.to_le_bytes());
        assert!(
            signal_on_first_binlog_packet(&short_body, 4, &mut signalled, Some(&tx)).is_err(),
            "truncated event body must be rejected"
        );
        assert!(!*rx.borrow());

        // Valid OK + 19-byte header (event_size=23) + 4-byte checksum flips on_connected to true.
        let mut ok_pkt = short_body;
        ok_pkt.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        let (hdr, body) = signal_on_first_binlog_packet(&ok_pkt, 4, &mut signalled, Some(&tx))
            .unwrap()
            .expect("valid heartbeat packet must be accepted");
        assert_eq!(hdr.event_type, binlog::T_HEARTBEAT);
        assert_eq!(hdr.event_size, 23);
        assert!(body.is_empty());
        assert!(*rx.borrow());
        assert!(signalled);
    }

    #[test]
    fn classify_truncate_distinguishes_parent_child_and_unconfigured() {
        let mut cfg = MySqlSourceConfig {
            host: "127.0.0.1".into(),
            port: 3306,
            user: "u".into(),
            password: "p".into(),
            server_id: 1,
            tables: pg2osync_core::tables::SharedTables::new(pg2osync_core::tables::TableSet {
                tables: vec![
                    ("shop".into(), "orders".into()),
                    ("shop".into(), "order_items".into()),
                ],
                ..Default::default()
            }),
            start_file: None,
            start_pos: 0,
            tls: pg2osync_tls::TlsSettings::default(),
            children: HashMap::new(),
            aggregates: HashMap::new(),
            child_parents: [(
                ("shop".into(), "order_items".into()),
                ("shop".into(), "orders".into()),
            )]
            .into_iter()
            .collect(),
            gtid: None,
            gtid_resume: None,
            version_base: 0,
            on_connected: None,
            waiting_for_commit: None,
        };
        assert_eq!(
            classify_truncate(&cfg, "shop", "orders"),
            TruncateAction::ConfiguredParent
        );
        assert_eq!(
            classify_truncate(&cfg, "shop", "order_items"),
            TruncateAction::RefreshParent(("shop".into(), "orders".into()))
        );
        assert_eq!(
            classify_truncate(&cfg, "shop", "other"),
            TruncateAction::Ignored
        );
        cfg.child_parents.clear();
        assert_eq!(
            classify_truncate(&cfg, "shop", "order_items"),
            TruncateAction::ConfiguredParent
        );
    }

    #[test]
    fn heartbeat_does_not_confirm_open_transaction() {
        assert!(!heartbeat_can_confirm(true, true, false, false));
        assert!(!heartbeat_can_confirm(false, false, false, false));
        assert!(!heartbeat_can_confirm(false, true, true, false));
        assert!(!heartbeat_can_confirm(false, true, false, true));
        assert!(heartbeat_can_confirm(false, true, false, false));
    }

    #[test]
    fn rotate_resets_cursor_on_initial_gtid_resume_even_with_same_filename() {
        assert!(should_apply_rotate("binlog.000001", "binlog.000001", true));
        assert!(!should_apply_rotate(
            "binlog.000001",
            "binlog.000001",
            false
        ));
        assert!(should_apply_rotate("binlog.000002", "binlog.000001", false));
    }
}
