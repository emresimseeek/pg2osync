//! Live WAL streaming into a `ChangeEvent` channel.
//!
//! Failure policy: any source error terminates this task; the engine
//! tears down and rebuilds the whole pipeline from the last checkpoint. This
//! task never reconnects on its own.

use crate::catalog;
use crate::error::{Context as _, Result, SourceError};
use crate::lsn::Lsn;
use crate::transport::{stream_position, to_core_lsn};
use crate::visibility::{Snapshot, Transactions, until_visible};
use pg2osync_core::event::ChangeEvent;
use std::collections::HashMap;

/// Everything the source needs to know; mirrors the `[source]` + `[sync]`
/// config sections already validated by the binary.
/// Which unchanged TOASTed columns a table actually needs from PostgreSQL.
///
/// Columns excluded by projection do not need a read-back unless a table-level
/// rule (filter, non-PK id/index, routing, join, or fan-out) may inspect raw
/// values.
#[derive(Debug, Clone, Default)]
pub struct ToastColumnFilter {
    pub include: Option<Vec<String>>,
    pub exclude: Vec<String>,
    pub needs_all_raw: bool,
}

impl ToastColumnFilter {
    pub fn needs(&self, col: &str) -> bool {
        if self.needs_all_raw {
            return true;
        }
        if let Some(include) = &self.include {
            return include.iter().any(|c| c == col);
        }
        !self.exclude.iter().any(|c| c == col)
    }
}

#[derive(Debug, Clone)]
pub struct WalSourceConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub slot_name: String,
    pub publication: String,
    /// The tables this stream admits and what its decoder needs to know about
    /// each of them, shared rather than owned: a reload puts a table on a
    /// running stream through this handle.
    pub tables: pg2osync_core::tables::SharedTables,
    /// Explicit WAL start position; None defers to the slot's
    /// confirmed_flush_lsn. Callers should resolve this from the catalog
    /// instead of passing zero — the zero path stalls on some servers.
    pub start_lsn: Option<Lsn>,
    /// Kept for the error message when children are configured without a SQL
    /// connection; the connection itself is the caller's.
    pub admin_url: Option<String>,
    /// Applies to the replication transport and to the child-query connection
    /// alike: one source must not be half encrypted.
    pub tls: crate::tls::TlsSettings,
    /// Child collections keyed by PARENT (schema, table).
    pub children: HashMap<(String, String), Vec<crate::children::ChildSpec>>,
    /// Aggregates over a child table, keyed by PARENT (schema, table). An
    /// aggregate's table is watched exactly as a child's is, and reaches this
    /// runner through the same reverse routing.
    pub aggregates: HashMap<(String, String), Vec<crate::aggregate::AggregateSpec>>,
    /// Reverse routing: CHILD (schema, table) -> parent (schema, table).
    pub child_parents: HashMap<(String, String), (String, String)>,
    /// Parent PK columns for refetch queries, keyed by parent (schema, table).
    pub parent_pk_columns: HashMap<(String, String), String>,
    /// Highest durably-flushed position as reported by the engine's
    /// checkpoint task. Feedback to PostgreSQL is clamped to this: acking
    /// beyond it lets PG recycle WAL for events we have not indexed yet,
    /// which loses data on crash-restart.
    pub durable: Option<tokio::sync::watch::Receiver<Option<pg2osync_core::Position>>>,
    /// `application_name` sent on the replication connection so administrators
    /// can identify the walsender in `pg_stat_activity`.
    pub application_name: Option<String>,
    /// Automatically drop and recreate an invalidated replication slot
    /// (preserving `failover = true` when set) before running a full reload
    /// and stale-document sweep.
    pub auto_recover_lost_slot: bool,
    /// Per-table projection/rule filter deciding which `UnchangedToast`
    /// columns must be read back from PostgreSQL.
    pub toast_column_filter: HashMap<(String, String), ToastColumnFilter>,
    /// Shared counter exposed as `pg2osync_toast_readbacks_total`.
    pub toast_readbacks: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    /// Shared gauge exposed as `pg2osync_waiting_for_commit`.
    pub waiting_for_commit: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    /// Replication session identity verified inside every TOAST read-back
    /// transaction against the SQL connection (database, system_identifier,
    /// timeline, and minimum commit LSN).
    pub expected_read_server: Option<crate::catalog::ExpectedReadServer>,
    /// Stored version base for the current generation; every streamed write,
    /// delete, truncate, and child update encodes its LSN through this base.
    pub version_base: pg2osync_core::stream_state::VersionBase,
    /// Signalled once the replication handshake succeeds so callers can measure
    /// healthy streaming time separately from connection or load time.
    pub on_connected: Option<tokio::sync::watch::Sender<bool>>,
}

/// A standby status is a few bytes, and what it confirms the server need not
/// keep or send again.
const STATUS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// What a stop may add while the server takes the last confirmation, well
/// inside the 30 seconds a container is given to end.
const FINISH_LIMIT: std::time::Duration = std::time::Duration::from_secs(5);
const CONFIRM_ASKED_EVERY: std::time::Duration = std::time::Duration::from_millis(20);

/// The LSN a standby status may report for a stream that has read to `wal_end`.
///
/// Fails closed: a durable position that is missing or does not decode to an
/// LSN reports `0/0`, since over-acknowledging loses data and under-acknowledging
/// only retains WAL until the next checkpoint. Only a stream nobody checkpoints
/// (`durable` is `None`) acknowledges what it read.
pub fn feedback_lsn(
    wal_end: Lsn,
    durable: Option<&tokio::sync::watch::Receiver<Option<pg2osync_core::Position>>>,
) -> Lsn {
    let Some(durable) = durable else {
        return wal_end;
    };
    let safe = durable
        .borrow()
        .as_ref()
        .and_then(Lsn::from_position)
        .unwrap_or(Lsn(0));
    wal_end.min(safe)
}

/// The replication connection as the stream loop uses it. The pipeline
/// simulator stands in for the server here; a running pipeline has
/// [`pgwire_replication::ReplicationClient`].
#[async_trait::async_trait]
pub trait ReplicationConnection: Send {
    async fn recv(
        &mut self,
    ) -> pgwire_replication::Result<Option<pgwire_replication::client::ReplicationEvent>>;

    /// Report `lsn` as flushed to the server.
    fn confirm(&mut self, lsn: pgwire_replication::Lsn);

    async fn close(&mut self);
}

#[async_trait::async_trait]
impl ReplicationConnection for pgwire_replication::ReplicationClient {
    async fn recv(
        &mut self,
    ) -> pgwire_replication::Result<Option<pgwire_replication::client::ReplicationEvent>> {
        pgwire_replication::ReplicationClient::recv(self).await
    }

    fn confirm(&mut self, lsn: pgwire_replication::Lsn) {
        self.update_applied_lsn(lsn);
    }

    async fn close(&mut self) {
        self.shutdown().await.ok();
    }
}

pub struct WalSource {
    cfg: WalSourceConfig,
    /// The furthest position this stream has read, which no confirmation may
    /// pass.
    received: Lsn,
    /// Tables seen in the stream that nothing maps, so the warning is said once
    /// rather than per row.
    unmapped: std::collections::HashSet<(String, String)>,
    /// Who is asked whether a commit is visible, when it is not the SQL
    /// connection the stream is given.
    transactions: Option<std::sync::Arc<dyn Transactions>>,
    /// How long the replication connection may say nothing.
    silence: Option<Silence>,
}

/// The limit of a silent replication connection.
#[derive(Clone, Copy, Debug)]
struct Silence {
    limit: std::time::Duration,
    /// Whether an idle server sends on its own well within the limit. It does
    /// not with `wal_sender_timeout = 0`, and is then asked about the slot.
    server_sends: bool,
}

/// The limit where the server sends nothing of its own accord.
const UNPROMPTED_SILENCE: std::time::Duration = std::time::Duration::from_secs(60);

/// What `wal_sender_timeout` of `server` means for the connection: the limit of
/// its silence and how long the client may hear nothing before it reports on its
/// own.
///
/// A walsender asks for a reply once it has heard nothing for half of its
/// timeout, so every report of the client puts its question off by that much.
/// One report that catches the server up just before the question was due leaves
/// an idle stream silent for the whole timeout, hence the limit beyond it. A
/// client that reports out of boredom would go on putting the question off, so
/// it is left to the server to ask.
fn silence_for(wal_sender_timeout: std::time::Duration) -> (Silence, Option<std::time::Duration>) {
    if wal_sender_timeout.is_zero() {
        let silence = Silence {
            limit: UNPROMPTED_SILENCE,
            server_sends: false,
        };
        return (silence, None);
    }
    let limit = (wal_sender_timeout * 3 / 2).max(std::time::Duration::from_secs(15));
    let silence = Silence {
        limit,
        server_sends: true,
    };
    (silence, Some(limit * 2))
}

/// How many held rows and parent keys resolve in one go.
///
/// Bounds what one transaction can hold before it is resolved in pieces. Rows of
/// tables with no children never reach this: they are their own document and go
/// straight out.
const PENDING_FLUSH_ROWS: usize = 5_000;

/// Messages the replication client reads ahead of the runner.
const REPLICATION_BUFFER_EVENTS: usize = 64;

/// Approximate byte ceiling for rows held in `pending`, so wide rows flush
/// before count alone allows gigabytes to accumulate in memory.
const PENDING_FLUSH_BYTES: usize = 32 * 1024 * 1024;

impl WalSource {
    pub fn new(cfg: WalSourceConfig) -> Self {
        Self {
            cfg,
            received: Lsn(0),
            unmapped: std::collections::HashSet::new(),
            transactions: None,
            silence: None,
        }
    }

    /// Give up on a connection that says nothing for `limit`; `server_sends` as
    /// an idle server with a `wal_sender_timeout` does.
    pub fn with_silence_limit(mut self, limit: std::time::Duration, server_sends: bool) -> Self {
        self.silence = Some(Silence {
            limit,
            server_sends,
        });
        self
    }

    /// Ask `server` rather than the SQL connection about visibility.
    pub fn with_transactions(mut self, server: std::sync::Arc<dyn Transactions>) -> Self {
        self.transactions = Some(server);
        self
    }

    /// The connection has said nothing for as long as it may: an error, unless
    /// the server cannot be expected to and still holds the slot.
    async fn check_silent(&self, server: Option<&dyn Transactions>) -> Result<()> {
        let Some(silence) = self.silence else {
            return Ok(());
        };
        if !silence.server_sends
            && let Some(server) = server
            && crate::visibility::answered(server.slot_in_use(&self.cfg.slot_name)).await?
        {
            return Ok(());
        }
        tracing::warn!(target: "pg2osync::source",
            "nothing from the source on the replication connection for {}s: taking it for gone \
             and connecting again",
            silence.limit.as_secs());
        Err(SourceError::connect(
            "the replication connection went silent",
            std::io::Error::from(std::io::ErrorKind::TimedOut),
        ))
    }

    /// Whether this table is one the config asked for.
    ///
    /// Children count: their rows are not documents, but they are ours to act
    /// on. Everything else in the publication is not, and cannot be — the
    /// engine has no index to write it to.
    fn is_configured(&self, schema: &str, table: &str) -> bool {
        let key = (schema.to_string(), table.to_string());
        self.cfg.children.contains_key(&key)
            || self.cfg.aggregates.contains_key(&key)
            || self.cfg.child_parents.contains_key(&key)
            || self.cfg.tables.contains(schema, table)
    }

    /// Idempotent bootstrap: wal_level check, publication aligned to config
    /// (drift is an error, never auto-applied) and slot created if missing.
    pub async fn bootstrap(&self, admin: &tokio_postgres::Client) -> Result<()> {
        self.bootstrap_checked(admin).await.map(|_| ())
    }

    /// Validate `wal_level`, publication, and idle/standby warnings without
    /// creating or replacing the replication slot.
    ///
    /// `run` calls this during startup so history-divergence checks and the
    /// 24-hour auto-recovery cap run before any invalidated slot is touched.
    pub async fn bootstrap_publication(&self, admin: &tokio_postgres::Client) -> Result<()> {
        catalog::check_wal_level(admin).await?;
        let snap = self.cfg.tables.snapshot();
        let all_append_only = self.cfg.children.is_empty()
            && self.cfg.aggregates.is_empty()
            && !snap.tables.is_empty()
            && snap.tables.iter().all(|t| snap.append_only.contains(t));
        catalog::ensure_publication_with_mode(
            admin,
            &self.cfg.publication,
            &snap.qualified(),
            all_append_only,
        )
        .await?;
        catalog::warn_about_idle_slots(admin, &self.cfg.slot_name).await;
        if let Ok(waiting) = catalog::standby_wait_walsenders(admin).await
            && !waiting.is_empty()
        {
            tracing::warn!(target: "pg2osync::catalog",
                "walsender(s) blocked in WaitForStandbyConfirmation ({waiting:?}); \
                 check synchronized_standby_slots (after promoting a standby, run: \
                 ALTER SYSTEM RESET synchronized_standby_slots; SELECT pg_reload_conf();)");
        }
        Ok(())
    }

    /// Same as [`Self::bootstrap`], returning `true` when the replication slot
    /// was created fresh or replaced because it had been invalidated.
    pub async fn bootstrap_checked(&self, admin: &tokio_postgres::Client) -> Result<bool> {
        self.bootstrap_publication(admin).await?;
        catalog::ensure_slot_with_policy(
            admin,
            &self.cfg.slot_name,
            self.cfg.auto_recover_lost_slot,
        )
        .await
    }

    /// Stream committed row changes until error or shutdown signal fires.
    ///
    /// Acking: the transport's applied-LSN is clamped to the durable
    /// checkpoint position (see `durable`), so PG can never recycle WAL for
    /// rows that were not yet indexed.
    ///
    /// Shutdown races `client.recv()` rather than waiting for it: the socket
    /// belongs to the transport's worker task and `recv` only takes frames
    /// from its channel, so cancelling the wait loses nothing — and on an idle
    /// stream the next frame is a keepalive seconds away, which is longer than
    /// `docker stop` gives a container.
    /// `admin` is an ordinary SQL connection, to see that a commit is visible
    /// and for the child re-fetch queries. The replication connection cannot
    /// run them, which is unavoidable; a third connection of our own was not,
    /// since the caller already holds one.
    ///
    /// The connection is left in `held` when this returns, whatever the reason:
    /// after a clean stop [`Self::finish`] still has a position to report on it.
    pub async fn stream(
        &mut self,
        held: &mut Option<pgwire_replication::ReplicationClient>,
        tx: pg2osync_core::EventSender,
        shutdown: tokio::sync::watch::Receiver<bool>,
        admin: Option<&tokio_postgres::Client>,
    ) -> Result<()> {
        use pgwire_replication::{ReplicationClient, ReplicationConfig};

        // without it a transaction would pass on before anyone can see it
        if admin.is_none() && self.transactions.is_none() {
            return Err(SourceError::Config(
                "streaming needs an SQL connection, to see that a commit is visible".into(),
            ));
        }
        let start_lsn = self.cfg.start_lsn.unwrap_or(Lsn(0));
        let mut repl_cfg = ReplicationConfig::new(
            &self.cfg.host,
            &self.cfg.user,
            &self.cfg.password,
            &self.cfg.database,
            &self.cfg.slot_name,
            self.cfg.publication.clone(),
        )
        .with_port(self.cfg.port)
        .with_options(crate::tls::replication_text_options(
            &self.cfg.host,
            self.cfg.port,
            &self.cfg.database,
        ))
        .with_start_lsn(pgwire_replication::Lsn(start_lsn.0))
        .with_tls(crate::tls::replication_config(&self.cfg.tls));
        // How long a confirmed position may wait before it is sent.
        repl_cfg = repl_cfg.with_status_interval(STATUS_INTERVAL);
        // Counted, not weighed, and so kept short: the queue behind it is the one
        // that holds a backlog, and that one is bounded by bytes.
        repl_cfg = repl_cfg.with_buffer_size(REPLICATION_BUFFER_EVENTS);
        if self.cfg.durable.is_some() {
            // Never report start_lsn as flushed before the engine persists it.
            let initial_ack = feedback_lsn(start_lsn, self.cfg.durable.as_ref());
            repl_cfg = repl_cfg.with_ack_lsn(pgwire_replication::Lsn(initial_ack.0));
        }
        if let Some(app) = &self.cfg.application_name
            && !app.is_empty()
        {
            repl_cfg = repl_cfg.with_application_name(app.clone());
        }
        if let Some(admin) = admin {
            let (silence, idle_report) = silence_for(wal_sender_timeout(admin).await?);
            self.silence = Some(silence);
            if let Some(every) = idle_report {
                repl_cfg.idle_wakeup_interval = every;
            }
        }
        let repl_cfg = crate::tls::address_replication(repl_cfg).await?;
        let mut client =
            crate::visibility::answered(async { Ok(ReplicationClient::connect(repl_cfg).await) })
                .await?
                .map_err(|e| {
                    if SourceError::is_pg_slot_lost_error(&e) {
                        SourceError::SlotLost(format!(
                            "replication slot {:?} was invalidated and can no longer be read: {e}",
                            self.cfg.slot_name
                        ))
                    } else {
                        SourceError::connect("replication connect failed", e)
                    }
                })?;
        // `connect()` only spawns the worker; wait until PostgreSQL accepts
        // START_REPLICATION before reporting the stream as connected so failed
        // auth or slot errors never reset the reconnect failure streak.
        let started = crate::visibility::answered(async {
            Ok(wait_for_replication_start(
                client.wait_started(),
                self.cfg.on_connected.as_ref(),
                &shutdown,
            )
            .await)
        })
        .await?
        .map_err(|e| {
            if SourceError::is_pg_slot_lost_error(&e) {
                SourceError::SlotLost(format!(
                    "replication slot {:?} was invalidated and can no longer be read: {e}",
                    self.cfg.slot_name
                ))
            } else {
                SourceError::connect("replication start failed", e)
            }
        })?;
        if !started {
            tracing::info!(target: "pg2osync::source", "shutdown requested");
            client.shutdown().await.ok();
            return Ok(());
        }

        let client = held.insert(client);
        self.stream_from(client, tx, shutdown, admin).await
    }

    /// Report the last durable position to the server and close. For a clean
    /// stop only, once the engine has ended: its last checkpoint is written
    /// after the stream stops reading, and a slot left behind it delivers the
    /// same changes again at the next start.
    ///
    /// With `admin` the slot is asked whether it took the position. Closing
    /// without that answer could lose the report on its way.
    pub async fn finish<C: ReplicationConnection>(
        &self,
        client: &mut C,
        admin: Option<&tokio_postgres::Client>,
    ) {
        let position = feedback_lsn(self.received, self.cfg.durable.as_ref());
        client.confirm(pgwire_replication::Lsn(position.0));
        if let Some(admin) = admin {
            let taken = async {
                loop {
                    let confirmed =
                        catalog::confirmed_flush_lsn(admin, &self.cfg.slot_name).await?;
                    if confirmed.is_none_or(|confirmed| confirmed >= position) {
                        return Ok::<(), SourceError>(());
                    }
                    tokio::time::sleep(CONFIRM_ASKED_EVERY).await;
                }
            };
            let failed = match tokio::time::timeout(FINISH_LIMIT, taken).await {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(e.to_string()),
                Err(_) => Some(format!("no answer within {}s", FINISH_LIMIT.as_secs())),
            };
            if let Some(why) = failed {
                tracing::warn!(target: "pg2osync::source",
                    "slot {:?} was not moved to {position} before closing ({why}); \
                     the next start reads those changes again",
                    self.cfg.slot_name);
            }
        }
        client.close().await;
    }

    /// Stream from a connection whose replication has already started.
    pub async fn stream_from<C: ReplicationConnection>(
        &mut self,
        client: &mut C,
        tx: pg2osync_core::EventSender,
        shutdown: tokio::sync::watch::Receiver<bool>,
        admin: Option<&tokio_postgres::Client>,
    ) -> Result<()> {
        use pgwire_replication::client::ReplicationEvent;

        // RELATION messages arrive after every relcache invalidation, so the
        // registry is upserted rather than built once at startup.
        let mut relations: HashMap<u32, crate::pgoutput::Relation> = HashMap::new();
        // Partitioned root tables that have emitted a leaf Relation using
        // `REPLICA IDENTITY USING INDEX` that already passed the root's
        // column-only `OldRow` check. When such a leaf updates only columns
        // outside its identity index, pgoutput omits the old tuple even when
        // the root Relation says FULL.
        let mut index_leaves_for_root: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        // Keepalives may only advance the position between transactions: doing
        // it mid-transaction would acknowledge a position the buffered rows
        // have not reached yet.
        let mut in_transaction = false;
        let mut pending = crate::children::Pending::default();
        let mut parent_toast_meta: HashMap<(String, String), Vec<(usize, ToastRowMeta)>> =
            HashMap::new();
        // Standalone rows held once an open transaction produces an unchanged
        // TOAST marker, so every `u` row in the batch resolves in one typed
        // query per table while preserving exact intra-transaction order.
        let mut toast_pending: Vec<(pg2osync_core::event::RowChange, Option<ToastRowMeta>)> =
            Vec::new();
        let mut toast_pending_bytes: usize = 0;
        let mut key_types = crate::children::ColumnTypeCache::new();
        let mut toast_cache = crate::children::ToastTableCache::new();
        // Parent tables whose child/aggregate/junction was truncated in the
        // open transaction without truncating the parent itself.
        let mut truncated_child_parents: std::collections::BTreeSet<(String, String)> =
            std::collections::BTreeSet::new();
        // The commit position and transaction ID of the open transaction.
        let mut txn_version: Option<u64> = None;
        let mut txn_xid: Option<u32> = None;
        // Only child re-fetch requires SQL up front; TOAST read-backs also
        // reuse `admin` when provided (and fail clearly if a `u` marker
        // arrives without one).
        let needs_admin = !self.cfg.children.is_empty()
            || !self.cfg.aggregates.is_empty()
            || !self.cfg.child_parents.is_empty();
        let admin_client = admin;
        let transactions = self.transactions.clone();
        let server: Option<&dyn Transactions> = transactions
            .as_deref()
            .or(admin_client.map(|client| client as &dyn Transactions));
        let mut seen = Snapshot::default();
        if needs_admin && admin_client.is_none() {
            return Err(SourceError::Config(
                "nested children are configured but no SQL connection was provided".into(),
            ));
        }
        tracing::info!(target: "pg2osync::source", "stream loop starting");
        let mut durable = self.cfg.durable.clone();

        loop {
            let ev = tokio::select! {
                biased;
                _ = wait_shutdown(&shutdown) => {
                    tracing::info!(target: "pg2osync::source", "shutdown requested");
                    return Ok(());
                }
                () = advanced(&mut durable) => {
                    // A keepalive usually comes before the checkpoint of what
                    // it followed is written, and under steady load none comes.
                    client.confirm(pgwire_replication::Lsn(
                        feedback_lsn(self.received, self.cfg.durable.as_ref()).0,
                    ));
                    continue;
                }
                () = outlasted(self.silence) => {
                    self.check_silent(server).await?;
                    continue;
                }
                received = client.recv() => match received {
                    Ok(Some(ev)) => ev,
                    Ok(None) => {
                        tracing::warn!(target: "pg2osync::source", "stream ended normally");
                        return Ok(());
                    }
                    Err(e) => {
                        return Err(if SourceError::is_pg_slot_lost_error(&e) {
                            SourceError::SlotLost(format!(
                                "replication slot {:?} was invalidated and can no longer be read: {e}",
                                self.cfg.slot_name
                            ))
                        } else {
                            SourceError::connect("replication stream failed", e)
                        });
                    }
                },
            };
            tracing::trace!(target: "pg2osync::source", "raw event");
            match ev {
                ReplicationEvent::Begin { final_lsn, xid, .. } => {
                    in_transaction = true;
                    truncated_child_parents.clear();
                    let begin_lsn = to_core_lsn(final_lsn);
                    txn_xid = (xid != 0).then_some(xid);
                    // Nothing of a transaction goes on before it is visible,
                    // so that no position confirmed for it can be read as a
                    // version that a copy made meanwhile is safe at.
                    if let Some(server) = server {
                        let visible = tokio::select! {
                            visible = until_visible(
                                server,
                                &mut seen,
                                xid,
                                &shutdown,
                                self.cfg.waiting_for_commit.as_deref(),
                            ) => visible?,
                            // nothing is read or sent while this waits, so
                            // the end of the engine has to be listened for
                            () = tx.closed() => return Err(SourceError::ChannelClosed),
                        };
                        if !visible {
                            return Ok(());
                        }
                    }
                    txn_version = Some(
                        self.cfg
                            .version_base
                            .encode(begin_lsn.0)
                            .map_err(|e| SourceError::Config(e.to_string()))?,
                    );
                    // pgoutput reports the commit position before the rows, so
                    // every document this transaction produces can be versioned
                    // by the position it becomes visible at
                    tx.send(ChangeEvent::Transaction(
                        pg2osync_core::event::TransactionBoundary::Begin {
                            position: to_core_lsn(final_lsn).to_position(),
                        },
                    ))
                    .await
                    .map_err(|_| SourceError::ChannelClosed)?;
                }
                ReplicationEvent::Commit {
                    end_lsn,
                    commit_time_micros,
                    ..
                } => {
                    if !flush_toast_pending(
                        &self.cfg,
                        &mut toast_pending,
                        &mut toast_pending_bytes,
                        admin_client,
                        &tx,
                        &mut toast_cache,
                        txn_xid,
                        &shutdown,
                    )
                    .await?
                    {
                        return Ok(());
                    }
                    // Everything held for this transaction resolves here, before
                    // the boundary that flushes the batch — one query per
                    // collection for the whole group rather than two per row.
                    if let Some(admin) = admin_client {
                        if !flush_pending(
                            &self.cfg,
                            &mut pending,
                            &mut parent_toast_meta,
                            admin,
                            &tx,
                            txn_version,
                            &mut key_types,
                            &mut toast_cache,
                            txn_xid,
                            &shutdown,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                        for parent in std::mem::take(&mut truncated_child_parents) {
                            if !refresh_all_parents(
                                &self.cfg,
                                &parent,
                                admin,
                                &tx,
                                txn_version,
                                &mut key_types,
                                &mut toast_cache,
                                txn_xid,
                                &shutdown,
                            )
                            .await?
                            {
                                return Ok(());
                            }
                        }
                    } else {
                        parent_toast_meta.clear();
                        truncated_child_parents.clear();
                    }
                    in_transaction = false;
                    txn_version = None;
                    txn_xid = None;
                    self.received = self.received.max(to_core_lsn(end_lsn));
                    // end_lsn, not the commit record's own position: this is
                    // what pg_current_wal_lsn() reports after the commit, so a
                    // caller waiting for its own write compares like with like.
                    tx.send(ChangeEvent::Transaction(
                        pg2osync_core::event::TransactionBoundary::Commit {
                            position: stream_position(end_lsn),
                            commit_ts_micros: commit_time_micros,
                        },
                    ))
                    .await
                    .map_err(|_| SourceError::ChannelClosed)?;
                }
                ReplicationEvent::XLogData { data, .. } => {
                    let msg = crate::pgoutput::parse(&data)
                        .protocol_ctx(|| "pgoutput decode failed".into())?;
                    match msg {
                        crate::pgoutput::Message::Relation(rel) => {
                            let table_key = (rel.schema.clone(), rel.name.clone());
                            if let Some(previous) = relations.get(&rel.rel_id) {
                                if previous.replica_identity != rel.replica_identity {
                                    tracing::warn!(target: "pg2osync::source",
                                        "{}.{} changed replica identity from {:?} to {:?}",
                                        rel.schema, rel.name, previous.replica_identity,
                                        rel.replica_identity);
                                }
                                if let Some(drift) = crate::pgoutput::column_drift(previous, &rel) {
                                    // documents written before this point keep the
                                    // old shape until the index is rebuilt, which
                                    // is why the index name is configuration
                                    tracing::warn!(target: "pg2osync::source",
                                        "{}.{} changed shape: {drift}. Documents already in \
                                         the index keep the old shape until it is rebuilt",
                                        rel.schema, rel.name);
                                    // A log line is not alertable; the engine
                                    // counts this one.
                                    tx.send(ChangeEvent::SchemaDrift {
                                        schema: rel.schema.clone(),
                                        table: rel.name.clone(),
                                        detail: drift,
                                    })
                                    .await
                                    .map_err(|_| SourceError::ChannelClosed)?;
                                }
                            }
                            // before any row of it: what follows would be
                            // applied without what the sections need
                            if let Some(refusal) = self
                                .cfg
                                .tables
                                .snapshot()
                                .old_rows
                                .get(&table_key)
                                .and_then(|needs| {
                                    needs.refusal(
                                        &format!("{}.{}", rel.schema, rel.name),
                                        rel.replica_identity
                                            == crate::pgoutput::ReplicaIdentity::Full,
                                        |column| {
                                            rel.columns
                                                .iter()
                                                .any(|c| c.name == column && c.in_replica_identity)
                                        },
                                    )
                                })
                            {
                                // said apart from a start's refusal: after
                                // the ALTER TABLE it is still the slot's
                                return Err(SourceError::Config(format!(
                                    "a change in the slot was logged without what it needs. \
                                     {refusal}"
                                )));
                            }
                            if self.is_configured(&rel.schema, &rel.name)
                                && !self.cfg.child_parents.contains_key(&table_key)
                            {
                                let admitted = self.cfg.tables.snapshot();
                                crate::docbuild::check_replica_identity(
                                    &rel,
                                    admitted.key_columns.get(&table_key).map(Vec::as_slice),
                                    admitted.append_only.contains(&table_key),
                                )
                                .map_err(|e| SourceError::Config(e.to_string()))?;
                            } else if !self.is_configured(&rel.schema, &rel.name)
                                && rel.replica_identity != crate::pgoutput::ReplicaIdentity::Full
                                && let Some(admin) = admin_client
                            {
                                let old_rows = self.cfg.tables.snapshot().old_rows.clone();
                                if !old_rows.is_empty() {
                                    let ancestors = match catalog::partition_ancestors(
                                        admin,
                                        &rel.schema,
                                        &rel.name,
                                    )
                                    .await
                                    {
                                        Ok(ancestors) => ancestors,
                                        Err(e) => {
                                            tracing::warn!(
                                                target: "pg2osync::source",
                                                "could not inspect partition ancestors of {}.{}: {e}; \
                                                 falling back to per-message old-row checks",
                                                rel.schema,
                                                rel.name
                                            );
                                            Vec::new()
                                        }
                                    };
                                    for anc in ancestors {
                                        if let Some(needs) = old_rows.get(&anc)
                                            && !needs.is_empty()
                                        {
                                            let leaf_name = format!("{}.{}", rel.schema, rel.name);
                                            if let Some(refusal) =
                                                needs.refusal(&leaf_name, false, |column| {
                                                    rel.columns.iter().any(|c| {
                                                        c.name == column && c.in_replica_identity
                                                    })
                                                })
                                            {
                                                return Err(SourceError::Config(format!(
                                                    "partition {leaf_name} of {}.{} has a replica \
                                                     identity that does not carry what the \
                                                     configuration needs (setting REPLICA IDENTITY \
                                                     FULL on a partitioned table does not change \
                                                     existing or future partitions). {refusal}",
                                                    anc.0, anc.1
                                                )));
                                            }
                                            if rel.replica_identity
                                                == crate::pgoutput::ReplicaIdentity::Index
                                                && needs.whole.is_empty()
                                            {
                                                index_leaves_for_root.insert(anc.clone());
                                            }
                                        }
                                    }
                                }
                            }
                            relations.insert(rel.rel_id, rel.clone());
                        }
                        crate::pgoutput::Message::Truncate(tr) => {
                            if !flush_toast_pending(
                                &self.cfg,
                                &mut toast_pending,
                                &mut toast_pending_bytes,
                                admin_client,
                                &tx,
                                &mut toast_cache,
                                txn_xid,
                                &shutdown,
                            )
                            .await?
                            {
                                return Ok(());
                            }
                            self.handle_truncate(
                                &tr.rel_ids,
                                &relations,
                                &mut pending,
                                &mut parent_toast_meta,
                                &mut truncated_child_parents,
                                &tx,
                                txn_version,
                            )
                            .await?;
                        }
                        msg @ (crate::pgoutput::Message::Insert(_)
                        | crate::pgoutput::Message::Update(_)
                        | crate::pgoutput::Message::Delete(_)) => {
                            self.check_old_row_present(&msg, &relations, &index_leaves_for_root)?;
                            match self.classify(&msg, &relations)? {
                                Classified::Row(mut change, toast_meta) => {
                                    change.version = txn_version;
                                    if toast_meta.is_some() || !toast_pending.is_empty() {
                                        toast_pending_bytes +=
                                            estimate_toast_row_bytes(&change, toast_meta.as_ref());
                                        toast_pending.push((change, toast_meta));
                                    } else {
                                        send_change(&tx, change).await?;
                                    }
                                }
                                Classified::ParentRow(table, change, toast_meta) => {
                                    let idx = pending.parents.get(&table).map_or(0, Vec::len);
                                    pending.hold_parent(table.clone(), change);
                                    if let Some(meta) = toast_meta {
                                        parent_toast_meta
                                            .entry(table)
                                            .or_default()
                                            .push((idx, meta));
                                    }
                                }
                                Classified::NamesParent { parent, keys } => {
                                    for key in keys {
                                        pending.name_parent(parent.clone(), key);
                                    }
                                }
                                Classified::NamesByChild {
                                    parent,
                                    field,
                                    child_keys,
                                } => {
                                    for key in child_keys {
                                        pending.name_by_child(parent.clone(), &field, key);
                                    }
                                }
                                Classified::Skip => {}
                            }
                            if (toast_pending.len() >= crate::children::MAX_TOAST_CHUNK_ROWS
                                || toast_pending_bytes >= PENDING_FLUSH_BYTES)
                                && !flush_toast_pending(
                                    &self.cfg,
                                    &mut toast_pending,
                                    &mut toast_pending_bytes,
                                    admin_client,
                                    &tx,
                                    &mut toast_cache,
                                    txn_xid,
                                    &shutdown,
                                )
                                .await?
                            {
                                return Ok(());
                            }
                            // A transaction large enough to matter is resolved in
                            // pieces rather than held whole: the engine already
                            // splits an oversized transaction, and holding one
                            // in memory here would be the same mistake twice.
                            if (pending.len() >= PENDING_FLUSH_ROWS
                                || pending.byte_len() >= PENDING_FLUSH_BYTES)
                                && let Some(admin) = admin_client
                                && !flush_pending(
                                    &self.cfg,
                                    &mut pending,
                                    &mut parent_toast_meta,
                                    admin,
                                    &tx,
                                    txn_version,
                                    &mut key_types,
                                    &mut toast_cache,
                                    txn_xid,
                                    &shutdown,
                                )
                                .await?
                            {
                                return Ok(());
                            }
                        }
                        _ => {}
                    }
                }
                // A logical decoding message carries no row data; its value is
                // its position. PostgreSQL skips transactions that touch no
                // published table, so on a quiet database our position can sit
                // arbitrarily far behind the server's — emitting a message is
                // how anything (the /synced endpoint, an idle pipeline) pushes
                // the stream forward without writing to a user table.
                ReplicationEvent::Message { lsn, .. } if !in_transaction => {
                    tx.send(ChangeEvent::Transaction(
                        pg2osync_core::event::TransactionBoundary::Commit {
                            position: stream_position(lsn),
                            commit_ts_micros: 0,
                        },
                    ))
                    .await
                    .map_err(|_| SourceError::ChannelClosed)?;
                }
                ReplicationEvent::KeepAlive { wal_end, .. } => {
                    self.received = self.received.max(to_core_lsn(wal_end));
                    // A keepalive means the server has sent everything up to
                    // wal_end. Publishing it advances the position on an idle
                    // database, which is what lets a caller wait for its own
                    // commit when no later traffic follows it — and stops WAL
                    // accumulating for a pipeline that is simply caught up.
                    if !in_transaction {
                        tx.send(ChangeEvent::Transaction(
                            pg2osync_core::event::TransactionBoundary::Commit {
                                position: stream_position(wal_end),
                                commit_ts_micros: 0,
                            },
                        ))
                        .await
                        .map_err(|_| SourceError::ChannelClosed)?;
                    }
                    // clamp feedback to the durable position: acknowledging
                    // ahead of it would allow PG to discard WAL we cannot
                    // recover from after a crash
                    let safe = feedback_lsn(to_core_lsn(wal_end), self.cfg.durable.as_ref());
                    client.confirm(pgwire_replication::Lsn(safe.0));
                }
                other => {
                    tracing::debug!(target: "pg2osync::source", "ignoring event {other:?}");
                }
            }
        }
    }
}

impl WalSource {
    /// Halt before applying an `UPDATE` or `DELETE` when the configuration
    /// needs old-row data that the message did not carry.
    ///
    /// With `publish_via_partition_root = true`, a root table whose `Relation`
    /// says `REPLICA IDENTITY FULL` still emits updates without an old tuple
    /// (and deletes with NULL non-key columns) for any partition left at
    /// `DEFAULT` or an insufficient index. Only a table whose `OldRow` needs
    /// are non-empty is checked, and a columns-only need allows an omitted old
    /// tuple when a validated `USING INDEX` leaf was seen for that root.
    fn check_old_row_present(
        &self,
        msg: &crate::pgoutput::Message,
        relations: &HashMap<u32, crate::pgoutput::Relation>,
        index_leaves_for_root: &std::collections::HashSet<(String, String)>,
    ) -> Result<()> {
        use crate::pgoutput::{Message, OldTuple, ReplicaIdentity};
        let rel_id = match msg {
            Message::Update(u) => u.rel_id,
            Message::Delete(d) => d.rel_id,
            _ => return Ok(()),
        };
        let Some(rel) = relations.get(&rel_id) else {
            return Ok(());
        };
        let table_key = (rel.schema.clone(), rel.name.clone());
        let admitted = self.cfg.tables.snapshot();
        let Some(needs) = admitted.old_rows.get(&table_key) else {
            return Ok(());
        };
        if needs.is_empty() {
            return Ok(());
        }
        let qualified = format!("{}.{}", rel.schema, rel.name);
        match msg {
            Message::Update(u) => match &u.old_tuple {
                None if rel.replica_identity == ReplicaIdentity::Full => {
                    if needs.whole.is_empty() && index_leaves_for_root.contains(&table_key) {
                        return Ok(());
                    }
                    let wanted = if !needs.whole.is_empty() {
                        format!("the whole old row ({})", needs.whole.join(", "))
                    } else {
                        needs
                            .columns
                            .iter()
                            .map(|(c, w)| format!("{c} (for {w})"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    Err(SourceError::Config(format!(
                        "{qualified} reports REPLICA IDENTITY FULL, but an UPDATE arrived without \
                         an old tuple although this section needs {wanted}. Setting REPLICA \
                         IDENTITY FULL on a partitioned table does not change existing or future \
                         partitions: run ALTER TABLE <partition> REPLICA IDENTITY FULL; for every \
                         leaf partition, then `pg2osync drop-slot` and start again"
                    )))
                }
                Some(OldTuple::Key(t)) => check_key_tuple_has_needs(rel, &qualified, needs, t),
                _ => Ok(()),
            },
            Message::Delete(d) => match &d.key_tuple {
                OldTuple::Key(t) => check_key_tuple_has_needs(rel, &qualified, needs, t),
                OldTuple::Full(_) => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Order a `TRUNCATE` against rows held in `pending`.
    ///
    /// Discarding buffered writes for any truncated parent table prevents an
    /// earlier `INSERT`/`UPDATE` in the same transaction from resurrecting a
    /// row at `COMMIT` after `TableTruncated` already cleared the index. When
    /// only a child/aggregate/junction table is truncated, its parent is marked
    /// for a full refresh at `COMMIT` so embedded arrays and counts do not keep
    /// deleted rows.
    #[allow(clippy::too_many_arguments)]
    async fn handle_truncate(
        &self,
        rel_ids: &[u32],
        relations: &HashMap<u32, crate::pgoutput::Relation>,
        pending: &mut crate::children::Pending,
        parent_toast_meta: &mut HashMap<(String, String), Vec<(usize, ToastRowMeta)>>,
        truncated_child_parents: &mut std::collections::BTreeSet<(String, String)>,
        tx: &pg2osync_core::EventSender,
        txn_version: Option<u64>,
    ) -> Result<()> {
        let mut resolved = Vec::with_capacity(rel_ids.len());
        let mut truncated_tables = std::collections::HashSet::with_capacity(rel_ids.len());
        for rel_id in rel_ids {
            let Some(rel) = relations.get(rel_id) else {
                return Err(SourceError::protocol(format!(
                    "TRUNCATE for unknown relation oid {rel_id}"
                )));
            };
            resolved.push(rel);
            truncated_tables.insert((rel.schema.clone(), rel.name.clone()));
        }
        for rel in resolved {
            let table = (rel.schema.clone(), rel.name.clone());
            pending.discard_table(&table);
            parent_toast_meta.remove(&table);
            truncated_child_parents.remove(&table);
            if let Some(parent) = self.cfg.child_parents.get(&table)
                && !truncated_tables.contains(parent)
            {
                truncated_child_parents.insert(parent.clone());
            }
            tx.send(ChangeEvent::TableTruncated {
                schema: rel.schema.clone(),
                table: rel.name.clone(),
                version: txn_version,
            })
            .await
            .map_err(|_| SourceError::ChannelClosed)?;
        }
        Ok(())
    }

    /// What one Insert/Update/Delete message means for the documents.
    ///
    /// Rows of tables with no children configured become their document
    /// directly. The rest are held: a parent row is missing only its arrays, and
    /// a child row is not a document at all — it names a parent that has to be
    /// re-read. Holding them is what allows one query per collection per
    /// transaction instead of one per row.
    fn classify(
        &mut self,
        msg: &crate::pgoutput::Message,
        relations: &HashMap<u32, crate::pgoutput::Relation>,
    ) -> Result<Classified> {
        use crate::docbuild::Incoming;
        use crate::pgoutput::Message;

        let (rel_id, incoming) = match msg {
            Message::Insert(i) => (i.rel_id, Incoming::Insert(i.new_tuple.clone())),
            Message::Update(u) => {
                let old = u.old_tuple.as_ref().map(|o| match o {
                    crate::pgoutput::OldTuple::Key(t) | crate::pgoutput::OldTuple::Full(t) => {
                        t.clone()
                    }
                });
                (u.rel_id, Incoming::Update(old, u.new_tuple.clone()))
            }
            Message::Delete(d) => {
                let key = match &d.key_tuple {
                    crate::pgoutput::OldTuple::Key(t) | crate::pgoutput::OldTuple::Full(t) => {
                        t.clone()
                    }
                };
                (d.rel_id, Incoming::Delete(key))
            }
            _ => return Ok(Classified::Skip),
        };
        let Some(rel) = relations.get(&rel_id) else {
            // PG always sends RELATION before the first row of a relation on a
            // fresh stream; missing entries mean our own bookkeeping is broken
            return Err(SourceError::protocol(format!(
                "row for unknown relation oid {rel_id}"
            )));
        };
        let table = (rel.schema.clone(), rel.name.clone());

        // CHILD table: it names a parent to re-read, and carries nothing else
        if let Some(parent) = self.cfg.child_parents.get(&table) {
            let specs = self.cfg.children.get(parent).cloned().unwrap_or_default();
            let cspec = match crate::children::route(&specs, &rel.schema, &rel.name) {
                Some(crate::children::Route::Child(spec)) => spec,
                Some(crate::children::Route::Grandchild { parent: via, spec }) => {
                    return names_intermediate(rel, parent, via, spec, &incoming);
                }
                None => return self.names_aggregate_parent(rel, parent, &incoming),
            };
            // Which half of a many-to-many relation this row is. The junction
            // carries the parent's key and takes the direct path; the child
            // carries only its own, and the junction is asked at commit.
            let through_child = cspec
                .through
                .as_ref()
                .filter(|_| cspec.schema == rel.schema && cspec.table == rel.name);
            let column = match through_child {
                Some(through) => &through.child_key,
                None => &cspec.foreign_key,
            };
            // the value is read out of the row itself; deletes only carry it
            // under REPLICA IDENTITY FULL, unless it is the key
            let idx = super::docbuild::column_index(rel, column).ok_or_else(|| {
                SourceError::protocol(format!(
                    "column {column} missing on {}.{}",
                    rel.schema, rel.name
                ))
            })?;
            let missing = || {
                format!(
                    "child row carries NULL {column}; cannot locate parent. \
                     Consider ALTER TABLE {}.{} REPLICA IDENTITY FULL",
                    rel.schema, rel.name
                )
            };
            // A many-to-many child's own key does not move it anywhere: the
            // junction rows do, and they take the direct path. Being a key, it
            // is never legitimately NULL either.
            if through_child.is_some() {
                let child_key = super::docbuild::convert_column_at(rel, idx, incoming.tuple())
                    .protocol_ctx(|| "child key decode".into())?;
                if child_key.is_null() {
                    return Err(SourceError::protocol(missing()));
                }
                return Ok(Classified::NamesByChild {
                    parent: parent.clone(),
                    field: cspec.field.clone(),
                    child_keys: vec![child_key],
                });
            }
            return Ok(Classified::NamesParent {
                parent: parent.clone(),
                keys: keys_in(rel, idx, &incoming, missing)?,
            });
        }

        // A table the publication carries but the config does not name. The
        // publication normally holds exactly the configured tables, and then a
        // rename moves one out from under its entry without leaving it: the
        // rows keep arriving under a name nothing maps. Dropping them here is
        // what keeps the engine's mapping an internal invariant rather than
        // something an `ALTER TABLE` can violate from outside.
        if !self.is_configured(&rel.schema, &rel.name) {
            if self.unmapped.insert(table.clone()) {
                tracing::warn!(target: "pg2osync::source",
                    "{}.{} is in publication {} but not in [sync]; its rows are being \
                     dropped. A renamed table does this — the index still holds what it \
                     had under the old name, and nothing will update it until the config \
                     names the new one",
                    rel.schema, rel.name, self.cfg.publication);
            }
            return Ok(Classified::Skip);
        }

        // One snapshot for both facts: a set swapped between the two reads
        // could answer for a table with one version and against it with the
        // other.
        let admitted = self.cfg.tables.snapshot();
        let key_cols = admitted.key_columns.get(&table).map(Vec::as_slice);
        let new_tuple_ref = match &incoming {
            Incoming::Update(_, new) => Some(new.clone()),
            _ => None,
        };
        let mut change = super::docbuild::build_row_change(
            rel,
            incoming,
            key_cols,
            admitted.append_only.contains(&table),
        )?;
        let mut toast_meta = None;
        if let pg2osync_core::event::RowKind::Update {
            unchanged_toast_columns,
            ..
        } = &mut change.kind
            && !unchanged_toast_columns.is_empty()
        {
            let filter = self.cfg.toast_column_filter.get(&table);
            let needed: Vec<(String, u32)> = unchanged_toast_columns
                .iter()
                .filter(|col| filter.is_none_or(|f| f.needs(col)))
                .filter_map(|col| {
                    rel.columns
                        .iter()
                        .find(|c| c.name == **col)
                        .map(|c| (c.name.clone(), c.type_oid))
                })
                .collect();
            if needed.is_empty() {
                // Every unchanged TOAST column is excluded by projection and
                // no table rule inspects raw values: skip the SQL read-back.
                unchanged_toast_columns.clear();
            } else if let Some(new_tuple) = &new_tuple_ref {
                let raw_pk = super::docbuild::extract_raw_pk(rel, new_tuple, key_cols)?;
                toast_meta = Some(ToastRowMeta {
                    rel_oid: rel.rel_id,
                    raw_pk,
                    columns: needed,
                });
            }
        }
        if self.cfg.children.contains_key(&table) || self.cfg.aggregates.contains_key(&table) {
            Ok(Classified::ParentRow(table, change, toast_meta))
        } else {
            Ok(Classified::Row(change, toast_meta))
        }
    }

    /// A row of a table an aggregate counts: it is no document either, and what
    /// it carries is the parents whose number has to be counted again.
    ///
    /// Both of them where the foreign key moved. The new image is required —
    /// a row that cannot say which parent it belongs to leaves a number wrong
    /// with nothing to notice it — while the old image is taken when the
    /// replica identity carries it, which is the same story a child table's
    /// deletes already have.
    fn names_aggregate_parent(
        &self,
        rel: &crate::pgoutput::Relation,
        parent: &(String, String),
        incoming: &crate::docbuild::Incoming,
    ) -> Result<Classified> {
        let specs = self.cfg.aggregates.get(parent).cloned().unwrap_or_default();
        let spec = specs
            .iter()
            .find(|s| s.reads(&rel.schema, &rel.name))
            .ok_or_else(|| {
                SourceError::protocol(format!(
                    "child {}.{} has no matching children entry",
                    rel.schema, rel.name
                ))
            })?;
        let idx = super::docbuild::column_index(rel, &spec.foreign_key).ok_or_else(|| {
            SourceError::protocol(format!(
                "column {} missing on {}.{}",
                spec.foreign_key, rel.schema, rel.name
            ))
        })?;
        let keys = keys_in(rel, idx, incoming, || {
            format!(
                "row of {}.{} carries NULL {}; cannot locate the parent whose {} \
                 it counts towards. Consider ALTER TABLE {}.{} REPLICA IDENTITY FULL",
                rel.schema, rel.name, spec.foreign_key, spec.field, rel.schema, rel.name
            )
        })?;
        Ok(Classified::NamesParent {
            parent: parent.clone(),
            keys,
        })
    }
}

/// A second-level row: the intermediate rows it is nested in, by its own
/// foreign key, across both images.
///
/// Both images for the same reason a first-level row reads both: a row moved
/// from one intermediate row to another has left one element as surely as it
/// joined another, and the two may sit in different documents.
fn names_intermediate(
    rel: &crate::pgoutput::Relation,
    root: &(String, String),
    via: &crate::children::ChildSpec,
    spec: &crate::children::ChildSpec,
    incoming: &crate::docbuild::Incoming,
) -> Result<Classified> {
    let idx = super::docbuild::column_index(rel, &spec.foreign_key).ok_or_else(|| {
        SourceError::protocol(format!(
            "column {} missing on {}.{}",
            spec.foreign_key, rel.schema, rel.name
        ))
    })?;
    let child_keys = keys_in(rel, idx, incoming, || {
        format!(
            "row of {}.{} carries NULL {}; cannot locate the {} row it is nested in. \
             Consider ALTER TABLE {}.{} REPLICA IDENTITY FULL",
            rel.schema,
            rel.name,
            spec.foreign_key,
            via.qualified(),
            rel.schema,
            rel.name
        )
    })?;
    Ok(Classified::NamesByChild {
        parent: root.clone(),
        field: via.field.clone(),
        child_keys,
    })
}

/// The distinct parents one foreign key names across a row's images, newest
/// first.
///
/// A row that moved to another parent has left one array as surely as it
/// joined another, so every image counts. A NULL the image carries is a row
/// with no parent on that side and names nobody. A NULL standing in for a
/// column the image does not carry — a key-only image outside the replica
/// identity — is skipped behind an update's new image, which already says where
/// the row went, but is an error on a delete, where it is the only image there
/// is.
fn keys_in(
    rel: &crate::pgoutput::Relation,
    idx: usize,
    incoming: &super::docbuild::Incoming,
    missing: impl FnOnce() -> String,
) -> Result<Vec<serde_json::Value>> {
    let carried_by_old = rel.replica_identity == crate::pgoutput::ReplicaIdentity::Full
        || rel.columns[idx].in_replica_identity;
    let only_old = matches!(incoming, super::docbuild::Incoming::Delete(_));
    let mut keys: Vec<serde_json::Value> = Vec::new();
    for (nth, tuple) in incoming.tuples().into_iter().enumerate() {
        let value = super::docbuild::convert_column_at(rel, idx, tuple)
            .protocol_ctx(|| "parent key decode".into())?;
        if value.is_null() {
            if nth == 0 && only_old && !carried_by_old {
                return Err(SourceError::protocol(missing()));
            }
            continue;
        }
        if !keys.contains(&value) {
            keys.push(value);
        }
    }
    Ok(keys)
}

/// Relation OID, raw key, and column metadata carried on an update until its
/// unchanged TOASTed columns are read from PostgreSQL.
#[derive(Debug, Clone)]
struct ToastRowMeta {
    rel_oid: u32,
    raw_pk: Vec<(String, String, u32)>,
    columns: Vec<(String, u32)>,
}

fn estimate_toast_row_bytes(
    change: &pg2osync_core::event::RowChange,
    meta: Option<&ToastRowMeta>,
) -> usize {
    let base = 128 + change.schema.len() + change.table.len();
    let doc_bytes = match &change.kind {
        pg2osync_core::event::RowKind::Insert { doc, .. }
        | pg2osync_core::event::RowKind::Update { doc, .. } => doc.to_string().len(),
        pg2osync_core::event::RowKind::Delete { before, .. } => {
            before.as_ref().map_or(0, |v| v.to_string().len())
        }
    };
    let meta_bytes = meta.map_or(0, |m| {
        m.raw_pk
            .iter()
            .map(|(k, v, _)| k.len() + v.len())
            .sum::<usize>()
            + m.columns.iter().map(|(c, _)| c.len()).sum::<usize>()
    });
    base + doc_bytes + meta_bytes
}

fn apply_toast_result(
    change: &mut pg2osync_core::event::RowChange,
    result: Option<serde_json::Map<String, serde_json::Value>>,
) -> bool {
    match result {
        Some(cols) => {
            let pg2osync_core::event::RowKind::Update {
                doc,
                unchanged_toast_columns,
                ..
            } = &mut change.kind
            else {
                return true;
            };
            if let serde_json::Value::Object(map) = doc {
                for (col, val) in cols {
                    if val.is_null() {
                        tracing::debug!(
                            target: "pg2osync::source",
                            "{}.{}.{col}: read NULL from source for unchanged TOAST marker \
                             (updated by a newer transaction)",
                            change.schema,
                            change.table
                        );
                    }
                    map.insert(col, val);
                }
            }
            unchanged_toast_columns.clear();
            true
        }
        None => {
            let pg2osync_core::event::RowKind::Update {
                pk,
                previous_pk,
                before,
                ..
            } = &mut change.kind
            else {
                return true;
            };
            // Visibility of `txn_xid` was verified inside `BEGIN READ ONLY`
            // with `row_security = off` and matching relation OID, so zero rows
            // prove a later committed DELETE or key move (or dropped table).
            if let Some(old_pk) = previous_pk.clone().filter(|prev| prev != pk) {
                tracing::debug!(
                    target: "pg2osync::source",
                    "{}.{}: row {pk} absent during TOAST read-back; keeping delete of old key {old_pk}",
                    change.schema,
                    change.table
                );
                change.kind = pg2osync_core::event::RowKind::Delete {
                    pk: old_pk,
                    before: before.clone(),
                };
                true
            } else {
                tracing::debug!(
                    target: "pg2osync::source",
                    "{}.{}: row {pk} absent during TOAST read-back; skipping stale update",
                    change.schema,
                    change.table
                );
                false
            }
        }
    }
}

fn strip_dropped_toast_cols(change: &mut pg2osync_core::event::RowChange, dropped_cols: &[String]) {
    if dropped_cols.is_empty() {
        return;
    }
    if let pg2osync_core::event::RowKind::Update {
        doc: serde_json::Value::Object(map),
        ..
    } = &mut change.kind
    {
        for col in dropped_cols {
            map.remove(col);
        }
    }
}

/// Drain `toast_pending` in contiguous `rel_oid` runs, resolving and emitting
/// one byte-bounded group (<= 32 MiB) at a time so peak memory stays bounded
/// even when rows carry multi-megabyte TOAST values.
#[allow(clippy::too_many_arguments)]
async fn flush_toast_pending(
    cfg: &WalSourceConfig,
    toast_pending: &mut Vec<(pg2osync_core::event::RowChange, Option<ToastRowMeta>)>,
    toast_pending_bytes: &mut usize,
    admin: Option<&tokio_postgres::Client>,
    tx: &pg2osync_core::EventSender,
    toast_cache: &mut crate::children::ToastTableCache,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> Result<bool> {
    if toast_pending.is_empty() {
        return Ok(true);
    }
    let needs_sql = toast_pending.iter().any(|(_, m)| m.is_some());
    if !needs_sql {
        for (change, _) in toast_pending.drain(..) {
            send_change(tx, change).await?;
        }
        *toast_pending_bytes = 0;
        return Ok(true);
    }
    let Some(admin) = admin else {
        return Err(SourceError::Config(
            "unchanged TOAST columns require a SQL connection to PostgreSQL, but none was provided"
                .into(),
        ));
    };

    let mut rows = std::mem::take(toast_pending);
    *toast_pending_bytes = 0;
    let mut start = 0usize;
    while start < rows.len() {
        // Emit any leading rows that do not need a TOAST read-back.
        if rows[start].1.is_none() {
            send_change(tx, rows[start].0.clone()).await?;
            start += 1;
            continue;
        }
        let rel_oid = rows[start].1.as_ref().expect("checked Some").rel_oid;
        let schema = rows[start].0.schema.clone();
        let table = rows[start].0.table.clone();
        let mut end = start;
        while end < rows.len() && rows[end].1.as_ref().is_some_and(|m| m.rel_oid == rel_oid) {
            end += 1;
        }
        let mut req_offset = start;
        while req_offset < end {
            let requests: Vec<crate::children::ToastRequest> = rows[req_offset..end]
                .iter()
                .map(|(_, m)| {
                    let meta = m.as_ref().expect("checked Some");
                    crate::children::ToastRequest {
                        raw_pk: meta.raw_pk.clone(),
                        columns: meta.columns.clone(),
                    }
                })
                .collect();
            let mut keep = vec![true; requests.len()];
            let Some(outcome) = crate::children::resolve_toast_group(
                admin,
                rel_oid,
                &schema,
                &table,
                &requests,
                toast_cache,
                cfg.expected_read_server.as_ref(),
                txn_xid,
                shutdown,
                cfg.waiting_for_commit.as_deref(),
                |local_idx, result| {
                    let row_idx = req_offset + local_idx;
                    keep[local_idx] = apply_toast_result(&mut rows[row_idx].0, result);
                },
            )
            .await?
            else {
                return Ok(false);
            };
            if let Some(counter) = cfg.toast_readbacks.as_deref() {
                counter.fetch_add(outcome.answered_rows, std::sync::atomic::Ordering::Relaxed);
            }
            for (i, &kept) in keep.iter().enumerate().take(outcome.processed_len) {
                let row_idx = req_offset + i;
                rows[row_idx].1 = None;
                if kept {
                    strip_dropped_toast_cols(&mut rows[row_idx].0, &outcome.dropped_cols);
                    let change = std::mem::replace(
                        &mut rows[row_idx].0,
                        pg2osync_core::event::RowChange {
                            schema: String::new(),
                            table: String::new(),
                            kind: pg2osync_core::event::RowKind::Delete {
                                pk: serde_json::Value::Null,
                                before: None,
                            },
                            version: None,
                        },
                    );
                    send_change(tx, change).await?;
                }
            }
            req_offset += outcome.processed_len;
        }
        start = end;
    }
    Ok(true)
}

/// What a decoded row turned out to be.
enum Classified {
    /// A document, complete as it stands (or with `ToastRowMeta` for source read-back).
    Row(pg2osync_core::event::RowChange, Option<ToastRowMeta>),
    /// A document missing only its child arrays (and optional TOAST read-back).
    ParentRow(
        (String, String),
        pg2osync_core::event::RowChange,
        Option<ToastRowMeta>,
    ),
    /// Not a document: the parents it names have to be re-read. A changed row
    /// names two of them where its `foreign_key` moved — the parent it left
    /// has to be re-counted as much as the one it joined.
    NamesParent {
        parent: (String, String),
        keys: Vec<serde_json::Value>,
    },
    /// Not a document either, and it names no parent: a row of a many-to-many
    /// child, whose parents the junction knows, or a second-level row, whose
    /// root the intermediate rows it names know. The commit asks either.
    NamesByChild {
        parent: (String, String),
        field: String,
        child_keys: Vec<serde_json::Value>,
    },
    Skip,
}

async fn wait_for_replication_start<F, E>(
    started: F,
    on_connected: Option<&tokio::sync::watch::Sender<bool>>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> std::result::Result<bool, E>
where
    F: std::future::Future<Output = std::result::Result<(), E>>,
{
    tokio::select! {
        biased;
        _ = wait_shutdown(shutdown) => Ok(false),
        res = started => {
            res?;
            if let Some(tx) = on_connected {
                let _ = tx.send(true);
            }
            Ok(true)
        }
    }
}

/// Return once a connection has been silent as long as `silence` allows.
async fn outlasted(silence: Option<Silence>) {
    match silence {
        Some(silence) => tokio::time::sleep(silence.limit).await,
        None => std::future::pending().await,
    }
}

async fn wal_sender_timeout(admin: &tokio_postgres::Client) -> Result<std::time::Duration> {
    crate::visibility::answered(async {
        let millis: i64 = admin
            .query_one(
                "SELECT setting::bigint FROM pg_settings WHERE name = 'wal_sender_timeout'",
                &[],
            )
            .await
            .map_err(|e| SourceError::connect("cannot read wal_sender_timeout", e))?
            .get(0);
        Ok(std::time::Duration::from_millis(millis.max(0) as u64))
    })
    .await
}

/// The next advance of the durable position.
async fn advanced(
    durable: &mut Option<tokio::sync::watch::Receiver<Option<pg2osync_core::Position>>>,
) {
    if let Some(durable) = durable
        && durable.changed().await.is_ok()
    {
        return;
    }
    std::future::pending().await
}

async fn wait_shutdown(shutdown: &tokio::sync::watch::Receiver<bool>) {
    let mut rx = shutdown.clone();
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

/// Resolve everything held and emit it.
///
/// One query per child collection and one per parent table, for the whole group,
/// rather than two per changed row.
#[allow(clippy::too_many_arguments)]
async fn flush_pending(
    cfg: &WalSourceConfig,
    pending: &mut crate::children::Pending,
    parent_toast_meta: &mut HashMap<(String, String), Vec<(usize, ToastRowMeta)>>,
    admin: &tokio_postgres::Client,
    tx: &pg2osync_core::EventSender,
    version: Option<u64>,
    key_types: &mut crate::children::ColumnTypeCache,
    toast_cache: &mut crate::children::ToastTableCache,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> Result<bool> {
    if pending.is_empty() {
        parent_toast_meta.clear();
        return Ok(true);
    }
    // Guard junction/second-level walk-ups with the same transaction-visibility
    // check used for TOAST read-backs so a commit still in `SyncRepWaitForLSN`
    // cannot return empty parent sets.
    if crate::children::begin_verified_read_tx(
        admin,
        "pending",
        "through",
        toast_cache,
        cfg.expected_read_server.as_ref(),
        txn_xid,
        shutdown,
        cfg.waiting_for_commit.as_deref(),
    )
    .await?
        == crate::children::ReadTxStart::Shutdown
    {
        return Ok(false);
    }
    let through_res = resolve_through(cfg, pending, admin, key_types).await;
    crate::children::finish_read_tx(admin, "pending", "through", through_res).await?;
    for table in pending.tables() {
        let (emitted_raw, named) = pending.take(&table);
        let metas = parent_toast_meta.remove(&table).unwrap_or_default();
        let specs = cfg.children.get(&table).cloned().unwrap_or_default();
        let aggregates = cfg.aggregates.get(&table).cloned().unwrap_or_default();

        if metas.is_empty() {
            let mut emitted = emitted_raw;
            if crate::children::begin_verified_read_tx(
                admin,
                &table.0,
                &table.1,
                toast_cache,
                cfg.expected_read_server.as_ref(),
                txn_xid,
                shutdown,
                cfg.waiting_for_commit.as_deref(),
            )
            .await?
                == crate::children::ReadTxStart::Shutdown
            {
                return Ok(false);
            }
            let read_res: Result<()> = async {
                let missing = crate::children::keys_needing_refetch(&emitted, named);
                if !missing.is_empty() {
                    let pk_column = cfg.parent_pk_column(&table.0, &table.1);
                    let found = crate::children::refetch_parents(
                        admin,
                        &table.0,
                        &table.1,
                        &pk_column,
                        &missing,
                        key_types,
                        &cfg.publication,
                    )
                    .await?;
                    for key in missing {
                        if let Some(doc) = found.get(&crate::children::key_lookup(&key)) {
                            emitted.push(pg2osync_core::event::RowChange {
                                schema: table.0.clone(),
                                table: table.1.clone(),
                                kind: pg2osync_core::event::RowKind::Insert {
                                    pk: key,
                                    doc: doc.clone(),
                                },
                                version: None,
                            });
                        }
                    }
                }
                let mut docs: Vec<(serde_json::Value, &mut serde_json::Value)> = emitted
                    .iter_mut()
                    .filter_map(|r| {
                        let pk = r.pk().clone();
                        r.doc_mut().map(|doc| (pk, doc))
                    })
                    .collect();
                crate::children::attach_children_batch(&mut docs, &specs, admin, key_types).await?;
                crate::aggregate::attach_aggregates_batch(&mut docs, &aggregates, admin, key_types)
                    .await?;
                Ok(())
            }
            .await;
            crate::children::finish_read_tx(admin, &table.0, &table.1, read_res).await?;
            for mut change in emitted {
                change.version = version;
                send_change(tx, change).await?;
            }
            continue;
        }

        // Resolve parent rows with unchanged TOAST columns in <= 32 MiB groups,
        // attaching children/aggregates and emitting each group immediately so
        // peak memory never holds 5,000 multi-megabyte parent documents at once.
        let mut paired: Vec<(pg2osync_core::event::RowChange, Option<ToastRowMeta>)> =
            emitted_raw.into_iter().map(|r| (r, None)).collect();
        for (idx, meta) in metas {
            if let Some(slot) = paired.get_mut(idx) {
                slot.1 = Some(meta);
            }
        }
        let mut present_keys: Vec<serde_json::Value> = Vec::new();
        let mut start = 0usize;
        while start < paired.len() {
            let mut group: Vec<pg2osync_core::event::RowChange> = Vec::new();
            if paired[start].1.is_none() {
                while start < paired.len()
                    && paired[start].1.is_none()
                    && group.len() < crate::children::MAX_TOAST_CHUNK_ROWS
                {
                    let c = std::mem::replace(
                        &mut paired[start].0,
                        pg2osync_core::event::RowChange {
                            schema: String::new(),
                            table: String::new(),
                            kind: pg2osync_core::event::RowKind::Delete {
                                pk: serde_json::Value::Null,
                                before: None,
                            },
                            version: None,
                        },
                    );
                    group.push(c);
                    start += 1;
                }
            } else {
                let rel_oid = paired[start].1.as_ref().expect("checked Some").rel_oid;
                let mut end = start;
                while end < paired.len()
                    && paired[end].1.as_ref().is_some_and(|m| m.rel_oid == rel_oid)
                {
                    end += 1;
                }
                let requests: Vec<crate::children::ToastRequest> = paired[start..end]
                    .iter()
                    .map(|(_, m)| {
                        let meta = m.as_ref().expect("checked Some");
                        crate::children::ToastRequest {
                            raw_pk: meta.raw_pk.clone(),
                            columns: meta.columns.clone(),
                        }
                    })
                    .collect();
                let mut keep = vec![true; requests.len()];
                let Some(outcome) = crate::children::resolve_toast_group(
                    admin,
                    rel_oid,
                    &table.0,
                    &table.1,
                    &requests,
                    toast_cache,
                    cfg.expected_read_server.as_ref(),
                    txn_xid,
                    shutdown,
                    cfg.waiting_for_commit.as_deref(),
                    |local_idx, result| {
                        keep[local_idx] =
                            apply_toast_result(&mut paired[start + local_idx].0, result);
                    },
                )
                .await?
                else {
                    return Ok(false);
                };
                if let Some(counter) = cfg.toast_readbacks.as_deref() {
                    counter.fetch_add(outcome.answered_rows, std::sync::atomic::Ordering::Relaxed);
                }
                for (i, &kept) in keep.iter().enumerate().take(outcome.processed_len) {
                    let row_idx = start + i;
                    paired[row_idx].1 = None;
                    if kept {
                        strip_dropped_toast_cols(&mut paired[row_idx].0, &outcome.dropped_cols);
                        let c = std::mem::replace(
                            &mut paired[row_idx].0,
                            pg2osync_core::event::RowChange {
                                schema: String::new(),
                                table: String::new(),
                                kind: pg2osync_core::event::RowKind::Delete {
                                    pk: serde_json::Value::Null,
                                    before: None,
                                },
                                version: None,
                            },
                        );
                        group.push(c);
                    }
                }
                start += outcome.processed_len;
            }
            for r in &group {
                present_keys.push(r.pk().clone());
            }
            if crate::children::begin_verified_read_tx(
                admin,
                &table.0,
                &table.1,
                toast_cache,
                cfg.expected_read_server.as_ref(),
                txn_xid,
                shutdown,
                cfg.waiting_for_commit.as_deref(),
            )
            .await?
                == crate::children::ReadTxStart::Shutdown
            {
                return Ok(false);
            }
            let attach_res: Result<()> = async {
                let mut docs: Vec<(serde_json::Value, &mut serde_json::Value)> = group
                    .iter_mut()
                    .filter_map(|r| {
                        let pk = r.pk().clone();
                        r.doc_mut().map(|doc| (pk, doc))
                    })
                    .collect();
                crate::children::attach_children_batch(&mut docs, &specs, admin, key_types).await?;
                crate::aggregate::attach_aggregates_batch(&mut docs, &aggregates, admin, key_types)
                    .await?;
                Ok(())
            }
            .await;
            crate::children::finish_read_tx(admin, &table.0, &table.1, attach_res).await?;
            for mut change in group {
                change.version = version;
                send_change(tx, change).await?;
            }
        }

        let present_lookup: std::collections::HashSet<String> = present_keys
            .iter()
            .map(crate::children::key_lookup)
            .collect();
        let missing: Vec<serde_json::Value> = named
            .into_iter()
            .filter(|k| !present_lookup.contains(&crate::children::key_lookup(k)))
            .collect();
        if !missing.is_empty() {
            let mut refetched = Vec::new();
            if crate::children::begin_verified_read_tx(
                admin,
                &table.0,
                &table.1,
                toast_cache,
                cfg.expected_read_server.as_ref(),
                txn_xid,
                shutdown,
                cfg.waiting_for_commit.as_deref(),
            )
            .await?
                == crate::children::ReadTxStart::Shutdown
            {
                return Ok(false);
            }
            let refetch_res: Result<()> = async {
                let pk_column = cfg.parent_pk_column(&table.0, &table.1);
                let found = crate::children::refetch_parents(
                    admin,
                    &table.0,
                    &table.1,
                    &pk_column,
                    &missing,
                    key_types,
                    &cfg.publication,
                )
                .await?;
                for key in missing {
                    if let Some(doc) = found.get(&crate::children::key_lookup(&key)) {
                        refetched.push(pg2osync_core::event::RowChange {
                            schema: table.0.clone(),
                            table: table.1.clone(),
                            kind: pg2osync_core::event::RowKind::Insert {
                                pk: key,
                                doc: doc.clone(),
                            },
                            version: None,
                        });
                    }
                }
                let mut docs: Vec<(serde_json::Value, &mut serde_json::Value)> = refetched
                    .iter_mut()
                    .filter_map(|r| {
                        let pk = r.pk().clone();
                        r.doc_mut().map(|doc| (pk, doc))
                    })
                    .collect();
                crate::children::attach_children_batch(&mut docs, &specs, admin, key_types).await?;
                crate::aggregate::attach_aggregates_batch(&mut docs, &aggregates, admin, key_types)
                    .await?;
                Ok(())
            }
            .await;
            crate::children::finish_read_tx(admin, &table.0, &table.1, refetch_res).await?;
            for mut change in refetched {
                change.version = version;
                send_change(tx, change).await?;
            }
        }
    }
    pending.clear_seen();
    Ok(true)
}

/// Refresh every row of a parent table after one of its child, junction or
/// aggregate tables was truncated without truncating the parent itself.
///
/// Paginates by primary key in chunks of `PENDING_FLUSH_ROWS` using the
/// columns' native types so memory stays bounded and indexes remain usable.
#[allow(clippy::too_many_arguments)]
async fn refresh_all_parents(
    cfg: &WalSourceConfig,
    table: &(String, String),
    admin: &tokio_postgres::Client,
    tx: &pg2osync_core::EventSender,
    version: Option<u64>,
    key_types: &mut crate::children::ColumnTypeCache,
    toast_cache: &mut crate::children::ToastTableCache,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> Result<bool> {
    let specs = cfg.children.get(table).cloned().unwrap_or_default();
    let aggregates = cfg.aggregates.get(table).cloned().unwrap_or_default();
    if specs.is_empty() && aggregates.is_empty() {
        return Ok(true);
    }
    let pk_cols = {
        let admitted = cfg.tables.snapshot();
        match admitted.key_columns.get(table) {
            Some(cols) if !cols.is_empty() => cols.clone(),
            _ => vec![cfg.parent_pk_column(&table.0, &table.1)],
        }
    };
    tracing::warn!(target: "pg2osync::source",
        "child table of {}.{} was truncated; refreshing parent documents in chunks of {}",
        table.0, table.1, PENDING_FLUSH_ROWS);

    let quoted_table = format!(
        "{}.{}",
        crate::children::pg_quote_ident(&table.0),
        crate::children::pg_quote_ident(&table.1)
    );
    let quoted_pks: Vec<String> = pk_cols
        .iter()
        .map(|c| format!("t.{}", crate::children::pg_quote_ident(c)))
        .collect();
    let key_select = quoted_pks
        .iter()
        .map(|c| format!("{c}::text"))
        .collect::<Vec<_>>()
        .join(", ");
    let order_by = quoted_pks.join(", ");
    let mut cursor: Option<Vec<String>> = None;

    loop {
        if crate::children::begin_verified_read_tx(
            admin,
            &table.0,
            &table.1,
            toast_cache,
            cfg.expected_read_server.as_ref(),
            txn_xid,
            shutdown,
            cfg.waiting_for_commit.as_deref(),
        )
        .await?
            == crate::children::ReadTxStart::Shutdown
        {
            return Ok(false);
        }
        let mut emitted: Vec<pg2osync_core::event::RowChange> = Vec::new();
        let page_res: Result<(usize, Option<Vec<String>>)> = async {
            let types = crate::catalog::column_types(admin, &table.0, &table.1, &pk_cols).await?;
            let mut cast_types = Vec::with_capacity(pk_cols.len());
            for col in &pk_cols {
                let Some(ty) = types.get(col) else {
                    return Err(SourceError::Config(format!(
                        "cannot refresh {}.{} after child TRUNCATE: primary key column {col} not found",
                        table.0, table.1
                    )));
                };
                cast_types.push(ty.scalar.clone());
            }
            let (where_clause, params): (
                String,
                Vec<&(dyn tokio_postgres::types::ToSql + Sync)>,
            ) = match &cursor {
                None => (String::new(), Vec::new()),
                Some(vals) => {
                    let binds: Vec<String> = cast_types
                        .iter()
                        .enumerate()
                        .map(|(i, ty)| format!("${}::text::{ty}", i + 1))
                        .collect();
                    let clause = if quoted_pks.len() == 1 {
                        format!(" WHERE {} > {}", quoted_pks[0], binds[0])
                    } else {
                        format!(
                            " WHERE ({}) > ({})",
                            quoted_pks.join(", "),
                            binds.join(", ")
                        )
                    };
                    let ps: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vals
                        .iter()
                        .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
                        .collect();
                    (clause, ps)
                }
            };
            let mut columns = crate::children::table_columns(admin, &table.0, &table.1).await?;
            let left_out = crate::catalog::left_out_columns(
                admin,
                &table.0,
                &table.1,
                Some(&cfg.publication),
            )
            .await?;
            columns.retain(|(name, _)| !left_out.contains(name));
            let sql = format!(
                "SELECT {}, {key_select} FROM {quoted_table} t{where_clause} \
                 ORDER BY {order_by} LIMIT {PENDING_FLUSH_ROWS}",
                crate::children::row_select(&columns),
            );
            let rows = admin
                .query(&sql, &params)
                .await
                .catalog_ctx(|| format!("parent refresh failed for {}.{}", table.0, table.1))?;
            if rows.is_empty() {
                return Ok((0, None));
            }
            let last = rows.last().expect("checked non-empty above");
            let next_cursor = Some(
                (0..pk_cols.len())
                    .map(|i| last.get::<_, String>(columns.len() + i))
                    .collect(),
            );
            let fetched_len = rows.len();
            emitted.reserve(fetched_len);
            for row in rows {
                let doc = crate::children::row_document(&row, 0, &columns)?;
                let pk = if pk_cols.len() == 1 {
                    doc.get(&pk_cols[0])
                        .cloned()
                        .unwrap_or(serde_json::Value::Null)
                } else {
                    serde_json::Value::Object(
                        pk_cols
                            .iter()
                            .map(|c| {
                                (
                                    c.clone(),
                                    doc.get(c).cloned().unwrap_or(serde_json::Value::Null),
                                )
                            })
                            .collect(),
                    )
                };
                emitted.push(pg2osync_core::event::RowChange {
                    schema: table.0.clone(),
                    table: table.1.clone(),
                    kind: pg2osync_core::event::RowKind::Insert { pk, doc },
                    version,
                });
            }
            let mut docs: Vec<(serde_json::Value, &mut serde_json::Value)> = emitted
                .iter_mut()
                .filter_map(|r| {
                    let pk = r.pk().clone();
                    r.doc_mut().map(|doc| (pk, doc))
                })
                .collect();
            crate::children::attach_children_batch(&mut docs, &specs, admin, key_types).await?;
            crate::aggregate::attach_aggregates_batch(&mut docs, &aggregates, admin, key_types)
                .await?;
            Ok((fetched_len, next_cursor))
        }
        .await;
        let (fetched_len, next_cursor) =
            crate::children::finish_read_tx(admin, &table.0, &table.1, page_res).await?;
        if fetched_len == 0 {
            break;
        }
        cursor = next_cursor;
        for change in emitted {
            send_change(tx, change).await?;
        }
        if fetched_len < PENDING_FLUSH_ROWS {
            break;
        }
    }
    Ok(true)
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
    cfg: &WalSourceConfig,
    pending: &mut crate::children::Pending,
    admin: &tokio_postgres::Client,
    key_types: &mut crate::children::ColumnTypeCache,
) -> Result<()> {
    for ((table, field), child_keys) in pending.take_by_child() {
        let Some(spec) = cfg
            .children
            .get(&table)
            .and_then(|specs| specs.iter().find(|s| s.field == field))
        else {
            continue;
        };
        for key in crate::children::parents_of_children(admin, spec, &child_keys, key_types).await?
        {
            pending.name_parent(table.clone(), key);
        }
    }
    Ok(())
}

async fn send_change(
    tx: &pg2osync_core::EventSender,
    change: pg2osync_core::event::RowChange,
) -> Result<()> {
    tx.send(ChangeEvent::Row(change))
        .await
        .map_err(|_| SourceError::ChannelClosed)
}

impl WalSourceConfig {
    /// PK column of a parent table; resolved from catalog at bootstrap in the
    /// binary wiring and injected here. Defaults to "id" for standalone use.
    pub fn parent_pk_column(&self, schema: &str, table: &str) -> String {
        self.parent_pk_columns
            .get(&(schema.to_string(), table.to_string()))
            .cloned()
            .unwrap_or_else(|| "id".to_string())
    }
}

fn check_key_tuple_has_needs(
    rel: &crate::pgoutput::Relation,
    qualified: &str,
    needs: &pg2osync_core::tables::OldRow,
    tuple: &crate::pgoutput::Tuple,
) -> Result<()> {
    if !needs.whole.is_empty() {
        return Err(SourceError::Config(format!(
            "{qualified} sent a key-only tuple although this section needs the whole old row \
             ({}). Setting REPLICA IDENTITY FULL on a partitioned table does not change existing \
             or future partitions: run ALTER TABLE <partition> REPLICA IDENTITY FULL; for every \
             leaf partition, then `pg2osync drop-slot` and start again",
            needs.whole.join(", ")
        )));
    }
    let missing: Vec<String> = needs
        .columns
        .iter()
        .filter(|(col, _)| {
            !rel.columns.iter().enumerate().any(|(idx, c)| {
                c.name == *col
                    && c.in_replica_identity
                    && tuple
                        .get(idx)
                        .is_some_and(|v| !matches!(v, crate::pgoutput::TupleValue::UnchangedToast))
            })
        })
        .map(|(c, w)| format!("{c} (for {w})"))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(SourceError::Config(format!(
        "{qualified} sent a key tuple without {}, which this section needs. Setting REPLICA \
         IDENTITY FULL on a partitioned table does not change existing or future partitions: run \
         ALTER TABLE <partition> REPLICA IDENTITY FULL; for every leaf partition, then \
         `pg2osync drop-slot` and start again",
        missing.join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pgoutput::{Message, OldTuple, ReplicaIdentity};
    use serde_json::json;

    fn source(tables: &[&str]) -> WalSource {
        WalSource::new(WalSourceConfig {
            host: "h".into(),
            port: 5432,
            user: "u".into(),
            password: String::new(),
            database: "d".into(),
            slot_name: "s".into(),
            publication: "p".into(),
            tables: pg2osync_core::tables::SharedTables::new(pg2osync_core::tables::TableSet {
                tables: tables
                    .iter()
                    .map(|t| {
                        let (schema, table) = t.split_once('.').expect("a qualified name");
                        (schema.to_string(), table.to_string())
                    })
                    .collect(),
                ..Default::default()
            }),
            start_lsn: None,
            admin_url: None,
            tls: Default::default(),
            children: HashMap::new(),
            aggregates: HashMap::new(),
            child_parents: HashMap::new(),
            parent_pk_columns: HashMap::new(),
            durable: None,
            application_name: None,
            auto_recover_lost_slot: true,
            toast_column_filter: HashMap::new(),
            toast_readbacks: None,
            waiting_for_commit: None,
            expected_read_server: None,
            version_base: pg2osync_core::stream_state::VersionBase::ZERO,
            on_connected: None,
        })
    }

    #[test]
    fn feedback_never_reports_past_the_durable_position() {
        let wal_end: Lsn = "1/2000".parse().unwrap();
        let (durable, rx) = tokio::sync::watch::channel(None);
        assert_eq!(
            feedback_lsn(wal_end, Some(&rx)),
            Lsn(0),
            "nothing is durable yet, so nothing may be released"
        );
        let behind: Lsn = "1/1000".parse().unwrap();
        durable.send_replace(Some(behind.to_position()));
        assert_eq!(feedback_lsn(wal_end, Some(&rx)), behind);
        durable.send_replace(Some("2/0".parse::<Lsn>().unwrap().to_position()));
        assert_eq!(
            feedback_lsn(wal_end, Some(&rx)),
            wal_end,
            "a checkpoint ahead of the stream releases no more than was received"
        );
        durable.send_replace(Some(pg2osync_core::Position::from_bytes(vec![0xFF; 12])));
        assert_eq!(
            feedback_lsn(wal_end, Some(&rx)),
            Lsn(0),
            "bytes that are no LSN must not read as permission to release everything"
        );
        assert_eq!(
            feedback_lsn(wal_end, None),
            wal_end,
            "only a stream nobody checkpoints acknowledges what it read"
        );
    }

    #[test]
    fn a_table_the_publication_carries_but_the_config_does_not_is_not_ours() {
        let src = source(&["public.users"]);
        assert!(src.is_configured("public", "users"));
        // What a rename leaves behind: the publication follows the table, so its
        // rows keep arriving under a name nothing maps. Acting on them means
        // asking the engine for an index that does not exist.
        assert!(!src.is_configured("public", "users_old"));
        assert!(!src.is_configured("other", "users"));
    }

    /// A customers <- orders source, with the orders relation as PG describes it
    /// under `identity`: FULL flags every column as part of the identity.
    fn orders_child_source(
        identity: crate::pgoutput::ReplicaIdentity,
    ) -> (WalSource, HashMap<u32, crate::pgoutput::Relation>) {
        let mut cfg = source(&["public.customers"]).cfg;
        let customers = ("public".to_string(), "customers".to_string());
        cfg.children.insert(
            customers.clone(),
            vec![
                pg2osync_core::children::ChildSpec::new(
                    "public.orders",
                    "orders",
                    "customer_id",
                    "id",
                )
                .expect("a qualified child"),
            ],
        );
        cfg.child_parents
            .insert(("public".into(), "orders".into()), customers);
        let column = |name: &str, key: bool| crate::pgoutput::RelationColumn {
            name: name.into(),
            type_oid: 20,
            typmod: -1,
            in_replica_identity: key,
        };
        let rel = crate::pgoutput::Relation {
            rel_id: 7,
            schema: "public".into(),
            name: "orders".into(),
            columns: vec![
                column("id", true),
                column(
                    "customer_id",
                    identity == crate::pgoutput::ReplicaIdentity::Full,
                ),
            ],
            replica_identity: identity,
        };
        (WalSource::new(cfg), HashMap::from([(7, rel)]))
    }

    fn row(id: &str, customer: Option<&str>) -> crate::pgoutput::Tuple {
        use crate::pgoutput::TupleValue;
        crate::pgoutput::Tuple(vec![
            TupleValue::Text(id.as_bytes().to_vec()),
            customer.map_or(TupleValue::Null, |c| {
                TupleValue::Text(c.as_bytes().to_vec())
            }),
        ])
    }

    fn update(old: Option<crate::pgoutput::OldTuple>, new: crate::pgoutput::Tuple) -> Message {
        Message::Update(crate::pgoutput::Update {
            rel_id: 7,
            old_tuple: old,
            new_tuple: new,
        })
    }

    fn named_parents(classified: Classified) -> Vec<serde_json::Value> {
        match classified {
            Classified::NamesParent { keys, .. } => keys,
            _ => panic!("a child row names its parents"),
        }
    }

    /// customers <- orders <- lines, where lines also carries a column named
    /// like the intermediate's own foreign key.
    fn lines_source() -> (WalSource, HashMap<u32, crate::pgoutput::Relation>) {
        let (mut src, mut relations) = orders_child_source(ReplicaIdentity::Full);
        let customers = ("public".to_string(), "customers".to_string());
        let mut lines =
            pg2osync_core::children::ChildSpec::new("public.lines", "lines", "order_id", "id")
                .expect("a qualified child");
        lines.order_by = vec!["id".into()];
        let orders = &mut src.cfg.children.get_mut(&customers).expect("orders")[0];
        orders.order_by = vec!["id".into()];
        orders.children.push(lines);
        src.cfg
            .child_parents
            .insert(("public".into(), "lines".into()), customers);
        let column = |name: &str| crate::pgoutput::RelationColumn {
            name: name.into(),
            type_oid: 20,
            typmod: -1,
            in_replica_identity: true,
        };
        relations.insert(
            8,
            crate::pgoutput::Relation {
                rel_id: 8,
                schema: "public".into(),
                name: "lines".into(),
                columns: vec![column("id"), column("customer_id"), column("order_id")],
                replica_identity: ReplicaIdentity::Full,
            },
        );
        (src, relations)
    }

    fn line(id: &str, order: &str) -> crate::pgoutput::Tuple {
        use crate::pgoutput::TupleValue;
        crate::pgoutput::Tuple(vec![
            TupleValue::Text(id.as_bytes().to_vec()),
            TupleValue::Text(b"99".to_vec()),
            TupleValue::Text(order.as_bytes().to_vec()),
        ])
    }

    #[test]
    fn a_second_level_row_names_the_intermediate_rows_it_moved_between() {
        let (mut src, relations) = lines_source();
        assert!(src.is_configured("public", "lines"));
        let moved = Message::Update(crate::pgoutput::Update {
            rel_id: 8,
            old_tuple: Some(OldTuple::Full(line("5", "10"))),
            new_tuple: line("5", "11"),
        });
        match src.classify(&moved, &relations).expect("classified") {
            Classified::NamesByChild {
                parent,
                field,
                child_keys,
            } => {
                assert_eq!(parent, ("public".to_string(), "customers".to_string()));
                assert_eq!(field, "orders", "held under the collection it nests in");
                assert_eq!(
                    child_keys,
                    vec![json!(11), json!(10)],
                    "read by its own foreign key, both images, never by the \
                     intermediate's customer_id"
                );
            }
            _ => panic!("a second-level row names intermediate rows, not a document"),
        }
        let deleted = Message::Delete(crate::pgoutput::Delete {
            rel_id: 8,
            key_tuple: OldTuple::Full(line("5", "10")),
        });
        assert!(matches!(
            src.classify(&deleted, &relations).expect("classified"),
            Classified::NamesByChild { child_keys, .. } if child_keys == vec![json!(10)]
        ));
    }

    #[test]
    fn the_intermediate_row_still_names_its_root() {
        let (mut src, relations) = lines_source();
        let moved = update(
            Some(OldTuple::Full(row("10", Some("1")))),
            row("10", Some("2")),
        );
        assert_eq!(
            named_parents(src.classify(&moved, &relations).expect("classified")),
            vec![json!(2), json!(1)]
        );
    }

    #[test]
    fn a_child_moved_to_another_parent_names_the_one_it_left_too() {
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Full);
        let moved = update(
            Some(OldTuple::Full(row("10", Some("1")))),
            row("10", Some("2")),
        );
        assert_eq!(
            named_parents(src.classify(&moved, &relations).expect("classified")),
            vec![json!(2), json!(1)],
            "the parent the order left still embeds it until it is re-read"
        );
    }

    #[test]
    fn a_child_update_without_the_old_foreign_key_names_the_new_parent_only() {
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Default);
        // Default replica identity: the key image carries NULL for the rest.
        let rekeyed = update(Some(OldTuple::Key(row("9", None))), row("10", Some("2")));
        assert_eq!(
            named_parents(src.classify(&rekeyed, &relations).expect("classified")),
            vec![json!(2)]
        );
        let unmoved = update(
            Some(OldTuple::Full(row("10", Some("2")))),
            row("10", Some("2")),
        );
        assert_eq!(
            named_parents(src.classify(&unmoved, &relations).expect("classified")),
            vec![json!(2)],
            "one parent is named once"
        );
    }

    #[test]
    fn a_child_detached_from_its_parent_names_the_one_it_left() {
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Full);
        let detached = update(Some(OldTuple::Full(row("10", Some("1")))), row("10", None));
        assert_eq!(
            named_parents(src.classify(&detached, &relations).expect("classified")),
            vec![json!(1)],
            "a NULL foreign key is a row with no parent, and the one it left \
             still embeds it until it is re-read"
        );
    }

    #[test]
    fn a_child_with_no_parent_names_nobody() {
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Full);
        let inserted = Message::Insert(crate::pgoutput::Insert {
            rel_id: 7,
            new_tuple: row("10", None),
        });
        assert_eq!(
            named_parents(src.classify(&inserted, &relations).expect("classified")),
            Vec::<serde_json::Value>::new()
        );
        let deleted = Message::Delete(crate::pgoutput::Delete {
            rel_id: 7,
            key_tuple: OldTuple::Full(row("10", None)),
        });
        assert_eq!(
            named_parents(src.classify(&deleted, &relations).expect("classified")),
            Vec::<serde_json::Value>::new()
        );
    }

    #[test]
    fn a_counted_row_detached_from_its_parent_names_the_one_it_left() {
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Full);
        let customers = ("public".to_string(), "customers".to_string());
        src.cfg.children.clear();
        src.cfg.aggregates.insert(
            customers,
            vec![
                pg2osync_core::aggregate::AggregateSpec::new(
                    "public.orders",
                    "order_count",
                    "customer_id",
                    "id",
                )
                .expect("a qualified aggregate"),
            ],
        );
        let detached = update(Some(OldTuple::Full(row("10", Some("1")))), row("10", None));
        assert_eq!(
            named_parents(src.classify(&detached, &relations).expect("classified")),
            vec![json!(1)]
        );
    }

    #[test]
    fn a_child_delete_that_does_not_carry_the_foreign_key_is_an_error() {
        // Default replica identity: the key image holds only the primary key,
        // so the parent the row was deleted from is named nowhere.
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Default);
        let deleted = Message::Delete(crate::pgoutput::Delete {
            rel_id: 7,
            key_tuple: OldTuple::Key(row("10", None)),
        });
        assert!(src.classify(&deleted, &relations).is_err());
    }

    #[test]
    fn a_many_to_many_child_without_its_own_key_is_an_error() {
        let (mut src, relations) = orders_child_source(ReplicaIdentity::Full);
        let customers = ("public".to_string(), "customers".to_string());
        let spec = &mut src.cfg.children.get_mut(&customers).expect("orders")[0];
        let mut through =
            pg2osync_core::children::Through::new("public.customer_orders", "order_id")
                .expect("a qualified junction");
        through.child_key = "customer_id".into();
        spec.through = Some(through);
        let inserted = Message::Insert(crate::pgoutput::Insert {
            rel_id: 7,
            new_tuple: row("10", None),
        });
        assert!(src.classify(&inserted, &relations).is_err());
    }

    #[test]
    fn a_child_table_is_ours_even_though_it_is_not_a_document() {
        let mut cfg = source(&["public.customers"]).cfg;
        cfg.child_parents.insert(
            ("public".into(), "orders".into()),
            ("public".into(), "customers".into()),
        );
        let src = WalSource::new(cfg);
        assert!(
            src.is_configured("public", "orders"),
            "a child row is not a document, but dropping it would stop its parent \
             from being re-read"
        );
    }

    #[tokio::test]
    async fn truncate_discards_earlier_pending_parent_and_tracks_child_truncate() {
        let (src, relations) = orders_child_source(ReplicaIdentity::Full);
        let customers = ("public".to_string(), "customers".to_string());
        let parent_rel = crate::pgoutput::Relation {
            rel_id: 10,
            schema: "public".into(),
            name: "customers".into(),
            replica_identity: ReplicaIdentity::Full,
            columns: vec![crate::pgoutput::RelationColumn {
                name: "id".into(),
                type_oid: 20,
                typmod: -1,
                in_replica_identity: true,
            }],
        };
        let mut relations = relations;
        relations.insert(10, parent_rel);
        let (tx, mut rx) = pg2osync_core::event_channel(16, usize::MAX);
        let mut pending = crate::children::Pending::default();
        let mut parent_toast_meta = HashMap::new();
        let mut child_parents_truncated = std::collections::BTreeSet::new();

        // INSERT parent(1); TRUNCATE parent; -> pending parent is discarded and
        // cannot resurrect after TableTruncated.
        pending.hold_parent(
            customers.clone(),
            pg2osync_core::event::RowChange {
                schema: "public".into(),
                table: "customers".into(),
                kind: pg2osync_core::event::RowKind::Insert {
                    pk: json!(1),
                    doc: json!({"id": 1}),
                },
                version: Some(1),
            },
        );
        pending.name_parent(customers.clone(), json!(2));
        src.handle_truncate(
            &[10],
            &relations,
            &mut pending,
            &mut parent_toast_meta,
            &mut child_parents_truncated,
            &tx,
            Some(1),
        )
        .await
        .unwrap();
        assert!(pending.is_empty(), "earlier parent/child writes cleared");
        assert!(matches!(
            rx.try_recv().unwrap(),
            ChangeEvent::TableTruncated { ref table, .. } if table == "customers"
        ));

        // Same key written AFTER TRUNCATE must not be dropped by stale `seen`.
        pending.name_parent(customers.clone(), json!(2));
        assert_eq!(pending.len(), 1);

        // TRUNCATE child alone marks parent for refresh at COMMIT.
        src.handle_truncate(
            &[7],
            &relations,
            &mut pending,
            &mut parent_toast_meta,
            &mut child_parents_truncated,
            &tx,
            Some(2),
        )
        .await
        .unwrap();
        assert!(child_parents_truncated.contains(&customers));
        let _ = rx.try_recv().unwrap();

        // TRUNCATE parent CASCADE drops both and clears the child-truncate refresh.
        pending.hold_parent(
            customers.clone(),
            pg2osync_core::event::RowChange {
                schema: "public".into(),
                table: "customers".into(),
                kind: pg2osync_core::event::RowKind::Insert {
                    pk: json!(3),
                    doc: json!({"id": 3}),
                },
                version: Some(3),
            },
        );
        src.handle_truncate(
            &[10, 7],
            &relations,
            &mut pending,
            &mut parent_toast_meta,
            &mut child_parents_truncated,
            &tx,
            Some(3),
        )
        .await
        .unwrap();
        assert!(pending.is_empty());
        assert!(child_parents_truncated.is_empty());
    }

    #[test]
    fn toast_column_filter_respects_projection_and_raw_rule_flag() {
        let excluded = ToastColumnFilter {
            include: None,
            exclude: vec!["body".into()],
            needs_all_raw: false,
        };
        assert!(!excluded.needs("body"));
        assert!(excluded.needs("title"));

        let included = ToastColumnFilter {
            include: Some(vec!["title".into()]),
            exclude: vec![],
            needs_all_raw: false,
        };
        assert!(!included.needs("body"));
        assert!(included.needs("title"));

        let raw_rule = ToastColumnFilter {
            include: Some(vec!["title".into()]),
            exclude: vec!["body".into()],
            needs_all_raw: true,
        };
        assert!(raw_rule.needs("body"));
    }

    #[tokio::test]
    async fn on_connected_waits_for_late_handshake_and_stays_false_on_refusal() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let (_shut_tx, shut_rx) = tokio::sync::watch::channel(false);
        let (start_tx, start_rx) = tokio::sync::oneshot::channel::<std::result::Result<(), &str>>();
        let handle = tokio::spawn(async move {
            wait_for_replication_start(async { start_rx.await.unwrap() }, Some(&tx), &shut_rx).await
        });
        tokio::task::yield_now().await;
        assert!(
            !*rx.borrow(),
            "must stay false until START_REPLICATION is accepted"
        );
        start_tx.send(Ok(())).unwrap();
        assert_eq!(handle.await.unwrap(), Ok(true));
        assert!(*rx.borrow(), "must turn true once accepted");

        // Refused handshake never signals connected.
        let (tx2, rx2) = tokio::sync::watch::channel(false);
        let (_shut_tx2, shut_rx2) = tokio::sync::watch::channel(false);
        let err = wait_for_replication_start(
            async { Err::<(), _>("authentication failed") },
            Some(&tx2),
            &shut_rx2,
        )
        .await;
        assert_eq!(err, Err("authentication failed"));
        assert!(
            !*rx2.borrow(),
            "refused handshake must never signal connected"
        );
    }

    #[test]
    fn old_row_stream_guard_halts_only_when_needed_data_is_missing() {
        use crate::pgoutput::{
            Delete, Message, OldTuple, Relation, RelationColumn, ReplicaIdentity, Tuple,
            TupleValue, Update,
        };
        use pg2osync_core::tables::{OldRow, SharedTables, TableSet};

        let make_rel = |ident: ReplicaIdentity| Relation {
            rel_id: 1,
            schema: "public".into(),
            name: "m".into(),
            replica_identity: ident,
            columns: vec![
                RelationColumn {
                    name: "id".into(),
                    type_oid: 23,
                    typmod: -1,
                    in_replica_identity: true,
                },
                RelationColumn {
                    name: "fk".into(),
                    type_oid: 23,
                    typmod: -1,
                    in_replica_identity: ident == ReplicaIdentity::Full,
                },
            ],
        };
        let make_source = |needs: OldRow| {
            let mut old_rows = HashMap::new();
            old_rows.insert(("public".into(), "m".into()), needs);
            WalSource::new(WalSourceConfig {
                host: String::new(),
                port: 5432,
                user: String::new(),
                password: String::new(),
                database: String::new(),
                slot_name: "s".into(),
                publication: "p".into(),
                tables: SharedTables::new(TableSet {
                    tables: vec![("public".into(), "m".into())],
                    old_rows,
                    ..Default::default()
                }),
                start_lsn: None,
                admin_url: None,
                tls: Default::default(),
                children: HashMap::new(),
                aggregates: HashMap::new(),
                child_parents: HashMap::new(),
                parent_pk_columns: HashMap::new(),
                durable: None,
                application_name: None,
                auto_recover_lost_slot: true,
                toast_column_filter: HashMap::new(),
                toast_readbacks: None,
                waiting_for_commit: None,
                expected_read_server: None,
                version_base: pg2osync_core::stream_state::VersionBase::ZERO,
                on_connected: None,
            })
        };

        let full_rel = make_rel(ReplicaIdentity::Full);
        let default_rel = make_rel(ReplicaIdentity::Default);
        let mut rels_full = HashMap::new();
        rels_full.insert(1, full_rel);
        let mut rels_def = HashMap::new();
        rels_def.insert(1, default_rel);

        let upd_no_old = Message::Update(Update {
            rel_id: 1,
            old_tuple: None,
            new_tuple: Tuple(vec![
                TupleValue::Text(b"1".to_vec()),
                TupleValue::Text(b"2".to_vec()),
            ]),
        });
        let del_key = Message::Delete(Delete {
            rel_id: 1,
            key_tuple: OldTuple::Key(Tuple(vec![
                TupleValue::Text(b"1".to_vec()),
                TupleValue::Null,
            ])),
        });

        let no_leaves = std::collections::HashSet::new();

        // Nothing needed: never halts.
        let src_none = make_source(OldRow::default());
        assert!(
            src_none
                .check_old_row_present(&upd_no_old, &rels_full, &no_leaves)
                .is_ok()
        );
        assert!(
            src_none
                .check_old_row_present(&del_key, &rels_def, &no_leaves)
                .is_ok()
        );

        // Whole old row needed: update without old tuple halts and cites partition rule.
        let src_whole = make_source(OldRow {
            whole: vec!["fan-out".into()],
            columns: vec![],
        });
        let err = src_whole
            .check_old_row_present(&upd_no_old, &rels_full, &no_leaves)
            .unwrap_err()
            .to_string();
        assert!(err.contains("partition"), "{err}");
        assert!(err.contains("ALTER TABLE"), "{err}");

        // Column-only need: key tuple lacking column halts.
        let src_col = make_source(OldRow {
            whole: vec![],
            columns: vec![("fk".into(), "its parent".into())],
        });
        assert!(
            src_col
                .check_old_row_present(&del_key, &rels_def, &no_leaves)
                .is_err()
        );

        // Column-only need without validated index leaf: missing old tuple halts.
        assert!(
            src_col
                .check_old_row_present(&upd_no_old, &rels_full, &no_leaves)
                .is_err()
        );

        // Column-only need with validated USING INDEX leaf for this root: allowed.
        let mut idx_leaves = std::collections::HashSet::new();
        idx_leaves.insert(("public".to_string(), "m".to_string()));
        assert!(
            src_col
                .check_old_row_present(&upd_no_old, &rels_full, &idx_leaves)
                .is_ok()
        );
    }
}
