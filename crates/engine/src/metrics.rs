//! Minimal Prometheus text exposition served over a tiny TCP listener.
//!
//! Hand-rolled instead of pulling prometheus/axum: six counters and one
//! histogram summary do not justify the dependency weight (YAGNI).
//!
//! One process may run several sources, so what is served is a [`Registry`]
//! of them rather than one source's counters: the exposition is assembled
//! once, with `source` on every series, and health is answered per source.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub struct Metrics {
    pub events_total: Mutex<HashMap<String, AtomicU64>>,
    pub batches_flushed: AtomicU64,
    /// Reads of the source database to complete updates whose unchanged
    /// TOASTed columns arrived as markers.
    pub toast_readbacks_total: std::sync::Arc<AtomicU64>,
    /// 1 while the source is waiting for a decoded commit's xid to become
    /// visible in a primary snapshot (e.g. synchronous standby wait), 0 otherwise.
    pub waiting_for_commit: std::sync::Arc<AtomicU64>,
    pub sink_errors_total: AtomicU64,
    /// HTTP 401/403 failures returned by the target sink.
    pub sink_auth_errors_total: AtomicU64,
    /// 1 while the sink is failing authentication/authorization, which makes
    /// `/healthz/<name>` return 503 so probes reflect a bad credential.
    sink_auth_failed: AtomicBool,
    /// True once a stream runs with a lease holder; gates `pg2osync_lease_state`.
    lease_tracked: AtomicBool,
    /// Current lease state (`LeaseState` code).
    lease_state: AtomicU8,
    /// Holder name this pipeline is waiting on before taking the lease.
    lease_waiting_for: Mutex<Option<String>>,
    /// Documents the target refused and that were recorded rather than written.
    /// Non-zero means data is in the quarantine store and not in the index.
    pub rejected_total: AtomicU64,
    /// Values a configured transform could not convert, indexed as they
    /// arrived. Non-zero means the index holds a shape the configuration did
    /// not ask for — usually a wrong `date` format, or a column that is not
    /// what it looks like.
    pub transform_unconverted_total: AtomicU64,
    /// Tables whose shape changed under the running pipeline, by qualified
    /// name. Applying the change is refused, so this is how an operator learns
    /// that the index and the table now disagree; before it, the only report
    /// was a log line nothing can alert on.
    pub schema_drift_total: Mutex<HashMap<String, AtomicU64>>,
    /// Configuration reloads by outcome: `applied`, `invalid` (the file did
    /// not load, so nothing changed), `refused` (something in it needs a
    /// restart or a rebuild, and the running definition was kept) or `failed`.
    /// A pipeline whose file is edited by a deployment tool is one an alert
    /// should be able to ask this of.
    pub config_reloads_total: Mutex<HashMap<String, AtomicU64>>,
    pub reconnects_total: AtomicU64,
    /// 1 while the source is streaming, 0 while it is being retried. The
    /// counter says how often it broke; this says whether it is broken now.
    pub source_connected: AtomicU64,
    /// end-to-end latency samples in ms (commit -> indexed), capped ring
    pub latencies_ms: Mutex<Vec<u64>>,
    /// Highest source position seen, as the source's numeric projection.
    pub position_current: AtomicU64,
    /// Highest position durably checkpointed, in the same projection.
    pub position_confirmed: AtomicU64,
    /// Whether the pipeline can draw its positions as numbers at all. Without
    /// that the gauges stay absent: a zero would read as caught up, where an
    /// absent series reads as no data.
    position_gauges: AtomicBool,
    /// What each replication slot on the source is holding, refreshed by a
    /// poller rather than counted here.
    ///
    /// This is the number that takes a database down, and nothing else here
    /// reports it: `position_lag` is the gap between received and checkpointed,
    /// which stays kilobytes even while a slot pins gigabytes.
    pub slots: Mutex<Vec<SlotState>>,
    /// 1 while this source's configured replication slot is invalidated.
    slot_lost: AtomicBool,
    /// 1 while recovery is incomplete (pending sweep, unsweepable table,
    /// refused deletes, history divergence, or 24h auto-recovery cap hit).
    recovery_incomplete: AtomicBool,
    /// Where this source is in its life, as a number so it can be read
    /// without a lock from a scrape or a health probe.
    state: AtomicU8,
    /// What comparing the index with the tables has found, unset where
    /// nothing is compared.
    verify: Mutex<Option<VerifyStatus>>,
}

/// What the passes over one table have counted.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct VerifyCounts {
    pub rows: u64,
    pub documents: u64,
    pub missing: u64,
    pub different: u64,
    pub orphan: u64,
    pub repaired: u64,
    /// Missing documents the target did not take yet: it still keeps the
    /// marker of a delete.
    pub awaiting_delete_marker: u64,
    /// Kept changing for as long as they were looked at.
    pub unsettled: u64,
    /// Found, but not repaired within the time a repair has.
    pub expired: u64,
    /// Repairs that a newer write of the document has overtaken.
    pub superseded: u64,
    /// Documents of which it cannot be told whether their row is there.
    pub unjudged: u64,
    /// Repairs that left the document unequal to what was written.
    pub never_equal: u64,
}

impl VerifyCounts {
    pub fn add(&mut self, other: &Self) {
        self.rows += other.rows;
        self.documents += other.documents;
        self.missing += other.missing;
        self.different += other.different;
        self.orphan += other.orphan;
        self.repaired += other.repaired;
        self.awaiting_delete_marker += other.awaiting_delete_marker;
        self.unsettled += other.unsettled;
        self.expired += other.expired;
        self.superseded += other.superseded;
        self.unjudged += other.unjudged;
        self.never_equal += other.never_equal;
    }
}

/// The comparing task of one source, as `/status` and `/metrics` show it.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct VerifyStatus {
    pub running: bool,
    /// Waiting for the pipeline, which is further behind than allowed.
    pub paused: bool,
    /// When the last complete pass ended, in seconds since 1970.
    pub last_completed: Option<u64>,
    /// The pass under way, or the last one, by `[sync]` section.
    pub pass: BTreeMap<String, VerifyCounts>,
    /// What this process has counted since it started.
    pub totals: BTreeMap<String, VerifyCounts>,
    /// What the pass leaves out, by section, and why.
    pub not_compared: BTreeMap<String, String>,
}

/// One replication slot as the source describes it.
#[derive(Debug, Clone)]
pub struct SlotState {
    pub name: String,
    pub active: bool,
    /// WAL the slot forbids recycling (from `restart_lsn`), in bytes. `None`
    /// when the slot has never reserved a position.
    pub retained_bytes: Option<u64>,
    /// WAL between the server head and `confirmed_flush_lsn`, in bytes.
    pub confirmed_lag_bytes: Option<u64>,
    /// How much more WAL can be written before the slot is lost; negative once
    /// past `max_slot_wal_keep_size`. The server leaves this null when
    /// `max_slot_wal_keep_size` is unlimited — which is precisely the case that
    /// fills a disk, so its absence is the warning.
    pub safe_wal_size: Option<i64>,
    /// `reserved`, `extended`, `unreserved` or `lost`.
    pub wal_status: String,
    /// Non-NULL on PostgreSQL 17+ when the slot has been invalidated.
    pub invalidation_reason: Option<String>,
}

impl SlotState {
    pub fn is_lost(&self) -> bool {
        self.wal_status == "lost" || self.invalidation_reason.is_some()
    }
}

/// Where one source is in its life.
///
/// The process runs several of them and they fail apart from each other, so
/// "is the pipeline up" is no longer a question with one answer: this is what
/// a scrape and a per-source health probe both read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceState {
    /// Registered, doing its setup: connecting, bootstrapping, ensuring
    /// indices exist.
    Starting,
    /// Streaming with an initial load still copying rows beside it.
    Loading,
    Streaming,
    /// The stream broke and the retry policy has not given up.
    Reconnecting,
    /// It stopped and will not come back without a restart.
    Halted,
    /// It drained on a shutdown signal.
    Stopped,
}

impl SourceState {
    /// Every state, so the state set can report a 0 for the ones this source
    /// is not in. A series that simply disappears leaves an alert evaluating
    /// its last value for as long as the scraper remembers it.
    pub const ALL: [SourceState; 6] = [
        Self::Starting,
        Self::Loading,
        Self::Streaming,
        Self::Reconnecting,
        Self::Halted,
        Self::Stopped,
    ];
}

/// Lease ownership state exported as `pg2osync_lease_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LeaseState {
    /// Initial lease write has not succeeded yet.
    Pending = 0,
    /// Lease is renewed inside its deadline and writes are allowed.
    Held = 1,
    /// Renewal missed its deadline; writes are stopped until reclaimed.
    Fenced = 2,
    /// Another pipeline took over the lease; this pipeline must stop.
    Lost = 3,
}

impl LeaseState {
    fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Held,
            2 => Self::Fenced,
            3 => Self::Lost,
            _ => Self::Pending,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Held => "held",
            Self::Fenced => "fenced",
            Self::Lost => "lost",
        }
    }
}

impl SourceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Loading => "loading",
            Self::Streaming => "streaming",
            Self::Reconnecting => "reconnecting",
            Self::Halted => "halted",
            Self::Stopped => "stopped",
        }
    }

    /// Whether the source is still expected to produce data. A health probe
    /// asks exactly this.
    pub fn is_live(self) -> bool {
        !matches!(self, Self::Halted | Self::Stopped)
    }

    fn code(self) -> u8 {
        match self {
            Self::Starting => 0,
            Self::Loading => 1,
            Self::Streaming => 2,
            Self::Reconnecting => 3,
            Self::Halted => 4,
            Self::Stopped => 5,
        }
    }

    fn from_code(code: u8) -> Self {
        Self::ALL
            .into_iter()
            .find(|state| state.code() == code)
            .unwrap_or(Self::Starting)
    }
}

pub type SharedMetrics = Arc<Metrics>;

impl Metrics {
    pub fn incr_event(&self, kind: &str) {
        self.incr_event_by(kind, 1);
    }

    pub fn incr_event_by(&self, kind: &str, n: u64) {
        self.events_total
            .lock()
            .unwrap()
            .entry(kind.to_string())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(n, Ordering::Relaxed);
    }

    /// `table` is the qualified `schema.table` the drift was observed on.
    pub fn incr_schema_drift(&self, table: &str) {
        self.schema_drift_total
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    /// `result` is one reload's outcome, one of the four documented above.
    pub fn incr_config_reload(&self, result: &str) {
        self.config_reloads_total
            .lock()
            .unwrap()
            .entry(result.to_string())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    fn waits_for_commit(&self) -> bool {
        self.waiting_for_commit.load(Ordering::Relaxed) != 0
    }

    pub fn set_source_connected(&self, connected: bool) {
        self.source_connected
            .store(u64::from(connected), Ordering::Relaxed);
    }

    pub fn set_current_position(&self, token: u64) {
        self.position_current.store(token, Ordering::Relaxed);
    }

    pub fn set_confirmed_position(&self, token: u64) {
        self.position_confirmed.store(token, Ordering::Relaxed);
    }

    /// Expose the position gauges, for a pipeline that has a projection.
    ///
    /// Said once at the start rather than inferred from a first value: an idle
    /// pipeline that has seen no position yet still has gauges to show.
    pub fn report_positions(&self) {
        self.position_gauges.store(true, Ordering::Relaxed);
    }

    /// Replace what is known about the source's slots.
    ///
    /// Wholesale rather than per slot: a slot that has been dropped must stop
    /// being reported, and a stale gauge for it would keep an alert firing
    /// against something that no longer exists.
    pub fn set_slots(&self, slots: Vec<SlotState>) {
        *self.slots.lock().unwrap() = slots;
    }

    pub fn set_slot_lost(&self, lost: bool) {
        self.slot_lost.store(lost, Ordering::Relaxed);
    }

    pub fn slot_lost(&self) -> bool {
        self.slot_lost.load(Ordering::Relaxed)
    }

    pub fn set_recovery_incomplete(&self, incomplete: bool) {
        self.recovery_incomplete
            .store(incomplete, Ordering::Relaxed);
    }

    pub fn recovery_incomplete(&self) -> bool {
        self.recovery_incomplete.load(Ordering::Relaxed)
    }

    pub fn set_state(&self, state: SourceState) {
        self.state.store(state.code(), Ordering::Relaxed);
    }

    pub fn set_sink_auth_failed(&self, failed: bool) {
        self.sink_auth_failed.store(failed, Ordering::Relaxed);
    }

    pub fn sink_auth_failed(&self) -> bool {
        self.sink_auth_failed.load(Ordering::Relaxed)
    }

    pub fn set_lease_state(&self, state: LeaseState) {
        self.lease_tracked.store(true, Ordering::Relaxed);
        self.lease_state.store(state as u8, Ordering::Relaxed);
    }

    pub fn set_lease_waiting(&self, waiting_for: Option<&str>) {
        *self
            .lease_waiting_for
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = waiting_for.map(str::to_string);
    }

    pub fn lease_waiting_for(&self) -> Option<String> {
        self.lease_waiting_for
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn lease_state(&self) -> Option<LeaseState> {
        if self.lease_tracked.load(Ordering::Relaxed) {
            Some(LeaseState::from_code(
                self.lease_state.load(Ordering::Relaxed),
            ))
        } else {
            None
        }
    }

    pub fn state(&self) -> SourceState {
        SourceState::from_code(self.state.load(Ordering::Relaxed))
    }

    /// Change what is known about the comparing task; the first call is what
    /// makes it appear at all.
    pub fn update_verify(&self, change: impl FnOnce(&mut VerifyStatus)) {
        change(
            self.verify
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get_or_insert_default(),
        );
    }

    pub fn verify_status(&self) -> Option<VerifyStatus> {
        self.verify
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn write_verify_series(&self, out: &mut Exposition, src: &str) {
        let Some(status) = self.verify_status() else {
            return;
        };
        out.push(
            "pg2osync_verify_running",
            "1 while a pass is under way",
            "gauge",
            src,
            u8::from(status.running),
        );
        out.push(
            "pg2osync_verify_paused",
            "1 while a pass waits for the pipeline to catch up",
            "gauge",
            src,
            u8::from(status.paused),
        );
        if let Some(at) = status.last_completed {
            out.push(
                "pg2osync_verify_last_completed_timestamp_seconds",
                "When the last complete pass ended",
                "gauge",
                src,
                at,
            );
        }
        for (table, counts) in &status.totals {
            let labels = format!("{src},table=\"{table}\"");
            for (name, help, value) in [
                (
                    "pg2osync_verify_rows_total",
                    "Rows compared with their documents",
                    counts.rows,
                ),
                (
                    "pg2osync_verify_documents_total",
                    "Documents looked up for a row",
                    counts.documents,
                ),
                (
                    "pg2osync_verify_repairs_total",
                    "Documents written or deleted to match the tables",
                    counts.repaired,
                ),
                (
                    "pg2osync_verify_awaiting_delete_marker_total",
                    "Repairs left to a later pass by the marker of a delete",
                    counts.awaiting_delete_marker,
                ),
                (
                    "pg2osync_verify_unsettled_total",
                    "Documents that changed for as long as they were looked at",
                    counts.unsettled,
                ),
                (
                    "pg2osync_verify_superseded_total",
                    "Repairs that a newer write of the document overtook",
                    counts.superseded,
                ),
                (
                    "pg2osync_verify_expired_total",
                    "Differences not repaired within the time a repair has",
                    counts.expired,
                ),
                (
                    "pg2osync_verify_unjudged_total",
                    "Documents of which it cannot be told whether their row is there",
                    counts.unjudged,
                ),
                (
                    "pg2osync_verify_never_equal_total",
                    "Repairs that left the document unequal to what was written",
                    counts.never_equal,
                ),
            ] {
                out.push(name, help, "counter", &labels, value);
            }
            for (kind, value) in [
                ("missing", counts.missing),
                ("different", counts.different),
                ("orphan", counts.orphan),
            ] {
                out.push(
                    "pg2osync_verify_differences_total",
                    "Documents that differ from the tables",
                    "counter",
                    &format!("{labels},kind=\"{kind}\""),
                    value,
                );
            }
        }
        for (table, counts) in &status.pass {
            out.push(
                "pg2osync_verify_pass_rows",
                "Rows the pass under way, or the last one, has compared",
                "gauge",
                &format!("{src},table=\"{table}\""),
                counts.rows,
            );
        }
        for (table, why) in &status.not_compared {
            let reason = why
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', " ");
            out.push(
                "pg2osync_verify_not_compared",
                "1 for what a pass leaves out, with the reason",
                "gauge",
                &format!("{src},table=\"{table}\",reason=\"{reason}\""),
                1,
            );
        }
    }

    pub fn record_latency(&self, ms: u64) {
        let mut l = self.latencies_ms.lock().unwrap();
        if l.len() < 10_000 {
            l.push(ms);
        }
    }

    /// Add this source's series to a shared exposition.
    ///
    /// Rendering to a string per source and concatenating would repeat every
    /// family's `# HELP` and `# TYPE` and scatter its series, which no scraper
    /// accepts. The families are shared instead, and the source a series came
    /// from is a label on it.
    pub fn write_series(&self, out: &mut Exposition, source: &str) {
        // a source name is `^[A-Za-z0-9_-]+$`, so nothing in it needs escaping
        let src = format!("source=\"{source}\"");
        self.write_verify_series(out, &src);
        for (kind, count) in self.events_total.lock().unwrap().iter() {
            out.push(
                "pg2osync_events_total",
                "Change events received from the source",
                "counter",
                &format!("{src},type=\"{kind}\""),
                count.load(Ordering::Relaxed),
            );
        }
        out.push(
            "pg2osync_batches_flushed",
            "Batches written to the sink",
            "counter",
            &src,
            self.batches_flushed.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_toast_readbacks_total",
            "Reads of the source to complete unchanged TOASTed columns",
            "counter",
            &src,
            self.toast_readbacks_total.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_waiting_for_commit",
            "1 while waiting for a decoded commit to become visible in a primary snapshot, 0 otherwise",
            "gauge",
            &src,
            self.waiting_for_commit.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_sink_errors_total",
            "Sink write failures",
            "counter",
            &src,
            self.sink_errors_total.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_sink_auth_errors_total",
            "Sink authentication or authorization failures (HTTP 401/403)",
            "counter",
            &src,
            self.sink_auth_errors_total.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_sink_auth_failed",
            "1 while the sink is failing authentication or authorization, 0 otherwise",
            "gauge",
            &src,
            u8::from(self.sink_auth_failed.load(Ordering::Relaxed)),
        );
        out.push(
            "pg2osync_recovery_incomplete",
            "1 while documents of deleted rows may be left because a sweep cannot run, 0 otherwise",
            "gauge",
            &src,
            u8::from(self.recovery_incomplete()),
        );
        if self.lease_tracked.load(Ordering::Relaxed) {
            out.push(
                "pg2osync_lease_state",
                "Lease state: 0=pending, 1=held, 2=fenced, 3=lost",
                "gauge",
                &src,
                self.lease_state.load(Ordering::Relaxed),
            );
            let waiting = self.lease_waiting_for();
            match waiting {
                Some(holder) => {
                    let escaped = holder.replace('\\', "\\\\").replace('"', "\\\"");
                    out.push(
                        "pg2osync_lease_waiting",
                        "1 while waiting for another pipeline's lease to stop moving, 0 otherwise",
                        "gauge",
                        &format!("{src},holder=\"{escaped}\""),
                        1,
                    );
                }
                None => {
                    out.push(
                        "pg2osync_lease_waiting",
                        "1 while waiting for another pipeline's lease to stop moving, 0 otherwise",
                        "gauge",
                        &src,
                        0,
                    );
                }
            }
        }
        out.push(
            "pg2osync_rejected_total",
            "Documents the target refused that were quarantined instead of written",
            "counter",
            &src,
            self.rejected_total.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_transform_unconverted_total",
            "Values a configured transform could not convert, indexed as they were",
            "counter",
            &src,
            self.transform_unconverted_total.load(Ordering::Relaxed),
        );
        for (table, count) in self.schema_drift_total.lock().unwrap().iter() {
            out.push(
                "pg2osync_schema_drift_total",
                "Times a table's columns changed under the running pipeline; the change is \
                 never applied, so the index and the table disagree until the index is rebuilt",
                "counter",
                &format!("{src},table=\"{table}\""),
                count.load(Ordering::Relaxed),
            );
        }
        for (result, count) in self.config_reloads_total.lock().unwrap().iter() {
            out.push(
                "pg2osync_config_reloads_total",
                "Configuration reloads by outcome: applied, invalid, refused or failed",
                "counter",
                &format!("{src},result=\"{result}\""),
                count.load(Ordering::Relaxed),
            );
        }
        out.push(
            "pg2osync_reconnects_total",
            "Source reconnect attempts",
            "counter",
            &src,
            self.reconnects_total.load(Ordering::Relaxed),
        );
        out.push(
            "pg2osync_source_connected",
            "1 while the source is streaming, 0 while reconnecting",
            "gauge",
            &src,
            self.source_connected.load(Ordering::Relaxed),
        );
        let state = self.state();
        for known in SourceState::ALL {
            // A state set rather than a number: an alert wants to name
            // `halted`, not remember which integer stood for it.
            out.push(
                "pg2osync_source_state",
                "Where a source is: starting, loading, streaming, reconnecting, halted or stopped",
                "gauge",
                &format!("{src},state=\"{}\"", known.as_str()),
                u8::from(known == state),
            );
        }
        for slot in self.slots.lock().unwrap().iter() {
            // the slot carries its source as well as its name: two hosts can
            // each have a slot called pg2osync_slot
            let labels = format!("{src},slot=\"{}\"", slot.name);
            if let Some(bytes) = slot.retained_bytes {
                out.push(
                    "pg2osync_slot_retained_bytes",
                    "WAL bytes a replication slot forbids the source from recycling (restart_lsn)",
                    "gauge",
                    &labels,
                    bytes,
                );
            }
            if let Some(bytes) = slot.confirmed_lag_bytes {
                out.push(
                    "pg2osync_slot_confirmed_lag_bytes",
                    "WAL bytes between the source head and confirmed_flush_lsn",
                    "gauge",
                    &labels,
                    bytes,
                );
            }
            if let Some(bytes) = slot.safe_wal_size {
                out.push(
                    "pg2osync_slot_safe_wal_size_bytes",
                    "WAL bytes that may still be written before the slot is lost; \
                     absent when max_slot_wal_keep_size is unlimited",
                    "gauge",
                    &labels,
                    bytes,
                );
            }
            out.push(
                "pg2osync_slot_active",
                "1 while something is streaming the slot",
                "gauge",
                &labels,
                u8::from(slot.active),
            );
            out.push(
                "pg2osync_slot_lost",
                "1 when the slot is invalidated (wal_status=lost or invalidation_reason set)",
                "gauge",
                &labels,
                u8::from(slot.is_lost()),
            );
            for known in ["reserved", "extended", "unreserved", "lost"] {
                out.push(
                    "pg2osync_slot_wal_status",
                    "The source's own assessment of the slot: reserved, extended, \
                     unreserved or lost",
                    "gauge",
                    &format!("{labels},status=\"{known}\""),
                    u8::from(slot.wal_status == known),
                );
            }
        }
        let lat = self.latencies_ms.lock().unwrap();
        if !lat.is_empty() {
            let mut sorted = lat.clone();
            sorted.sort_unstable();
            let q = |p: usize| sorted[(p * (sorted.len() - 1)) / 100];
            // one line per quantile: a summary with several quantiles on a
            // single line is not valid exposition format
            for (label, p) in [("0.5", 50usize), ("0.9", 90), ("0.99", 99)] {
                out.push(
                    "pg2osync_latency_ms",
                    "End-to-end sync latency (commit->indexed)",
                    "summary",
                    &format!("{src},quantile=\"{label}\""),
                    q(p),
                );
            }
            // `_count` belongs to the summary rather than being a family of
            // its own, so it carries no HELP or TYPE and stays in this block
            out.push_line(
                "pg2osync_latency_ms",
                format!("pg2osync_latency_ms_count{{{src}}} {}", sorted.len()),
            );
        }
        drop(lat);
        if !self.position_gauges.load(Ordering::Relaxed) {
            return;
        }
        let current = self.position_current.load(Ordering::Relaxed);
        let confirmed = self.position_confirmed.load(Ordering::Relaxed);
        out.push(
            "pg2osync_position_current",
            "Highest source position received (WAL LSN or packed binlog coordinate)",
            "gauge",
            &src,
            current,
        );
        out.push(
            "pg2osync_position_confirmed",
            "Highest source position durably checkpointed",
            "gauge",
            &src,
            confirmed,
        );
        out.push(
            "pg2osync_position_lag",
            "Source position received but not yet checkpointed",
            "gauge",
            &src,
            current.saturating_sub(confirmed),
        );
    }

    /// One source's exposition on its own. The process serves
    /// [`Registry::render`]; this is what a test of one source's series reads.
    pub fn render(&self, source: &str) -> String {
        let mut out = Exposition::default();
        self.write_series(&mut out, source);
        out.render()
    }
}

/// A Prometheus text exposition being built by several sources at once.
///
/// A family is declared by the first series that needs it and every later
/// series joins it, which is what keeps one `# HELP`/`# TYPE` per family and
/// its series contiguous however many sources contribute to it.
#[derive(Default)]
pub struct Exposition {
    families: Vec<Family>,
    index: HashMap<String, usize>,
}

struct Family {
    name: String,
    help: String,
    kind: &'static str,
    lines: Vec<String>,
}

impl Exposition {
    /// One series of `name`, declaring the family if this is the first.
    /// `labels` is the label set without its braces.
    pub fn push(
        &mut self,
        name: &str,
        help: &str,
        kind: &'static str,
        labels: &str,
        value: impl std::fmt::Display,
    ) {
        let line = format!("{name}{{{labels}}} {value}");
        self.family(name, help, kind).lines.push(line);
    }

    /// A line that belongs to `name`'s family under a different metric name —
    /// a summary's `_count`, which must not carry HELP or TYPE of its own.
    pub fn push_line(&mut self, name: &str, line: String) {
        if let Some(&at) = self.index.get(name) {
            self.families[at].lines.push(line);
        }
    }

    fn family(&mut self, name: &str, help: &str, kind: &'static str) -> &mut Family {
        let families = &mut self.families;
        let at = *self.index.entry(name.to_string()).or_insert_with(|| {
            families.push(Family {
                name: name.to_string(),
                // a help string wrapped across source lines is one line here:
                // a newline inside it would end the HELP and orphan the rest
                help: help.replace('\n', " "),
                kind,
                lines: Vec::new(),
            });
            families.len() - 1
        });
        &mut self.families[at]
    }

    /// Families in the order they were first declared: an exposition that
    /// reorders itself between scrapes is one nobody can diff by eye.
    pub fn render(&self) -> String {
        let mut out = String::new();
        for family in &self.families {
            out.push_str(&format!(
                "# HELP {} {}\n# TYPE {} {}\n",
                family.name, family.help, family.name, family.kind
            ));
            for line in &family.lines {
                out.push_str(line);
                out.push('\n');
            }
        }
        out
    }
}

/// Every source the process is running, and the metrics each of them keeps.
///
/// One process serves one `/metrics`, so the exposition is assembled here
/// rather than by whichever source happened to answer the scrape.
#[derive(Default)]
pub struct Registry {
    sources: Mutex<Vec<(String, SharedMetrics)>>,
}

impl Registry {
    /// Give a source its metrics. Registration happens before the source
    /// connects, so a source that never comes up is still reported — as
    /// `starting`, and then as `halted`.
    pub fn register(&self, name: &str) -> SharedMetrics {
        let metrics: SharedMetrics = Arc::new(Metrics::default());
        self.sources
            .lock()
            .unwrap()
            .push((name.to_string(), metrics.clone()));
        metrics
    }

    pub fn render(&self) -> String {
        let mut out = Exposition::default();
        for (name, metrics) in self.sources.lock().unwrap().iter() {
            metrics.write_series(&mut out, name);
        }
        out.render()
    }

    /// The state of one source, or `None` when no source has that name.
    pub fn state_of(&self, name: &str) -> Option<SourceState> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .find(|(known, _)| known == name)
            .map(|(_, metrics)| metrics.state())
    }

    /// Readiness of one source: `(state, slot_lost, recovery_incomplete)`, or
    /// `None` when unknown.
    pub fn readiness_of(&self, name: &str) -> Option<(SourceState, bool, bool)> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .find(|(known, _)| known == name)
            .map(|(_, metrics)| {
                (
                    metrics.state(),
                    metrics.slot_lost(),
                    metrics.recovery_incomplete(),
                )
            })
    }

    /// Readiness of all registered sources: returns the first unready reason.
    ///
    /// Note: operator-only `incomplete_tables` keep `/readyz` at `200` (a pod
    /// that can never become ready helps nobody); they remain visible via the
    /// `pg2osync_recovery_incomplete` metric, error logs, and `pg2osync status`.
    pub fn readiness_error(&self) -> Option<String> {
        for (name, metrics) in self.sources.lock().unwrap().iter() {
            if metrics.slot_lost() {
                return Some(format!("{name}: slot_lost"));
            }
            if metrics.sink_auth_failed() {
                return Some(format!("{name}: sink_auth_failed"));
            }
            if let Some(lease) = metrics.lease_state()
                && matches!(lease, LeaseState::Fenced | LeaseState::Lost)
            {
                return Some(format!("{name}: lease_{}", lease.as_str()));
            }
            let state = metrics.state();
            if state != SourceState::Streaming {
                let waiting = if metrics.waits_for_commit() {
                    ", waiting_for_commit"
                } else {
                    ""
                };
                return Some(format!("{name}: {}{waiting}", state.as_str()));
            }
        }
        None
    }

    /// What `/readyz` says when it answers `200`. A wait for a commit of the
    /// source is named but does not unready: under synchronous replication it
    /// is momentary and ordinary.
    fn ready_text(&self, only: Option<&str>) -> String {
        let waiting: Vec<String> = self
            .sources
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| only.is_none_or(|only| only == name))
            .filter(|(_, metrics)| metrics.waits_for_commit())
            .map(|(name, _)| name.clone())
            .collect();
        if waiting.is_empty() {
            "ready".into()
        } else {
            format!("ready, waiting_for_commit: {}", waiting.join(", "))
        }
    }

    /// Whether one source is currently reporting a sink authentication failure.
    pub fn auth_failed_of(&self, name: &str) -> Option<bool> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .find(|(known, _)| known == name)
            .map(|(_, metrics)| metrics.sink_auth_failed())
    }

    /// Current lease state of one source, when tracked.
    pub fn lease_state_of(&self, name: &str) -> Option<LeaseState> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .find(|(known, _)| known == name)
            .and_then(|(_, metrics)| metrics.lease_state())
    }

    /// Holder name one source is waiting on before taking the lease.
    pub fn lease_waiting_of(&self, name: &str) -> Option<String> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .find(|(known, _)| known == name)
            .and_then(|(_, metrics)| metrics.lease_waiting_for())
    }

    /// Every source with its state and what comparing found, as `/status`
    /// answers it.
    pub fn status(&self) -> String {
        let sources: serde_json::Map<String, serde_json::Value> = self
            .sources
            .lock()
            .unwrap()
            .iter()
            .map(|(name, metrics)| {
                let status = serde_json::json!({
                    "state": metrics.state().as_str(),
                    "verify": metrics.verify_status(),
                });
                (name.clone(), status)
            })
            .collect();
        serde_json::json!({ "sources": sources }).to_string()
    }

    pub fn names(&self) -> Vec<String> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .map(|(name, _)| name.clone())
            .collect()
    }
}

/// What the metrics port answers, and with what.
///
/// Pure so the routing can be tested without a socket: the endpoint is the one
/// piece of the process an operator points the outside world at.
fn respond(request: &str, token: Option<&str>, registry: &Registry) -> Response {
    let Some(target) = crate::http::request_target(request) else {
        return Response::text("405 Method Not Allowed", "only GET is served here");
    };
    let (path, _) = crate::http::split_target(target);
    // probes have to reach the process before it can prove who is asking, and a
    // liveness check that fails closed on a missing token would restart a
    // perfectly healthy pipeline
    if path == "/healthz" {
        // Liveness, and only liveness: this answers 200 while the process is
        // up, whatever its sources are doing. Failing it because one source of
        // thirty is halted would have the kubelet restart the other
        // twenty-nine, in a loop that cannot fix a permanent rejection.
        return Response::text("200 OK", "ok");
    }
    if let Some(name) = path.strip_prefix("/healthz/") {
        if registry.auth_failed_of(name) == Some(true) {
            return Response::text("503 Service Unavailable", "sink_auth_failed");
        }
        match registry.lease_state_of(name) {
            Some(LeaseState::Fenced) => {
                return Response::text("503 Service Unavailable", "lease_fenced");
            }
            Some(LeaseState::Lost) => {
                return Response::text("503 Service Unavailable", "lease_lost");
            }
            Some(LeaseState::Pending) if registry.lease_waiting_of(name).is_some() => {
                return Response::text("503 Service Unavailable", "lease_waiting");
            }
            Some(LeaseState::Pending | LeaseState::Held) | None => {}
        }
        return match registry.state_of(name) {
            Some(state) if state.is_live() => Response::text("200 OK", state.as_str()),
            Some(state) => Response::text("503 Service Unavailable", state.as_str()),
            None => Response::text(
                "404 Not Found",
                &format!("no source is called {name:?}; this process runs: {}", {
                    let names = registry.names();
                    if names.is_empty() {
                        "none".to_string()
                    } else {
                        names.join(", ")
                    }
                }),
            ),
        };
    }
    if path == "/readyz" {
        return match registry.readiness_error() {
            None => Response::text("200 OK", &registry.ready_text(None)),
            Some(reason) => Response::text("503 Service Unavailable", &reason),
        };
    }
    if let Some(name) = path.strip_prefix("/readyz/") {
        if registry.auth_failed_of(name) == Some(true) {
            return Response::text("503 Service Unavailable", "sink_auth_failed");
        }
        match registry.lease_state_of(name) {
            Some(LeaseState::Fenced) => {
                return Response::text("503 Service Unavailable", "lease_fenced");
            }
            Some(LeaseState::Lost) => {
                return Response::text("503 Service Unavailable", "lease_lost");
            }
            Some(LeaseState::Pending | LeaseState::Held) | None => {}
        }
        return match registry.readiness_of(name) {
            Some((_, true, _)) => Response::text("503 Service Unavailable", "slot_lost"),
            Some((SourceState::Streaming, false, _)) => {
                Response::text("200 OK", &registry.ready_text(Some(name)))
            }
            Some((state, false, _)) => Response::text("503 Service Unavailable", state.as_str()),
            None => Response::text(
                "404 Not Found",
                &format!("no source is called {name:?}; this process runs: {}", {
                    let names = registry.names();
                    if names.is_empty() {
                        "none".to_string()
                    } else {
                        names.join(", ")
                    }
                }),
            ),
        };
    }
    if path != "/metrics" && path != "/status" {
        return Response::text("404 Not Found", "only /metrics and /status are served here");
    }
    if let Some(expected) = token
        && !crate::http::authorized(request, expected)
    {
        return Response::text("401 Unauthorized", "missing or invalid token");
    }
    if path == "/status" {
        return Response {
            status: "200 OK",
            content_type: "application/json",
            body: registry.status(),
        };
    }
    Response {
        status: "200 OK",
        content_type: "text/plain; version=0.0.4",
        body: registry.render(),
    }
}

struct Response {
    status: &'static str,
    content_type: &'static str,
    body: String,
}

impl Response {
    fn text(status: &'static str, body: &str) -> Self {
        Self {
            status,
            content_type: "text/plain; charset=utf-8",
            body: format!("{body}\n"),
        }
    }

    fn render(&self) -> String {
        format!(
            "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.status,
            self.content_type,
            self.body.len(),
            self.body
        )
    }
}

/// Serve /metrics until the process exits. Errors are logged, never fatal:
/// losing a metrics scrape must not take down replication.
///
/// `token`, when set, is required on /metrics. Neither `/healthz` nor
/// `/healthz/<name>` is ever authenticated: a probe has nowhere to keep a
/// token, and a health check that fails closed restarts a healthy pipeline.
pub async fn serve(bind: &str, registry: Arc<Registry>, token: Option<String>) {
    let listener = match tokio::net::TcpListener::bind(bind).await {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!(target: "pg2osync::metrics", "cannot bind {bind}: {e}");
            return;
        }
    };
    if token.is_none() && !crate::http::is_loopback(bind) {
        // the exposition names every table being synced and how far behind the
        // pipeline is; that is operational detail, and reaching this port
        // should be a decision rather than a consequence of the bind address
        tracing::warn!(target: "pg2osync::metrics",
            "metrics are served on {bind} without a token: anything that can \
             route to this port can read them. Set [metrics] token_env, or \
             keep the port on an internal network.");
    }
    tracing::info!(target: "pg2osync::metrics", "metrics listening on http://{bind}/metrics");
    serve_listener(
        listener,
        registry,
        token,
        crate::http::MAX_CONNECTIONS,
        crate::http::READ_TIMEOUT,
        crate::http::WRITE_TIMEOUT,
    )
    .await;
}

async fn serve_listener(
    listener: tokio::net::TcpListener,
    registry: Arc<Registry>,
    token: Option<String>,
    max_connections: usize,
    read_timeout: std::time::Duration,
    write_timeout: std::time::Duration,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let token = token.map(std::sync::Arc::new);
    let permits = Arc::new(tokio::sync::Semaphore::new(max_connections.max(1)));
    loop {
        let Ok((mut sock, _)) = listener.accept().await else {
            continue;
        };
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            drop(sock);
            continue;
        };
        let registry = registry.clone();
        let token = token.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let mut buf = [0u8; 2048];
            let Ok(Ok(read)) = tokio::time::timeout(read_timeout, sock.read(&mut buf)).await else {
                return;
            };
            if read == 0 {
                return;
            }
            let request = String::from_utf8_lossy(&buf[..read]);
            let response = respond(
                &request,
                token.as_deref().map(String::as_str),
                registry.as_ref(),
            );
            let _ =
                tokio::time::timeout(write_timeout, sock.write_all(response.render().as_bytes()))
                    .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(path: &str, headers: &str) -> String {
        format!("GET {path} HTTP/1.1\r\nHost: h\r\n{headers}\r\n\r\n")
    }

    /// A registry with one source that has flushed one batch, which is enough
    /// for a routing test to tell an exposition from anything else.
    fn one_source() -> Registry {
        let registry = Registry::default();
        registry
            .register("orders")
            .batches_flushed
            .fetch_add(1, Ordering::Relaxed);
        registry
    }

    fn body(request: &str, token: Option<&str>) -> (&'static str, String) {
        let r = respond(request, token, &one_source());
        (r.status, r.body)
    }

    #[test]
    fn metrics_are_served_when_no_token_is_configured() {
        let (status, body) = body(&get("/metrics", ""), None);
        assert_eq!(status, "200 OK");
        assert!(body.contains("pg2osync_batches_flushed{source=\"orders\"} 1"));
    }

    #[test]
    fn a_token_is_required_once_one_is_configured() {
        assert_eq!(body(&get("/metrics", ""), Some("s")).0, "401 Unauthorized");
        assert_eq!(
            body(&get("/metrics", "Authorization: Bearer s"), Some("s")).0,
            "200 OK"
        );
    }

    #[test]
    fn the_exposition_is_not_returned_for_every_path() {
        // the endpoint used to answer any path with the full exposition
        let (status, body) = body(&get("/", ""), None);
        assert_eq!(status, "404 Not Found");
        assert!(!body.contains("pg2osync_batches_flushed"));
    }

    #[test]
    fn probes_reach_health_without_a_token() {
        // a liveness probe cannot carry one, and failing it would restart a
        // pipeline that is working
        let (status, body) = body(&get("/healthz", ""), Some("s"));
        assert_eq!(status, "200 OK");
        assert_eq!(body, "ok\n");
    }

    #[test]
    fn liveness_is_not_the_health_of_the_sources() {
        let registry = Registry::default();
        registry.register("orders").set_state(SourceState::Halted);
        registry.register("users").set_state(SourceState::Streaming);
        let health = |path: &str| respond(&get(path, ""), None, &registry).status;
        assert_eq!(
            health("/healthz"),
            "200 OK",
            "a halted source must not restart the ones that are working"
        );
        assert_eq!(health("/healthz/orders"), "503 Service Unavailable");
        assert_eq!(health("/healthz/users"), "200 OK");
    }

    #[test]
    fn an_unknown_source_is_a_404_that_names_the_known_ones() {
        let registry = Registry::default();
        registry.register("orders");
        let response = respond(&get("/healthz/typo", ""), None, &registry);
        assert_eq!(response.status, "404 Not Found");
        assert!(response.body.contains("orders"), "{}", response.body);
    }

    #[test]
    fn a_starting_source_is_healthy() {
        // it has not failed; a probe that called this unhealthy would stop
        // every deployment from ever becoming ready
        let registry = Registry::default();
        registry.register("orders");
        assert_eq!(
            respond(&get("/healthz/orders", ""), None, &registry).status,
            "200 OK"
        );
    }

    #[test]
    fn only_get_is_answered() {
        let post = "POST /metrics HTTP/1.1\r\nHost: h\r\n\r\n";
        assert_eq!(body(post, None).0, "405 Method Not Allowed");
    }

    fn slot(name: &str, retained: Option<u64>, safe: Option<i64>, status: &str) -> SlotState {
        SlotState {
            name: name.into(),
            active: false,
            retained_bytes: retained,
            confirmed_lag_bytes: Some(128),
            safe_wal_size: safe,
            wal_status: status.into(),
            invalidation_reason: None,
        }
    }

    #[test]
    fn readiness_fails_when_slot_is_lost_or_source_is_not_streaming() {
        let registry = Registry::default();
        let m = registry.register("orders");
        assert_eq!(
            respond(&get("/readyz", ""), None, &registry).status,
            "503 Service Unavailable"
        );
        m.set_state(SourceState::Streaming);
        assert_eq!(
            respond(&get("/readyz", ""), None, &registry).status,
            "200 OK"
        );
        m.set_slot_lost(true);
        let resp = respond(&get("/readyz/orders", ""), None, &registry);
        assert_eq!(resp.status, "503 Service Unavailable");
        assert_eq!(resp.body, "slot_lost\n");
        assert_eq!(
            respond(&get("/readyz", ""), None, &registry).status,
            "503 Service Unavailable"
        );
        assert_eq!(
            respond(&get("/healthz", ""), None, &registry).status,
            "200 OK"
        );
    }

    #[test]
    fn a_slot_reports_what_it_holds_and_how_the_server_judges_it() {
        let metrics = Metrics::default();
        metrics.set_slots(vec![slot("s", Some(4096), None, "lost")]);
        let out = metrics.render("orders");
        assert!(out.contains("pg2osync_slot_retained_bytes{source=\"orders\",slot=\"s\"} 4096"));
        assert!(
            out.contains("pg2osync_slot_confirmed_lag_bytes{source=\"orders\",slot=\"s\"} 128")
        );
        assert!(
            out.contains(
                "pg2osync_slot_wal_status{source=\"orders\",slot=\"s\",status=\"lost\"} 1"
            )
        );
        assert!(out.contains("pg2osync_slot_lost{source=\"orders\",slot=\"s\"} 1"));
        assert!(out.contains(
            "pg2osync_slot_wal_status{source=\"orders\",slot=\"s\",status=\"reserved\"} 0"
        ));
        assert!(
            !out.contains("pg2osync_slot_safe_wal_size_bytes"),
            "the server leaves it null when nothing bounds the slot, and a zero \
             there would read as no headroom left"
        );
    }

    #[test]
    fn a_dropped_slot_stops_being_reported() {
        let metrics = Metrics::default();
        metrics.set_slots(vec![slot("gone", Some(1), None, "reserved")]);
        metrics.set_slots(vec![slot("kept", Some(2), Some(9), "reserved")]);
        let out = metrics.render("orders");
        assert!(
            !out.contains("slot=\"gone\""),
            "a stale gauge keeps an alert firing against something that is gone"
        );
        assert!(
            out.contains("pg2osync_slot_safe_wal_size_bytes{source=\"orders\",slot=\"kept\"} 9")
        );
    }

    /// Every `# HELP` line in the exposition, in the order it appears.
    fn help_lines(out: &str) -> Vec<&str> {
        out.lines()
            .filter_map(|line| line.strip_prefix("# HELP "))
            .filter_map(|line| line.split_whitespace().next())
            .collect()
    }

    #[test]
    fn position_gauges_are_absent_until_the_pipeline_can_project_positions() {
        let metrics = Metrics::default();
        assert!(
            !metrics.render("s").contains("pg2osync_position_"),
            "a pipeline without a projection is no data, not caught up at zero"
        );
        metrics.report_positions();
        let out = metrics.render("s");
        for family in [
            "pg2osync_position_current",
            "pg2osync_position_confirmed",
            "pg2osync_position_lag",
        ] {
            assert!(
                out.contains(&format!("{family}{{source=\"s\"}} 0")),
                "{family} is drawn from the start, before any position: {out}"
            );
        }
    }

    #[test]
    fn two_sources_render_one_exposition() {
        let registry = Registry::default();
        let orders = registry.register("orders");
        let users = registry.register("users");
        orders.incr_event("insert");
        orders.set_slots(vec![slot("s", Some(1), None, "reserved")]);
        users.incr_event("update");
        users.record_latency(7);
        let out = registry.render();

        let helps = help_lines(&out);
        let mut unique = helps.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(
            helps.len(),
            unique.len(),
            "a family declared twice is not valid exposition:\n{out}"
        );

        // every series sits under the family it was declared in, which is what
        // "contiguous" means to a scraper reading the exposition top to bottom
        let mut family = "";
        for line in out.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                family = rest.split_whitespace().next().unwrap_or_default();
                continue;
            }
            if line.starts_with('#') {
                continue;
            }
            assert!(
                line.starts_with(family),
                "{line:?} is not part of the {family} block:\n{out}"
            );
        }

        for line in out.lines().filter(|line| !line.starts_with('#')) {
            assert!(line.contains("source=\""), "unlabelled series {line:?}");
        }
        assert!(out.contains("pg2osync_events_total{source=\"orders\",type=\"insert\"} 1"));
        assert!(out.contains("pg2osync_events_total{source=\"users\",type=\"update\"} 1"));
        assert!(out.contains("pg2osync_latency_ms_count{source=\"users\"} 1"));
    }

    #[test]
    fn a_source_is_in_exactly_one_state() {
        let metrics = Metrics::default();
        metrics.set_state(SourceState::Reconnecting);
        let out = metrics.render("orders");
        let set: Vec<&str> = out
            .lines()
            .filter(|line| line.starts_with("pg2osync_source_state{"))
            .collect();
        assert_eq!(set.len(), SourceState::ALL.len(), "{out}");
        assert_eq!(
            set.iter().filter(|line| line.ends_with(" 1")).count(),
            1,
            "{out}"
        );
        assert!(out.contains("pg2osync_source_state{source=\"orders\",state=\"reconnecting\"} 1"));
        assert!(out.contains("pg2osync_source_state{source=\"orders\",state=\"halted\"} 0"));
    }

    #[test]
    fn a_summary_count_carries_no_help_of_its_own() {
        let metrics = Metrics::default();
        metrics.record_latency(3);
        let out = metrics.render("orders");
        assert!(!out.contains("# HELP pg2osync_latency_ms_count"), "{out}");
        assert_eq!(
            help_lines(&out)
                .iter()
                .filter(|f| **f == "pg2osync_latency_ms")
                .count(),
            1
        );
    }

    #[test]
    fn a_sweep_that_cannot_run_is_visible_until_it_has_run() {
        let metrics = Metrics::default();
        let series = "pg2osync_recovery_incomplete{source=\"orders\"}";
        assert!(metrics.render("orders").contains(&format!("{series} 0")));
        metrics.set_recovery_incomplete(true);
        assert!(metrics.render("orders").contains(&format!("{series} 1")));
        metrics.set_recovery_incomplete(false);
        assert!(metrics.render("orders").contains(&format!("{series} 0")));
    }

    #[test]
    fn sink_auth_failure_turns_readiness_503_until_recovered() {
        let registry = Registry::default();
        let metrics = registry.register("orders");
        metrics.set_state(SourceState::Streaming);
        assert_eq!(
            respond(&get("/healthz/orders", ""), None, &registry).status,
            "200 OK"
        );
        metrics
            .sink_auth_errors_total
            .fetch_add(1, Ordering::Relaxed);
        metrics.set_sink_auth_failed(true);
        let resp = respond(&get("/healthz/orders", ""), None, &registry);
        assert_eq!(resp.status, "503 Service Unavailable");
        assert!(resp.body.contains("sink_auth_failed"), "{}", resp.body);
        let out = metrics.render("orders");
        assert!(out.contains("pg2osync_sink_auth_errors_total{source=\"orders\"} 1"));
        assert!(out.contains("pg2osync_sink_auth_failed{source=\"orders\"} 1"));

        metrics.set_sink_auth_failed(false);
        assert_eq!(
            respond(&get("/healthz/orders", ""), None, &registry).status,
            "200 OK"
        );
    }

    #[test]
    fn lease_fenced_and_lost_turn_readiness_503_and_export_state() {
        let registry = Registry::default();
        let metrics = registry.register("orders");
        metrics.set_state(SourceState::Streaming);
        metrics.set_lease_state(LeaseState::Held);
        assert_eq!(
            respond(&get("/healthz/orders", ""), None, &registry).status,
            "200 OK"
        );
        assert!(
            metrics
                .render("orders")
                .contains("pg2osync_lease_state{source=\"orders\"} 1")
        );

        metrics.set_lease_state(LeaseState::Fenced);
        let resp = respond(&get("/healthz/orders", ""), None, &registry);
        assert_eq!(resp.status, "503 Service Unavailable");
        assert!(resp.body.contains("lease_fenced"), "{}", resp.body);
        assert!(
            metrics
                .render("orders")
                .contains("pg2osync_lease_state{source=\"orders\"} 2")
        );

        metrics.set_lease_state(LeaseState::Lost);
        let resp = respond(&get("/healthz/orders", ""), None, &registry);
        assert_eq!(resp.status, "503 Service Unavailable");
        assert!(resp.body.contains("lease_lost"), "{}", resp.body);

        metrics.set_lease_state(LeaseState::Held);
        assert_eq!(
            respond(&get("/healthz/orders", ""), None, &registry).status,
            "200 OK"
        );
    }

    #[tokio::test]
    async fn metrics_listener_limits_connections_and_times_out_idle_clients() {
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_listener(
            listener,
            Arc::new(Registry::default()),
            None,
            1,
            Duration::from_millis(80),
            Duration::from_millis(80),
        ));

        let mut idle = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut second = tokio::net::TcpStream::connect(addr).await.unwrap();
        second
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: h\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 64];
        // Dropping an accepted socket with unread data sends EOF or RST.
        let closed = match second.read(&mut buf).await {
            Ok(0) => true,
            Err(e) => e.kind() == std::io::ErrorKind::ConnectionReset,
            Ok(_) => false,
        };
        assert!(closed, "connection over max_connections must be closed");

        let n = tokio::time::timeout(Duration::from_secs(1), idle.read(&mut buf))
            .await
            .expect("idle client must time out")
            .unwrap();
        assert_eq!(n, 0);

        let mut ok = tokio::net::TcpStream::connect(addr).await.unwrap();
        ok.write_all(b"GET /healthz HTTP/1.1\r\nHost: h\r\n\r\n")
            .await
            .unwrap();
        let mut out = String::new();
        ok.read_to_string(&mut out).await.unwrap();
        assert!(out.starts_with("HTTP/1.1 200 OK"), "{out}");

        server.abort();
    }
}
