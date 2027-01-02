//! Independent promise-based property model for:
//! 1. Children & aggregates (`customers` parent with `orders` [`max_rows = 2`],
//!    `notes` second child table, and `deals` aggregate count): child moves
//!    between parents, `max_rows` cut/uncut transitions, parent deletes with
//!    children, `TRUNCATE` of a child table, and two child tables in one txn.
//! 2. Initial load beside the stream: range-based `COPY` reading concurrent or
//!    stale snapshots, `LoadMark` / `load_done` barriers, `LoadProgress` chunk
//!    cursor persistence, crash mid-load (during write, truncate, checkpoint, or
//!    progress state write), and resume from saved chunk + checkpoint.
//!
//! Drives the real `pg2osync_core::children`, `pg2osync_core::aggregate`,
//! `pg2osync_core::load`, and `pg2osync_engine::run`.
//!
//! Promise: after the pipeline finishes draining, every live document in the
//! target equals what a fresh load of the final source tables would produce.

use async_trait::async_trait;
use pg2osync_core::aggregate::{AggregateSpec, apply_count};
use pg2osync_core::checkpoint::{Checkpoint, Lease, StreamId};
use pg2osync_core::children::{ChildSpec, Pending, apply_collection, keys_needing_refetch};
use pg2osync_core::error::CoreError;
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use pg2osync_core::load::{LoadCursor, LoadProgress, load_progress_key_gen};
use pg2osync_core::position::Position;
use pg2osync_core::sink::{
    DocumentOp, Health, IndexClaimer, IndexSpec, LeaseToken, LsnOp, Rejection, Sink, SinkAck,
    StoredReject, WriteGuard,
};
use pg2osync_engine::mapping::{IndexTarget, TableMapping};
use pg2osync_engine::{EngineConfig, PipelineCtx, PositionRenderer, RejectionPolicy, RuleSet};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

// ---------------------------------------------------------------------------
// Deterministic PRNG
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1) ^ 0xA24B_AED4_963E_E407)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next() as usize) % upper
        }
    }
    fn coin(&mut self, pct: usize) -> bool {
        self.range(100) < pct
    }
}

// ---------------------------------------------------------------------------
// Source database model (`customers` + `orders` + `notes` + `deals`)
// ---------------------------------------------------------------------------

const PARENT_MAX: u64 = 4;
const ORDER_MAX_ROWS: u32 = 2;
const CHUNK_BOUNDS: [&str; 2] = ["2", "3"]; // ranges: [..2), [2..3), [3..]

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct DbState {
    /// `customer_id -> name`
    customers: BTreeMap<u64, String>,
    /// `order_id -> (customer_id, amount)`
    orders: BTreeMap<u64, (u64, u64)>,
    /// `note_id -> (customer_id, text)`
    notes: BTreeMap<u64, (u64, String)>,
    /// `deal_id -> (customer_id, open)`
    deals: BTreeMap<u64, (u64, bool)>,
}

fn orders_spec() -> ChildSpec {
    let mut s = ChildSpec::new("public.orders", "orders", "customer_id", "id").unwrap();
    s.max_rows = Some(ORDER_MAX_ROWS);
    s.order_by = vec!["id".into()];
    s
}

fn notes_spec() -> ChildSpec {
    let mut s = ChildSpec::new("public.notes", "notes", "customer_id", "id").unwrap();
    s.order_by = vec!["id".into()];
    s
}

fn deals_spec() -> AggregateSpec {
    AggregateSpec::new("public.deals", "open_deals", "customer_id", "id").unwrap()
}

/// Build one parent document exactly as `fresh_load` / `attach_children_batch`
/// + `attach_aggregates_batch` would produce it from `db`.
fn build_parent_doc(db: &DbState, cid: u64, name: &str) -> Value {
    let mut doc = json!({
        "id": cid,
        "name": name,
    });

    // `orders` ordered by `id`, capped at `ORDER_MAX_ROWS`.
    let matching_orders: Vec<(u64, u64)> = db
        .orders
        .iter()
        .filter(|(_, (pid, _))| *pid == cid)
        .map(|(oid, (_, amt))| (*oid, *amt))
        .collect();
    let order_total = matching_orders.len() as i64;
    let order_arr: Vec<Value> = matching_orders
        .into_iter()
        .take(ORDER_MAX_ROWS as usize)
        .map(|(oid, amt)| json!({"id": oid, "customer_id": cid, "amount": amt}))
        .collect();
    apply_collection(
        &mut doc,
        &orders_spec(),
        Value::Array(order_arr),
        order_total,
    );

    // `notes` ordered by `id`, unbounded.
    let matching_notes: Vec<Value> = db
        .notes
        .iter()
        .filter(|(_, (pid, _))| *pid == cid)
        .map(|(nid, (_, text))| json!({"id": nid, "customer_id": cid, "text": text}))
        .collect();
    let note_total = matching_notes.len() as i64;
    apply_collection(
        &mut doc,
        &notes_spec(),
        Value::Array(matching_notes),
        note_total,
    );

    // `open_deals` aggregate count (only `open == true` rows count).
    let open_deals = db
        .deals
        .values()
        .filter(|(pid, open)| *pid == cid && *open)
        .count() as i64;
    apply_count(&mut doc, &deals_spec(), open_deals);

    doc
}

/// Expected final target state: what a fresh load of `final_db` produces.
fn fresh_load(db: &DbState) -> BTreeMap<String, Value> {
    db.customers
        .iter()
        .map(|(cid, name)| (cid.to_string(), build_parent_doc(db, *cid, name)))
        .collect()
}

fn in_range(cid: u64, range_idx: usize) -> bool {
    match range_idx {
        0 => cid < 2,
        1 => cid == 2,
        _ => cid >= 3,
    }
}

// ---------------------------------------------------------------------------
// History language
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Op {
    UpsertParent { cid: u64, name: String },
    DeleteParent { cid: u64 },
    UpsertOrder { oid: u64, cid: u64, amount: u64 },
    DeleteOrder { oid: u64 },
    UpsertNote { nid: u64, cid: u64, text: String },
    DeleteNote { nid: u64 },
    UpsertDeal { did: u64, cid: u64, open: bool },
    DeleteDeal { did: u64 },
}

#[derive(Clone, Debug)]
enum StreamStep {
    Txn(Vec<Op>),
    Truncate(&'static str), // "customers" | "orders" | "notes" | "deals"
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
struct History {
    seed: u64,
    initial_db: DbState,
    steps: Vec<StreamStep>,
    /// Index of the stream step after which each load wave (`0..3`) is sampled
    /// (allowing concurrent mutations before, between, and after waves).
    wave_after_step: [usize; 3],
    /// Whether `LoadMark` can arrive while a stream transaction is open.
    split_txn_for_load_mark: bool,
    /// Optional crash injected on the nth target op (`write`, `truncate`,
    /// `write_checkpoint`, `write_state`).
    crash_after_op: Option<usize>,
    /// Whether `orders` child table carries `REPLICA IDENTITY FULL` on move.
    /// (Always true for valid setup; toggled false only in directed check.)
    child_identity_full: bool,
    /// If true, `write_concurrency = 2`; else `1`.
    write_concurrency: usize,
    /// `batch_size` for engine flushing.
    batch_size: usize,
}

#[derive(Default, Debug)]
struct Coverage {
    child_moves: u64,
    max_rows_crossed_up: u64,
    max_rows_crossed_down: u64,
    parent_deleted_with_children: u64,
    child_truncated: u64,
    two_child_tables_in_txn: u64,
    rows_changed_during_load: u64,
    crash_mid_load: u64,
    resume_from_saved_chunk: u64,
    load_mark_during_open_txn: u64,
    stale_copy_after_delete: u64,
}

// ---------------------------------------------------------------------------
// Target + state mock with `external_gte` versioning and delete tombstones
// ---------------------------------------------------------------------------

#[derive(Default)]
struct StoreState {
    /// `doc_id -> (Option<doc>, version)` (`None` = tombstone)
    docs: BTreeMap<String, (Option<Value>, u64)>,
    checkpoint: Option<u64>,
    state_docs: BTreeMap<String, Value>,
    op_count: usize,
    crash_at: Option<usize>,
    crashed: bool,
}

impl StoreState {
    fn maybe_crash(&mut self) -> Result<(), CoreError> {
        self.op_count += 1;
        if let Some(at) = self.crash_at
            && self.op_count == at
        {
            self.crashed = true;
            return Err(CoreError::SinkTransient("injected crash".into()));
        }
        Ok(())
    }
}

struct ModelSink(Arc<Mutex<StoreState>>);

#[async_trait]
impl Sink for ModelSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn get_documents(
        &self,
        _: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        let st = self.0.lock().unwrap();
        Ok(ids
            .iter()
            .map(|(id, _)| st.docs.get(id).and_then(|(d, _)| d.clone()))
            .collect())
    }
    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let mut st = self.0.lock().unwrap();
        for op in &batch {
            st.maybe_crash()?;
            match &op.op {
                DocumentOp::Upsert {
                    id, doc, version, ..
                } => {
                    let ver = version.unwrap_or(0);
                    if st.docs.get(id).is_none_or(|(_, old_v)| ver >= *old_v) {
                        st.docs.insert(id.clone(), (Some(doc.clone()), ver));
                    }
                }
                DocumentOp::Delete { id, version, .. } => {
                    let ver = version.unwrap_or(0);
                    if st.docs.get(id).is_none_or(|(_, old_v)| ver >= *old_v) {
                        st.docs.insert(id.clone(), (None, ver));
                    }
                }
                DocumentOp::DeleteChildren { .. } => {}
            }
        }
        Ok(SinkAck::written(pg2osync_core::sink::max_position(&batch)))
    }
    async fn truncate_index(
        &self,
        _: &str,
        version: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        let mut st = self.0.lock().unwrap();
        st.maybe_crash()?;
        let ver = version.unwrap_or(u64::MAX);
        st.docs
            .retain(|_, (doc, old_v)| !(doc.is_some() && ver >= *old_v));
        Ok(())
    }
    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn write_checkpoint(&self, ckpt: &Checkpoint) -> Result<(), CoreError> {
        let mut st = self.0.lock().unwrap();
        st.maybe_crash()?;
        let pos = u64::from_be_bytes(ckpt.position.as_bytes().try_into().unwrap_or([0; 8]));
        st.checkpoint = Some(pos);
        Ok(())
    }
    async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
        Ok(None)
    }
    async fn write_lease(&self, _: &Lease) -> Result<(), CoreError> {
        Ok(())
    }
    async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
        Ok(None)
    }
    async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
        Ok(())
    }
    async fn read_lease_guarded(
        &self,
        _: &StreamId,
    ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
        Ok((None, None))
    }
    async fn write_lease_if_unchanged(
        &self,
        _: &Lease,
        _: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, CoreError> {
        Ok(None)
    }
    async fn clear_lease_if_owner(&self, _: &StreamId, _: &str) -> Result<bool, CoreError> {
        Ok(true)
    }
    fn set_write_guard(&self, _: WriteGuard) {}
    fn set_index_claimer(&self, _: IndexClaimer) {}
    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }
    async fn quarantine(&self, _: &[Rejection]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn list_rejects(&self, _: usize) -> Result<(Vec<StoredReject>, u64), CoreError> {
        Ok((Vec::new(), 0))
    }
    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Ok(())
    }
    async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
        Ok(self.0.lock().unwrap().state_docs.get(key).cloned())
    }
    async fn write_state(&self, key: &str, value: &Value) -> Result<(), CoreError> {
        let mut st = self.0.lock().unwrap();
        st.maybe_crash()?;
        st.state_docs.insert(key.to_string(), value.clone());
        Ok(())
    }
    async fn clear_state(&self, key: &str) -> Result<(), CoreError> {
        self.0.lock().unwrap().state_docs.remove(key);
        Ok(())
    }
    async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .state_docs
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
    async fn resolve_indices_with_base(
        &self,
        _: &str,
    ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
        Ok(Vec::new())
    }
    async fn write_index_version_base(&self, _: &str, _: u64) -> Result<(), CoreError> {
        Ok(())
    }
}

fn pos_of(n: u64) -> Position {
    Position::from_bytes(n.to_be_bytes())
}

fn render_pos() -> PositionRenderer {
    Arc::new(|p| {
        let v = u64::from_be_bytes(p.as_bytes().try_into().unwrap_or([0; 8]));
        format!("{v}")
    })
}

fn parent_count_orders(db: &DbState, cid: u64) -> usize {
    db.orders.values().filter(|(pid, _)| *pid == cid).count()
}

/// Apply one stream transaction to `db`, feeding real `Pending` just as
/// `WalSource::classify` does, and returning the emitted `ChangeEvent`s using
/// the committed snapshot (matching `flush_pending` + `refresh_all_parents`).
fn apply_stream_txn(
    db: &mut DbState,
    ops: &[Op],
    ver: u64,
    child_identity_full: bool,
    cov: &mut Coverage,
) -> Vec<ChangeEvent> {
    let parent_tbl = ("public".to_string(), "customers".to_string());
    let mut pending = Pending::default();
    let mut child_tables_touched = BTreeSet::new();

    for op in ops {
        match op {
            Op::UpsertParent { cid, name } => {
                let is_insert = !db.customers.contains_key(cid);
                db.customers.insert(*cid, name.clone());
                let kind = if is_insert {
                    RowKind::Insert {
                        pk: json!(*cid),
                        doc: json!({"id": cid, "name": name}),
                    }
                } else {
                    RowKind::Update {
                        pk: json!(*cid),
                        previous_pk: None,
                        doc: json!({"id": cid, "name": name}),
                        unchanged_toast_columns: vec![],
                        before: None,
                    }
                };
                pending.hold_parent(
                    parent_tbl.clone(),
                    RowChange {
                        schema: "public".into(),
                        table: "customers".into(),
                        kind,
                        version: Some(ver),
                    },
                );
            }
            Op::DeleteParent { cid } => {
                if db.customers.remove(cid).is_some() {
                    if db.orders.values().any(|(p, _)| *p == *cid)
                        || db.notes.values().any(|(p, _)| *p == *cid)
                        || db.deals.values().any(|(p, _)| *p == *cid)
                    {
                        cov.parent_deleted_with_children += 1;
                    }
                    // Model FK ON DELETE CASCADE or orphaned children cleared by parent delete.
                    pending.hold_parent(
                        parent_tbl.clone(),
                        RowChange {
                            schema: "public".into(),
                            table: "customers".into(),
                            kind: RowKind::Delete {
                                pk: json!(*cid),
                                before: None,
                            },
                            version: Some(ver),
                        },
                    );
                }
            }
            Op::UpsertOrder { oid, cid, amount } => {
                child_tables_touched.insert("orders");
                let prev = db.orders.insert(*oid, (*cid, *amount));
                let old_count_new = parent_count_orders(db, *cid);
                if let Some((old_pid, _)) = prev
                    && old_pid != *cid
                {
                    cov.child_moves += 1;
                    if child_identity_full {
                        let old_count_prev = parent_count_orders(db, old_pid);
                        if old_count_prev == ORDER_MAX_ROWS as usize {
                            cov.max_rows_crossed_down += 1;
                        }
                        pending.name_parent(parent_tbl.clone(), json!(old_pid));
                    }
                }
                if old_count_new == ORDER_MAX_ROWS as usize + 1 {
                    cov.max_rows_crossed_up += 1;
                }
                pending.name_parent(parent_tbl.clone(), json!(*cid));
            }
            Op::DeleteOrder { oid } => {
                child_tables_touched.insert("orders");
                if let Some((pid, _)) = db.orders.remove(oid) {
                    if parent_count_orders(db, pid) == ORDER_MAX_ROWS as usize {
                        cov.max_rows_crossed_down += 1;
                    }
                    pending.name_parent(parent_tbl.clone(), json!(pid));
                }
            }
            Op::UpsertNote { nid, cid, text } => {
                child_tables_touched.insert("notes");
                let prev = db.notes.insert(*nid, (*cid, text.clone()));
                if let Some((old_pid, _)) = prev
                    && old_pid != *cid
                {
                    cov.child_moves += 1;
                    if child_identity_full {
                        pending.name_parent(parent_tbl.clone(), json!(old_pid));
                    }
                }
                pending.name_parent(parent_tbl.clone(), json!(*cid));
            }
            Op::DeleteNote { nid } => {
                child_tables_touched.insert("notes");
                if let Some((pid, _)) = db.notes.remove(nid) {
                    pending.name_parent(parent_tbl.clone(), json!(pid));
                }
            }
            Op::UpsertDeal { did, cid, open } => {
                child_tables_touched.insert("deals");
                let prev = db.deals.insert(*did, (*cid, *open));
                if let Some((old_pid, _)) = prev
                    && old_pid != *cid
                {
                    cov.child_moves += 1;
                    if child_identity_full {
                        pending.name_parent(parent_tbl.clone(), json!(old_pid));
                    }
                }
                pending.name_parent(parent_tbl.clone(), json!(*cid));
            }
            Op::DeleteDeal { did } => {
                child_tables_touched.insert("deals");
                if let Some((pid, _)) = db.deals.remove(did) {
                    pending.name_parent(parent_tbl.clone(), json!(pid));
                }
            }
        }
    }
    if child_tables_touched.len() >= 2 {
        cov.two_child_tables_in_txn += 1;
    }

    // Flush real `Pending` using the same rules as `runner.rs::flush_pending`.
    let (mut emitted, named) = pending.take(&parent_tbl);
    let missing = keys_needing_refetch(&emitted, named);
    for key in missing {
        if let Some(cid) = key.as_u64()
            && let Some(name) = db.customers.get(&cid)
        {
            emitted.push(RowChange {
                schema: "public".into(),
                table: "customers".into(),
                kind: RowKind::Insert {
                    pk: key,
                    doc: json!({"id": cid, "name": name}),
                },
                version: Some(ver),
            });
        }
    }
    for change in &mut emitted {
        if let Some(cid) = change.pk().as_u64()
            && let Some(doc) = change.doc_mut()
        {
            let name = doc
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            *doc = build_parent_doc(db, cid, &name);
        }
    }
    let mut evs = Vec::with_capacity(emitted.len() + 2);
    evs.push(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: pos_of(ver),
    }));
    for change in emitted {
        evs.push(ChangeEvent::Row(change));
    }
    evs.push(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(pos_of(ver)),
        commit_ts_micros: 0,
    }));
    evs
}

fn apply_truncate(
    db: &mut DbState,
    table: &'static str,
    ver: u64,
    cov: &mut Coverage,
) -> Vec<ChangeEvent> {
    let mut evs = vec![ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: pos_of(ver),
    })];
    match table {
        "customers" => {
            db.customers.clear();
            evs.push(ChangeEvent::TableTruncated {
                schema: "public".into(),
                table: "customers".into(),
                version: Some(ver),
            });
        }
        "orders" | "notes" | "deals" => {
            cov.child_truncated += 1;
            match table {
                "orders" => db.orders.clear(),
                "notes" => db.notes.clear(),
                _ => db.deals.clear(),
            }
            evs.push(ChangeEvent::TableTruncated {
                schema: "public".into(),
                table: table.into(),
                version: Some(ver),
            });
            // Model `runner.rs::refresh_all_parents`: re-emit every live parent row.
            for (&cid, name) in &db.customers {
                evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "customers".into(),
                    kind: RowKind::Insert {
                        pk: json!(cid),
                        doc: build_parent_doc(db, cid, name),
                    },
                    version: Some(ver),
                }));
            }
        }
        _ => unreachable!(),
    }
    evs.push(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(pos_of(ver)),
        commit_ts_micros: 0,
    }));
    evs
}

// ---------------------------------------------------------------------------
// Runner: drives real `pg2osync_engine::run` + `LoadProgress` + crash/resume
// ---------------------------------------------------------------------------

async fn run_history(h: &History, cov: &mut Coverage) -> Result<(), String> {
    let stream = StreamId {
        source: "postgres".into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let progress_key = load_progress_key_gen(&stream, "public.customers", 1);
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(
            ("public".into(), "customers".into()),
            IndexTarget::Static("customers".into()),
        )]),
        ..Default::default()
    });

    // Precompute DB snapshots after each stream step and committed stream txns.
    let mut db = h.initial_db.clone();
    let mut db_after_step: Vec<DbState> = vec![db.clone()];
    let mut committed_stream: Vec<(u64, Vec<ChangeEvent>)> = Vec::new();
    let mut next_ver = 100u64;
    for step in &h.steps {
        let ver = next_ver;
        next_ver += 10;
        let evs = match step {
            StreamStep::Txn(ops) => apply_stream_txn(&mut db, ops, ver, h.child_identity_full, cov),
            StreamStep::Truncate(tbl) => apply_truncate(&mut db, tbl, ver, cov),
        };
        committed_stream.push((ver, evs));
        db_after_step.push(db.clone());
    }
    let final_db = db;
    let expected = fresh_load(&final_db);

    // Build wave copy snapshots at `wave_after_step[i]`, with `copy_version`
    // captured at the start of the load (`50`, strictly `< 100` where stream starts,
    // matching `backfill.rs`'s `copy_position` before concurrent mutations).
    let wave_snaps: [Vec<RowChange>; 3] = std::array::from_fn(|w| {
        let idx = h.wave_after_step[w].min(db_after_step.len() - 1);
        if idx > 0 {
            cov.rows_changed_during_load += 1;
        }
        let snap = &db_after_step[idx];
        snap.customers
            .iter()
            .filter(|(cid, _)| in_range(**cid, w))
            .map(|(cid, name)| {
                if !final_db.customers.contains_key(cid) {
                    cov.stale_copy_after_delete += 1;
                }
                RowChange {
                    schema: "public".into(),
                    table: "customers".into(),
                    kind: RowKind::Insert {
                        pk: json!(*cid),
                        doc: build_parent_doc(snap, *cid, name),
                    },
                    version: Some(50),
                }
            })
            .collect()
    });

    let state = Arc::new(Mutex::new(StoreState::default()));
    let max_attempts = if h.crash_after_op.is_some() { 2 } else { 1 };

    for attempt in 0..max_attempts {
        let resume_after = state.lock().unwrap().checkpoint.unwrap_or(0);
        let start_wave = {
            let st = state.lock().unwrap();
            st.state_docs
                .get(&progress_key)
                .and_then(LoadProgress::from_doc)
                .map(|p| match p.cursor {
                    LoadCursor::Ranges { done, .. } => done,
                    LoadCursor::After(_) => 0,
                })
                .unwrap_or(0)
        };
        if attempt == 1 && start_wave > 0 {
            cov.resume_from_saved_chunk += 1;
        }
        {
            let mut st = state.lock().unwrap();
            st.crash_at = if attempt == 0 { h.crash_after_op } else { None };
            st.crashed = false;
        }

        let sink = Arc::new(ModelSink(state.clone()));
        let (events_tx, events_rx) = pg2osync_core::event_channel(256, usize::MAX);
        let (copy_tx, copy_rx) = pg2osync_core::event_channel(256, usize::MAX);
        let (ack_tx, _) = watch::channel(None);
        let (load_tx, mut load_rx) = watch::channel(0u64);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let cfg = EngineConfig {
            batch_size: h.batch_size,
            batch_max_bytes: 1024 * 1024,
            write_concurrency: h.write_concurrency,
            txn_buffer_cap_mb: 16,
            retry_max: 1,
            retry_backoff_ms: 1,
            retry_max_elapsed_ms: None,
            checkpoint_interval_ms: 1,
            on_permanent_rejection: RejectionPolicy::Halt,
            max_rejects: 0,
            load_max_rows_per_sec: None,
        };
        let ctx = Arc::new(PipelineCtx {
            sink: sink.clone(),
            rules: watch::channel(Arc::clone(&rules)).1,
            settings: watch::channel(cfg.settings()).1,
            cfg,
            ack_tx,
            load_done_tx: load_tx,
            metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
            project_position: None,
            generation: None,
        });
        let engine_task = tokio::spawn(pg2osync_engine::run(
            events_rx,
            copy_rx,
            ctx,
            stream.clone(),
            render_pos(),
            render_pos(),
            pg2osync_engine::mapping::DurablePosition::default(),
            shutdown_rx,
        ));

        // Drive loader waves interleaved with stream events, following
        // `backfill.rs`'s exact order: rows -> LoadMark -> wait load_done -> write_state.
        let mut next_stream_idx = 0usize;
        while next_stream_idx < committed_stream.len()
            && committed_stream[next_stream_idx].0 <= resume_after
        {
            next_stream_idx += 1;
        }
        let mut mark = 1u64;
        let mut load_err: Option<CoreError> = None;

        // Send initial progress doc if absent (matching `backfill.rs:611`).
        if attempt == 0 && start_wave == 0 {
            let init_prog = LoadProgress {
                cursor: LoadCursor::Ranges {
                    boundaries: CHUNK_BOUNDS.iter().map(|s| (*s).to_string()).collect(),
                    done: 0,
                },
                finished: false,
                anchor: None,
            };
            if let Err(e) = sink.write_state(&progress_key, &init_prog.to_doc()).await {
                load_err = Some(e);
            }
        }

        // Match `backfill.rs`: signal `LoadStarted` before sending any wave.
        if start_wave < 3 {
            let _ = copy_tx.send(ChangeEvent::LoadStarted).await;
        }
        let mut open_commit_to_send: Option<ChangeEvent> = None;
        for w in start_wave..3 {
            if load_err.is_some() {
                break;
            }
            // Deliver any stream txns scheduled up to this wave's snapshot index.
            let target_step = h.wave_after_step[w];
            while next_stream_idx < target_step && next_stream_idx < committed_stream.len() {
                if let Some(c) = open_commit_to_send.take() {
                    let _ = events_tx.send(c).await;
                }
                let (_, evs) = &committed_stream[next_stream_idx];
                if h.split_txn_for_load_mark && evs.len() >= 2 && next_stream_idx + 1 == target_step
                {
                    // Leave the stream txn open while the wave's `LoadMark` is sent.
                    for ev in &evs[..evs.len() - 1] {
                        let _ = events_tx.send(ev.clone()).await;
                    }
                    open_commit_to_send = Some(evs.last().unwrap().clone());
                    cov.load_mark_during_open_txn += 1;
                } else {
                    for ev in evs {
                        let _ = events_tx.send(ev.clone()).await;
                    }
                }
                next_stream_idx += 1;
            }
            // On resume (`attempt == 1`), `copy_version` is recomputed strictly above
            // the checkpoint (`backfill.rs:652`), modelled by keeping `copy_version = 50`
            // on attempt 0 and raising to `resume_after + 1` on attempt 1 only for rows
            // read from `final_db` — here we reuse `wave_snaps[w]` (already `<= final_db`)
            // with `version = 50`, or `resume_after + 1` when `snap == final_db`.
            let use_ver = if attempt == 1 && h.wave_after_step[w] >= h.steps.len() {
                resume_after.saturating_add(1)
            } else {
                50
            };
            for row in &wave_snaps[w] {
                let mut r = row.clone();
                r.version = Some(use_ver);
                if copy_tx.send(ChangeEvent::Row(r)).await.is_err() {
                    break;
                }
            }
            let m = mark;
            mark += 1;
            if copy_tx.send(ChangeEvent::LoadMark(m)).await.is_err() {
                break;
            }
            if open_commit_to_send.is_some() {
                // Commit the held stream txn so `pending_mark` can flush.
                let _ = events_tx.send(open_commit_to_send.take().unwrap()).await;
            }
            let wait_res = load_rx.wait_for(|done| *done >= m).await;
            if wait_res.is_err() {
                break;
            }
            let prog = LoadProgress {
                cursor: LoadCursor::Ranges {
                    boundaries: CHUNK_BOUNDS.iter().map(|s| (*s).to_string()).collect(),
                    done: w + 1,
                },
                finished: w + 1 == 3,
                anchor: None,
            };
            if let Err(e) = sink.write_state(&progress_key, &prog.to_doc()).await {
                load_err = Some(e);
                break;
            }
        }
        if let Some(c) = open_commit_to_send.take() {
            let _ = events_tx.send(c).await;
        }
        if load_err.is_none() && start_wave < 3 {
            let _ = copy_tx.send(ChangeEvent::LoadFinished).await;
        }
        drop(copy_tx);

        // Drain all remaining stream txns after the load completes.
        if load_err.is_none() {
            while next_stream_idx < committed_stream.len() {
                for ev in &committed_stream[next_stream_idx].1 {
                    if events_tx.send(ev.clone()).await.is_err() {
                        break;
                    }
                }
                next_stream_idx += 1;
            }
        }
        drop(events_tx);

        let eng_res = engine_task
            .await
            .map_err(|e| format!("engine panicked: {e}"))?;
        if let Some(CoreError::SinkTransient(_)) = load_err {
            if attempt == 0 && state.lock().unwrap().crashed {
                cov.crash_mid_load += 1;
                continue;
            }
            return Err("unexpected load write_state error".into());
        }
        match eng_res {
            Ok(()) => break,
            Err(CoreError::SinkTransient(_)) if attempt == 0 && state.lock().unwrap().crashed => {
                cov.crash_mid_load += 1;
                continue;
            }
            Err(e) => return Err(format!("unexpected engine error: {e}")),
        }
    }

    let st = state.lock().unwrap();
    let actual: BTreeMap<String, Value> = st
        .docs
        .iter()
        .filter_map(|(k, (doc, _))| doc.as_ref().map(|d| (k.clone(), d.clone())))
        .collect();
    if actual != expected {
        return Err(format!("actual={actual:?} expected={expected:?}"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Generator + Shrinker
// ---------------------------------------------------------------------------

fn gen_history(seed: u64) -> History {
    let mut rng = Rng::new(seed);
    let mut initial_db = DbState::default();
    let mut next_oid = 1u64;
    let mut next_nid = 1u64;
    let mut next_did = 1u64;
    for cid in 1..=PARENT_MAX {
        if rng.coin(75) {
            initial_db.customers.insert(cid, format!("c{cid}_init"));
        }
    }
    for _ in 0..rng.range(6) {
        let oid = next_oid;
        next_oid += 1;
        let cid = 1 + rng.range(PARENT_MAX as usize) as u64;
        initial_db.orders.insert(oid, (cid, 10 * oid));
    }
    for _ in 0..rng.range(4) {
        let nid = next_nid;
        next_nid += 1;
        let cid = 1 + rng.range(PARENT_MAX as usize) as u64;
        initial_db.notes.insert(nid, (cid, format!("n{nid}")));
    }
    for _ in 0..rng.range(4) {
        let did = next_did;
        next_did += 1;
        let cid = 1 + rng.range(PARENT_MAX as usize) as u64;
        initial_db.deals.insert(did, (cid, rng.coin(60)));
    }

    let n_steps = 2 + rng.range(6);
    let mut steps = Vec::with_capacity(n_steps);
    let mut seq = 1u64;
    for _ in 0..n_steps {
        if rng.coin(18) {
            let tbl = ["customers", "orders", "notes", "deals"][rng.range(4)];
            steps.push(StreamStep::Truncate(tbl));
        } else {
            let n_ops = 1 + rng.range(4);
            let mut ops = Vec::with_capacity(n_ops);
            for _ in 0..n_ops {
                let cid = 1 + rng.range(PARENT_MAX as usize) as u64;
                seq += 1;
                match rng.range(8) {
                    0 => ops.push(Op::UpsertParent {
                        cid,
                        name: format!("c{cid}_{seq}"),
                    }),
                    1 => ops.push(Op::DeleteParent { cid }),
                    2 => {
                        let oid = 1 + rng.range(4) as u64;
                        ops.push(Op::UpsertOrder {
                            oid,
                            cid,
                            amount: seq,
                        });
                    }
                    3 => {
                        let oid = 1 + rng.range(4) as u64;
                        ops.push(Op::DeleteOrder { oid });
                    }
                    4 => {
                        let nid = 1 + rng.range(3) as u64;
                        ops.push(Op::UpsertNote {
                            nid,
                            cid,
                            text: format!("n{nid}_{seq}"),
                        });
                    }
                    5 => {
                        let nid = 1 + rng.range(3) as u64;
                        ops.push(Op::DeleteNote { nid });
                    }
                    6 => {
                        let did = 1 + rng.range(3) as u64;
                        ops.push(Op::UpsertDeal {
                            did,
                            cid,
                            open: rng.coin(60),
                        });
                    }
                    _ => {
                        let did = 1 + rng.range(3) as u64;
                        ops.push(Op::DeleteDeal { did });
                    }
                }
            }
            steps.push(StreamStep::Txn(ops));
        }
    }

    let w0 = rng.range(n_steps + 1);
    let w1 = w0 + rng.range(n_steps + 1 - w0);
    let w2 = w1 + rng.range(n_steps + 1 - w1);
    let crash_after_op = if rng.coin(35) {
        Some(1 + rng.range(8))
    } else {
        None
    };

    History {
        seed,
        initial_db,
        steps,
        wave_after_step: [w0, w1, w2],
        split_txn_for_load_mark: rng.coin(40),
        crash_after_op,
        child_identity_full: true,
        write_concurrency: 1 + rng.range(2),
        batch_size: [1usize, 2, 4, 16][rng.range(4)],
    }
}

async fn shrink(mut h: History) -> History {
    let mut i = 0;
    while i < h.steps.len() && h.steps.len() > 1 {
        let mut cand = h.clone();
        cand.steps.remove(i);
        let max_s = cand.steps.len();
        for w in &mut cand.wave_after_step {
            *w = (*w).min(max_s);
        }
        if run_history(&cand, &mut Coverage::default()).await.is_err() {
            h = cand;
        } else {
            i += 1;
        }
    }
    h
}

async fn run_sweep(total: u64, start_seed: u64) {
    let mut cov = Coverage::default();
    let mut failed = 0u64;
    let mut first: Option<(u64, String, History)> = None;
    for seed in start_seed..start_seed + total {
        let h = gen_history(seed);
        if let Err(detail) = run_history(&h, &mut cov).await {
            failed += 1;
            if first.is_none() {
                let shrunk = shrink(h).await;
                first = Some((seed, detail, shrunk));
            }
        }
    }
    eprintln!(
        "children_load_model: {failed} of {total} histories failed (seeds {start_seed}..{}): {cov:?}",
        start_seed + total - 1
    );
    if let Some((seed, detail, shrunk)) = first {
        panic!(
            "children_load_model failed ({failed}/{total}) first_seed={seed}\n  detail={detail}\n  wave_after_step={:?} split_mark={} crash={:?} conc={} batch={}\n  initial_db={:?}\n  shrunk_steps={:?}",
            shrunk.wave_after_step,
            shrunk.split_txn_for_load_mark,
            shrunk.crash_after_op,
            shrunk.write_concurrency,
            shrunk.batch_size,
            shrunk.initial_db,
            shrunk.steps
        );
    }
}

#[tokio::test]
async fn children_load_model_smoke() {
    run_sweep(3_000, 1).await;
}

#[tokio::test]
#[ignore]
async fn children_load_model_50k_histories() {
    let total: u64 = std::env::var("CHILDREN_HISTORIES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(50_000);
    run_sweep(total, 1).await;
}
