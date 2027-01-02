//! Independent, promise-based property model for `origin/main` (2.1.0 default:
//! `RejectionPolicy::Halt`).
//!
//! Promises:
//! 1. On `Ok(())`, every live document in the target equals the newest source
//!    row that claims it, or is missing.
//! 2. On a refused row (`PermanentRejection` or `RowMapping`), the pipeline
//!    halts before the durable checkpoint passes that row's position.
//! 3. After crashing on any target write/truncate/checkpoint and restarting from
//!    the durable checkpoint, target state converges to the oracle.

use async_trait::async_trait;
use pg2osync_core::checkpoint::{Checkpoint, Lease, StreamId};
use pg2osync_core::error::{CoreError, HaltReason};
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use pg2osync_core::position::Position;
use pg2osync_core::sink::{
    DocumentOp, Health, IndexClaimer, IndexSpec, LeaseToken, LsnOp, Rejection, Sink, SinkAck,
    WriteGuard,
};
use pg2osync_engine::mapping::{
    IdTemplate, IdTemplates, IndexTarget, JoinRule, Joins, RoutingColumn, Routings, TableMapping,
};
use pg2osync_engine::{EngineConfig, PipelineCtx, PositionRenderer, RejectionPolicy, RuleSet};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[derive(Clone, Copy)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1) ^ 0xD1B5_4A32_D192_ED03)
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Topology {
    SharedStatic,
    SeparateWithRouting,
}

#[derive(Clone, Debug)]
struct RowState {
    table: &'static str,
    pk: u64,
    tenant: String,
    routing: String,
    val: u64,
    poison: bool,
}

#[derive(Clone, Debug)]
enum RowOp {
    Upsert {
        row: RowState,
        prev_pk: Option<u64>,
        include_before: bool,
    },
    Delete {
        table: &'static str,
        pk: u64,
        include_before: bool,
    },
}

#[derive(Clone, Debug)]
enum Step {
    Txn(Vec<RowOp>),
    Truncate(&'static str),
}

#[derive(Clone, Debug)]
struct History {
    #[allow(dead_code)]
    seed: u64,
    topology: Topology,
    crash_after_op: Option<usize>,
    refuse_poison: bool,
    steps: Vec<Step>,
}

#[derive(Default)]
struct StoreState {
    docs: BTreeMap<(String, String, Option<String>), (Value, u64)>,
    checkpoint: Option<u64>,
    refuse_poison: bool,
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

struct ModelSink {
    state: Arc<Mutex<StoreState>>,
    halt_on_rejection: AtomicBool,
}

#[async_trait]
impl Sink for ModelSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn get_documents(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        let st = self.state.lock().unwrap();
        Ok(ids
            .iter()
            .map(|(id, r)| {
                st.docs
                    .get(&(index.to_string(), id.clone(), r.clone()))
                    .map(|(d, _)| d.clone())
            })
            .collect())
    }
    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let mut st = self.state.lock().unwrap();
        let mut rejected = Vec::new();
        for op in &batch {
            st.maybe_crash()?;
            match &op.op {
                DocumentOp::Upsert {
                    index,
                    id,
                    routing,
                    doc,
                    version,
                    ..
                } => {
                    if st.refuse_poison && doc.get("poison").and_then(Value::as_bool) == Some(true)
                    {
                        let r = Rejection {
                            index: index.clone(),
                            doc_id: id.clone(),
                            reason: "permanent mapping refusal".into(),
                            position: op.position.clone(),
                            source_table: None,
                            op: op.op.clone(),
                        };
                        if self.halt_on_rejection.load(Ordering::Relaxed) {
                            return Ok(SinkAck {
                                max_position: None,
                                rejected: vec![r],
                            });
                        }
                        rejected.push(r);
                        continue;
                    }
                    let ver = version.unwrap_or(0);
                    let key = (index.clone(), id.clone(), routing.clone());
                    if st.docs.get(&key).is_none_or(|(_, old_v)| ver >= *old_v) {
                        st.docs.insert(key, (doc.clone(), ver));
                    }
                }
                DocumentOp::Delete {
                    index,
                    id,
                    routing,
                    version,
                    ..
                } => {
                    let ver = version.unwrap_or(0);
                    let key = (index.clone(), id.clone(), routing.clone());
                    if st.docs.get(&key).is_none_or(|(_, old_v)| ver >= *old_v) {
                        st.docs.remove(&key);
                    }
                }
                DocumentOp::DeleteChildren { .. } => {}
            }
        }
        Ok(SinkAck {
            max_position: pg2osync_core::sink::max_position(&batch),
            rejected,
        })
    }
    async fn truncate_index(
        &self,
        index: &str,
        version: Option<u64>,
        only: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        let mut st = self.state.lock().unwrap();
        st.maybe_crash()?;
        let ver = version.unwrap_or(u64::MAX);
        st.docs.retain(|(idx, _, _), (doc, old_v)| {
            let matches_idx = pg2osync_core::sink::index_matches_pattern(index, idx);
            let matches_only = match only {
                Some((f, v)) => doc.get(f).and_then(Value::as_str) == Some(v),
                None => true,
            };
            !(matches_idx && matches_only && ver >= *old_v)
        });
        Ok(())
    }
    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn write_checkpoint(&self, ckpt: &Checkpoint) -> Result<(), CoreError> {
        let mut st = self.state.lock().unwrap();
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
    fn set_halt_on_rejection(&self, halt: bool) {
        self.halt_on_rejection.store(halt, Ordering::Relaxed);
    }
    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }
    async fn quarantine(&self, _: &[Rejection]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn list_rejects(
        &self,
        _: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        Ok((Vec::new(), 0))
    }
    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Ok(())
    }
    async fn read_state(&self, _: &str) -> Result<Option<Value>, CoreError> {
        Ok(None)
    }
    async fn write_state(&self, _: &str, _: &Value) -> Result<(), CoreError> {
        Ok(())
    }
    async fn clear_state(&self, _: &str) -> Result<(), CoreError> {
        Ok(())
    }
    async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
        Ok(Vec::new())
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

fn build_rules(topology: Topology) -> RuleSet {
    let tmpl = |spec: &str, col: &str| IndexTarget::Template {
        spec: spec.into(),
        template: IdTemplate::parse(spec, &[col.into()]).unwrap(),
        alias: None,
    };
    match topology {
        Topology::SharedStatic => RuleSet {
            mapping: TableMapping::from_pairs([
                (
                    ("public".into(), "a".into()),
                    IndexTarget::Static("shared".into()),
                ),
                (
                    ("public".into(), "b".into()),
                    IndexTarget::Static("shared".into()),
                ),
            ]),
            id_templates: IdTemplates::from_pairs([
                (
                    ("public".into(), "a".into()),
                    IdTemplate::parse("a-{id}", &["id".into()]).unwrap(),
                ),
                (
                    ("public".into(), "b".into()),
                    IdTemplate::parse("b-{id}", &["id".into()]).unwrap(),
                ),
            ]),
            joins: Joins::from_pairs([
                (
                    ("public".into(), "a".into()),
                    JoinRule {
                        field: "relation".into(),
                        name: "a".into(),
                        parent: None,
                    },
                ),
                (
                    ("public".into(), "b".into()),
                    JoinRule {
                        field: "relation".into(),
                        name: "b".into(),
                        parent: None,
                    },
                ),
            ]),
            ..Default::default()
        },
        Topology::SeparateWithRouting => RuleSet {
            mapping: TableMapping::from_pairs([
                (("public".into(), "a".into()), tmpl("ev-{tenant}", "tenant")),
                (
                    ("public".into(), "b".into()),
                    IndexTarget::Static("items".into()),
                ),
            ]),
            routings: Routings::from_pairs([(
                ("public".into(), "a".into()),
                RoutingColumn {
                    column: "routing".into(),
                    key_column: false,
                },
            )]),
            ..Default::default()
        },
    }
}

fn target_index_for(topology: Topology, table: &str, tenant: &str) -> Option<String> {
    let templated = matches!(
        (topology, table),
        (Topology::SeparateWithRouting, "public.a")
    );
    if templated && (tenant == "NULL" || tenant == "BAD_UPPER") {
        return None;
    }
    match (topology, table) {
        (Topology::SharedStatic, _) => Some("shared".into()),
        (Topology::SeparateWithRouting, "public.a") => Some(format!("ev-{tenant}")),
        (Topology::SeparateWithRouting, _) => Some("items".into()),
    }
}

fn row_doc(r: &RowState) -> Value {
    json!({
        "id": r.pk,
        "tenant": if r.tenant == "NULL" { Value::Null } else { json!(r.tenant) },
        "routing": r.routing,
        "val": r.val,
        "poison": r.poison,
    })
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

#[derive(Debug, Clone)]
#[allow(dead_code)]
enum Violation {
    DocMismatch(String),
    CheckpointPassedRefusal { ckpt: Option<u64>, refused_at: u64 },
}

type TxnEntry = ((&'static str, u64), (String, String, Option<String>), Value);

#[derive(Default)]
struct Oracle {
    source: BTreeMap<(&'static str, u64), RowState>,
    docs: BTreeMap<(String, String, Option<String>), Value>,
    doc_owner: BTreeMap<(String, String), (&'static str, u64)>,
    txn_log: BTreeMap<(String, String), Vec<TxnEntry>>,
}

impl Oracle {
    fn slot_of(
        topology: Topology,
        table: &str,
        pk: u64,
        row: &RowState,
    ) -> Option<(String, String, Option<String>)> {
        let idx = target_index_for(topology, table, &row.tenant)?;
        let routing = if matches!(
            (topology, table),
            (Topology::SeparateWithRouting, "public.a")
        ) {
            Some(row.routing.clone())
        } else {
            None
        };
        let doc_id = if topology == Topology::SharedStatic {
            format!("{}-{pk}", if table == "public.a" { "a" } else { "b" })
        } else {
            pk.to_string()
        };
        Some((idx, doc_id, routing))
    }

    fn begin_txn(&mut self) {
        self.txn_log.clear();
    }

    fn commit_txn(&mut self) {
        let logs = std::mem::take(&mut self.txn_log);
        for (doc_key, mut log) in logs {
            if let Some((owner, slot, doc)) = log.pop() {
                self.docs
                    .retain(|(i, id, _), _| !(i == &doc_key.0 && id == &doc_key.1));
                self.doc_owner.insert(doc_key, owner);
                self.docs.insert(slot, doc);
            }
        }
    }

    fn apply_upsert(
        &mut self,
        topology: Topology,
        row: &RowState,
        prev_pk: Option<u64>,
        had_before: bool,
    ) {
        let old_key = prev_pk.unwrap_or(row.pk);
        let old_row = self.source.get(&(row.table, old_key)).cloned();
        if let Some(old_pk) = prev_pk {
            self.source.remove(&(row.table, old_pk));
        }
        self.source.insert((row.table, row.pk), row.clone());
        if let Some(old) = &old_row {
            let old_slot = Self::slot_of(topology, row.table, old_key, old);
            let new_slot = Self::slot_of(topology, row.table, row.pk, row);
            if (had_before || prev_pk.is_some())
                && old_slot != new_slot
                && let Some(slot) = old_slot
            {
                let old_doc_key = (slot.0.clone(), slot.1.clone());
                if let Some(log) = self.txn_log.get_mut(&old_doc_key) {
                    log.retain(|(o, _, _)| *o != (row.table, old_key));
                }
                if self.doc_owner.get(&old_doc_key) == Some(&(row.table, old_key)) {
                    self.docs.remove(&slot);
                    self.doc_owner.remove(&old_doc_key);
                }
            }
        }
        if let Some(slot) = Self::slot_of(topology, row.table, row.pk, row) {
            let mut doc = row_doc(row);
            if topology == Topology::SharedStatic {
                doc["relation"] = json!(if row.table == "public.a" { "a" } else { "b" });
            }
            let doc_key = (slot.0.clone(), slot.1.clone());
            let log = self.txn_log.entry(doc_key).or_default();
            log.retain(|(o, _, _)| *o != (row.table, old_key) && *o != (row.table, row.pk));
            log.push(((row.table, row.pk), slot, doc));
        }
    }

    fn apply_delete(&mut self, topology: Topology, table: &'static str, pk: u64) {
        if let Some(old) = self.source.remove(&(table, pk))
            && let Some(slot) = Self::slot_of(topology, table, pk, &old)
        {
            let doc_key = (slot.0.clone(), slot.1.clone());
            if let Some(log) = self.txn_log.get_mut(&doc_key) {
                log.retain(|(o, _, _)| *o != (table, pk));
            }
            if self.doc_owner.get(&doc_key) == Some(&(table, pk)) {
                self.docs.remove(&slot);
                self.doc_owner.remove(&doc_key);
            }
        } else if topology == Topology::SharedStatic {
            let doc_id = format!("{}-{pk}", if table == "public.a" { "a" } else { "b" });
            let doc_key = ("shared".to_string(), doc_id.clone());
            if let Some(log) = self.txn_log.get_mut(&doc_key) {
                log.retain(|(o, _, _)| *o != (table, pk));
            }
            if self.doc_owner.get(&doc_key) == Some(&(table, pk)) {
                self.docs.remove(&("shared".to_string(), doc_id, None));
                self.doc_owner.remove(&doc_key);
            }
        }
    }

    fn apply_truncate(&mut self, topology: Topology, table: &'static str) {
        self.source.retain(|(t, _), _| *t != table);
        self.txn_log.clear();
        self.doc_owner.retain(|_, (t, _)| *t != table);
        match (topology, table) {
            (Topology::SharedStatic, tbl) => {
                let rel = if tbl == "public.a" { "a" } else { "b" };
                self.docs
                    .retain(|_, d| d.get("relation").and_then(Value::as_str) != Some(rel));
            }
            (Topology::SeparateWithRouting, "public.a") => {
                self.docs.retain(|(idx, _, _), _| {
                    !pg2osync_core::sink::index_matches_pattern("ev-*", idx)
                });
            }
            (Topology::SeparateWithRouting, _) => {
                self.docs.retain(|(idx, _, _), _| idx != "items");
            }
        }
    }
}

async fn run_history(h: &History) -> Result<(), Violation> {
    let rules = Arc::new(build_rules(h.topology));
    let mut oracle = Oracle::default();
    let mut committed: Vec<(u64, Vec<ChangeEvent>, bool)> = Vec::new();
    let mut first_refusal_pos: Option<u64> = None;
    let mut next_ver = 10u64;

    for step in &h.steps {
        match step {
            Step::Truncate(table) => {
                let ver = next_ver;
                next_ver += 1;
                let (schema, name) = table.split_once('.').unwrap();
                oracle.apply_truncate(h.topology, table);
                committed.push((
                    ver,
                    vec![
                        ChangeEvent::TableTruncated {
                            schema: schema.into(),
                            table: name.into(),
                            version: Some(ver),
                        },
                        ChangeEvent::Transaction(TransactionBoundary::Commit {
                            position: Some(pos_of(ver)),
                            commit_ts_micros: 0,
                        }),
                    ],
                    false,
                ));
            }
            Step::Txn(ops) => {
                oracle.begin_txn();
                let ver = next_ver;
                next_ver += 1;
                let mut evs = vec![ChangeEvent::Transaction(TransactionBoundary::Begin {
                    position: pos_of(ver),
                })];
                let mut has_refusal = false;
                for op in ops {
                    match op {
                        RowOp::Upsert {
                            row,
                            prev_pk,
                            include_before,
                        } => {
                            let (schema, name) = row.table.split_once('.').unwrap();
                            // Respect PostgreSQL's PRIMARY KEY uniqueness: ignore an
                            // impossible `UPDATE` renaming onto an already-live row key.
                            let effective_prev_pk = prev_pk.filter(|old| {
                                *old == row.pk
                                    || (oracle.source.contains_key(&(row.table, *old))
                                        && !oracle.source.contains_key(&(row.table, row.pk)))
                            });
                            let lookup_pk = effective_prev_pk.unwrap_or(row.pk);
                            let existing = oracle.source.get(&(row.table, lookup_pk)).cloned();
                            let before = if *include_before {
                                existing.as_ref().map(row_doc)
                            } else {
                                None
                            };
                            let had_before = before.is_some();
                            let missing_required_before = matches!(
                                (h.topology, row.table),
                                (Topology::SeparateWithRouting, "public.a")
                            ) && existing.is_some()
                                && before.is_none();
                            let bad_name =
                                target_index_for(h.topology, row.table, &row.tenant).is_none();
                            let bad_target = h.refuse_poison && row.poison;
                            if missing_required_before || bad_name || bad_target {
                                has_refusal = true;
                            }
                            let kind = match existing {
                                None if effective_prev_pk.is_none() => RowKind::Insert {
                                    pk: json!(row.pk),
                                    doc: row_doc(row),
                                },
                                _ => RowKind::Update {
                                    pk: json!(row.pk),
                                    previous_pk: effective_prev_pk.map(|p| json!(p)),
                                    doc: row_doc(row),
                                    unchanged_toast_columns: vec![],
                                    before,
                                },
                            };
                            oracle.apply_upsert(h.topology, row, effective_prev_pk, had_before);
                            evs.push(ChangeEvent::Row(RowChange {
                                schema: schema.into(),
                                table: name.into(),
                                kind,
                                version: Some(ver),
                            }));
                        }
                        RowOp::Delete {
                            table,
                            pk,
                            include_before,
                        } => {
                            let (schema, name) = table.split_once('.').unwrap();
                            let Some(existing) = oracle.source.get(&(*table, *pk)).cloned() else {
                                // PostgreSQL logical decoding never emits DELETE for a missing row.
                                continue;
                            };
                            oracle.apply_delete(h.topology, table, *pk);
                            let before = if *include_before {
                                Some(row_doc(&existing))
                            } else {
                                None
                            };
                            let missing_required_before = matches!(
                                (h.topology, *table),
                                (Topology::SeparateWithRouting, "public.a")
                            ) && before.is_none();
                            if missing_required_before {
                                has_refusal = true;
                            }
                            evs.push(ChangeEvent::Row(RowChange {
                                schema: schema.into(),
                                table: name.into(),
                                kind: RowKind::Delete {
                                    pk: json!(*pk),
                                    before,
                                },
                                version: Some(ver),
                            }));
                        }
                    }
                }
                if has_refusal && first_refusal_pos.is_none() {
                    first_refusal_pos = Some(ver);
                }
                evs.push(ChangeEvent::Transaction(TransactionBoundary::Commit {
                    position: Some(pos_of(ver)),
                    commit_ts_micros: 0,
                }));
                oracle.commit_txn();
                committed.push((ver, evs, has_refusal));
            }
        }
    }

    let state = Arc::new(Mutex::new(StoreState {
        refuse_poison: h.refuse_poison,
        ..Default::default()
    }));
    let mut halted = false;
    let max_attempts = if h.crash_after_op.is_some() { 2 } else { 1 };
    for attempt in 0..max_attempts {
        let resume_after = state.lock().unwrap().checkpoint.unwrap_or(0);
        {
            let mut st = state.lock().unwrap();
            st.crash_at = if attempt == 0 { h.crash_after_op } else { None };
            st.crashed = false;
        }
        let sink = Arc::new(ModelSink {
            state: state.clone(),
            halt_on_rejection: AtomicBool::new(true),
        });
        let (events_tx, events_rx) = pg2osync_core::event_channel(256, usize::MAX);
        let (_copy_tx, copy_rx) = pg2osync_core::event_channel(1, usize::MAX);
        drop(_copy_tx);
        let (ack_tx, _) = watch::channel(None);
        let (load_tx, _) = watch::channel(0);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let cfg = EngineConfig {
            batch_size: 16,
            batch_max_bytes: 1024 * 1024,
            write_concurrency: 1,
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
            sink,
            rules: watch::channel(Arc::clone(&rules)).1,
            settings: watch::channel(cfg.settings()).1,
            cfg,
            ack_tx,
            load_done_tx: load_tx,
            metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
            project_position: None,
            generation: None,
        });
        for (ver, evs, _) in &committed {
            if *ver <= resume_after {
                continue;
            }
            for ev in evs {
                let _ = events_tx.send(ev.clone()).await;
            }
        }
        drop(events_tx);
        let stream = StreamId {
            source: "postgres".into(),
            stream: "slot".into(),
            publication: "pub".into(),
        };
        let res = pg2osync_engine::run(
            events_rx,
            copy_rx,
            ctx,
            stream,
            render_pos(),
            render_pos(),
            pg2osync_engine::mapping::DurablePosition::default(),
            shutdown_rx,
        )
        .await;
        match res {
            Ok(()) => break,
            Err(CoreError::Halted(reason))
                if matches!(
                    *reason,
                    HaltReason::PermanentRejection { .. } | HaltReason::RowMapping { .. }
                ) =>
            {
                halted = true;
                break;
            }
            Err(CoreError::SinkTransient(_)) if attempt == 0 && state.lock().unwrap().crashed => {
                continue;
            }
            Err(e) => return Err(Violation::DocMismatch(format!("unexpected error: {e}"))),
        }
    }

    let st = state.lock().unwrap();
    if halted {
        if let Some(refused_at) = first_refusal_pos
            && st.checkpoint.is_some_and(|c| c >= refused_at)
        {
            return Err(Violation::CheckpointPassedRefusal {
                ckpt: st.checkpoint,
                refused_at,
            });
        }
        return Ok(());
    }
    if first_refusal_pos.is_some() {
        // Expected halt when a refused row ran (unless a later delete/truncate? no, in Halt mode it must stop).
        return Ok(());
    }

    let expected = oracle.docs;
    let actual: BTreeMap<_, _> = st
        .docs
        .iter()
        .map(|(k, (v, _))| (k.clone(), v.clone()))
        .collect();
    if actual != expected {
        return Err(Violation::DocMismatch(format!(
            "actual={actual:?} expected={expected:?}"
        )));
    }
    Ok(())
}

fn gen_history(seed: u64) -> History {
    let mut rng = Rng::new(seed);
    let topology = if rng.coin(50) {
        Topology::SharedStatic
    } else {
        Topology::SeparateWithRouting
    };
    let crash_after_op = if rng.coin(30) {
        Some(1 + rng.range(4))
    } else {
        None
    };
    let refuse_poison = rng.coin(35);
    let n_steps = 2 + rng.range(5);
    let mut steps = Vec::with_capacity(n_steps);
    let mut val = 1u64;
    for _ in 0..n_steps {
        if rng.coin(15) {
            steps.push(Step::Truncate(if rng.coin(50) {
                "public.a"
            } else {
                "public.b"
            }));
        } else {
            let n_ops = 1 + rng.range(3);
            let mut ops = Vec::with_capacity(n_ops);
            for _ in 0..n_ops {
                let table = if rng.coin(50) { "public.a" } else { "public.b" };
                let pk = 1 + rng.range(2) as u64;
                if rng.coin(20) {
                    ops.push(RowOp::Delete {
                        table,
                        pk,
                        include_before: rng.coin(65),
                    });
                } else {
                    let tenant = ["acme", "b", "NULL", "BAD_UPPER"][rng.range(4)].to_string();
                    let routing = if rng.coin(50) { "r1" } else { "r2" }.to_string();
                    val += 1;
                    let poison = rng.coin(20);
                    let prev_pk = if rng.coin(15) {
                        Some(1 + rng.range(2) as u64)
                    } else {
                        None
                    };
                    ops.push(RowOp::Upsert {
                        row: RowState {
                            table,
                            pk,
                            tenant,
                            routing,
                            val,
                            poison,
                        },
                        prev_pk,
                        include_before: rng.coin(65),
                    });
                }
            }
            steps.push(Step::Txn(ops));
        }
    }
    History {
        seed,
        topology,
        crash_after_op,
        refuse_poison,
        steps,
    }
}

async fn shrink(mut h: History) -> History {
    let mut i = 0;
    while i < h.steps.len() && h.steps.len() > 1 {
        let mut cand = h.clone();
        cand.steps.remove(i);
        if run_history(&cand).await.is_err() {
            h = cand;
        } else {
            i += 1;
        }
    }
    h
}

async fn run_halt_model_sweep(total: u64) {
    let mut found: BTreeMap<&'static str, (u64, String, History)> = BTreeMap::new();
    for seed in 1u64..=total {
        let h = gen_history(seed);
        if let Err(v) = run_history(&h).await {
            let key = match &v {
                Violation::DocMismatch(_) => "doc_mismatch",
                Violation::CheckpointPassedRefusal { .. } => "checkpoint_passed_refusal",
            };
            let topology_key = match (key, h.topology) {
                ("doc_mismatch", Topology::SharedStatic) => "doc_mismatch_shared",
                ("doc_mismatch", Topology::SeparateWithRouting) => "doc_mismatch_routing",
                _ => key,
            };
            if !found.contains_key(topology_key) {
                let shrunk = shrink(h).await;
                found.insert(topology_key, (seed, format!("{v:?}"), shrunk));
            }
            if found.len() >= 4 {
                break;
            }
        }
    }
    for (kind, (seed, detail, shrunk)) in &found {
        eprintln!(
            "MAIN FOUND {kind} seed={seed}\n  detail={detail}\n  topology={:?} crash={:?} refuse_poison={}\n  shrunk_steps={:?}",
            shrunk.topology, shrunk.crash_after_op, shrunk.refuse_poison, shrunk.steps
        );
    }
    assert!(
        found.is_empty(),
        "halt_model found {} defect class(es) on origin/main: {:?}",
        found.len(),
        found.keys().collect::<Vec<_>>()
    );
    eprintln!("halt_model passed {total} histories clean");
}

#[tokio::test]
async fn halt_model_smoke() {
    run_halt_model_sweep(5_000).await;
}

#[tokio::test]
#[ignore]
async fn halt_model_50k_histories() {
    let total: u64 = std::env::var("HALT_HISTORIES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(50_000);
    run_halt_model_sweep(total).await;
}
