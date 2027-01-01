//! Deterministic crash simulator for the engine: a model database produces
//! change events (resolving unchanged TOAST columns from the source as
//! `WalSource` does), a model target enforces `external_gte` versions and
//! delete markers, and each run optionally crashes after the nth write before
//! replaying from the last checkpoint.

use async_trait::async_trait;
use pg2osync_core::Position;
use pg2osync_core::checkpoint::{Checkpoint, Lease, SOURCE_POSTGRES, StreamId};
use pg2osync_core::error::CoreError;
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use pg2osync_core::filter::Filter;
use pg2osync_core::sink::{DocumentOp, Health, IndexSpec, LsnOp, Sink, SinkAck};
use pg2osync_engine::mapping::{DurablePosition, Filters, IdTemplate, IdTemplates, TableMapping};
use pg2osync_engine::{
    EngineConfig, PipelineCtx, PositionProjection, PositionRenderer, RuleSet, run,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[derive(Default)]
struct ModelStore {
    docs: HashMap<String, (u64, Option<Value>)>,
    writes: u64,
    crash_at: Option<u64>,
    dead: bool,
    ckpt: u64,
    log: Vec<String>,
}

#[derive(Default)]
struct ModelSink(Mutex<ModelStore>);

fn pos_num(p: &Position) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(p.as_bytes());
    u64::from_be_bytes(b)
}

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
        let s = self.0.lock().unwrap();
        if s.dead {
            return Err(CoreError::Sink("crashed".into()));
        }
        Ok(ids
            .iter()
            .map(|(id, _)| s.docs.get(id).and_then(|d| d.1.clone()))
            .collect())
    }

    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let mut s = self.0.lock().unwrap();
        if s.dead {
            return Err(CoreError::Sink("crashed".into()));
        }
        s.writes += 1;
        for op in &batch {
            let (id, v, doc) = match &op.op {
                DocumentOp::Upsert {
                    id, version, doc, ..
                } => (id, version.unwrap(), Some(doc.clone())),
                DocumentOp::Delete { id, version, .. } => (id, version.unwrap(), None),
                _ => unreachable!(),
            };
            let ok = s.docs.get(id).is_none_or(|(have, _)| v >= *have);
            s.log.push(format!(
                "{} {id}@{v}{}",
                if doc.is_some() { "upsert" } else { "delete" },
                if ok { "" } else { " (409)" }
            ));
            if ok {
                s.docs.insert(id.clone(), (v, doc));
            }
        }
        // Simulate process death after the target applied the write, before the ack.
        if s.crash_at == Some(s.writes) {
            s.dead = true;
            s.log.push("CRASH".into());
            return Err(CoreError::Sink("crashed".into()));
        }
        Ok(SinkAck::written(pg2osync_core::sink::max_position(&batch)))
    }

    async fn truncate_index(
        &self,
        _: &str,
        _: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }

    async fn write_checkpoint(&self, c: &Checkpoint) -> Result<(), CoreError> {
        let mut s = self.0.lock().unwrap();
        if s.dead {
            return Err(CoreError::Sink("crashed".into()));
        }
        s.ckpt = pos_num(&c.ordering);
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

    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }

    async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
        Err(CoreError::Sink("no quarantine".into()))
    }

    async fn list_rejects(
        &self,
        _: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }

    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }

    async fn read_lease_guarded(
        &self,
        s: &StreamId,
    ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
        pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
    }

    async fn write_lease_if_unchanged(
        &self,
        l: &Lease,
        e: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
        pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
    }

    async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
        pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
    }

    fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}

    fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}

    async fn read_state(
        &self,
        _key: &str,
    ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
        Ok(None)
    }

    async fn write_state(
        &self,
        _key: &str,
        _doc: &serde_json::Value,
    ) -> Result<(), pg2osync_core::error::CoreError> {
        Ok(())
    }

    async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
        Ok(())
    }

    async fn list_state(
        &self,
    ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError> {
        Ok(Vec::new())
    }

    async fn resolve_indices_with_base(
        &self,
        _index: &str,
    ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
        Ok(Vec::new())
    }

    async fn write_index_version_base(
        &self,
        _index: &str,
        _version_base: u64,
    ) -> Result<(), pg2osync_core::error::CoreError> {
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Row {
    slot: i64,
    status: &'static str,
    body: String,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    PkId,
    SlotId,
    Where,
}

type Txn = (u64, Vec<RowKind>);

fn doc(id: i64, r: &Row) -> Value {
    json!({"id": id, "slot": r.slot, "status": r.status, "body": r.body})
}

/// Build an UPDATE as emitted by the source after resolving any unchanged
/// TOASTed column from PostgreSQL (never leaving `unchanged_toast_columns`
/// for the engine to guess from the target).
fn upd(
    full: bool,
    old_id: i64,
    old: &Row,
    id: i64,
    new: &Row,
    source_db: &BTreeMap<i64, Row>,
) -> Option<RowKind> {
    let same = old.body == new.body;
    if same && !full {
        match source_db.get(&id) {
            Some(current) => {
                let mut d = doc(id, new);
                d["body"] = json!(current.body);
                Some(RowKind::Update {
                    pk: json!(id),
                    previous_pk: (old_id != id).then(|| json!(old_id)),
                    doc: d,
                    unchanged_toast_columns: vec![],
                    before: None,
                })
            }
            None if old_id != id => Some(RowKind::Delete {
                pk: json!(old_id),
                before: None,
            }),
            None => None,
        }
    } else {
        Some(RowKind::Update {
            pk: json!(id),
            previous_pk: (full || old_id != id).then(|| json!(old_id)),
            doc: doc(id, new),
            unchanged_toast_columns: vec![],
            before: full.then(|| doc(old_id, old)),
        })
    }
}

fn expect(mode: Mode, db: &BTreeMap<i64, Row>) -> BTreeMap<String, Value> {
    db.iter()
        .filter(|(_, r)| mode != Mode::Where || r.status == "published")
        .map(|(id, r)| {
            (
                if mode == Mode::SlotId {
                    format!("s{}", r.slot)
                } else {
                    id.to_string()
                },
                doc(*id, r),
            )
        })
        .collect()
}

fn row_event(kind: RowKind, v: u64) -> ChangeEvent {
    ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "posts".into(),
        kind,
        version: Some(v),
    })
}

async fn attempt(sink: &Arc<ModelSink>, mode: Mode, log: &[Txn], copy: Vec<ChangeEvent>) {
    let cfg = EngineConfig::default();
    let (tx, rx) = pg2osync_core::event_channel(1024, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(1024, usize::MAX);
    let (ack_tx, _ack_rx) = watch::channel(None);
    let (load_done_tx, _load_rx) = watch::channel(0u64);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let key = ("public".to_string(), "posts".to_string());
    let mut rs = RuleSet {
        mapping: TableMapping::from_pairs([(key.clone(), "posts".to_string())]),
        ..Default::default()
    };
    if mode == Mode::SlotId {
        rs.id_templates = IdTemplates::from_pairs([(
            key.clone(),
            IdTemplate::parse("s{slot}", &["id".into()]).unwrap(),
        )]);
    }
    if mode == Mode::Where {
        rs.filters = Filters::from_pairs([(key, Filter::parse("status = 'published'").unwrap())]);
    }
    let (_rules_tx, rules) = watch::channel(Arc::new(rs));
    let (_cfg_tx, settings) = cfg.settings_channel();
    let project: Option<PositionProjection> = Some(Arc::new(|p: &Position| Some(pos_num(p))));
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: project,
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    for e in copy {
        copy_tx.send(e).await.unwrap();
    }
    let from = sink.0.lock().unwrap().ckpt;
    let mut engine = None;
    let mut rxs = Some((rx, copy_rx));
    for (lsn, rows) in log.iter().filter(|(l, _)| *l > from) {
        let at = Position::from_bytes(lsn.to_be_bytes());
        let mut ok = tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                position: at.clone(),
            }))
            .await
            .is_ok();
        for k in rows {
            ok &= tx.send(row_event(k.clone(), *lsn)).await.is_ok();
        }
        ok &= tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                position: Some(at),
                commit_ts_micros: 0,
            }))
            .await
            .is_ok();
        if let Some((rx, crx)) = rxs.take() {
            engine = Some(tokio::spawn(run(
                rx,
                crx,
                ctx.clone(),
                stream.clone(),
                render.clone(),
                render.clone(),
                DurablePosition::default(),
                shutdown_rx.clone(),
            )));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if !ok {
            break;
        }
    }
    drop(tx);
    drop(copy_tx);
    if let Some(e) = engine {
        let _ = e.await;
    }
}

async fn simulate(
    mode: Mode,
    db: &BTreeMap<i64, Row>,
    log: &[Txn],
    crash: Option<u64>,
    copy: Vec<ChangeEvent>,
) -> Result<(), String> {
    let sink = Arc::new(ModelSink::default());
    sink.0.lock().unwrap().crash_at = crash;
    attempt(&sink, mode, log, copy).await;
    if sink.0.lock().unwrap().dead {
        {
            let mut s = sink.0.lock().unwrap();
            s.dead = false;
            s.crash_at = None;
            let c = s.ckpt;
            s.log.push(format!("RESTART from checkpoint {c}"));
        }
        attempt(&sink, mode, log, vec![]).await;
    }
    let s = sink.0.lock().unwrap();
    let got: BTreeMap<String, Value> = s
        .docs
        .iter()
        .filter_map(|(k, v)| v.1.clone().map(|d| (k.clone(), d)))
        .collect();
    let want = expect(mode, db);
    if got == want {
        Ok(())
    } else {
        Err(format!(
            "\n  database says: {want:?}\n  index holds:   {got:?}\n  writes: {}",
            s.log.join(", ")
        ))
    }
}

fn row(slot: i64, status: &'static str, body: &str) -> Row {
    Row {
        slot,
        status,
        body: body.into(),
    }
}

fn ins(id: i64, x: &Row) -> RowKind {
    RowKind::Insert {
        pk: json!(id),
        doc: doc(id, x),
    }
}

/// Publishing a draft whose large column was omitted by PostgreSQL keeps the
/// column when the source resolves unchanged TOAST values.
#[tokio::test(start_paused = true)]
async fn a_row_entering_the_filter_keeps_its_large_column() {
    let (d, p) = (row(1, "draft", "BIG"), row(1, "published", "BIG"));
    let db: BTreeMap<i64, Row> = [(1, p.clone())].into();
    let log = vec![
        (100, vec![ins(1, &d)]),
        (200, upd(false, 1, &d, 1, &p, &db).into_iter().collect()),
    ];
    if let Err(e) = simulate(Mode::Where, &db, &log, None, vec![]).await {
        panic!("{e}");
    }
}

/// Two rows trading a derived id in one transaction both remain indexed.
#[tokio::test(start_paused = true)]
async fn rows_swapping_a_derived_id_in_one_transaction_both_survive() {
    let (a, b) = (row(1, "published", "A"), row(2, "published", "B"));
    let (a2, b2) = (row(2, "published", "A"), row(1, "published", "B"));
    let db: BTreeMap<i64, Row> = [(1, a2.clone()), (2, b2.clone())].into();
    let log = vec![
        (100, vec![ins(1, &a), ins(2, &b)]),
        (
            200,
            vec![
                upd(true, 1, &a, 1, &a2, &db).unwrap(),
                upd(true, 2, &b, 2, &b2, &db).unwrap(),
            ],
        ),
    ];
    if let Err(e) = simulate(Mode::SlotId, &db, &log, None, vec![]).await {
        panic!("{e}");
    }
}

/// A key change written before a crash and replayed after restart keeps its
/// large column because read-back queries PostgreSQL rather than the deleted
/// target document.
#[tokio::test(start_paused = true)]
async fn a_replayed_key_change_keeps_its_large_column() {
    let a = row(1, "published", "BIG");
    let db: BTreeMap<i64, Row> = [(2, a.clone())].into();
    let log = vec![
        (100, vec![ins(1, &a)]),
        (200, upd(false, 1, &a, 2, &a, &db).into_iter().collect()),
    ];
    if let Err(e) = simulate(Mode::PkId, &db, &log, Some(2), vec![]).await {
        panic!("{e}");
    }
}

/// A row updated while the initial load copies it keeps its large column.
#[tokio::test(start_paused = true)]
async fn a_row_updated_during_its_copy_keeps_its_large_column() {
    let (a, b) = (row(1, "draft", "BIG"), row(1, "published", "BIG"));
    let db: BTreeMap<i64, Row> = [(1, b.clone())].into();
    let copy = vec![
        ChangeEvent::LoadStarted,
        row_event(ins(1, &a), 90),
        ChangeEvent::Transaction(TransactionBoundary::Commit {
            position: None,
            commit_ts_micros: 0,
        }),
        ChangeEvent::LoadMark(1),
        ChangeEvent::LoadFinished,
    ];
    let log = vec![(100, upd(false, 1, &a, 1, &b, &db).into_iter().collect())];
    if let Err(e) = simulate(Mode::PkId, &db, &log, None, copy).await {
        panic!("{e}");
    }
}

struct Rng(u64);
impl Rng {
    fn n(&mut self, k: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % k
    }
}

type RawOp = (bool, i64, Row, i64, Row, bool);

fn history(seed: u64, mode: Mode, full: bool) -> (BTreeMap<i64, Row>, Vec<Txn>, Option<u64>) {
    let mut g = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut db: BTreeMap<i64, Row> = BTreeMap::new();
    // Record raw transition intents first, then resolve `u` markers against
    // the final source state (just as a later source read-back sees current or
    // newer state).
    let mut raw: Vec<(u64, Vec<RawOp>)> = vec![];
    let mut next = 100;
    let mut body = 0;
    for t in 1..=(3 + g.n(12)) {
        let mut ops = vec![];
        let mut touched = std::collections::HashSet::new();
        for _ in 0..(1 + g.n(3)) {
            let ids: Vec<i64> = db
                .keys()
                .copied()
                .filter(|i| !touched.contains(i))
                .collect();
            let st = ["draft", "published"][g.n(2) as usize];
            match g.n(6) {
                0 | 1 => {
                    next += 1;
                    body += 1;
                    let x = Row {
                        slot: next,
                        status: st,
                        body: format!("b{body}"),
                    };
                    ops.push((false, next, x.clone(), next, x.clone(), false));
                    db.insert(next, x);
                    touched.insert(next);
                }
                2 | 3 if !ids.is_empty() => {
                    let i = ids[g.n(ids.len() as u64) as usize];
                    let old = db[&i].clone();
                    let mut x = old.clone();
                    x.status = st;
                    if g.n(3) == 0 {
                        body += 1;
                        x.body = format!("b{body}");
                    }
                    ops.push((true, i, old, i, x.clone(), false));
                    db.insert(i, x);
                    touched.insert(i);
                }
                4 if !ids.is_empty() => {
                    let i = ids[g.n(ids.len() as u64) as usize];
                    let old = db.remove(&i).unwrap();
                    touched.insert(i);
                    ops.push((false, i, old.clone(), i, old, true));
                }
                5 if ids.len() >= 2 && mode == Mode::SlotId => {
                    let (i, j) = (ids[0], ids[ids.len() - 1]);
                    let (a, b) = (db[&i].clone(), db[&j].clone());
                    let (mut a2, mut b2) = (a.clone(), b.clone());
                    std::mem::swap(&mut a2.slot, &mut b2.slot);
                    ops.push((true, i, a, i, a2.clone(), false));
                    ops.push((true, j, b, j, b2.clone(), false));
                    db.insert(i, a2);
                    db.insert(j, b2);
                    touched.extend([i, j]);
                }
                5 if !ids.is_empty() && mode == Mode::PkId => {
                    let i = ids[g.n(ids.len() as u64) as usize];
                    let old = db.remove(&i).unwrap();
                    next += 1;
                    ops.push((true, i, old.clone(), next, old.clone(), false));
                    db.insert(next, old);
                    touched.extend([i, next]);
                }
                _ => {}
            }
        }
        if !ops.is_empty() {
            raw.push((t * 100, ops));
        }
    }
    let log: Vec<Txn> = raw
        .into_iter()
        .map(|(lsn, ops)| {
            let mut rows = Vec::with_capacity(ops.len());
            for (is_upd, old_id, old, id, new, is_del) in ops {
                if is_del {
                    rows.push(RowKind::Delete {
                        pk: json!(id),
                        before: full.then(|| doc(id, &old)),
                    });
                } else if is_upd {
                    if let Some(ev) = upd(full, old_id, &old, id, &new, &db) {
                        rows.push(ev);
                    }
                } else {
                    rows.push(ins(id, &new));
                }
            }
            (lsn, rows)
        })
        .collect();
    let crash = (g.n(2) == 0).then(|| 1 + g.n(log.len() as u64 + 1));
    (db, log, crash)
}

#[tokio::test(start_paused = true)]
async fn fuzz_source_readback_histories() {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2000);
    for (mode, full) in [
        (Mode::PkId, false),
        (Mode::PkId, true),
        (Mode::Where, false),
        (Mode::Where, true),
    ] {
        for seed in 1..=seeds {
            let (db, log, crash) = history(seed, mode, full);
            if let Err(e) = simulate(mode, &db, &log, crash, vec![]).await {
                panic!("mode={mode:?} full={full} seed={seed} crash={crash:?} {e}");
            }
        }
    }
}

/// Streamed commit followed immediately by LoadFinished on an otherwise quiet
/// database must still reach the target.
#[tokio::test(start_paused = true)]
async fn a_commit_followed_by_the_end_of_the_load_is_written() {
    let a = row(1, "published", "BIG");
    let log = vec![(100, vec![ins(1, &a)])];
    if let Err(e) = simulate(
        Mode::PkId,
        &[(1, a.clone())].into(),
        &log,
        None,
        vec![ChangeEvent::LoadStarted, ChangeEvent::LoadFinished],
    )
    .await
    {
        panic!("{e}");
    }
}

/// Multi-shard / single-shard sink enforcing `external_gte` versions and
/// tracking truncation, used to verify the compact streaming `TxnModel` across
/// cap settings (0, early-flush small batch, large) and all six review cases.
#[derive(Default)]
struct ShardStore {
    single_shard: bool,
    docs: HashMap<(String, Option<String>), (u64, Option<Value>)>,
    writes: u64,
}

#[derive(Default)]
struct ShardSink(Mutex<ShardStore>);

#[async_trait]
impl Sink for ShardSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn get_documents(
        &self,
        _: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        let s = self.0.lock().unwrap();
        Ok(ids
            .iter()
            .map(|(id, routing)| {
                let r = if s.single_shard {
                    None
                } else {
                    routing.clone()
                };
                s.docs.get(&(id.clone(), r)).and_then(|(_, d)| d.clone())
            })
            .collect())
    }
    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let mut s = self.0.lock().unwrap();
        s.writes += 1;
        for op in &batch {
            match &op.op {
                DocumentOp::Upsert {
                    id,
                    routing,
                    version,
                    doc,
                    ..
                } => {
                    let r = if s.single_shard {
                        None
                    } else {
                        routing.clone()
                    };
                    let v = version.unwrap_or(0);
                    let ok = s
                        .docs
                        .get(&(id.clone(), r.clone()))
                        .is_none_or(|(h, _)| v >= *h);
                    if ok {
                        s.docs.insert((id.clone(), r), (v, Some(doc.clone())));
                    }
                }
                DocumentOp::Delete {
                    id,
                    routing,
                    version,
                    ..
                } => {
                    let r = if s.single_shard {
                        None
                    } else {
                        routing.clone()
                    };
                    let v = version.unwrap_or(0);
                    let ok = s
                        .docs
                        .get(&(id.clone(), r.clone()))
                        .is_none_or(|(h, _)| v >= *h);
                    if ok {
                        s.docs.insert((id.clone(), r), (v, None));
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
        _: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        self.0.lock().unwrap().docs.clear();
        Ok(())
    }
    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn routing_shard(
        &self,
        _: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        let s = self.0.lock().unwrap();
        if s.single_shard {
            Ok(Some("0".to_string()))
        } else {
            Ok(Some(routing.unwrap_or(id).to_string()))
        }
    }
    async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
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
    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }
    async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
        Err(CoreError::Sink("no quarantine".into()))
    }
    async fn list_rejects(
        &self,
        _: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }
    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }
    async fn read_lease_guarded(
        &self,
        s: &StreamId,
    ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
        pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
    }
    async fn write_lease_if_unchanged(
        &self,
        l: &Lease,
        e: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
        pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
    }
    async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
        pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
    }
    fn set_write_guard(&self, _: pg2osync_core::sink::WriteGuard) {}
    fn set_index_claimer(&self, _: pg2osync_core::sink::IndexClaimer) {}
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

async fn run_shard_sim(
    sink: Arc<ShardSink>,
    routed: bool,
    batch_size: usize,
    batch_max_bytes: usize,
    txn_buffer_cap_mb: usize,
    txns: Vec<Vec<ChangeEvent>>,
    interleave_copy: Vec<ChangeEvent>,
) -> Result<(), CoreError> {
    let cfg = EngineConfig {
        batch_size,
        batch_max_bytes,
        txn_buffer_cap_mb,
        ..EngineConfig::default()
    };
    let (tx, rx) = pg2osync_core::event_channel(4096, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(64, usize::MAX);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let key = ("public".to_string(), "items".to_string());
    let mut rs = RuleSet {
        mapping: TableMapping::from_pairs([(key.clone(), "items".to_string())]),
        id_templates: IdTemplates::from_pairs([(
            key.clone(),
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        )]),
        ..Default::default()
    };
    if routed {
        rs.routings = pg2osync_engine::mapping::Routings::from_pairs([(
            key,
            pg2osync_engine::mapping::RoutingColumn {
                column: "tenant".into(),
                key_column: false,
            },
        )]);
    }
    let (_rules_tx, rules) = watch::channel(Arc::new(rs));
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink,
        rules,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    let mut copy_iter = interleave_copy.into_iter();
    for (ti, events) in txns.into_iter().enumerate() {
        let at = Position::from_bytes((((ti + 1) * 100) as u64).to_be_bytes());
        let _ = tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                position: at.clone(),
            }))
            .await;
        for (ei, ev) in events.into_iter().enumerate() {
            let _ = tx.send(ev).await;
            if ei == 0
                && let Some(cev) = copy_iter.next()
            {
                let _ = copy_tx.send(cev).await;
            }
        }
        let _ = tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                position: Some(at),
                commit_ts_micros: 0,
            }))
            .await;
    }
    for cev in copy_iter {
        let _ = copy_tx.send(cev).await;
    }
    drop(tx);
    drop(copy_tx);
    handle.await.unwrap()
}

/// Bulk transaction whose document bodies exceed `txn_buffer_cap_mb` (1 MB)
/// streams documents out early and completes without halting.
#[tokio::test(start_paused = true)]
async fn large_tracked_txn_flushes_docs_early_without_halting() {
    let sink = Arc::new(ShardSink::default());
    let payload = "x".repeat(1024);
    let mut ops = Vec::with_capacity(1500);
    for i in 1..=1500i64 {
        let slot = format!("s{i}");
        ops.push(ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "items".into(),
            kind: RowKind::Insert {
                pk: json!(i),
                doc: json!({"id": i, "slot": slot, "payload": payload}),
            },
            version: Some(100),
        }));
    }
    let res = run_shard_sim(sink.clone(), false, 500, 256 * 1024, 1, vec![ops], vec![]).await;
    assert!(res.is_ok(), "must not halt on >1 MB doc bodies: {res:?}");
    let s = sink.0.lock().unwrap();
    let live = s.docs.values().filter(|(_, d)| d.is_some()).count();
    assert_eq!(live, 1500);
    assert!(s.writes >= 3, "docs must have flushed in multiple batches");
}

/// Random histories testing cap (0, small early-flush, large), swaps, chains,
/// PK changes, routing changes, TRUNCATE in txn, early upsert + leave + equal
/// version overwrite, and interleaved copy LoadMark.
#[tokio::test(start_paused = true)]
async fn fuzz_compact_txn_model_with_caps() {
    let total_runs: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let slots = ["a", "b", "c", "d"];
    let tenants = ["p1", "p2"];
    for run_idx in 0..total_runs {
        let mut g = Rng(run_idx.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let cap_mode = run_idx % 3; // 0: cap=0 halt, 1: early flush (batch_size=1), 2: large
        let routed = (run_idx / 3) % 2 == 1;
        let single_shard = (run_idx / 6) % 2 == 1;
        let (batch_size, batch_max_bytes, cap_mb) = match cap_mode {
            0 => (500, 10 * 1024 * 1024, 0),
            1 => (1, 1, 1),
            _ => (500, 10 * 1024 * 1024, 256),
        };
        let sink = Arc::new(ShardSink(Mutex::new(ShardStore {
            single_shard,
            ..Default::default()
        })));
        let mk_doc = |pk: i64, slot: &str, tenant: &str, v: &str| json!({"id": pk, "slot": slot, "tenant": tenant, "v": v});
        // Seed state in txn 1, then apply a complex txn 2 with swaps, moves,
        // PK changes, deletes, and optional TRUNCATE.
        let mut db: BTreeMap<i64, (String, String, String)> = BTreeMap::new();
        let mut next_pk = 1i64;
        let mut seed_events = Vec::new();
        let seed_n = 2 + g.n(3);
        let mut used_places = std::collections::HashSet::new();
        for k in 0..seed_n {
            let slot = slots[(k as usize) % slots.len()].to_string();
            let tenant = if routed {
                tenants[g.n(tenants.len() as u64) as usize].to_string()
            } else {
                "p1".to_string()
            };
            let place = (
                slot.clone(),
                if single_shard {
                    None
                } else {
                    Some(tenant.clone())
                },
            );
            if !used_places.insert(place) {
                continue;
            }
            let pk = next_pk;
            next_pk += 1;
            let val = format!("init{pk}");
            db.insert(pk, (slot.clone(), tenant.clone(), val.clone()));
            seed_events.push(ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "items".into(),
                kind: RowKind::Insert {
                    pk: json!(pk),
                    doc: mk_doc(pk, &slot, &tenant, &val),
                },
                version: Some(100),
            }));
        }
        let mut txn2 = Vec::new();
        let steps = 2 + g.n(6);
        let mut seq = 0u64;
        for _ in 0..steps {
            seq += 1;
            let val = format!("v{seq}");
            let keys: Vec<i64> = db.keys().copied().collect();
            match g.n(6) {
                // Swap slots of two rows
                0 if keys.len() >= 2 => {
                    let i = keys[g.n(keys.len() as u64) as usize];
                    let mut j = keys[g.n(keys.len() as u64) as usize];
                    if i == j {
                        j = keys.iter().copied().find(|&k| k != i).unwrap();
                    }
                    let (si, ti, vi) = db[&i].clone();
                    let (sj, tj, vj) = db[&j].clone();
                    let (ni, nj) = if routed && g.n(2) == 0 {
                        (
                            (sj.clone(), tj.clone(), val.clone()),
                            (si.clone(), ti.clone(), format!("{val}b")),
                        )
                    } else {
                        (
                            (sj.clone(), ti.clone(), val.clone()),
                            (si.clone(), tj.clone(), format!("{val}b")),
                        )
                    };
                    let place_key = |s: &str, t: &str| {
                        (
                            s.to_string(),
                            if routed && !single_shard { t } else { "p1" }.to_string(),
                        )
                    };
                    let p_ni = place_key(&ni.0, &ni.1);
                    let p_nj = place_key(&nj.0, &nj.1);
                    let collides = p_ni == p_nj
                        || db.iter().any(|(&opk, (s, t, _))| {
                            if opk == i || opk == j {
                                return false;
                            }
                            let pk_existing = place_key(s, t);
                            pk_existing == p_ni || pk_existing == p_nj
                        });
                    if collides {
                        continue;
                    }
                    txn2.push(ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "items".into(),
                        kind: RowKind::Update {
                            pk: json!(i),
                            previous_pk: Some(json!(i)),
                            doc: mk_doc(i, &ni.0, &ni.1, &ni.2),
                            unchanged_toast_columns: vec![],
                            before: Some(mk_doc(i, &si, &ti, &vi)),
                        },
                        version: Some(200),
                    }));
                    txn2.push(ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "items".into(),
                        kind: RowKind::Update {
                            pk: json!(j),
                            previous_pk: Some(json!(j)),
                            doc: mk_doc(j, &nj.0, &nj.1, &nj.2),
                            unchanged_toast_columns: vec![],
                            before: Some(mk_doc(j, &sj, &tj, &vj)),
                        },
                        version: Some(200),
                    }));
                    db.insert(i, ni);
                    db.insert(j, nj);
                }
                // PK change keeping same slot/routing
                1 if !keys.is_empty() => {
                    let old_pk = keys[g.n(keys.len() as u64) as usize];
                    let (slot, tenant, old_v) = db.remove(&old_pk).unwrap();
                    let new_pk = next_pk;
                    next_pk += 1;
                    db.insert(new_pk, (slot.clone(), tenant.clone(), val.clone()));
                    txn2.push(ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "items".into(),
                        kind: RowKind::Update {
                            pk: json!(new_pk),
                            previous_pk: Some(json!(old_pk)),
                            doc: mk_doc(new_pk, &slot, &tenant, &val),
                            unchanged_toast_columns: vec![],
                            before: Some(mk_doc(old_pk, &slot, &tenant, &old_v)),
                        },
                        version: Some(200),
                    }));
                }
                // Update slot and/or routing (preserving unique derived id)
                2 if !keys.is_empty() => {
                    let pk = keys[g.n(keys.len() as u64) as usize];
                    let (os, ot, ov) = db[&pk].clone();
                    let ns = slots[g.n(slots.len() as u64) as usize].to_string();
                    let nt = if routed {
                        tenants[g.n(tenants.len() as u64) as usize].to_string()
                    } else {
                        ot.clone()
                    };
                    let target_r = if routed && !single_shard { &nt } else { "p1" };
                    let occupied = db.iter().any(|(&opk, (s, t, _))| {
                        let r = if routed && !single_shard {
                            t.as_str()
                        } else {
                            "p1"
                        };
                        opk != pk && s == &ns && r == target_r
                    });
                    if occupied {
                        continue;
                    }
                    db.insert(pk, (ns.clone(), nt.clone(), val.clone()));
                    txn2.push(ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "items".into(),
                        kind: RowKind::Update {
                            pk: json!(pk),
                            previous_pk: Some(json!(pk)),
                            doc: mk_doc(pk, &ns, &nt, &val),
                            unchanged_toast_columns: vec![],
                            before: Some(mk_doc(pk, &os, &ot, &ov)),
                        },
                        version: Some(200),
                    }));
                }
                // Delete a row
                3 if !keys.is_empty() => {
                    let pk = keys[g.n(keys.len() as u64) as usize];
                    let (os, ot, ov) = db.remove(&pk).unwrap();
                    txn2.push(ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "items".into(),
                        kind: RowKind::Delete {
                            pk: json!(pk),
                            before: Some(mk_doc(pk, &os, &ot, &ov)),
                        },
                        version: Some(200),
                    }));
                }
                // Insert a row into an unoccupied place (may reuse a slot left earlier)
                4 => {
                    let slot = slots[g.n(slots.len() as u64) as usize].to_string();
                    let tenant = if routed {
                        tenants[g.n(tenants.len() as u64) as usize].to_string()
                    } else {
                        "p1".to_string()
                    };
                    let target_r = if routed && !single_shard {
                        tenant.as_str()
                    } else {
                        "p1"
                    };
                    let occupied = db.values().any(|(s, t, _)| {
                        let r = if routed && !single_shard {
                            t.as_str()
                        } else {
                            "p1"
                        };
                        s == &slot && r == target_r
                    });
                    if occupied {
                        continue;
                    }
                    let pk = next_pk;
                    next_pk += 1;
                    db.insert(pk, (slot.clone(), tenant.clone(), val.clone()));
                    txn2.push(ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "items".into(),
                        kind: RowKind::Insert {
                            pk: json!(pk),
                            doc: mk_doc(pk, &slot, &tenant, &val),
                        },
                        version: Some(200),
                    }));
                }
                // Rare TRUNCATE inside the open transaction
                5 if g.n(10) == 0 => {
                    db.clear();
                    txn2.push(ChangeEvent::TableTruncated {
                        schema: "public".into(),
                        table: "items".into(),
                        version: Some(200),
                    });
                }
                _ => {}
            }
        }
        // Swap case also skips when swapping only routing would collide.
        let mut want: BTreeMap<(String, Option<String>), Value> = BTreeMap::new();
        let mut ambiguous = false;
        for (pk, (slot, tenant, val)) in &db {
            let r = if routed && !single_shard {
                Some(tenant.clone())
            } else {
                None
            };
            if want
                .insert((slot.clone(), r), mk_doc(*pk, slot, tenant, val))
                .is_some()
            {
                ambiguous = true;
                break;
            }
        }
        if ambiguous {
            continue;
        }
        let copy = if g.n(4) == 0 {
            vec![
                ChangeEvent::Transaction(TransactionBoundary::Commit {
                    position: None,
                    commit_ts_micros: 0,
                }),
                ChangeEvent::LoadMark(1),
            ]
        } else {
            vec![]
        };
        let res = run_shard_sim(
            sink.clone(),
            routed,
            batch_size,
            batch_max_bytes,
            cap_mb,
            vec![seed_events, txn2],
            copy,
        )
        .await;
        if cap_mode == 0 {
            assert!(
                matches!(
                    res,
                    Err(CoreError::Halted(ref reason))
                        if matches!(
                            **reason,
                            pg2osync_core::error::HaltReason::TxnTrackerCap { .. }
                        )
                ),
                "run={run_idx} cap=0 must halt with TxnTrackerCap, got {res:?}"
            );
            assert_eq!(
                sink.0.lock().unwrap().writes,
                0,
                "run={run_idx} cap=0 must halt before sending any ambiguous row"
            );
            continue;
        }
        assert!(res.is_ok(), "run={run_idx} unexpected error: {res:?}");
        let got: BTreeMap<(String, Option<String>), Value> = sink
            .0
            .lock()
            .unwrap()
            .docs
            .iter()
            .filter_map(|(k, (_, d))| d.clone().map(|v| (k.clone(), v)))
            .collect();
        assert_eq!(
            got, want,
            "run={run_idx} cap_mode={cap_mode} routed={routed} single_shard={single_shard} diverged"
        );
    }
}

/// Sink supporting `external_gte` versions, single- or multi-shard routing,
/// real-time `get_documents`, `delete_children` cascades, and optional crash
/// at the Nth write (for replay verification).
type DocKey = (String, String, Option<String>);
type VersionedDoc = (u64, Option<Value>);
type GeneratedCase = (
    Arc<RuleSet>,
    Vec<(u64, Vec<ChangeEvent>)>,
    BTreeMap<DocKey, Value>,
    Option<u64>,
);

#[derive(Default)]
struct FullTargetState {
    single_shard: bool,
    docs: HashMap<DocKey, VersionedDoc>,
    writes: u64,
    crash_at: Option<u64>,
    crashed: bool,
    ckpt: u64,
}

#[derive(Default)]
struct FullTargetSink(Mutex<FullTargetState>);

impl FullTargetState {
    fn key(
        index: &str,
        id: &str,
        routing: &Option<String>,
        single_shard: bool,
    ) -> (String, String, Option<String>) {
        (
            index.to_string(),
            id.to_string(),
            if single_shard { None } else { routing.clone() },
        )
    }
}

#[async_trait]
impl Sink for FullTargetSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn get_documents(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        let s = self.0.lock().unwrap();
        if s.crashed {
            return Err(CoreError::Sink("crashed".into()));
        }
        Ok(ids
            .iter()
            .map(|(id, routing)| {
                let k = FullTargetState::key(index, id, routing, s.single_shard);
                s.docs.get(&k).and_then(|(_, d)| d.clone())
            })
            .collect())
    }
    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let mut s = self.0.lock().unwrap();
        if s.crashed {
            return Err(CoreError::Sink("crashed".into()));
        }
        s.writes += 1;
        for op in &batch {
            match &op.op {
                DocumentOp::Upsert {
                    index,
                    id,
                    routing,
                    version,
                    doc,
                    ..
                } => {
                    let k = FullTargetState::key(index, id, routing, s.single_shard);
                    let v = version.unwrap_or(0);
                    if s.docs.get(&k).is_none_or(|(h, _)| v >= *h) {
                        s.docs.insert(k, (v, Some(doc.clone())));
                    }
                }
                DocumentOp::Delete {
                    index,
                    id,
                    routing,
                    version,
                    ..
                } => {
                    let k = FullTargetState::key(index, id, routing, s.single_shard);
                    let v = version.unwrap_or(0);
                    if s.docs.get(&k).is_none_or(|(h, _)| v >= *h) {
                        s.docs.insert(k, (v, None));
                    }
                }
                DocumentOp::DeleteChildren {
                    index,
                    field,
                    parent_name,
                    parent_id,
                    version,
                } => {
                    let v = version.unwrap_or(0);
                    let to_drop: Vec<(String, String, Option<String>)> = s
                        .docs
                        .iter()
                        .filter_map(|(k, (_, d))| {
                            if k.0 != *index {
                                return None;
                            }
                            let doc = d.as_ref()?;
                            let j = doc.get(field)?;
                            let is_child = j.get("name").and_then(Value::as_str)
                                != Some(parent_name.as_str())
                                && j.get("parent").and_then(Value::as_str)
                                    == Some(parent_id.as_str());
                            is_child.then(|| k.clone())
                        })
                        .collect();
                    for k in to_drop {
                        if s.docs.get(&k).is_none_or(|(h, _)| v >= *h) {
                            s.docs.insert(k, (v, None));
                        }
                    }
                }
            }
        }
        if s.crash_at == Some(s.writes) {
            s.crashed = true;
            return Err(CoreError::Sink("crashed".into()));
        }
        Ok(SinkAck::written(pg2osync_core::sink::max_position(&batch)))
    }
    async fn truncate_index(
        &self,
        _: &str,
        _: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        Ok(())
    }
    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn routing_shard(
        &self,
        _: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        let s = self.0.lock().unwrap();
        if s.single_shard {
            Ok(Some("0".to_string()))
        } else {
            Ok(Some(routing.unwrap_or(id).to_string()))
        }
    }
    async fn write_checkpoint(&self, c: &Checkpoint) -> Result<(), CoreError> {
        let mut s = self.0.lock().unwrap();
        if s.crashed {
            return Err(CoreError::Sink("crashed".into()));
        }
        s.ckpt = pos_num(&c.ordering);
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
    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }
    async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
        Err(CoreError::Sink("no quarantine".into()))
    }
    async fn list_rejects(
        &self,
        _: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }
    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }
    async fn read_lease_guarded(
        &self,
        s: &StreamId,
    ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
        pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
    }
    async fn write_lease_if_unchanged(
        &self,
        l: &Lease,
        e: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
        pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
    }
    async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
        pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
    }
    fn set_write_guard(&self, _: pg2osync_core::sink::WriteGuard) {}
    fn set_index_claimer(&self, _: pg2osync_core::sink::IndexClaimer) {}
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

async fn run_full_attempt(
    sink: Arc<FullTargetSink>,
    rules: Arc<RuleSet>,
    batch_size: usize,
    txns: &[(u64, Vec<ChangeEvent>)],
) -> Result<(), CoreError> {
    let cfg = EngineConfig {
        batch_size,
        batch_max_bytes: if batch_size <= 2 { 1 } else { 10 * 1024 * 1024 },
        txn_buffer_cap_mb: 256,
        ..EngineConfig::default()
    };
    let (tx, rx) = pg2osync_core::event_channel(1024, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(16, usize::MAX);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_rules_tx, rules_rx) = watch::channel(rules);
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules: rules_rx,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    let from = sink.0.lock().unwrap().ckpt;
    for (lsn, events) in txns.iter().filter(|(l, _)| *l > from) {
        let at = Position::from_bytes(lsn.to_be_bytes());
        if tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                position: at.clone(),
            }))
            .await
            .is_err()
        {
            break;
        }
        for ev in events {
            if tx.send(ev.clone()).await.is_err() {
                break;
            }
        }
        if tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                position: Some(at),
                commit_ts_micros: 0,
            }))
            .await
            .is_err()
        {
            break;
        }
    }
    drop(tx);
    drop(copy_tx);
    match tokio::time::timeout(std::time::Duration::from_secs(30), handle).await {
        Ok(res) => res.unwrap(),
        Err(_) => panic!("run_full_attempt timed out (batch_size={batch_size})"),
    }
}

fn live_docs(sink: &FullTargetSink) -> BTreeMap<(String, String, Option<String>), Value> {
    sink.0
        .lock()
        .unwrap()
        .docs
        .iter()
        .filter_map(|(k, (_, d))| d.clone().map(|v| (k.clone(), v)))
        .collect()
}

fn gen_single_table_case(
    seed: u64,
    shared_two_tables: bool,
    routed: bool,
    single_shard: bool,
    mysql_versions: bool,
    batch_size: usize,
) -> GeneratedCase {
    let mut g = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let ids = ["A", "B", "C"];
    let routings = ["R1", "R2"];
    let k1 = ("public".to_string(), "t1".to_string());
    let k2 = ("public".to_string(), "t2".to_string());
    let mut mapping_pairs = vec![(k1.clone(), "idx".to_string())];
    let mut id_pairs = vec![(
        k1.clone(),
        IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
    )];
    let mut routing_pairs = vec![];
    if shared_two_tables {
        mapping_pairs.push((k2.clone(), "idx".to_string()));
        id_pairs.push((
            k2.clone(),
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        ));
    }
    if routed {
        routing_pairs.push((
            k1.clone(),
            pg2osync_engine::mapping::RoutingColumn {
                column: "r".into(),
                key_column: false,
            },
        ));
        if shared_two_tables {
            routing_pairs.push((
                k2.clone(),
                pg2osync_engine::mapping::RoutingColumn {
                    column: "r".into(),
                    key_column: false,
                },
            ));
        }
    }
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs(mapping_pairs),
        id_templates: IdTemplates::from_pairs(id_pairs),
        routings: pg2osync_engine::mapping::Routings::from_pairs(routing_pairs),
        ..Default::default()
    });

    // Live DB state: (table, pk) -> (slot, routing, payload)
    let mut db: BTreeMap<(usize, i64), (String, String, String)> = BTreeMap::new();
    let mk_doc = |pk: i64, slot: &str, r: &str, payload: &str| {
        if routed {
            json!({"id": pk, "slot": slot, "r": r, "v": payload})
        } else {
            json!({"id": pk, "slot": slot, "v": payload})
        }
    };
    let tbl_name = |t: usize| if t == 0 { "t1" } else { "t2" };

    // Seed 2 living rows with distinct slots.
    let mut seed_evs = Vec::new();
    for (ver, pk) in (100u64..).zip(1..=2i64) {
        let t = if shared_two_tables && pk == 2 { 1 } else { 0 };
        let slot = ids[(pk - 1) as usize].to_string();
        let r = if routed {
            routings[g.n(routings.len() as u64) as usize].to_string()
        } else {
            "R1".to_string()
        };
        let v = format!("s{pk}");
        db.insert((t, pk), (slot.clone(), r.clone(), v.clone()));
        let ev_v = if mysql_versions { ver } else { 100 };
        seed_evs.push(ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: tbl_name(t).into(),
            kind: RowKind::Insert {
                pk: json!(pk),
                doc: mk_doc(pk, &slot, &r, &v),
            },
            version: Some(ev_v),
        }));
    }

    let mut txn2_evs = Vec::new();
    let mut next_pk = 3i64;
    let mut ev_ver = 200u64;
    let steps = 2 + g.n(6);
    for step in 0..steps {
        let v = format!("v{step}");
        let keys: Vec<(usize, i64)> = db.keys().copied().collect();
        let mut next_v = || {
            if mysql_versions {
                let x = ev_ver;
                ev_ver += 1;
                x
            } else {
                200
            }
        };
        match g.n(5) {
            // Move row to another slot/routing (allows transient overlap like order A!)
            0 if !keys.is_empty() => {
                let (t, pk) = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db[&(t, pk)].clone();
                let ns = ids[g.n(ids.len() as u64) as usize].to_string();
                let nr = if routed {
                    routings[g.n(routings.len() as u64) as usize].to_string()
                } else {
                    or.clone()
                };
                db.insert((t, pk), (ns.clone(), nr.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: tbl_name(t).into(),
                    kind: RowKind::Update {
                        pk: json!(pk),
                        previous_pk: Some(json!(pk)),
                        doc: mk_doc(pk, &ns, &nr, &v),
                        unchanged_toast_columns: vec![],
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            // Payload-only update (keeps same slot & routing)
            1 if !keys.is_empty() => {
                let (t, pk) = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db[&(t, pk)].clone();
                db.insert((t, pk), (os.clone(), or.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: tbl_name(t).into(),
                    kind: RowKind::Update {
                        pk: json!(pk),
                        previous_pk: Some(json!(pk)),
                        doc: mk_doc(pk, &os, &or, &v),
                        unchanged_toast_columns: vec![],
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            // Delete row
            2 if !keys.is_empty() => {
                let (t, pk) = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db.remove(&(t, pk)).unwrap();
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: tbl_name(t).into(),
                    kind: RowKind::Delete {
                        pk: json!(pk),
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            // Re-insert or insert new row (up to 4 rows total)
            3 if db.len() < 4 => {
                let t = if shared_two_tables {
                    g.n(2) as usize
                } else {
                    0
                };
                let pk = if g.n(2) == 0 && !db.contains_key(&(t, 1)) {
                    1
                } else if g.n(2) == 0 && !db.contains_key(&(t, 2)) {
                    2
                } else {
                    let p = next_pk;
                    next_pk += 1;
                    p
                };
                let ns = ids[g.n(ids.len() as u64) as usize].to_string();
                let nr = if routed {
                    routings[g.n(routings.len() as u64) as usize].to_string()
                } else {
                    "R1".to_string()
                };
                db.insert((t, pk), (ns.clone(), nr.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: tbl_name(t).into(),
                    kind: RowKind::Insert {
                        pk: json!(pk),
                        doc: mk_doc(pk, &ns, &nr, &v),
                    },
                    version: Some(next_v()),
                }));
            }
            // Delete and re-insert same slot in one step (like order D)
            4 if !keys.is_empty() => {
                let (t, pk) = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db.remove(&(t, pk)).unwrap();
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: tbl_name(t).into(),
                    kind: RowKind::Delete {
                        pk: json!(pk),
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
                let v2 = format!("{v}r");
                db.insert((t, pk), (os.clone(), or.clone(), v2.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: tbl_name(t).into(),
                    kind: RowKind::Insert {
                        pk: json!(pk),
                        doc: mk_doc(pk, &os, &or, &v2),
                    },
                    version: Some(next_v()),
                }));
            }
            _ => {}
        }
    }

    // Build expected live map from final DB state; skip only cases where:
    //  - two final living rows still share the same target place, OR
    //  - a row from txn 1 that was NEVER touched in txn 2 had its exact place
    //    stolen and then deleted by another row (violates DB uniqueness).
    let touched_rows: std::collections::HashSet<(usize, i64)> = txn2_evs
        .iter()
        .filter_map(|ev| match ev {
            ChangeEvent::Row(rc) => {
                let t = if rc.table == "t1" { 0 } else { 1 };
                let pk = match &rc.kind {
                    RowKind::Insert { pk, .. }
                    | RowKind::Update { pk, .. }
                    | RowKind::Delete { pk, .. } => pk.as_i64()?,
                };
                Some((t, pk))
            }
            _ => None,
        })
        .collect();
    let stolen_untouched = seed_evs.iter().any(|ev| {
        let ChangeEvent::Row(rc) = ev else {
            return false;
        };
        let t = if rc.table == "t1" { 0 } else { 1 };
        let RowKind::Insert { pk, doc } = &rc.kind else {
            return false;
        };
        let Some(pkn) = pk.as_i64() else {
            return false;
        };
        if touched_rows.contains(&(t, pkn)) {
            return false;
        }
        let slot = doc["slot"].as_str().unwrap_or("");
        let r = doc.get("r").and_then(Value::as_str).unwrap_or("R1");
        txn2_evs.iter().any(|ev2| {
            let ChangeEvent::Row(rc2) = ev2 else {
                return false;
            };
            let check_doc = match &rc2.kind {
                RowKind::Insert { doc, .. } | RowKind::Update { doc, .. } => Some(doc),
                RowKind::Delete { before, .. } => before.as_ref(),
            };
            check_doc.is_some_and(|d| {
                d["slot"].as_str() == Some(slot)
                    && (!routed
                        || single_shard
                        || d.get("r").and_then(Value::as_str).unwrap_or("R1") == r)
            })
        })
    });
    if stolen_untouched {
        return (rules, vec![], BTreeMap::new(), None);
    }
    let mut want = BTreeMap::new();
    for ((_, pk), (slot, r, v)) in &db {
        let rk = if routed && !single_shard {
            Some(r.clone())
        } else {
            None
        };
        if want
            .insert(
                ("idx".to_string(), slot.clone(), rk),
                mk_doc(*pk, slot, r, v),
            )
            .is_some()
        {
            return (rules, vec![], BTreeMap::new(), None);
        }
    }
    let crash_at = (batch_size <= 2 && g.n(3) == 0).then(|| 1 + g.n(4));
    (
        rules,
        vec![(100, seed_evs), (200, txn2_evs)],
        want,
        crash_at,
    )
}

fn gen_join_cascade_case(seed: u64, batch_size: usize) -> GeneratedCase {
    let mut g = Rng(seed.wrapping_mul(0x517C_C1B7_2722_0A95) | 1);
    let pk = ("public".to_string(), "parents".to_string());
    let ck = ("public".to_string(), "children".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([
            (pk.clone(), "jidx".to_string()),
            (ck.clone(), "jidx".to_string()),
        ]),
        id_templates: IdTemplates::from_pairs([
            (
                pk.clone(),
                IdTemplate::parse("p-{id}", &["id".into()]).unwrap(),
            ),
            (
                ck.clone(),
                IdTemplate::parse("c-{id}", &["id".into()]).unwrap(),
            ),
        ]),
        joins: pg2osync_engine::mapping::Joins::from_pairs([
            (
                pk,
                pg2osync_engine::mapping::JoinRule {
                    field: "rel".into(),
                    name: "parent".into(),
                    parent: None,
                },
            ),
            (
                ck,
                pg2osync_engine::mapping::JoinRule {
                    field: "rel".into(),
                    name: "child".into(),
                    parent: Some(pg2osync_engine::mapping::JoinParent {
                        column: "parent_id".into(),
                        name: "parent".into(),
                        id: pg2osync_engine::mapping::ParentId::Template(
                            IdTemplate::parse("p-{id}", &["id".into()]).unwrap(),
                        ),
                        key_column: false,
                        element: false,
                    }),
                },
            ),
        ]),
        ..Default::default()
    });
    let mut parents: BTreeMap<i64, String> = BTreeMap::new();
    let mut children: BTreeMap<i64, (i64, String)> = BTreeMap::new();
    parents.insert(1, "p1".into());
    children.insert(10, (1, "c10".into()));
    let seed_evs = vec![
        ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "parents".into(),
            kind: RowKind::Insert {
                pk: json!(1),
                doc: json!({"id": 1, "name": "p1"}),
            },
            version: Some(100),
        }),
        ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "children".into(),
            kind: RowKind::Insert {
                pk: json!(10),
                doc: json!({"id": 10, "parent_id": 1, "name": "c10"}),
            },
            version: Some(100),
        }),
    ];
    let mut txn2 = Vec::new();
    let steps = 2 + g.n(5);
    let mut next_cid = 11i64;
    for step in 0..steps {
        let name = format!("v{step}");
        match g.n(4) {
            0 if parents.contains_key(&1) => {
                let old = parents.remove(&1).unwrap();
                children.retain(|_, (pid, _)| *pid != 1);
                txn2.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "parents".into(),
                    kind: RowKind::Delete {
                        pk: json!(1),
                        before: Some(json!({"id": 1, "name": old})),
                    },
                    version: Some(200),
                }));
            }
            1 if !parents.contains_key(&1) => {
                parents.insert(1, name.clone());
                txn2.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "parents".into(),
                    kind: RowKind::Insert {
                        pk: json!(1),
                        doc: json!({"id": 1, "name": name}),
                    },
                    version: Some(200),
                }));
            }
            2 if parents.contains_key(&1) => {
                let cid = next_cid;
                next_cid += 1;
                children.insert(cid, (1, name.clone()));
                txn2.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "children".into(),
                    kind: RowKind::Insert {
                        pk: json!(cid),
                        doc: json!({"id": cid, "parent_id": 1, "name": name}),
                    },
                    version: Some(200),
                }));
            }
            3 if !children.is_empty() => {
                let cid = *children.keys().next().unwrap();
                let (pid, old) = children.remove(&cid).unwrap();
                txn2.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "children".into(),
                    kind: RowKind::Delete {
                        pk: json!(cid),
                        before: Some(json!({"id": cid, "parent_id": pid, "name": old})),
                    },
                    version: Some(200),
                }));
            }
            _ => {}
        }
    }
    let mut want = BTreeMap::new();
    for (pid, name) in &parents {
        want.insert(
            ("jidx".into(), format!("p-{pid}"), None),
            json!({"id": pid, "name": name, "rel": "parent"}),
        );
    }
    for (cid, (pid, name)) in &children {
        want.insert(
            ("jidx".into(), format!("c-{cid}"), Some(format!("p-{pid}"))),
            json!({"id": cid, "parent_id": pid, "name": name, "rel": {"name": "child", "parent": format!("p-{pid}")}}),
        );
    }
    let crash_at = (batch_size <= 2 && g.n(3) == 0).then(|| 1 + g.n(3));
    (rules, vec![(100, seed_evs), (200, txn2)], want, crash_at)
}

#[tokio::test(start_paused = true)]
async fn fuzz_review_orders_a_to_d() {
    let seeds: u64 = std::env::var("REVIEW_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let report_only = std::env::var("REPORT_SEEDS").is_ok();
    let mut found: BTreeMap<&'static str, String> = BTreeMap::new();
    let mut cases_run = 0u64;

    let configs: [(&'static str, bool, bool, bool, bool, usize); 7] = [
        ("A_unrouted_bs500", false, false, false, false, 500),
        ("A_unrouted_bs1", false, false, false, false, 1),
        ("A_shared_bs500", true, false, false, false, 500),
        ("C_single_shard_bs1", false, true, true, false, 1),
        ("C_multi_shard_bs1", false, true, false, false, 1),
        ("D_mysql_bs1", false, false, false, true, 1),
        ("D_mysql_bs2", false, false, false, true, 2),
    ];
    for (label, shared, routed, single_shard, mysql_versions, bs) in configs {
        for seed in 1..=seeds {
            let (rules, txns, want, crash_at) =
                gen_single_table_case(seed, shared, routed, single_shard, mysql_versions, bs);
            if txns.is_empty() {
                continue;
            }
            cases_run += 1;
            let sink = Arc::new(FullTargetSink(Mutex::new(FullTargetState {
                single_shard,
                crash_at,
                ..Default::default()
            })));
            let _ = run_full_attempt(sink.clone(), rules.clone(), bs, &txns).await;
            let crashed = sink.0.lock().unwrap().crashed;
            if crashed {
                {
                    let mut s = sink.0.lock().unwrap();
                    s.crashed = false;
                    s.crash_at = None;
                }
                let _ = run_full_attempt(sink.clone(), rules, bs, &txns).await;
            }
            let got = live_docs(&sink);
            if got != want {
                let msg =
                    format!("{label} seed={seed} crash={crash_at:?} got={got:?} want={want:?}");
                found.entry(label).or_insert(msg);
                if report_only {
                    break;
                }
            }
        }
    }
    for bs in [1usize, 500] {
        let label = if bs == 1 {
            "B_cascade_bs1"
        } else {
            "B_cascade_bs500"
        };
        for seed in 1..=seeds {
            let (rules, txns, want, crash_at) = gen_join_cascade_case(seed, bs);
            cases_run += 1;
            let sink = Arc::new(FullTargetSink(Mutex::new(FullTargetState {
                crash_at,
                ..Default::default()
            })));
            let _ = run_full_attempt(sink.clone(), rules.clone(), bs, &txns).await;
            let crashed = sink.0.lock().unwrap().crashed;
            if crashed {
                {
                    let mut s = sink.0.lock().unwrap();
                    s.crashed = false;
                    s.crash_at = None;
                }
                let _ = run_full_attempt(sink.clone(), rules, bs, &txns).await;
            }
            let got = live_docs(&sink);
            if got != want {
                let msg =
                    format!("{label} seed={seed} crash={crash_at:?} got={got:?} want={want:?}");
                found.entry(label).or_insert(msg);
                if report_only {
                    break;
                }
            }
        }
    }
    println!("cases_run={cases_run} failures={}", found.len());
    for (k, v) in &found {
        println!("FAIL {k}: {v}");
    }
    if !found.is_empty() {
        panic!("{} scenario class(es) diverged", found.len());
    }
}

/// Review order E (#310):
/// 1. A committed transaction followed by a copy row + copy Commit(None) and
///    then an idle stream flushes on `COALESCE_WINDOW` without waiting for a
///    new stream commit.
/// 2. Shutdown flushes an already-committed buffered transaction before exit.
#[tokio::test(start_paused = true)]
async fn committed_buffer_flushes_on_deadline_and_shutdown() {
    let sink = Arc::new(FullTargetSink::default());
    let cfg = EngineConfig::default();
    let (tx, rx) = pg2osync_core::event_channel(32, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(32, usize::MAX);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let key = ("public".to_string(), "items".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(key, "items".to_string())]),
        ..Default::default()
    });
    let (_rules_tx, rules_rx) = watch::channel(rules);
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules: rules_rx,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));

    // Case 1: COMMIT A -> copy row -> copy Commit(None) -> idle stream.
    let at1 = Position::from_bytes(100u64.to_be_bytes());
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: at1.clone(),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "items".into(),
        kind: RowKind::Insert {
            pk: json!(1),
            doc: json!({"id": 1, "v": "a"}),
        },
        version: Some(100),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(at1),
        commit_ts_micros: 0,
    }))
    .await
    .unwrap();
    copy_tx
        .send(ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "items".into(),
            kind: RowKind::Insert {
                pk: json!(2),
                doc: json!({"id": 2, "v": "copy"}),
            },
            version: Some(90),
        }))
        .await
        .unwrap();
    copy_tx
        .send(ChangeEvent::Transaction(TransactionBoundary::Commit {
            position: None,
            commit_ts_micros: 0,
        }))
        .await
        .unwrap();
    // Advance paused clock past COALESCE_WINDOW with no further stream commits.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        live_docs(&sink).contains_key(&("items".into(), "1".into(), None)),
        "committed tx 1 must flush on COALESCE_WINDOW deadline while idle"
    );

    // Case 2: COMMIT B followed immediately by shutdown before deadline.
    let at2 = Position::from_bytes(200u64.to_be_bytes());
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: at2.clone(),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "items".into(),
        kind: RowKind::Insert {
            pk: json!(3),
            doc: json!({"id": 3, "v": "b"}),
        },
        version: Some(200),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(at2),
        commit_ts_micros: 0,
    }))
    .await
    .unwrap();
    copy_tx
        .send(ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "items".into(),
            kind: RowKind::Insert {
                pk: json!(4),
                doc: json!({"id": 4, "v": "copy2"}),
            },
            version: Some(150),
        }))
        .await
        .unwrap();
    shutdown_tx.send(true).unwrap();
    let _ = handle.await.unwrap();
    assert!(
        live_docs(&sink).contains_key(&("items".into(), "3".into(), None)),
        "committed tx 2 must be flushed on shutdown instead of dropped"
    );
}

/// Deterministic regression tests for all four review orders (A-D) and
/// capacity-based `TxnTrackerCap` message (F).
#[tokio::test(start_paused = true)]
async fn review_orders_a_b_c_d_and_cap_message() {
    // Order A: r1=A, r2=B. r1->B, r2 payload update (still B), r2->C.
    // Also tests shared-index (two tables) and early flush (batch_size=1).
    for (shared, bs) in [(false, 500), (false, 1), (true, 500), (true, 1)] {
        let k1 = ("public".to_string(), "t1".to_string());
        let k2 = ("public".to_string(), "t2".to_string());
        let mut mp = vec![(k1.clone(), "idx".to_string())];
        let mut ip = vec![(
            k1.clone(),
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        )];
        let t2 = if shared { "t2" } else { "t1" };
        if shared {
            mp.push((k2.clone(), "idx".to_string()));
            ip.push((k2, IdTemplate::parse("{slot}", &["id".into()]).unwrap()));
        }
        let rules = Arc::new(RuleSet {
            mapping: TableMapping::from_pairs(mp),
            id_templates: IdTemplates::from_pairs(ip),
            ..Default::default()
        });
        let txns = vec![
            (
                100,
                vec![
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "t1".into(),
                        kind: RowKind::Insert {
                            pk: json!(1),
                            doc: json!({"id": 1, "slot": "A", "v": "r1"}),
                        },
                        version: Some(100),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: t2.into(),
                        kind: RowKind::Insert {
                            pk: json!(2),
                            doc: json!({"id": 2, "slot": "B", "v": "r2"}),
                        },
                        version: Some(100),
                    }),
                ],
            ),
            (
                200,
                vec![
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "t1".into(),
                        kind: RowKind::Update {
                            pk: json!(1),
                            previous_pk: Some(json!(1)),
                            doc: json!({"id": 1, "slot": "B", "v": "r1"}),
                            unchanged_toast_columns: vec![],
                            before: Some(json!({"id": 1, "slot": "A", "v": "r1"})),
                        },
                        version: Some(200),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: t2.into(),
                        kind: RowKind::Update {
                            pk: json!(2),
                            previous_pk: Some(json!(2)),
                            doc: json!({"id": 2, "slot": "B", "v": "r2-upd"}),
                            unchanged_toast_columns: vec![],
                            before: Some(json!({"id": 2, "slot": "B", "v": "r2"})),
                        },
                        version: Some(200),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: t2.into(),
                        kind: RowKind::Update {
                            pk: json!(2),
                            previous_pk: Some(json!(2)),
                            doc: json!({"id": 2, "slot": "C", "v": "r2"}),
                            unchanged_toast_columns: vec![],
                            before: Some(json!({"id": 2, "slot": "B", "v": "r2-upd"})),
                        },
                        version: Some(200),
                    }),
                ],
            ),
        ];
        let sink = Arc::new(FullTargetSink::default());
        run_full_attempt(sink.clone(), rules, bs, &txns)
            .await
            .unwrap();
        let got = live_docs(&sink);
        assert_eq!(got.len(), 2, "order A shared={shared} bs={bs}: {got:?}");
        assert_eq!(got[&("idx".into(), "B".into(), None)]["id"], json!(1));
        assert_eq!(got[&("idx".into(), "C".into(), None)]["id"], json!(2));
    }

    // Order B: DELETE parent P, INSERT parent P, INSERT child C->P in one txn.
    for bs in [1usize, 500] {
        let pk = ("public".to_string(), "parents".to_string());
        let ck = ("public".to_string(), "children".to_string());
        let rules = Arc::new(RuleSet {
            mapping: TableMapping::from_pairs([
                (pk.clone(), "jidx".to_string()),
                (ck.clone(), "jidx".to_string()),
            ]),
            id_templates: IdTemplates::from_pairs([
                (
                    pk.clone(),
                    IdTemplate::parse("p-{id}", &["id".into()]).unwrap(),
                ),
                (
                    ck.clone(),
                    IdTemplate::parse("c-{id}", &["id".into()]).unwrap(),
                ),
            ]),
            joins: pg2osync_engine::mapping::Joins::from_pairs([
                (
                    pk,
                    pg2osync_engine::mapping::JoinRule {
                        field: "rel".into(),
                        name: "parent".into(),
                        parent: None,
                    },
                ),
                (
                    ck,
                    pg2osync_engine::mapping::JoinRule {
                        field: "rel".into(),
                        name: "child".into(),
                        parent: Some(pg2osync_engine::mapping::JoinParent {
                            column: "parent_id".into(),
                            name: "parent".into(),
                            id: pg2osync_engine::mapping::ParentId::Template(
                                IdTemplate::parse("p-{id}", &["id".into()]).unwrap(),
                            ),
                            key_column: false,
                            element: false,
                        }),
                    },
                ),
            ]),
            ..Default::default()
        });
        let txns = vec![
            (
                100,
                vec![ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "parents".into(),
                    kind: RowKind::Insert {
                        pk: json!(1),
                        doc: json!({"id": 1, "name": "old"}),
                    },
                    version: Some(100),
                })],
            ),
            (
                200,
                vec![
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "parents".into(),
                        kind: RowKind::Delete {
                            pk: json!(1),
                            before: Some(json!({"id": 1, "name": "old"})),
                        },
                        version: Some(200),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "parents".into(),
                        kind: RowKind::Insert {
                            pk: json!(1),
                            doc: json!({"id": 1, "name": "new"}),
                        },
                        version: Some(200),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "children".into(),
                        kind: RowKind::Insert {
                            pk: json!(10),
                            doc: json!({"id": 10, "parent_id": 1, "name": "c"}),
                        },
                        version: Some(200),
                    }),
                ],
            ),
        ];
        let sink = Arc::new(FullTargetSink::default());
        run_full_attempt(sink.clone(), rules, bs, &txns)
            .await
            .unwrap();
        let got = live_docs(&sink);
        assert!(got.contains_key(&("jidx".into(), "p-1".into(), None)));
        assert!(got.contains_key(&("jidx".into(), "c-10".into(), Some("p-1".into()))));
    }

    // Order C: single shard, batch_size=1, old A@R1 exists, r2 takes A@R2
    // flushed early, then old row r1 is deleted.
    {
        let k = ("public".to_string(), "t1".to_string());
        let rules = Arc::new(RuleSet {
            mapping: TableMapping::from_pairs([(k.clone(), "idx".to_string())]),
            id_templates: IdTemplates::from_pairs([(
                k.clone(),
                IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
            )]),
            routings: pg2osync_engine::mapping::Routings::from_pairs([(
                k,
                pg2osync_engine::mapping::RoutingColumn {
                    column: "r".into(),
                    key_column: false,
                },
            )]),
            ..Default::default()
        });
        let txns = vec![
            (
                100,
                vec![ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!(1),
                        doc: json!({"id": 1, "slot": "A", "r": "R1"}),
                    },
                    version: Some(100),
                })],
            ),
            (
                200,
                vec![
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "t1".into(),
                        kind: RowKind::Insert {
                            pk: json!(2),
                            doc: json!({"id": 2, "slot": "A", "r": "R2"}),
                        },
                        version: Some(200),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "t1".into(),
                        kind: RowKind::Delete {
                            pk: json!(1),
                            before: Some(json!({"id": 1, "slot": "A", "r": "R1"})),
                        },
                        version: Some(200),
                    }),
                ],
            ),
        ];
        let sink = Arc::new(FullTargetSink(Mutex::new(FullTargetState {
            single_shard: true,
            ..Default::default()
        })));
        run_full_attempt(sink.clone(), rules, 1, &txns)
            .await
            .unwrap();
        let got = live_docs(&sink);
        assert_eq!(got.len(), 1, "order C single-shard: {got:?}");
        assert_eq!(got[&("idx".into(), "A".into(), None)]["id"], json!(2));
    }

    // Order D: MySQL per-event versions: DELETE A@1, INSERT A@2, flush, DELETE A@3.
    {
        let k = ("public".to_string(), "t1".to_string());
        let rules = Arc::new(RuleSet {
            mapping: TableMapping::from_pairs([(k.clone(), "idx".to_string())]),
            id_templates: IdTemplates::from_pairs([(
                k,
                IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
            )]),
            ..Default::default()
        });
        let txns = vec![(
            200,
            vec![
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Delete {
                        pk: json!(1),
                        before: Some(json!({"id": 1, "slot": "A"})),
                    },
                    version: Some(1),
                }),
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!(1),
                        doc: json!({"id": 1, "slot": "A"}),
                    },
                    version: Some(2),
                }),
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Delete {
                        pk: json!(1),
                        before: Some(json!({"id": 1, "slot": "A"})),
                    },
                    version: Some(3),
                }),
            ],
        )];
        let sink = Arc::new(FullTargetSink::default());
        run_full_attempt(sink.clone(), rules, 1, &txns)
            .await
            .unwrap();
        assert!(live_docs(&sink).is_empty(), "order D must delete A at v3");
    }

    // Order F: cap=0 message names rows, places, bytes, and remediation.
    {
        let sink = Arc::new(ShardSink::default());
        let err = run_shard_sim(
            sink,
            false,
            500,
            10 * 1024 * 1024,
            0,
            vec![vec![ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "items".into(),
                kind: RowKind::Insert {
                    pk: json!(1),
                    doc: json!({"id": 1, "slot": "s1"}),
                },
                version: Some(100),
            })]],
            vec![],
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("row(s)")
                && msg.contains("bytes tracked")
                && msg.contains("txn_buffer_cap_mb"),
            "unexpected TxnTrackerCap message: {msg}"
        );
    }
}

#[derive(Default)]
struct ItemCrashTargetState {
    num_shards: usize,
    docs: HashMap<(String, String, usize), (u64, Option<Value>)>,
    items_written: u64,
    crash_after_item: Option<u64>,
    crashed: bool,
    ckpt: u64,
}

impl ItemCrashTargetState {
    fn shard(&self, id: &str, routing: Option<&str>) -> usize {
        if self.num_shards <= 1 {
            return 0;
        }
        let key = routing.unwrap_or(id);
        let mut h: u64 = 1469598103934665603;
        for b in key.bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(1099511628211);
        }
        (h as usize) % self.num_shards
    }

    fn key(&self, index: &str, id: &str, routing: Option<&str>) -> (String, String, usize) {
        (index.to_string(), id.to_string(), self.shard(id, routing))
    }
}

#[derive(Default)]
struct ItemCrashTargetSink(Mutex<ItemCrashTargetState>);

#[async_trait]
impl Sink for ItemCrashTargetSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn get_documents(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        let s = self.0.lock().unwrap();
        if s.crashed {
            return Err(CoreError::Sink("crashed".into()));
        }
        Ok(ids
            .iter()
            .map(|(id, routing)| {
                let k = s.key(index, id, routing.as_deref());
                s.docs.get(&k).and_then(|(_, d)| d.clone())
            })
            .collect())
    }
    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let mut s = self.0.lock().unwrap();
        if s.crashed {
            return Err(CoreError::Sink("crashed".into()));
        }
        for op in &batch {
            match &op.op {
                DocumentOp::Upsert {
                    index,
                    id,
                    routing,
                    version,
                    doc,
                    ..
                } => {
                    let k = s.key(index, id, routing.as_deref());
                    let v = version.unwrap_or(0);
                    if s.docs.get(&k).is_none_or(|(h, _)| v >= *h) {
                        s.docs.insert(k, (v, Some(doc.clone())));
                    }
                }
                DocumentOp::Delete {
                    index,
                    id,
                    routing,
                    version,
                    ..
                } => {
                    let k = s.key(index, id, routing.as_deref());
                    let v = version.unwrap_or(0);
                    if s.docs.get(&k).is_none_or(|(h, _)| v >= *h) {
                        s.docs.insert(k, (v, None));
                    }
                }
                DocumentOp::DeleteChildren {
                    index,
                    field,
                    parent_name,
                    parent_id,
                    version,
                } => {
                    let v = version.unwrap_or(0);
                    let to_drop: Vec<(String, String, usize)> = s
                        .docs
                        .iter()
                        .filter_map(|(k, (_, d))| {
                            if k.0 != *index {
                                return None;
                            }
                            let doc = d.as_ref()?;
                            let j = doc.get(field)?;
                            let is_child = j.get("name").and_then(Value::as_str)
                                != Some(parent_name.as_str())
                                && j.get("parent").and_then(Value::as_str)
                                    == Some(parent_id.as_str());
                            is_child.then(|| k.clone())
                        })
                        .collect();
                    for k in to_drop {
                        if s.docs.get(&k).is_none_or(|(h, _)| v >= *h) {
                            s.docs.insert(k, (v, None));
                        }
                    }
                }
            }
            s.items_written += 1;
            if s.crash_after_item == Some(s.items_written) {
                s.crashed = true;
                return Err(CoreError::Sink("crashed".into()));
            }
        }
        Ok(SinkAck::written(pg2osync_core::sink::max_position(&batch)))
    }
    async fn truncate_index(
        &self,
        _: &str,
        _: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        Ok(())
    }
    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn routing_shard(
        &self,
        _: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        let s = self.0.lock().unwrap();
        Ok(Some(s.shard(id, routing).to_string()))
    }
    async fn write_checkpoint(&self, c: &Checkpoint) -> Result<(), CoreError> {
        let mut s = self.0.lock().unwrap();
        if s.crashed {
            return Err(CoreError::Sink("crashed".into()));
        }
        s.ckpt = pos_num(&c.ordering);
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
    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }
    async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
        Err(CoreError::Sink("no quarantine".into()))
    }
    async fn list_rejects(
        &self,
        _: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }
    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Err(CoreError::Sink("no rejects".into()))
    }
    async fn read_lease_guarded(
        &self,
        s: &StreamId,
    ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
        pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
    }
    async fn write_lease_if_unchanged(
        &self,
        l: &Lease,
        e: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
        pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
    }
    async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
        pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
    }
    fn set_write_guard(&self, _: pg2osync_core::sink::WriteGuard) {}
    fn set_index_claimer(&self, _: pg2osync_core::sink::IndexClaimer) {}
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

fn live_docs_sharded(sink: &ItemCrashTargetSink) -> BTreeMap<(String, String, usize), Value> {
    let s = sink.0.lock().unwrap();
    s.docs
        .iter()
        .filter_map(|(k, (_, d))| d.as_ref().map(|v| (k.clone(), v.clone())))
        .collect()
}

type ShardedCase = (
    Arc<RuleSet>,
    Vec<(u64, Vec<ChangeEvent>)>,
    BTreeMap<(String, String, usize), Value>,
);

fn gen_routed_chain_case(
    seed: u64,
    num_shards: usize,
    mysql_versions: bool,
    batch_size: usize,
) -> ShardedCase {
    let mut g = Rng(seed.wrapping_mul(0xD6E8_FEB8_6659_FD93) | 1);
    let ids = ["A", "B", "C"];
    let routings = ["R1", "R2", "R3"];
    let k1 = ("public".to_string(), "t1".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(k1.clone(), "idx".to_string())]),
        id_templates: IdTemplates::from_pairs([(
            k1.clone(),
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        )]),
        routings: pg2osync_engine::mapping::Routings::from_pairs([(
            k1.clone(),
            pg2osync_engine::mapping::RoutingColumn {
                column: "r".into(),
                key_column: false,
            },
        )]),
        ..Default::default()
    });
    let shard_of = |id: &str, r: &str| -> usize {
        if num_shards <= 1 {
            return 0;
        }
        let mut h: u64 = 1469598103934665603;
        for b in r.bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(1099511628211);
        }
        let _ = id;
        (h as usize) % num_shards
    };
    let mk_doc =
        |pk: i64, slot: &str, r: &str, v: &str| json!({"id": pk, "slot": slot, "r": r, "v": v});
    let mut db: BTreeMap<i64, (String, String, String)> = BTreeMap::new();
    let mut seed_evs = Vec::new();
    for (ver, pk) in (100u64..).zip(1..=2i64) {
        let slot = ids[(pk - 1) as usize].to_string();
        let r = routings[g.n(routings.len() as u64) as usize].to_string();
        let v = format!("s{pk}");
        db.insert(pk, (slot.clone(), r.clone(), v.clone()));
        let ev_v = if mysql_versions { ver } else { 100 };
        seed_evs.push(ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "t1".into(),
            kind: RowKind::Insert {
                pk: json!(pk),
                doc: mk_doc(pk, &slot, &r, &v),
            },
            version: Some(ev_v),
        }));
    }
    let _ = batch_size;
    let mut txn2_evs = Vec::new();
    let mut next_pk = 3i64;
    let mut ev_ver = 200u64;
    let steps = 2 + g.n(6);
    for step in 0..steps {
        let v = format!("v{step}");
        let keys: Vec<i64> = db.keys().copied().collect();
        let mut next_v = || {
            if mysql_versions {
                let x = ev_ver;
                ev_ver += 1;
                x
            } else {
                200
            }
        };
        match g.n(5) {
            // Routing-only change on same slot (creates chains R1->R2->R3!)
            0 if !keys.is_empty() => {
                let pk = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db[&pk].clone();
                let nr = routings[g.n(routings.len() as u64) as usize].to_string();
                db.insert(pk, (os.clone(), nr.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Update {
                        pk: json!(pk),
                        previous_pk: Some(json!(pk)),
                        doc: mk_doc(pk, &os, &nr, &v),
                        unchanged_toast_columns: vec![],
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            // Move slot and routing
            1 if !keys.is_empty() => {
                let pk = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db[&pk].clone();
                let ns = ids[g.n(ids.len() as u64) as usize].to_string();
                let nr = routings[g.n(routings.len() as u64) as usize].to_string();
                db.insert(pk, (ns.clone(), nr.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Update {
                        pk: json!(pk),
                        previous_pk: Some(json!(pk)),
                        doc: mk_doc(pk, &ns, &nr, &v),
                        unchanged_toast_columns: vec![],
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            // Delete
            2 if !keys.is_empty() => {
                let pk = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db.remove(&pk).unwrap();
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Delete {
                        pk: json!(pk),
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            // Insert
            3 if db.len() < 4 => {
                let pk = next_pk;
                next_pk += 1;
                let ns = ids[g.n(ids.len() as u64) as usize].to_string();
                let nr = routings[g.n(routings.len() as u64) as usize].to_string();
                db.insert(pk, (ns.clone(), nr.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!(pk),
                        doc: mk_doc(pk, &ns, &nr, &v),
                    },
                    version: Some(next_v()),
                }));
            }
            // Payload-only update
            _ if !keys.is_empty() => {
                let pk = keys[g.n(keys.len() as u64) as usize];
                let (os, or, ov) = db[&pk].clone();
                db.insert(pk, (os.clone(), or.clone(), v.clone()));
                txn2_evs.push(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Update {
                        pk: json!(pk),
                        previous_pk: Some(json!(pk)),
                        doc: mk_doc(pk, &os, &or, &v),
                        unchanged_toast_columns: vec![],
                        before: Some(mk_doc(pk, &os, &or, &ov)),
                    },
                    version: Some(next_v()),
                }));
            }
            _ => {}
        }
    }
    // Skip states with duplicate live (slot) so the DB state is unambiguous.
    let mut seen = std::collections::HashSet::new();
    for (slot, _, _) in db.values() {
        if !seen.insert(slot.clone()) {
            return (rules, vec![], BTreeMap::new());
        }
    }
    // Also skip states where txn2 steals an untouched txn1 row's exact slot
    // (documented known limit: untouched owner was never observed by the engine).
    let touched_rows: std::collections::HashSet<i64> = txn2_evs
        .iter()
        .filter_map(|ev| match ev {
            ChangeEvent::Row(rc) => match &rc.kind {
                RowKind::Insert { pk, .. } | RowKind::Delete { pk, .. } => pk.as_i64(),
                RowKind::Update {
                    pk, previous_pk, ..
                } => previous_pk.as_ref().unwrap_or(pk).as_i64(),
            },
            _ => None,
        })
        .collect();
    let stolen_untouched = seed_evs.iter().any(|ev| {
        let ChangeEvent::Row(rc) = ev else {
            return false;
        };
        let RowKind::Insert { pk, doc } = &rc.kind else {
            return false;
        };
        let Some(pkn) = pk.as_i64() else {
            return false;
        };
        if touched_rows.contains(&pkn) {
            return false;
        }
        let slot = doc["slot"].as_str().unwrap_or("");
        let r = doc.get("r").and_then(Value::as_str).unwrap_or("R1");
        let sh = shard_of(slot, r);
        txn2_evs.iter().any(|ev2| {
            let ChangeEvent::Row(rc2) = ev2 else {
                return false;
            };
            let b_match = |b: &Value| {
                b["slot"].as_str() == Some(slot)
                    && shard_of(slot, b.get("r").and_then(Value::as_str).unwrap_or("R1")) == sh
            };
            match &rc2.kind {
                RowKind::Update {
                    doc: d2,
                    before: Some(b2),
                    ..
                } => {
                    let entered = d2["slot"].as_str() == Some(slot)
                        && shard_of(slot, d2.get("r").and_then(Value::as_str).unwrap_or("R1"))
                            == sh;
                    entered || b_match(b2)
                }
                RowKind::Insert { doc: d2, .. } => {
                    d2["slot"].as_str() == Some(slot)
                        && shard_of(slot, d2.get("r").and_then(Value::as_str).unwrap_or("R1")) == sh
                }
                RowKind::Delete {
                    before: Some(b2), ..
                } => b_match(b2),
                _ => false,
            }
        })
    });
    if stolen_untouched {
        return (rules, vec![], BTreeMap::new());
    }
    let want: BTreeMap<(String, String, usize), Value> = db
        .into_iter()
        .map(|(pk, (slot, r, v))| {
            (
                ("idx".to_string(), slot.clone(), shard_of(&slot, &r)),
                mk_doc(pk, &slot, &r, &v),
            )
        })
        .collect();
    (rules, vec![(100, seed_evs), (200, txn2_evs)], want)
}

async fn run_item_attempt(
    sink: Arc<ItemCrashTargetSink>,
    rules: Arc<RuleSet>,
    batch_size: usize,
    txns: &[(u64, Vec<ChangeEvent>)],
) -> Result<(), CoreError> {
    let cfg = EngineConfig {
        batch_size,
        batch_max_bytes: if batch_size <= 2 { 1 } else { 10 * 1024 * 1024 },
        txn_buffer_cap_mb: 256,
        ..EngineConfig::default()
    };
    let (tx, rx) = pg2osync_core::event_channel(1024, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(16, usize::MAX);
    drop(copy_tx);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_rules_tx, rules_rx) = watch::channel(rules);
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules: rules_rx,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let ckpt = sink.0.lock().unwrap().ckpt;
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    for (lsn, evs) in txns.iter().filter(|(l, _)| *l > ckpt) {
        let at = Position::from_bytes(lsn.to_be_bytes());
        if tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Begin {
                position: at.clone(),
            }))
            .await
            .is_err()
        {
            break;
        }
        for ev in evs {
            if tx.send(ev.clone()).await.is_err() {
                break;
            }
        }
        if tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                position: Some(at),
                commit_ts_micros: 0,
            }))
            .await
            .is_err()
        {
            break;
        }
    }
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(30), handle)
        .await
        .expect("run_item_attempt timed out")
        .expect("join")
}

#[tokio::test]
async fn fuzz_widened_review_faults() {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let mut found: BTreeMap<&'static str, String> = BTreeMap::new();
    let mut cases_run = 0u64;
    let configs = [
        ("routed_pg_1s_bs1", 1usize, false, 1usize),
        ("routed_pg_1s_bs500", 1, false, 500),
        ("routed_pg_3s_bs1", 3, false, 1),
        ("routed_pg_3s_bs500", 3, false, 500),
        ("routed_mysql_1s_bs1", 1, true, 1),
        ("routed_mysql_1s_bs500", 1, true, 500),
        ("routed_mysql_3s_bs1", 3, true, 1),
        ("routed_mysql_3s_bs500", 3, true, 500),
    ];
    for (label, num_shards, mysql_versions, bs) in configs {
        for seed in 1..=seeds {
            let (rules, txns, want) = gen_routed_chain_case(seed, num_shards, mysql_versions, bs);
            if txns.is_empty() {
                continue;
            }
            // First run without crash to learn total items written.
            let probe = Arc::new(ItemCrashTargetSink(Mutex::new(ItemCrashTargetState {
                num_shards,
                ..Default::default()
            })));
            cases_run += 1;
            let res = run_item_attempt(probe.clone(), rules.clone(), bs, &txns).await;
            if let Err(e) = res {
                found
                    .entry(label)
                    .or_insert_with(|| format!("{label} seed={seed} err={e}"));
                break;
            }
            let got = live_docs_sharded(&probe);
            if got != want {
                found.entry(label).or_insert_with(|| {
                    format!("{label} seed={seed} no_crash got={got:?} want={want:?}")
                });
                break;
            }
            let total_items = probe.0.lock().unwrap().items_written;
            // Crash after every single item of the batch!
            let mut failed_crash = false;
            for crash_at in 1..total_items {
                cases_run += 1;
                let sink = Arc::new(ItemCrashTargetSink(Mutex::new(ItemCrashTargetState {
                    num_shards,
                    crash_after_item: Some(crash_at),
                    ..Default::default()
                })));
                let _ = run_item_attempt(sink.clone(), rules.clone(), bs, &txns).await;
                let crashed = sink.0.lock().unwrap().crashed;
                if crashed {
                    {
                        let mut s = sink.0.lock().unwrap();
                        s.crashed = false;
                        s.crash_after_item = None;
                    }
                    if let Err(e) = run_item_attempt(sink.clone(), rules.clone(), bs, &txns).await {
                        found.entry(label).or_insert_with(|| {
                            format!("{label} seed={seed} crash_item={crash_at} replay_err={e}")
                        });
                        failed_crash = true;
                        break;
                    }
                }
                let got = live_docs_sharded(&sink);
                if got != want {
                    found.entry(label).or_insert_with(|| {
                        format!(
                            "{label} seed={seed} crash_item={crash_at} got={got:?} want={want:?}"
                        )
                    });
                    failed_crash = true;
                    break;
                }
            }
            if failed_crash {
                break;
            }
        }
    }
    println!("widened_cases_run={cases_run} failures={}", found.len());
    for (k, v) in &found {
        println!("FAIL {k}: {v}");
    }
    if !found.is_empty() {
        panic!("{} widened scenario class(es) diverged", found.len());
    }
}

#[tokio::test(start_paused = true)]
async fn silence_after_commit_then_begin_flushes_committed_buffer() {
    let sink = Arc::new(ItemCrashTargetSink::default());
    let cfg = EngineConfig::default();
    let (tx, rx) = pg2osync_core::event_channel(32, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(32, usize::MAX);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let key = ("public".to_string(), "items".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(key, "items".to_string())]),
        ..Default::default()
    });
    let (_rules_tx, rules_rx) = watch::channel(rules);
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules: rules_rx,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    // INSERT, COMMIT, BEGIN, then silence!
    let at1 = Position::from_bytes(100u64.to_be_bytes());
    let at2 = Position::from_bytes(200u64.to_be_bytes());
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: at1.clone(),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "items".into(),
        kind: RowKind::Insert {
            pk: json!(1),
            doc: json!({"id": 1, "v": "first"}),
        },
        version: Some(100),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(at1),
        commit_ts_micros: 0,
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: at2,
    }))
    .await
    .unwrap();
    tokio::time::advance(std::time::Duration::from_millis(50)).await;
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_millis(50)).await;
    tokio::task::yield_now().await;
    let after_idle = live_docs_sharded(&sink);
    let _ = shutdown_tx.send(true);
    drop(tx);
    drop(copy_tx);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("shutdown timed out");
    let after_shutdown = live_docs_sharded(&sink);
    assert_eq!(
        after_idle.len(),
        1,
        "committed INSERT must flush on idle deadline even after next BEGIN (got {after_idle:?}, after_shutdown={after_shutdown:?})"
    );
    assert_eq!(after_shutdown.len(), 1);
}

#[tokio::test]
async fn routing_chain_and_mysql_delete_order_survive() {
    let k1 = ("public".to_string(), "t1".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(k1.clone(), "idx".to_string())]),
        id_templates: IdTemplates::from_pairs([(
            k1.clone(),
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        )]),
        routings: pg2osync_engine::mapping::Routings::from_pairs([(
            k1,
            pg2osync_engine::mapping::RoutingColumn {
                column: "r".into(),
                key_column: false,
            },
        )]),
        ..Default::default()
    });
    // A@R1 -> R2 -> R3 on both 1 shard and 3 shards.
    for num_shards in [1usize, 3] {
        let txns = vec![
            (
                100u64,
                vec![ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!(1),
                        doc: json!({"id": 1, "slot": "A", "r": "R1", "v": "s1"}),
                    },
                    version: Some(100),
                })],
            ),
            (
                200u64,
                vec![
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "t1".into(),
                        kind: RowKind::Update {
                            pk: json!(1),
                            previous_pk: Some(json!(1)),
                            doc: json!({"id": 1, "slot": "A", "r": "R2", "v": "v2"}),
                            unchanged_toast_columns: vec![],
                            before: Some(json!({"id": 1, "slot": "A", "r": "R1", "v": "s1"})),
                        },
                        version: Some(200),
                    }),
                    ChangeEvent::Row(RowChange {
                        schema: "public".into(),
                        table: "t1".into(),
                        kind: RowKind::Update {
                            pk: json!(1),
                            previous_pk: Some(json!(1)),
                            doc: json!({"id": 1, "slot": "A", "r": "R3", "v": "v3"}),
                            unchanged_toast_columns: vec![],
                            before: Some(json!({"id": 1, "slot": "A", "r": "R2", "v": "v2"})),
                        },
                        version: Some(200),
                    }),
                ],
            ),
        ];
        let sink = Arc::new(ItemCrashTargetSink(Mutex::new(ItemCrashTargetState {
            num_shards,
            ..Default::default()
        })));
        run_item_attempt(sink.clone(), rules.clone(), 1, &txns)
            .await
            .expect("chain run ok");
        let got = live_docs_sharded(&sink);
        assert_eq!(got.len(), 1, "num_shards={num_shards} got={got:?}");
        assert_eq!(got.values().next().unwrap()["r"], json!("R3"));
    }

    // MySQL: row 2 writes A@R2 v2 while row 1 holds A@R1 v1, then row 1 leaves A@R1 v3.
    let txns = vec![
        (
            100u64,
            vec![ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Insert {
                    pk: json!(1),
                    doc: json!({"id": 1, "slot": "A", "r": "R1", "v": "s1"}),
                },
                version: Some(100),
            })],
        ),
        (
            200u64,
            vec![
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Update {
                        pk: json!(1),
                        previous_pk: Some(json!(1)),
                        doc: json!({"id": 1, "slot": "A", "r": "R1", "v": "v1"}),
                        unchanged_toast_columns: vec![],
                        before: Some(json!({"id": 1, "slot": "A", "r": "R1", "v": "s1"})),
                    },
                    version: Some(201),
                }),
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!(2),
                        doc: json!({"id": 2, "slot": "A", "r": "R2", "v": "v2"}),
                    },
                    version: Some(202),
                }),
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Delete {
                        pk: json!(1),
                        before: Some(json!({"id": 1, "slot": "A", "r": "R1", "v": "v1"})),
                    },
                    version: Some(203),
                }),
            ],
        ),
    ];
    for num_shards in [1usize, 3] {
        let sink = Arc::new(ItemCrashTargetSink(Mutex::new(ItemCrashTargetState {
            num_shards,
            ..Default::default()
        })));
        run_item_attempt(sink.clone(), rules.clone(), 500, &txns)
            .await
            .expect("mysql routed run ok");
        let got = live_docs_sharded(&sink);
        assert_eq!(got.len(), 1, "num_shards={num_shards} got={got:?}");
        assert_eq!(got.values().next().unwrap()["id"], json!(2));
        assert_eq!(got.values().next().unwrap()["r"], json!("R2"));
    }
}

/// Review of 88de271 — direct tests for points 1..5:
/// 1. Three rows colliding on one id at commit (claimant updated LAST must win).
/// 2. `{a}{b}` composite id template must be tracked (no lost row on swap).
/// 3. Same row routing change must NOT call `routing_shard`; other row on
///    partitioned/uncertain shard must return an error naming index & id.
/// 4. Continuous events with no pause must still flush `committed_buf` once
///    `COALESCE_WINDOW` elapses.
/// 5. A copy row sitting behind a committed stream row must NOT hide the
///    commit position from the checkpoint.
#[tokio::test]
async fn review_88de271_point1_three_rows_collision_highest_order_wins() {
    let k1 = ("public".to_string(), "t1".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(k1.clone(), "idx".to_string())]),
        id_templates: IdTemplates::from_pairs([(
            k1,
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        )]),
        ..Default::default()
    });
    // Row 1 writes A (seq 1), Row 2 writes A (seq 2, held), Row 3 writes A (seq 3, held),
    // then Row 1 updates A AGAIN (seq 4, written immediately). Highest order is Row 1 (v4).
    let txns = vec![(
        100u64,
        vec![
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Insert {
                    pk: json!(1),
                    doc: json!({"id": 1, "slot": "A", "v": "r1_first"}),
                },
                version: Some(100),
            }),
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Insert {
                    pk: json!(2),
                    doc: json!({"id": 2, "slot": "A", "v": "r2"}),
                },
                version: Some(100),
            }),
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Insert {
                    pk: json!(3),
                    doc: json!({"id": 3, "slot": "A", "v": "r3"}),
                },
                version: Some(100),
            }),
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Update {
                    pk: json!(1),
                    previous_pk: Some(json!(1)),
                    doc: json!({"id": 1, "slot": "A", "v": "r1_last"}),
                    unchanged_toast_columns: vec![],
                    before: Some(json!({"id": 1, "slot": "A", "v": "r1_first"})),
                },
                version: Some(100),
            }),
        ],
    )];
    let sink = Arc::new(ItemCrashTargetSink::default());
    run_item_attempt(sink.clone(), rules, 500, &txns)
        .await
        .expect("collision run ok");
    let got = live_docs_sharded(&sink);
    assert_eq!(got.len(), 1, "got={got:?}");
    assert_eq!(
        got.values().next().unwrap()["v"],
        json!("r1_last"),
        "highest order write (claimant updated last) must win at commit: got={got:?}"
    );
}

#[tokio::test]
async fn review_88de271_point2_concat_template_is_tracked() {
    let k1 = ("public".to_string(), "t1".to_string());
    let tpl = IdTemplate::parse("{a}{b}", &["a".into(), "b".into()]).unwrap();
    assert!(
        !tpl.is_pk_bijective(),
        "{{a}}{{b}} must NOT be treated as bijective"
    );
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(k1.clone(), "idx".to_string())]),
        id_templates: IdTemplates::from_pairs([(k1, tpl)]),
        ..Default::default()
    });
    // ("a","bc") and ("ab","c") both render "abc".
    let txns = vec![
        (
            100u64,
            vec![
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!({"a": "a", "b": "bc"}),
                        doc: json!({"a": "a", "b": "bc", "v": "s1"}),
                    },
                    version: Some(100),
                }),
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Insert {
                        pk: json!({"a": "x", "b": "y"}),
                        doc: json!({"a": "x", "b": "y", "v": "s2"}),
                    },
                    version: Some(100),
                }),
            ],
        ),
        (
            200u64,
            vec![
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Update {
                        pk: json!({"a": "ab", "b": "c"}),
                        previous_pk: Some(json!({"a": "x", "b": "y"})),
                        doc: json!({"a": "ab", "b": "c", "v": "new_owner"}),
                        unchanged_toast_columns: vec![],
                        before: Some(json!({"a": "x", "b": "y", "v": "s2"})),
                    },
                    version: Some(200),
                }),
                ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "t1".into(),
                    kind: RowKind::Delete {
                        pk: json!({"a": "a", "b": "bc"}),
                        before: Some(json!({"a": "a", "b": "bc", "v": "s1"})),
                    },
                    version: Some(200),
                }),
            ],
        ),
    ];
    let sink = Arc::new(ItemCrashTargetSink::default());
    run_item_attempt(sink.clone(), rules, 1, &txns)
        .await
        .expect("concat run ok");
    let got = live_docs_sharded(&sink);
    assert_eq!(got.len(), 1, "new owner at abc must survive: got={got:?}");
    assert_eq!(got.values().next().unwrap()["v"], json!("new_owner"));
}

#[derive(Default)]
struct ShardCheckSink {
    calls: Mutex<Vec<(String, String, Option<String>)>>,
    fail_err: Option<String>,
    ckpt: Mutex<u64>,
}

#[async_trait]
impl Sink for ShardCheckSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn get_documents(
        &self,
        _: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        Ok(vec![None; ids.len()])
    }
    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        Ok(SinkAck::written(
            batch.last().and_then(|o| o.position.clone()),
        ))
    }
    async fn truncate_index(
        &self,
        _: &str,
        _: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        Ok(())
    }
    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        Ok(())
    }
    async fn routing_shard(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        self.calls.lock().unwrap().push((
            index.to_string(),
            id.to_string(),
            routing.map(str::to_string),
        ));
        if let Some(msg) = &self.fail_err {
            return Err(CoreError::halted(
                pg2osync_core::error::HaltReason::ShardLookupFailed {
                    index: index.to_string(),
                    id: id.to_string(),
                    reason: msg.clone(),
                },
            ));
        }
        Ok(Some(routing.unwrap_or(id).to_string()))
    }
    async fn write_checkpoint(&self, c: &Checkpoint) -> Result<(), CoreError> {
        *self.ckpt.lock().unwrap() = pos_num(&c.ordering);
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
    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }
    async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
        Err(CoreError::Sink("no".into()))
    }
    async fn list_rejects(
        &self,
        _: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        Err(CoreError::Sink("no".into()))
    }
    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Err(CoreError::Sink("no".into()))
    }
    async fn read_lease_guarded(
        &self,
        s: &StreamId,
    ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
        pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
    }
    async fn write_lease_if_unchanged(
        &self,
        l: &Lease,
        e: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
        pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
    }
    async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
        pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
    }
    fn set_write_guard(&self, _: pg2osync_core::sink::WriteGuard) {}
    fn set_index_claimer(&self, _: pg2osync_core::sink::IndexClaimer) {}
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

#[tokio::test]
async fn review_88de271_point3_same_row_never_asks_other_row_halts_on_uncertain() {
    let k1 = ("public".to_string(), "t1".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(k1.clone(), "idx".to_string())]),
        id_templates: IdTemplates::from_pairs([(
            k1.clone(),
            IdTemplate::parse("{slot}", &["id".into()]).unwrap(),
        )]),
        routings: pg2osync_engine::mapping::Routings::from_pairs([(
            k1,
            pg2osync_engine::mapping::RoutingColumn {
                column: "r".into(),
                key_column: false,
            },
        )]),
        ..Default::default()
    });
    let run_with = |sink: Arc<ShardCheckSink>, rules: Arc<RuleSet>, evs: Vec<ChangeEvent>| async move {
        let cfg = EngineConfig::default();
        let (tx, rx) = pg2osync_core::event_channel(32, usize::MAX);
        let (copy_tx, copy_rx) = pg2osync_core::event_channel(4, usize::MAX);
        drop(copy_tx);
        let (ack_tx, _) = watch::channel(None);
        let (load_done_tx, _) = watch::channel(0u64);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_rules_tx, rules_rx) = watch::channel(rules);
        let (_cfg_tx, settings) = cfg.settings_channel();
        let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
        let ctx = Arc::new(PipelineCtx {
            sink,
            rules: rules_rx,
            settings,
            cfg,
            ack_tx,
            load_done_tx,
            metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
            project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
            generation: None,
        });
        let stream = StreamId {
            source: SOURCE_POSTGRES.into(),
            stream: "slot".into(),
            publication: "pub".into(),
        };
        let handle = tokio::spawn(run(
            rx,
            copy_rx,
            ctx,
            stream,
            render.clone(),
            render,
            DurablePosition::default(),
            shutdown_rx,
        ));
        let at = Position::from_bytes(100u64.to_be_bytes());
        tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
            position: at.clone(),
        }))
        .await
        .unwrap();
        for ev in evs {
            if tx.send(ev).await.is_err() {
                break;
            }
        }
        let _ = tx
            .send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                position: Some(at),
                commit_ts_micros: 0,
            }))
            .await;
        drop(tx);
        handle.await.unwrap()
    };

    // 3a. Same row changing routing R1 -> R2 must make ZERO routing_shard calls.
    let sink_same = Arc::new(ShardCheckSink::default());
    let res = run_with(
        sink_same.clone(),
        rules.clone(),
        vec![
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Insert {
                    pk: json!(1),
                    doc: json!({"id": 1, "slot": "A", "r": "R1"}),
                },
                version: Some(100),
            }),
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Update {
                    pk: json!(1),
                    previous_pk: Some(json!(1)),
                    doc: json!({"id": 1, "slot": "A", "r": "R2"}),
                    unchanged_toast_columns: vec![],
                    before: Some(json!({"id": 1, "slot": "A", "r": "R1"})),
                },
                version: Some(100),
            }),
        ],
    )
    .await;
    res.expect("same row ok");
    assert!(
        sink_same.calls.lock().unwrap().is_empty(),
        "same row routing change must NOT call routing_shard: {:?}",
        *sink_same.calls.lock().unwrap()
    );

    // 3b. Another row leaving A@R1 while row 1 holds A@R2 on partitioned/uncertain shard halts.
    let sink_err = Arc::new(ShardCheckSink {
        fail_err: Some("routing_partition_size > 1".into()),
        ..Default::default()
    });
    let err = run_with(
        sink_err,
        rules,
        vec![
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Insert {
                    pk: json!(1),
                    doc: json!({"id": 1, "slot": "A", "r": "R2"}),
                },
                version: Some(100),
            }),
            ChangeEvent::Row(RowChange {
                schema: "public".into(),
                table: "t1".into(),
                kind: RowKind::Delete {
                    pk: json!(2),
                    before: Some(json!({"id": 2, "slot": "A", "r": "R1"})),
                },
                version: Some(100),
            }),
        ],
    )
    .await
    .expect_err("uncertain shard must halt");
    let msg = err.to_string();
    assert!(
        msg.contains("idx") && msg.contains("A"),
        "error must name index and id: {msg}"
    );
}

#[tokio::test(start_paused = true)]
async fn review_88de271_point4_deadline_checked_under_continuous_events() {
    let sink = Arc::new(ItemCrashTargetSink::default());
    let cfg = EngineConfig {
        batch_size: 500,
        batch_max_bytes: 10 * 1024 * 1024,
        ..EngineConfig::default()
    };
    let (tx, rx) = pg2osync_core::event_channel(64, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(4, usize::MAX);
    drop(copy_tx);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let key = ("public".to_string(), "items".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(key, "items".to_string())]),
        ..Default::default()
    });
    let (_rules_tx, rules_rx) = watch::channel(rules);
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules: rules_rx,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    let at1 = Position::from_bytes(100u64.to_be_bytes());
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: at1.clone(),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "items".into(),
        kind: RowKind::Insert {
            pk: json!(1),
            doc: json!({"id": 1}),
        },
        version: Some(100),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(at1),
        commit_ts_micros: 0,
    }))
    .await
    .unwrap();
    // Queue another open BEGIN + row so `try_next` always returns Some on every turn!
    let at2 = Position::from_bytes(200u64.to_be_bytes());
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Begin {
        position: at2,
    }))
    .await
    .unwrap();
    tokio::task::yield_now().await;
    // Advance past 10 ms COALESCE_WINDOW and keep feeding events without a pause.
    tokio::time::advance(std::time::Duration::from_millis(20)).await;
    tx.send(ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "items".into(),
        kind: RowKind::Insert {
            pk: json!(2),
            doc: json!({"id": 2}),
        },
        version: Some(200),
    }))
    .await
    .unwrap();
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    let got = live_docs_sharded(&sink);
    let _ = shutdown_tx.send(true);
    drop(tx);
    let _ = handle.await;
    assert_eq!(
        got.len(),
        1,
        "committed row 1 must flush on overdue deadline even while events keep arriving: got={got:?}"
    );
}

#[tokio::test]
async fn review_88de271_point5_copy_row_behind_commit_keeps_checkpoint() {
    let sink = Arc::new(ItemCrashTargetSink::default());
    let cfg = EngineConfig {
        batch_size: 500,
        batch_max_bytes: 10 * 1024 * 1024,
        ..EngineConfig::default()
    };
    let (tx, rx) = pg2osync_core::event_channel(32, usize::MAX);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(32, usize::MAX);
    let (ack_tx, _) = watch::channel(None);
    let (load_done_tx, _) = watch::channel(0u64);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let key = ("public".to_string(), "items".to_string());
    let rules = Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(key, "items".to_string())]),
        ..Default::default()
    });
    let (_rules_tx, rules_rx) = watch::channel(rules);
    let (_cfg_tx, settings) = cfg.settings_channel();
    let render: PositionRenderer = Arc::new(|p: &Position| format!("0/{:X}", pos_num(p)));
    let ctx = Arc::new(PipelineCtx {
        sink: sink.clone(),
        rules: rules_rx,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position: Some(Arc::new(|p: &Position| Some(pos_num(p)))),
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    let handle = tokio::spawn(run(
        rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    let at = Position::from_bytes(500u64.to_be_bytes());
    tx.send(ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "items".into(),
        kind: RowKind::Insert {
            pk: json!(1),
            doc: json!({"id": 1}),
        },
        version: Some(500),
    }))
    .await
    .unwrap();
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(at),
        commit_ts_micros: 0,
    }))
    .await
    .unwrap();
    copy_tx
        .send(ChangeEvent::Row(RowChange {
            schema: "public".into(),
            table: "items".into(),
            kind: RowKind::Insert {
                pk: json!(2),
                doc: json!({"id": 2}),
            },
            version: None,
        }))
        .await
        .unwrap();
    copy_tx.send(ChangeEvent::LoadMark(1)).await.unwrap();
    drop(copy_tx);
    drop(tx);
    handle.await.unwrap().expect("run ok");
    assert_eq!(
        sink.0.lock().unwrap().ckpt,
        500,
        "copy row behind commit must not hide checkpoint position 500"
    );
}
