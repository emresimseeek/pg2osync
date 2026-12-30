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
use tokio::sync::{mpsc, watch};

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
        Ok(SinkAck::written(batch.last().unwrap().position.clone()))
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
    let (tx, rx) = mpsc::channel(1024);
    let (copy_tx, copy_rx) = mpsc::channel(1024);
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
#[ignore = "open: issue 309"]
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
#[ignore = "open: issue 310"]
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
