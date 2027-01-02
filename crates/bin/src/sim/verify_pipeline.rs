//! `verify` beside the whole simulated pipeline: the real stream passes a
//! transaction on only once it is visible, and repairs go through the real
//! sink, with its wire faults and its reading of refusals.
//!
//! The histories of `verify.rs` take each rule of a repair away; these say that
//! the rules hold against what the pipeline really does.

use super::target::ModelSink;
use super::{DRAIN, GC_DELETES, INDEX, Rng, Scenario, World, block_on, drive};
use crate::verify::Place;
use crate::verify::settle::{Repairs, Rows, Sides, settle, suspects};
use anyhow::Result;
use pg2osync_core::error::CoreError;
use pg2osync_core::sink::{DocumentOp, LsnOp, Sink, StoredDocument};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

struct Live {
    world: Arc<World>,
    sink: ModelSink,
    /// Repairs go the way the stream's writes go.
    ordinary_write: bool,
    /// The ids of the repairs sent, and whether each removes its document.
    written: Vec<(String, bool)>,
}

impl Live {
    /// The documents the rows are written as, by id.
    fn expected(&self) -> std::collections::BTreeMap<String, Value> {
        let pg = self.world.pg.lock().unwrap();
        pg.visible_rows()
            .iter()
            .map(|(id, row)| (pg.doc_id(*id, row), pg.row_doc(*id, row)))
            .collect()
    }

    fn place(id: String, doc: &Value) -> Place {
        Place {
            index: INDEX.into(),
            key: doc["id"].to_string(),
            id,
            routing: None,
        }
    }

    /// Whether the target holds everything committed, so that a repair that is
    /// not what its row holds has nothing left to set it right.
    fn drained(&self) -> bool {
        let pg = self.world.pg.lock().unwrap();
        pg.visible_rows() == pg.rows && pg.confirmed >= pg.log.last().map_or(0, |t| t.lsn + 8)
    }

    /// Judge what the pass that just ended wrote.
    fn check_repairs(&mut self) {
        let written = std::mem::take(&mut self.written);
        if !self.drained() {
            return;
        }
        let expected = self.expected();
        let target = self.world.target.lock().unwrap();
        let live = target.live();
        for (id, removes) in written {
            if target.revived.contains(&id) {
                continue;
            }
            self.world.count("verify: repair judged");
            // A write that was refused or came too late leaves a document
            // absent, which is no harm; a value the row does not hold is, and
            // so is a removal that left a row without its document.
            let harmed = match live.get(&id) {
                Some(document) => !expected
                    .get(&id)
                    .is_some_and(|row| super::same_row(row, document)),
                None => removes && expected.contains_key(&id),
            };
            if harmed {
                drop(target);
                self.world.violation(format!(
                    "repair of {id} left {:?}, the row is {:?}",
                    live.get(&id),
                    expected.get(&id)
                ));
                return;
            }
        }
    }

    fn damage(&self, rng: &mut Rng) {
        let mut target = self.world.target.lock().unwrap();
        for id in target.live().into_keys() {
            match rng.n(20) {
                0 => target.tamper(&id, None),
                1 => target.tamper(&id, Some(json!({"id": 1, "body": "by hand"}))),
                _ => {}
            }
        }
        if rng.percent(20) {
            target.tamper("999", Some(json!({"id": 999, "body": "by hand"})));
        }
    }

    async fn pass(&mut self) -> Result<u64> {
        let rows: Vec<Place> = self
            .expected()
            .into_iter()
            .map(|(id, doc)| Self::place(id, &doc))
            .collect();
        let mut pending = suspects(self, rows).await?;
        let documents: Vec<Place> = {
            let live = self.world.target.lock().unwrap().live();
            live.into_iter()
                .map(|(id, doc)| Self::place(id, &doc))
                .collect()
        };
        for place in suspects(self, documents).await? {
            if !pending.contains(&place) {
                pending.push(place);
            }
        }
        let mut repairs = Repairs {
            rewrite: true,
            window: Some(GC_DELETES / 2),
            left: u64::MAX,
            floor: 1,
        };
        let outcome = settle(self, pending, &mut repairs).await?;
        for (name, n) in [
            ("verify: differences", outcome.differences.len() as u64),
            ("verify: repaired", outcome.repaired),
            ("verify: overtaken", outcome.superseded),
            ("verify: awaiting marker", outcome.awaiting_delete_marker),
        ] {
            for _ in 0..n {
                self.world.count(name);
            }
        }
        self.check_repairs();
        Ok(outcome.differences.len() as u64)
    }
}

#[async_trait::async_trait]
impl Sides for Live {
    async fn caught_up(&mut self) -> Result<()> {
        let position = self
            .world
            .pg
            .lock()
            .unwrap()
            .log
            .last()
            .map_or(0, |t| t.lsn + 8);
        while self.world.pg.lock().unwrap().confirmed < position {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    async fn rows(&mut self, places: &[Place]) -> Result<Rows> {
        self.world.pause(20).await;
        let expected = self.expected();
        Ok(places
            .iter()
            .filter_map(|p| {
                let op = LsnOp {
                    position: None,
                    op: DocumentOp::Upsert {
                        index: p.index.clone(),
                        id: p.id.clone(),
                        routing: None,
                        doc: expected.get(&p.id)?.clone(),
                        version: None,
                        pipeline: None,
                        alias: None,
                    },
                };
                Some(((p.index.clone(), p.id.clone()), op))
            })
            .collect())
    }

    async fn documents(&mut self, places: &[Place]) -> Result<Vec<Option<StoredDocument>>> {
        let ids: Vec<(String, Option<String>)> =
            places.iter().map(|p| (p.id.clone(), None)).collect();
        Ok(self.sink.get_stored(INDEX, &ids).await?)
    }

    async fn write(&mut self, ops: Vec<LsnOp>, until: Instant) -> Result<bool> {
        self.world.pause(200).await;
        for op in &ops {
            match &op.op {
                DocumentOp::Upsert { id, .. } => self.written.push((id.clone(), false)),
                DocumentOp::Delete { id, .. } => self.written.push((id.clone(), true)),
                DocumentOp::DeleteChildren { .. } => {}
            }
        }
        let send = async {
            if self.ordinary_write {
                self.sink.write(ops).await
            } else {
                self.sink.write_repairs(ops).await
            }
        };
        match tokio::time::timeout_at(until, send).await {
            Ok(ack) => ack.map(|_| true).map_err(Into::into),
            Err(_) => Ok(false),
        }
    }
}

/// A target that is away stops a pass, which goes on later. Anything else is a
/// fault of the pass.
fn judge_failure(world: &World, error: &anyhow::Error) {
    match error.downcast_ref::<CoreError>() {
        Some(CoreError::SinkTransient(_)) => world.count("verify: pass stopped by the target"),
        _ => world.violation(format!("a pass failed: {error:#}")),
    }
}

fn scenario(seed: u64) -> Scenario {
    let mut rng = Rng::new(seed);
    let mut scenario = Scenario::draw(&mut rng);
    // what starts a new generation restarts a pass, which these leave out, and
    // a refused row halts the pipeline a pass waits for
    scenario.failovers = 0;
    scenario.reindex = false;
    scenario.target_rollback = false;
    scenario.poison = false;
    // a pass runs inside a pipeline, which has its slot by then
    scenario.fresh_slot = false;
    scenario.truncates = rng.percent(30);
    scenario.transactions = 10 + rng.n(20);
    scenario
}

fn run(
    seed: u64,
    ordinary_write: bool,
) -> (Vec<String>, std::collections::BTreeMap<&'static str, u64>) {
    block_on(async {
        let world = World::with(seed, Some(scenario(seed)));
        let sink = ModelSink::lease_free(world.clone());
        sink.stale_ceiling();
        let mut live = Live {
            world: world.clone(),
            sink,
            ordinary_write,
            written: Vec::new(),
        };
        let writing = Arc::new(AtomicBool::new(true));
        let beside = {
            let writing = writing.clone();
            tokio::spawn(async move {
                let mut rng = Rng::new(seed ^ 0x5eed);
                while writing.load(Ordering::Relaxed) {
                    live.world.pause(2_000).await;
                    if rng.percent(40) {
                        live.damage(&mut rng);
                    }
                    if let Err(e) = live.pass().await {
                        judge_failure(&live.world, &e);
                    }
                }
                live
            })
        };
        drive(&world).await;
        writing.store(false, Ordering::Relaxed);
        match tokio::time::timeout(DRAIN, beside).await {
            Ok(Ok(mut live)) => {
                // past the markers of what was deleted by hand
                tokio::time::sleep(GC_DELETES * 2).await;
                let mut left = u64::MAX;
                for _ in 0..3 {
                    match live.pass().await {
                        Ok(n) => left = n,
                        Err(e) => judge_failure(&world, &e),
                    }
                    if left == 0 {
                        break;
                    }
                }
                if left != 0 {
                    world.violation(format!("{left} differences are left after three passes"));
                }
                world.check_index();
            }
            _ => world.violation("the passes did not end".into()),
        }
        let violations = world.violations.lock().unwrap().clone();
        let counters = world.counters.lock().unwrap().clone();
        (violations, counters)
    })
}

const SEEDS: u64 = 300;

#[test]
fn passes_beside_the_pipeline_leave_the_index_as_the_rows() {
    let mut total = std::collections::BTreeMap::new();
    let mut failed = Vec::new();
    for seed in super::seeds(SEEDS) {
        let (violations, counters) = run(seed, false);
        for (name, n) in counters {
            *total.entry(name).or_insert(0) += n;
        }
        if !violations.is_empty() {
            failed.push((seed, violations));
            if failed.len() >= 5 {
                break;
            }
        }
    }
    for (name, n) in &total {
        println!("{n:>10} {name}");
    }
    assert!(failed.is_empty(), "{failed:#?}");
    for wanted in [
        "verify: repaired",
        "verify: repair judged",
        "verify: overtaken",
    ] {
        assert!(total.get(wanted).copied().unwrap_or(0) > 0, "no {wanted}");
    }
}

/// A delete marker above the ceiling refuses a floor write. The ordinary write
/// takes that for a source restored from a backup and fails.
#[test]
fn a_repair_sent_as_an_ordinary_write_would_stop_the_pass() {
    let failed = (1..=SEEDS).any(|seed| {
        run(seed, true)
            .0
            .iter()
            .any(|violation| violation.starts_with("a pass failed"))
    });
    assert!(failed, "no history had a repair refused above the ceiling");
}

/// The one limit of versions that are commit positions: two writes of one
/// document in one transaction cannot be told apart, so a late delivery of the
/// earlier one leaves an old value, or no document at all. A pass repairs both.
#[test]
fn passes_repair_what_a_late_write_of_the_same_transaction_left() {
    let quiet = Scenario {
        wire_faults: 0,
        stream_breaks: 0,
        transactions: 12,
        truncates: false,
        poison: false,
        processes: 1,
        pauses: 0,
        failovers: 0,
        slow_commits: 0,
        fresh_slot: false,
        silences: 0,
        ddl: false,
        resnapshot: false,
        reindex: false,
        target_rollback: false,
        derived_id: false,
        ..scenario(1)
    };
    block_on(async {
        let world = World::with(1, Some(quiet));
        let sink = ModelSink::lease_free(world.clone());
        sink.stale_ceiling();
        let mut live = Live {
            world: world.clone(),
            sink,
            ordinary_write: false,
            written: Vec::new(),
        };
        drive(&world).await;
        let ids: Vec<String> = live.expected().into_keys().take(2).collect();
        let [older, gone] = ids.as_slice() else {
            panic!("two rows: {ids:?}");
        };
        {
            let mut target = world.target.lock().unwrap();
            target.repeat(older, Some(json!({"id": 0, "slot": 0, "body": "b0"})));
            target.repeat(gone, None);
        }
        world.check_index();
        assert_eq!(world.violations.lock().unwrap().len(), 2);
        world.violations.lock().unwrap().clear();

        // the delete left a marker, which a pass waits out
        tokio::time::sleep(GC_DELETES * 2).await;
        for _ in 0..3 {
            live.pass().await.expect("a pass");
        }
        world.check_index();
        let violations = world.violations.lock().unwrap().clone();
        assert!(violations.is_empty(), "{violations:#?}");
    });
}
