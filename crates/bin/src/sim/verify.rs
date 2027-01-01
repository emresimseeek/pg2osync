//! Generated histories for `verify`: rows change, the stream delivers late and
//! replays after a crash, time passes beyond `index.gc_deletes`, documents are
//! damaged by hand, and passes run through all of it.
//!
//! A repair that the target accepts, with no delivery of that document still to
//! come, has to leave what the row holds; and once the stream is drained, a
//! document may differ from its row only if it was damaged by hand and nothing
//! has written it since. The first is checked when the repair lands, because a
//! later pass would tidy up after it. Each of the rules a repair rests on is
//! taken away in turn, and the histories have to notice.

use super::target::Target;
use super::{GC_DELETES, Rng, block_on};
use crate::verify::Place;
use crate::verify::settle::{Repairs, Rows, Sides, settle, suspects};
use anyhow::Result;
use pg2osync_core::sink::{DocumentOp, LsnOp, StoredDocument};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::Instant;

const INDEX: &str = "i";
/// Rows use all but the last id, which only a hand can write.
const IDS: u64 = 6;

/// The rule a history runs without.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Without {
    Nothing,
    /// A repair is versioned by the end of the log, as the load versions.
    VersionOfTheDocument,
    Deadline,
    /// The stream writes a commit that the table does not show yet.
    VisibleBeforeWritten,
    /// A floor write is not checked against the row once it is written.
    SecondLook,
}

#[derive(Clone, Copy)]
struct Faults {
    damage: bool,
    replay: bool,
    truncate: bool,
    /// The target restarts and drops its delete markers.
    restart: bool,
    /// pg2osync dies between a repair and the look after it, which leaves the
    /// deadline as the only protection. Not together with `restart` or
    /// `truncate`: nothing but the next pass helps against either then.
    crash: bool,
}

/// Everything at once that a repair can be protected from.
const ALL: Faults = Faults {
    damage: true,
    replay: true,
    truncate: true,
    restart: true,
    crash: false,
};
const CRASHES: Faults = Faults {
    truncate: false,
    restart: false,
    crash: true,
    ..ALL
};

struct Txn {
    lsn: u64,
    changes: Vec<(String, Option<Value>)>,
    /// The table was emptied instead: documents that exist at delivery go, and
    /// no other keeps a delete marker.
    truncate: bool,
    visible: bool,
}

struct Model {
    rng: Rng,
    without: Without,
    faults: Faults,
    /// What a read of the table sees.
    rows: BTreeMap<String, Value>,
    log: Vec<Txn>,
    /// The next commit the stream delivers.
    next: usize,
    /// The checkpoint, which a replay does not move back.
    confirmed: u64,
    value: u64,
    target: Target,
    damaged: BTreeSet<String>,
    refused: u64,
    written: BTreeSet<String>,
    /// The row reads of the last look, which a history without the second look
    /// gets again after a write.
    looked: Option<Rows>,
    wrote: bool,
    /// Repairs that left an older value or a deleted row.
    harmed: Vec<String>,
}

impl Model {
    fn new(seed: u64, without: Without, faults: Faults) -> Self {
        let mut model = Self {
            rng: Rng::new(seed),
            without,
            faults,
            rows: BTreeMap::new(),
            log: Vec::new(),
            next: 0,
            confirmed: 0,
            value: 0,
            target: Target::default(),
            damaged: BTreeSet::new(),
            refused: 0,
            written: BTreeSet::new(),
            looked: None,
            wrote: false,
            harmed: Vec::new(),
        };
        for _ in 0..4 {
            model.commit();
            model.reveal();
            model.deliver();
        }
        model
    }

    /// Commits are whole log records apart, further than the single steps a
    /// write by hand takes a version.
    fn head(&self) -> u64 {
        1_000 + 100 * self.log.len() as u64
    }

    fn truncate(&mut self) {
        // it takes the table's lock, so it waits for every commit before it
        if self.log.iter().any(|t| !t.visible) {
            return;
        }
        self.log.push(Txn {
            lsn: self.head() + 1,
            changes: Vec::new(),
            truncate: true,
            visible: false,
        });
    }

    fn commit(&mut self) {
        if self.log.iter().any(|t| t.truncate && !t.visible) {
            return;
        }
        let mut changes: Vec<(String, Option<Value>)> = Vec::new();
        for _ in 0..1 + self.rng.n(2) {
            let id = (1 + self.rng.n(IDS - 1)).to_string();
            // a row of a commit that nobody sees yet is still locked by it
            let locked = self
                .log
                .iter()
                .any(|t| !t.visible && t.changes.iter().any(|(other, _)| *other == id));
            if locked || changes.iter().any(|(other, _)| *other == id) {
                continue;
            }
            let exists = self.rows.contains_key(&id);
            let row = if exists && self.rng.percent(45) {
                None
            } else {
                self.value += 1;
                Some(json!({"id": id, "v": self.value}))
            };
            if row.is_some() || exists {
                changes.push((id, row));
            }
        }
        if !changes.is_empty() {
            let lsn = self.head() + 1;
            self.log.push(Txn {
                lsn,
                changes,
                truncate: false,
                visible: false,
            });
        }
    }

    fn reveal(&mut self) {
        let hidden: Vec<usize> = (0..self.log.len())
            .filter(|&i| !self.log[i].visible)
            .collect();
        if hidden.is_empty() {
            return;
        }
        let one = hidden[self.rng.n(hidden.len() as u64) as usize];
        self.log[one].visible = true;
        if self.log[one].truncate {
            self.rows.clear();
        }
        for (id, row) in self.log[one].changes.clone() {
            match row {
                Some(row) => self.rows.insert(id, row),
                None => self.rows.remove(&id),
            };
        }
    }

    /// Whether the target took the write.
    fn write_target(&mut self, id: &str, version: u64, source: Option<Value>) -> bool {
        let action = if source.is_some() { "index" } else { "delete" };
        let item = self.target.apply(action, id, version, source);
        if item[action]["status"] == 409 {
            self.refused += 1;
            return false;
        }
        self.damaged.remove(id);
        true
    }

    fn repair(&mut self, id: &str, version: u64, source: Option<Value>) {
        if self.write_target(id, version, source) {
            self.written.insert(id.to_string());
        }
    }

    /// Whether the repairs of the settle that just ended left what the rows
    /// hold, wherever no delivery is still to come.
    fn check_repairs(&mut self) {
        for id in std::mem::take(&mut self.written) {
            self.check_repair(&id);
        }
    }

    fn check_repair(&mut self, id: &str) {
        if self.damaged.contains(id) {
            return;
        }
        let source = self.target.stored(id).map(|d| d.source);
        let to_come = self.log[self.next..]
            .iter()
            .any(|t| t.truncate || t.changes.iter().any(|(other, _)| other == id));
        let row = self.rows.get(id);
        if !to_come && source.as_ref() != row {
            self.harmed
                .push(format!("{id}: repaired to {source:?}, the row is {row:?}"));
        }
    }

    fn deliver(&mut self) {
        let Some(txn) = self.log.get(self.next) else {
            return;
        };
        if !txn.visible && self.without != Without::VisibleBeforeWritten {
            return;
        }
        let (lsn, changes, truncate) = (txn.lsn, txn.changes.clone(), txn.truncate);
        if truncate {
            let held: Vec<String> = self.target.live().into_keys().collect();
            self.target.truncate(lsn);
            for id in held {
                if self.target.stored(&id).is_none() {
                    self.damaged.remove(&id);
                }
            }
        }
        for (id, row) in changes {
            self.write_target(&id, lsn, row);
        }
        self.next += 1;
        self.confirmed = self.confirmed.max(lsn);
    }

    fn damage(&mut self) {
        let id = (1 + self.rng.n(IDS)).to_string();
        let source = if self.rng.percent(40) {
            None
        } else {
            Some(json!({"id": id, "v": "by hand"}))
        };
        self.damaged.insert(id.clone());
        self.target.tamper(&id, source);
    }

    /// Documents lost so long ago that no delete marker is left of them. Only
    /// between passes: a marker outlives the deadline of a pass under way.
    fn lose_documents(&mut self) {
        for id in 1..=IDS {
            let id = id.to_string();
            if self.faults.damage && self.rng.percent(15) && self.target.stored(&id).is_some() {
                self.damaged.insert(id.clone());
                self.target.forget(&id);
            }
        }
    }

    /// Whatever happens in the world between two steps of a pass.
    async fn meanwhile(&mut self) {
        for _ in 0..self.rng.n(4) {
            match self.rng.n(100) {
                0..2 if self.faults.truncate => self.truncate(),
                0..22 => self.commit(),
                22..44 => self.reveal(),
                44..82 => self.deliver(),
                82..88 => {
                    // mostly moments, now and then past the delete markers
                    let seconds = if self.rng.percent(30) {
                        GC_DELETES.as_secs() * 2
                    } else {
                        1 + self.rng.n(10)
                    };
                    tokio::time::advance(Duration::from_secs(seconds)).await;
                }
                88..91 if self.faults.replay => {
                    // from the slot, which lags the checkpoint by a little
                    let back = self.rng.n(8) as usize;
                    self.next = self.next.saturating_sub(back);
                }
                91..100 if self.faults.damage => self.damage(),
                _ => {}
            }
        }
    }

    /// Remove the row and deliver that.
    fn deliver_a_delete(&mut self, id: &str) {
        while self.log.iter().any(|t| !t.visible) {
            self.reveal();
        }
        if self.rows.contains_key(id) {
            self.log.push(Txn {
                lsn: self.head() + 1,
                changes: vec![(id.to_string(), None)],
                truncate: false,
                visible: false,
            });
            self.reveal();
        }
        while self.next < self.log.len() {
            self.deliver();
        }
    }

    fn upsert(id: &str, doc: &Value) -> LsnOp {
        LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: INDEX.into(),
                id: id.into(),
                routing: None,
                doc: doc.clone(),
                version: None,
                pipeline: None,
                alias: None,
            },
        }
    }

    fn place(id: &str) -> Place {
        Place {
            index: INDEX.into(),
            id: id.into(),
            routing: None,
            key: id.into(),
        }
    }

    /// What differs once everything committed has been delivered.
    fn wrong(&mut self) -> Vec<String> {
        while self.log.iter().any(|t| !t.visible) {
            self.reveal();
        }
        while self.next < self.log.len() {
            self.deliver();
        }
        (1..=IDS)
            .map(|id| id.to_string())
            .filter(|id| !self.damaged.contains(id))
            .filter_map(|id| {
                let document = self.target.stored(&id).map(|d| d.source);
                let row = self.rows.get(&id);
                (document.as_ref() != row)
                    .then(|| format!("{id}: the document is {document:?}, the row {row:?}"))
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl Sides for Model {
    async fn caught_up(&mut self) -> Result<()> {
        let now = self.log.last().map_or(0, |t| t.lsn);
        while self.confirmed < now {
            self.meanwhile().await;
            self.reveal();
            self.deliver();
        }
        Ok(())
    }

    async fn rows(&mut self, places: &[Place]) -> Result<Rows> {
        self.meanwhile().await;
        if self.without == Without::SecondLook
            && std::mem::take(&mut self.wrote)
            && let Some(rows) = self.looked.clone()
        {
            return Ok(rows);
        }
        let rows: Rows = places
            .iter()
            .filter_map(|p| {
                let row = self.rows.get(&p.key)?;
                Some(((p.index.clone(), p.id.clone()), Self::upsert(&p.key, row)))
            })
            .collect();
        self.looked = Some(rows.clone());
        Ok(rows)
    }

    async fn documents(&mut self, places: &[Place]) -> Result<Vec<Option<StoredDocument>>> {
        self.meanwhile().await;
        if self.faults.crash && std::mem::take(&mut self.wrote) && self.rng.percent(50) {
            anyhow::bail!("pg2osync died");
        }
        Ok(places.iter().map(|p| self.target.stored(&p.id)).collect())
    }

    async fn write(&mut self, ops: Vec<LsnOp>, until: Instant) -> Result<bool> {
        // a send can stall for long after it was decided on
        for _ in 0..1 + self.rng.n(6) {
            self.meanwhile().await;
        }
        // and it may stall past the delete marker of a row removed meanwhile,
        // which is what the deadline is for
        if self.rng.percent(25)
            && let Some(id) = ops.first().and_then(|op| match &op.op {
                DocumentOp::Upsert { id, .. } => Some(id.clone()),
                _ => None,
            })
        {
            self.deliver_a_delete(&id);
            tokio::time::advance(GC_DELETES * 2).await;
        }
        // a target that restarts may have dropped a marker at once, well
        // within the deadline
        if self.faults.restart
            && self.rng.percent(15)
            && let Some(id) = ops.first().and_then(|op| match &op.op {
                DocumentOp::Upsert { id, .. } => Some(id.clone()),
                _ => None,
            })
        {
            self.deliver_a_delete(&id);
            if self.target.stored(&id).is_none() {
                self.target.forget(&id);
            }
        }
        // or the table is emptied, which leaves no marker where there was no
        // document, so only the second look can take a floor write back
        let floor = ops.iter().any(|op| match &op.op {
            DocumentOp::Upsert { id, .. } => self.target.stored(id).is_none(),
            _ => false,
        });
        if floor && self.faults.truncate && self.rng.percent(50) {
            while self.log.iter().any(|t| !t.visible) {
                self.reveal();
            }
            self.truncate();
            self.reveal();
            while self.next < self.log.len() {
                self.deliver();
            }
        }
        if Instant::now() >= until {
            return Ok(false);
        }
        for op in ops {
            let (id, version, source) = match op.op {
                DocumentOp::Upsert {
                    id, version, doc, ..
                } => (id, version, Some(doc)),
                DocumentOp::Delete { id, version, .. } => (id, version, None),
                DocumentOp::DeleteChildren { .. } => continue,
            };
            let version = match self.without {
                Without::VersionOfTheDocument => self.head(),
                _ => version.expect("a repair carries a version"),
            };
            self.repair(&id, version, source);
            self.wrote = true;
        }
        Ok(true)
    }
}

#[derive(Default)]
struct Totals {
    wrong: Vec<(u64, Vec<String>)>,
    differences: u64,
    repaired: u64,
    refused: u64,
    expired: u64,
}

async fn pass(model: &mut Model, totals: &mut Totals) -> Result<()> {
    model.wrote = false;
    let rows: Vec<Place> = model.rows.keys().map(|id| Model::place(id)).collect();
    let mut pending = suspects(model, rows).await?;
    let documents: Vec<Place> = (1..=IDS)
        .map(|id| id.to_string())
        .filter(|id| model.target.stored(id).is_some())
        .map(|id| Model::place(&id))
        .collect();
    for place in suspects(model, documents).await? {
        if !pending.contains(&place) {
            pending.push(place);
        }
    }
    let window = match model.without {
        Without::Deadline => Duration::from_secs(u32::MAX.into()),
        _ => GC_DELETES / 2,
    };
    let mut repairs = Repairs {
        rewrite: true,
        window: Some(window),
        left: u64::MAX,
        floor: 1,
    };
    let settled = settle(model, pending, &mut repairs).await;
    model.check_repairs();
    let outcome = match settled {
        Err(_) if model.faults.crash => return Ok(()),
        settled => settled?,
    };
    totals.differences += outcome.differences.len() as u64;
    totals.repaired += outcome.repaired;
    totals.expired += outcome.expired;
    Ok(())
}

fn histories(seeds: u64, without: Without, faults: Faults) -> Totals {
    let mut totals = Totals::default();
    for seed in 1..=seeds {
        block_on(async {
            let mut model = Model::new(seed, without, faults);
            for _ in 0..12 {
                model.meanwhile().await;
                model.lose_documents();
                pass(&mut model, &mut totals).await.expect("a pass");
            }
            let mut wrong = model.wrong();
            wrong.append(&mut model.harmed);
            totals.refused += model.refused;
            if !wrong.is_empty() {
                totals.wrong.push((seed, wrong));
            }
        });
    }
    totals
}

const SEEDS: u64 = 2_000;

#[test]
fn a_repair_never_leaves_an_older_value_or_a_deleted_row() {
    let totals = histories(SEEDS, Without::Nothing, ALL);
    assert!(
        totals.wrong.is_empty(),
        "{:#?}",
        &totals.wrong[..totals.wrong.len().min(3)]
    );
    // the histories are worth nothing if no repair ever raced a change
    assert!(totals.repaired > 1_000, "repaired {}", totals.repaired);
    assert!(totals.refused > 100, "refused {}", totals.refused);
    assert!(totals.expired > 100, "expired {}", totals.expired);
    let totals = histories(SEEDS, Without::Nothing, CRASHES);
    assert!(
        totals.wrong.is_empty(),
        "with crashes: {:#?}",
        &totals.wrong[..totals.wrong.len().min(3)]
    );
}

#[test]
fn a_change_on_its_way_is_not_a_difference() {
    let totals = histories(
        SEEDS,
        Without::Nothing,
        Faults {
            damage: false,
            replay: false,
            restart: false,
            ..ALL
        },
    );
    assert_eq!(totals.differences, 0);
}

#[test]
fn the_histories_notice_each_rule_that_is_taken_away() {
    for (rule, without, faults) in [
        ("the document's version", Without::VersionOfTheDocument, ALL),
        ("the deadline", Without::Deadline, CRASHES),
        ("visible before written", Without::VisibleBeforeWritten, ALL),
        ("the second look", Without::SecondLook, ALL),
    ] {
        let totals = histories(SEEDS, without, faults);
        println!(
            "without {rule}: {} of {SEEDS} histories went wrong",
            totals.wrong.len()
        );
        // many of them, so that a change to the histories cannot quietly stop
        // exercising the rule
        assert!(
            totals.wrong.len() as u64 > SEEDS / 20,
            "hardly anything noticed without {rule}"
        );
    }
}
