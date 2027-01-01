//! From suspects to differences and their repairs, in the read order the
//! module above explains.

use super::{Kind, Place, judge, same_document};
use anyhow::Result;
use pg2osync_core::sink::{DocumentOp, LsnOp, StoredDocument};
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::Instant;

/// How often a document that keeps changing is looked at before it is left to
/// the next pass.
const ATTEMPTS: u32 = 3;
/// Ends a removal that hangs. Arriving late does no harm, unlike a repair: it
/// carries the version of the document it takes back and removes nothing newer.
const UNDO: Duration = Duration::from_secs(3600);

/// The upserts that rows render, by index and id.
pub(crate) type Rows = HashMap<(String, String), LsnOp>;

/// The source and the target, as far as settling needs them.
#[async_trait::async_trait]
pub(crate) trait Sides: Send {
    /// Return once everything committed by now has reached the target.
    async fn caught_up(&mut self) -> Result<()>;
    async fn rows(&mut self, places: &[Place]) -> Result<Rows>;
    async fn documents(&mut self, places: &[Place]) -> Result<Vec<Option<StoredDocument>>>;
    /// Write `ops`, sending nothing from `until` on. `false` when that came
    /// first.
    async fn write(&mut self, ops: Vec<LsnOp>, until: Instant) -> Result<bool>;
}

/// What a repair may do.
pub(crate) struct Repairs {
    /// How long after the confirming read a repair may still be sent: the
    /// target forgets a delete after `index.gc_deletes`, and a write arriving
    /// later than that brings the row back. `None` reports only.
    pub(crate) window: Option<Duration>,
    /// How many more may be written.
    pub(crate) left: u64,
    /// The version of a document that is not there.
    pub(crate) floor: u64,
    /// Whether a document that differs is written; one that is missing or has
    /// no row is dealt with either way.
    pub(crate) rewrite: bool,
}

#[derive(Debug, Default)]
pub(crate) struct Outcome {
    pub(crate) differences: Vec<(Place, Kind)>,
    /// Writes of a missing document that left it missing: the target still
    /// keeps the marker of a delete, and a later pass writes it.
    pub(crate) awaiting_delete_marker: u64,
    pub(crate) repaired: u64,
    /// Kept changing for as long as they were looked at.
    pub(crate) unsettled: u64,
    /// Found, but not written in time.
    pub(crate) expired: u64,
    /// Repairs that a newer write of the document has overtaken.
    pub(crate) superseded: u64,
    /// Written, and still not what was written when read back.
    pub(crate) never_equal: Vec<Place>,
}

/// What one look at both sides found for one place.
struct Seen {
    expected: Option<LsnOp>,
    stored: Option<StoredDocument>,
    home_holds: bool,
}

impl Seen {
    fn kind(&self, place: &Place) -> Option<Kind> {
        judge(
            place,
            self.expected.as_ref(),
            self.stored.as_ref(),
            self.home_holds,
        )
    }

    /// Whether neither the document nor what the row renders has moved.
    fn same_as(&self, other: &Self) -> bool {
        let stamp = |seen: &Self| seen.stored.as_ref().map(|d| (d.seq_no, d.primary_term));
        let rendered = |seen: &Self| match seen.expected.as_ref().map(|e| &e.op) {
            Some(DocumentOp::Upsert { doc, routing, .. }) => Some((doc.clone(), routing.clone())),
            _ => None,
        };
        stamp(self) == stamp(other)
            && self.home_holds == other.home_holds
            && rendered(self) == rendered(other)
    }

    fn repair(&self, place: &Place, kind: Kind, floor: u64) -> Option<LsnOp> {
        let version = Some(self.stored.as_ref().map_or(floor, |d| d.version));
        let op = match kind {
            Kind::Orphan => DocumentOp::Delete {
                index: place.index.clone(),
                id: place.id.clone(),
                routing: self.stored.as_ref().and_then(|d| d.routing.clone()),
                version,
                alias: None,
            },
            Kind::Missing | Kind::Different => {
                let mut op = self.expected.as_ref()?.op.clone();
                if let DocumentOp::Upsert { version: own, .. } = &mut op {
                    *own = version;
                }
                op
            }
        };
        Some(LsnOp { position: None, op })
    }
}

fn key(place: &Place) -> (String, String) {
    (place.index.clone(), place.id.clone())
}

/// Read the documents, then the rows.
async fn look(sides: &mut dyn Sides, places: &[Place]) -> Result<Vec<Seen>> {
    let stored = sides.documents(places).await?;
    let rows = sides.rows(places).await?;
    seen(sides, places, stored, rows).await
}

/// Put both reads together, looking where the rows put a document that was
/// found with another routing.
async fn seen(
    sides: &mut dyn Sides,
    places: &[Place],
    stored: Vec<Option<StoredDocument>>,
    rows: Rows,
) -> Result<Vec<Seen>> {
    let mut seen: Vec<Seen> = places
        .iter()
        .zip(stored)
        .map(|(place, stored)| Seen {
            expected: rows.get(&key(place)).cloned(),
            stored,
            home_holds: false,
        })
        .collect();
    let mut homes = Vec::new();
    let mut of = Vec::new();
    for (nth, (place, one)) in places.iter().zip(&seen).enumerate() {
        if let (Some(stored), Some(DocumentOp::Upsert { routing, .. })) =
            (&one.stored, one.expected.as_ref().map(|e| &e.op))
            && stored.routing != *routing
        {
            homes.push(Place {
                routing: routing.clone(),
                ..place.clone()
            });
            of.push(nth);
        }
    }
    if !homes.is_empty() {
        let at_home = sides.documents(&homes).await?;
        for ((home, nth), found) in homes.into_iter().zip(of).zip(at_home) {
            // on one shard the two lookups find one and the same document
            seen[nth].home_holds = found.is_some_and(|d| d.routing == home.routing);
        }
    }
    Ok(seen)
}

/// One repair on its way.
struct Write {
    place: Place,
    kind: Kind,
    op: LsnOp,
    /// The revision of the document the repair was made from.
    from: Option<(u64, u64)>,
}

fn version_of(op: &LsnOp) -> u64 {
    match &op.op {
        DocumentOp::Upsert { version, .. }
        | DocumentOp::Delete { version, .. }
        | DocumentOp::DeleteChildren { version, .. } => version.unwrap_or_default(),
    }
}

/// Send the repairs and look at what the target made of them.
async fn write(
    sides: &mut dyn Sides,
    writes: Vec<Write>,
    until: Instant,
    outcome: &mut Outcome,
) -> Result<()> {
    let count = writes.len() as u64;
    let ops = writes.iter().map(|w| w.op.clone()).collect();
    if Instant::now() >= until || !sides.write(ops, until).await? {
        outcome.expired += count;
        return Ok(());
    }
    // read where each was written, which is not where a document that moved to
    // another shard was found
    let places: Vec<Place> = writes
        .iter()
        .map(|w| match &w.op.op {
            DocumentOp::Upsert { routing, .. } => Place {
                routing: routing.clone(),
                ..w.place.clone()
            },
            _ => w.place.clone(),
        })
        .collect();
    let stored = sides.documents(&places).await?;
    // The documents this pass has just written, with what they hold now.
    let mut written = Vec::new();
    for (write, stored) in writes.into_iter().zip(stored) {
        let version = version_of(&write.op);
        match stored {
            // somebody newer was first, or came right after
            Some(document) if document.version > version => outcome.superseded += 1,
            // still the revision it was: the write did not change it, which
            // says nothing about what a write would make of it
            Some(document) if write.from == Some((document.seq_no, document.primary_term)) => {
                outcome.unsettled += 1
            }
            Some(document) if write.kind != Kind::Orphan => written.push((write, document)),
            None if write.kind == Kind::Missing => outcome.awaiting_delete_marker += 1,
            None if write.kind == Kind::Different => outcome.superseded += 1,
            _ => outcome.repaired += 1,
        }
    }
    if written.is_empty() {
        return Ok(());
    }
    // A write of a document is the one nothing can refuse once the row is gone
    // without a delete marker: a TRUNCATE leaves none where there was no
    // document, a marker expires, and a target that restarts may have dropped
    // it. The deadline is the first protection and this look the second: a row
    // removed before it is seen here, and one removed after it finds our
    // document and takes it along. The delete carries our own version, so it
    // can remove nothing newer.
    let places: Vec<Place> = written.iter().map(|(w, _)| w.place.clone()).collect();
    let rows = sides.rows(&places).await?;
    let mut undo = Vec::new();
    for (Write { place, op, .. }, document) in written {
        let DocumentOp::Upsert {
            index,
            id,
            routing,
            doc,
            pipeline,
            ..
        } = op.op
        else {
            continue;
        };
        if rows.contains_key(&key(&place)) {
            // what an ingest pipeline makes of it cannot be told from the row
            if pipeline.is_none() && !same_document(&doc, &document.source) {
                outcome.never_equal.push(place);
            } else {
                outcome.repaired += 1;
            }
        } else {
            undo.push(LsnOp {
                position: None,
                op: DocumentOp::Delete {
                    index,
                    id,
                    routing,
                    version: Some(document.version),
                    alias: None,
                },
            });
        }
    }
    if !undo.is_empty() {
        outcome.superseded += undo.len() as u64;
        sides.write(undo, Instant::now() + UNDO).await?;
    }
    Ok(())
}

/// The places that differ at a single look.
pub(crate) async fn suspects(sides: &mut dyn Sides, places: Vec<Place>) -> Result<Vec<Place>> {
    if places.is_empty() {
        return Ok(places);
    }
    let seen = look(sides, &places).await?;
    Ok(places
        .into_iter()
        .zip(seen)
        .filter(|(place, seen)| seen.kind(place).is_some())
        .map(|(place, _)| place)
        .collect())
}

/// Settle `pending`, repairing what is allowed to be repaired.
pub(crate) async fn settle(
    sides: &mut dyn Sides,
    mut pending: Vec<Place>,
    repairs: &mut Repairs,
) -> Result<Outcome> {
    let mut outcome = Outcome::default();
    for _ in 0..ATTEMPTS {
        if pending.is_empty() {
            return Ok(outcome);
        }
        sides.caught_up().await?;
        let first = look(sides, &pending).await?;
        let (places, first): (Vec<Place>, Vec<Seen>) = pending
            .into_iter()
            .zip(first)
            .filter(|(place, seen)| seen.kind(place).is_some())
            .unzip();
        pending = Vec::new();
        if places.is_empty() {
            return Ok(outcome);
        }
        sides.caught_up().await?;
        let stored = sides.documents(&places).await?;
        // taken before the row read: a row deleted after it has its delete
        // marker for at least the window that starts here
        let read_at = Instant::now();
        let rows = sides.rows(&places).await?;
        let second = seen(sides, &places, stored, rows).await?;

        let mut writes = Vec::new();
        for ((place, before), after) in places.into_iter().zip(first).zip(second) {
            if !before.same_as(&after) {
                pending.push(place);
                continue;
            }
            let Some(kind) = after.kind(&place) else {
                continue;
            };
            if repairs.window.is_some()
                && repairs.left > 0
                && (repairs.rewrite || kind != Kind::Different)
                && let Some(op) = after.repair(&place, kind, repairs.floor)
            {
                repairs.left -= 1;
                writes.push(Write {
                    place: place.clone(),
                    kind,
                    op,
                    from: after.stored.as_ref().map(|d| (d.seq_no, d.primary_term)),
                });
            }
            outcome.differences.push((place, kind));
        }
        if let Some(window) = repairs.window
            && !writes.is_empty()
        {
            write(sides, writes, read_at + window, &mut outcome).await?;
        }
    }
    outcome.unsettled = pending.len() as u64;
    Ok(outcome)
}
