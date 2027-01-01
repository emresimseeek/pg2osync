//! The two walks of a table and the sides they are settled between: rows to
//! documents, a key range at a time, finds what is missing or differs;
//! documents to rows, a page of the index at a time, finds what has no row.

use super::Place;
use super::settle::{Rows, Sides};
use super::source::{BUDGET, Rendered, TableReader};
use anyhow::{Context as _, Result};
use pg2osync_core::Position;
use pg2osync_core::sink::{DocumentOp, LsnOp, ScannedKey, Sink, StoredDocument};
use pg2osync_engine::api::{StreamNudge, wait_for_position};
use pg2osync_engine::metrics::SharedMetrics;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// What one chunk of a walk is settled between.
pub(crate) struct Chunk<'a> {
    pub(crate) reader: &'a mut TableReader,
    pub(crate) sink: Arc<dyn Sink>,
    pub(crate) acked: &'a watch::Receiver<Option<Position>>,
    pub(crate) nudge: Option<&'a StreamNudge>,
    pub(crate) max_lag: Duration,
    /// The column the places of this chunk are keyed by. `None` reads the
    /// whole range again, which is how a composite key is read.
    pub(crate) key_column: Option<String>,
    pub(crate) range: (Option<String>, Option<String>),
    /// Keeps the log from repeating itself while the pipeline is behind.
    pub(crate) paused: bool,
    pub(crate) metrics: SharedMetrics,
}

/// Every place a row's upserts put a document.
pub(crate) fn places_of(rows: &[Rendered]) -> Vec<Place> {
    rows.iter()
        .flat_map(|row| {
            row.upserts.iter().filter_map(|op| match &op.op {
                DocumentOp::Upsert {
                    index, id, routing, ..
                } => Some(Place {
                    index: index.clone(),
                    id: id.clone(),
                    routing: routing.clone(),
                    key: row.key.clone(),
                }),
                _ => None,
            })
        })
        .collect()
}

/// Every document of a page of the index, its key not yet told.
pub(crate) fn places_found(index: &str, page: &[ScannedKey]) -> Vec<Place> {
    page.iter()
        .map(|entry| Place {
            index: index.to_string(),
            id: entry.id.clone(),
            routing: entry.routing.clone(),
            key: String::new(),
        })
        .collect()
}

fn rows_at(rows: Vec<Rendered>, places: &[Place]) -> Rows {
    let wanted: BTreeSet<(&str, &str)> = places
        .iter()
        .map(|p| (p.index.as_str(), p.id.as_str()))
        .collect();
    let mut at = Rows::new();
    for op in rows.into_iter().flat_map(|row| row.upserts) {
        if let DocumentOp::Upsert { index, id, .. } = &op.op
            && wanted.contains(&(index.as_str(), id.as_str()))
        {
            at.insert((index.clone(), id.clone()), op);
        }
    }
    at
}

impl Chunk<'_> {
    /// Wait until the pipeline has confirmed what the source holds now, for as
    /// long as it takes: a pipeline further behind than `max_lag` pauses the
    /// pass.
    pub(crate) async fn wait_for_pipeline(&mut self) -> Result<()> {
        let position = self.reader.position().await?.to_position();
        while !wait_for_position(self.acked, self.nudge, &position, self.max_lag).await {
            if !self.paused {
                self.paused = true;
                self.metrics.update_verify(|status| status.paused = true);
                tracing::warn!(target: "pg2osync::verify",
                    "paused: the pipeline is more than {}s behind", self.max_lag.as_secs());
            }
        }
        if std::mem::take(&mut self.paused) {
            self.metrics.update_verify(|status| status.paused = false);
            tracing::info!(target: "pg2osync::verify", "resumed: the pipeline has caught up");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Sides for Chunk<'_> {
    async fn caught_up(&mut self) -> Result<()> {
        self.wait_for_pipeline().await
    }

    async fn rows(&mut self, places: &[Place]) -> Result<Rows> {
        let rows = match &self.key_column {
            Some(column) => {
                let keys: BTreeSet<&str> = places.iter().map(|p| p.key.as_str()).collect();
                let keys: Vec<String> = keys.into_iter().map(str::to_string).collect();
                self.reader.rows_of(column, &keys).await?
            }
            None => {
                // cut within the budget when it was walked; rows that grew
                // since end the pass here, and it cuts the range anew
                let (from, to) = &self.range;
                self.reader
                    .range(from.as_deref(), to.as_deref(), BUDGET)
                    .await?
                    .context("the rows of a range outgrew its budget")?
            }
        };
        Ok(rows_at(rows, places))
    }

    async fn documents(&mut self, places: &[Place]) -> Result<Vec<Option<StoredDocument>>> {
        let mut by_index: HashMap<&str, Vec<usize>> = HashMap::new();
        for (nth, place) in places.iter().enumerate() {
            by_index.entry(&place.index).or_default().push(nth);
        }
        let mut found = vec![None; places.len()];
        for (index, nths) in by_index {
            let ids: Vec<(String, Option<String>)> = nths
                .iter()
                .map(|&nth| (places[nth].id.clone(), places[nth].routing.clone()))
                .collect();
            let documents = self
                .sink
                .get_stored(index, &ids)
                .await
                .with_context(|| format!("cannot read documents of {index}"))?;
            for (nth, document) in nths.into_iter().zip(documents) {
                found[nth] = document;
            }
        }
        Ok(found)
    }

    async fn write(&mut self, ops: Vec<LsnOp>, until: Instant) -> Result<bool> {
        // Cut off at the deadline, retries and all: a repair that reaches the
        // target after it could bring back a deleted row.
        let Ok(ack) = tokio::time::timeout_at(until, self.sink.write_repairs(ops)).await else {
            return Ok(false);
        };
        for rejection in ack.context("cannot write repairs")?.rejected {
            tracing::error!(target: "pg2osync::verify",
                "the target refused the repair of {}/{}: {}",
                rejection.index, rejection.doc_id, rejection.reason);
        }
        Ok(true)
    }
}
