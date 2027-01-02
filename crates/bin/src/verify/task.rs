//! The task that goes over the tables again and again, keeps within its limits
//! and remembers in the target how far it got.

use super::settle::{Outcome, Repairs, Sides, settle, suspects};
use super::source::{BUDGET, Rendered, TableReader};
use super::walk::{Chunk, places_found, places_of};
use super::{Kind, Place};
use crate::config::{AppConfig, TableSync, parse_duration};
use crate::keys::{Identity, KeyLookup};
use crate::lease::LeaseHandle;
use anyhow::{Context as _, Result, bail};
use pg2osync_core::Position;
use pg2osync_core::checkpoint::StreamId;
use pg2osync_core::error::CoreError;
use pg2osync_core::sink::Sink;
use pg2osync_core::stream_state::StreamState;
use pg2osync_engine::api::StreamNudge;
use pg2osync_engine::mapping::{IdTemplate, IndexTarget};
use pg2osync_engine::metrics::{SharedMetrics, SourceState, VerifyCounts};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// Documents of one page of the second walk.
const PAGE: usize = 1000;
/// Rows of a table's first range, before anything is known of their size.
const FIRST_RANGE: u64 = 100;
/// Documents without a row settled at a time: their size is not known before
/// they are read.
const SETTLE_GROUP: usize = 20;
/// Repairs of a table that may stay unequal to what was written before no
/// more of them are written: the budget is for those that help.
const NEVER_EQUAL: u64 = 5;
/// Differences named in the log in one pass; the rest are counted.
const LOGGED: u64 = 100;
/// Before another try after an error.
const RETRY: Duration = Duration::from_secs(30);
/// Between two looks at whether the pipeline streams and a pass is due.
const LOOK: Duration = Duration::from_secs(2);
const WARN_EVERY: Duration = Duration::from_secs(3600);

/// What the task reaches into the running pipeline for.
pub(crate) struct Verifier {
    pub(crate) config: Box<dyn Fn() -> Arc<AppConfig> + Send + Sync>,
    pub(crate) source_url: Arc<str>,
    pub(crate) sink: Arc<dyn Sink>,
    pub(crate) lease: Option<LeaseHandle>,
    /// What the pipeline has confirmed.
    pub(crate) acked: watch::Receiver<Option<Position>>,
    pub(crate) nudge: Option<StreamNudge>,
    pub(crate) stream_id: StreamId,
    pub(crate) shared_state: Arc<tokio::sync::Mutex<StreamState>>,
    pub(crate) metrics: SharedMetrics,
}

/// What one settled chunk adds to the counts of its table.
fn counted(outcome: &Outcome) -> VerifyCounts {
    let mut counts = VerifyCounts {
        repaired: outcome.repaired,
        awaiting_delete_marker: outcome.awaiting_delete_marker,
        unsettled: outcome.unsettled,
        expired: outcome.expired,
        superseded: outcome.superseded,
        never_equal: outcome.never_equal.len() as u64,
        ..VerifyCounts::default()
    };
    for (_, kind) in &outcome.differences {
        match kind {
            Kind::Missing => counts.missing += 1,
            Kind::Different => counts.different += 1,
            Kind::Orphan => counts.orphan += 1,
        }
    }
    counts
}

/// How far the pass under way got, as stored after every settled chunk. A
/// restart repeats at most that one chunk.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Progress {
    config: String,
    generation: u64,
    started: u64,
    /// A pass has started and not ended.
    active: bool,
    pub(crate) completed: Option<u64>,
    finished_tables: Vec<String>,
    /// The table under way, and where in it.
    table: Option<String>,
    rows_walked: bool,
    /// The key the next range starts at.
    from: Option<String>,
    /// The index and the key the second walk has got to.
    index: Option<String>,
    after: Option<Value>,
    repairs_left: u64,
    logged: u64,
    /// Of the table under way.
    never_equal: u64,
    /// Rows of the table under way that the walk has passed.
    walked: u64,
    /// `walked` when the last differing document was written that a table's
    /// limit allowed, if the limit was reached.
    stopped_at: Option<u64>,
    /// By section, the rows a pass walks before it writes differing documents
    /// again: where the pass before it stopped writing them. Documents that
    /// never take a write would otherwise use up the limit in every pass, and
    /// those behind them would never be reached.
    hold: BTreeMap<String, u64>,
    /// What this pass leaves out, by section, and why.
    pub(crate) not_compared: BTreeMap<String, String>,
    pub(crate) counts: BTreeMap<String, VerifyCounts>,
}

/// The one field of the stored document. Text, because a key in it is a number
/// for one table and text for the next, and the target would map its field by
/// whichever came first.
const STORED: &str = "verify_pass";

impl Progress {
    fn to_doc(&self) -> Result<Value> {
        Ok(serde_json::json!({ STORED: serde_json::to_string(self)? }))
    }

    fn from_doc(doc: &Value) -> Result<Self> {
        let text = doc[STORED]
            .as_str()
            .context("the stored progress has no text")?;
        Ok(serde_json::from_str(text)?)
    }
}

/// What a pass is bound to: a changed rule changes what a row is written as.
fn config_hash(cfg: &AppConfig) -> String {
    // only compared with what the same process stored: an upgrade that hashed
    // otherwise would start one pass over, which costs nothing else
    let mut hasher = DefaultHasher::new();
    format!("{:?}{:?}", cfg.sync, cfg.verify).hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn duration(text: &str) -> Result<Duration> {
    parse_duration(text).with_context(|| format!("not a duration: {text:?}"))
}

/// Why the documents of a section cannot be walked against its rows, `None`
/// when they can. A document is deleted only after a lookup of its row that
/// would have found it, so whatever leaves that open is left out.
fn second_walk_refusal(
    cfg: &AppConfig,
    key: &str,
    table: &TableSync,
    key_column: Option<&str>,
    lookup: &KeyLookup,
    template: Option<&IdTemplate>,
) -> Option<String> {
    let Some(column) = key_column else {
        return Some("a composite key: a document does not tell its parts apart".into());
    };
    if let KeyLookup::Unsafe(name) = lookup {
        return Some(format!(
            "its key is of type {name}, which a document cannot be proven to find its row by"
        ));
    }
    if template.is_some_and(|t| !t.columns().contains(&column)) {
        return Some(format!(
            "its id does not hold the key column {column}, so no document says which row it is of"
        ));
    }
    if table.fan_out.is_some() {
        return Some("fan_out: one row holds many documents".into());
    }
    let index = table.index_name(key);
    if cfg.shared_indexes().contains(&index) && !cfg.is_join_index(&index) {
        return Some("its index is fed by more than one table".into());
    }
    None
}

impl Verifier {
    /// Run passes until the task is dropped.
    pub(crate) async fn run(self) {
        let mut warned: Option<Instant> = None;
        let started = now();
        loop {
            match self.turn(started, &mut warned).await {
                Ok(()) => tokio::time::sleep(LOOK).await,
                Err(e) => {
                    tracing::warn!(target: "pg2osync::verify",
                        "the pass stopped, it goes on from where it got: {e:#}");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }

    /// Run the pass that is due, if one is.
    async fn turn(&self, running_since: u64, warned: &mut Option<Instant>) -> Result<()> {
        if let Some(lease) = &self.lease
            && let Err(why) = lease.wait_held_or_lost().await
        {
            bail!("no lease: {why}");
        }
        if self.metrics.state() != SourceState::Streaming {
            return Ok(());
        }
        let cfg = (self.config)();
        // the pipeline's own guarded sink: it refuses while the lease is not held
        let sink = self.sink.clone();
        // the stream's own state key, which is made safe to be an id
        let key = format!(
            "verify-{}",
            pg2osync_core::stream_state::stream_state_key(&self.stream_id)
        );
        let stored = sink
            .read_state(&key)
            .await?
            .map(|doc| Progress::from_doc(&doc))
            .transpose()
            .context("cannot read how far the last pass got")?;
        let mut progress = stored.unwrap_or_default();
        // shown from the start, so that a restart does not lose when the last
        // pass ended
        self.metrics
            .update_verify(|status| status.last_completed = progress.completed);

        let max_age = duration(&cfg.verify.max_pass_age)?;
        let since = progress.completed.unwrap_or(running_since);
        if now().saturating_sub(since) > max_age.as_secs()
            && warned.is_none_or(|at| at.elapsed() >= WARN_EVERY)
        {
            *warned = Some(Instant::now());
            tracing::warn!(target: "pg2osync::verify",
                "no pass has completed for {}; {} rows a second would be needed to walk \
                 what the last one counted within that",
                cfg.verify.max_pass_age,
                progress.counts.values().map(|c| c.rows).sum::<u64>()
                    / max_age.as_secs().max(1) + 1);
        }

        let interval = duration(&cfg.verify.pass_interval)?;
        let due = progress.active || now().saturating_sub(progress.started) >= interval.as_secs();
        if !due {
            return Ok(());
        }
        let generation = self.shared_state.lock().await.generation;
        let hash = config_hash(&cfg);
        if !progress.active || progress.config != hash || progress.generation != generation {
            progress = Progress {
                config: hash,
                generation,
                started: now(),
                active: true,
                completed: progress.completed,
                hold: std::mem::take(&mut progress.hold),
                repairs_left: cfg.verify.max_repairs_per_pass,
                ..Progress::default()
            };
            tracing::info!(target: "pg2osync::verify", "a pass starts{}",
                if cfg.verify.repair { "" } else { " (report only)" });
        }
        let pass = Pass {
            verifier: self,
            cfg: &cfg,
            sink,
            key,
            progress,
            windows: HashMap::new(),
        };
        self.metrics.update_verify(|status| status.running = true);
        let result = pass.run().await;
        self.metrics.update_verify(|status| {
            status.running = false;
            status.paused = false;
        });
        result
    }
}

struct Pass<'a> {
    verifier: &'a Verifier,
    cfg: &'a AppConfig,
    sink: Arc<dyn Sink>,
    key: String,
    progress: Progress,
    /// Half of `index.gc_deletes` by index, `None` where it is unknown or too
    /// short to write within.
    windows: HashMap<String, Option<Duration>>,
}

/// The rows holding these keys, without their documents, and the keys that
/// are no value of the column's type.
async fn rows_holding(
    reader: &mut TableReader,
    column: &str,
    keys: &[String],
) -> Result<(Vec<Rendered>, BTreeSet<String>)> {
    let (mut rows, mut refused) = (Vec::new(), BTreeSet::new());
    let mut groups = vec![keys];
    while let Some(group) = groups.pop() {
        match reader.places_of(column, group).await {
            Ok(found) => rows.extend(found),
            // one bad key fails the statement for all of them
            Err(e)
                if e.downcast_ref::<tokio_postgres::Error>()
                    .and_then(|e| e.code())
                    .is_some_and(|code| code.code().starts_with("22")) =>
            {
                if let [one] = group {
                    refused.insert(one.clone());
                } else {
                    let (low, high) = group.split_at(group.len() / 2);
                    groups.extend([low, high]);
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok((rows, refused))
}

/// The places of a page that no row puts a document at, and those of which
/// that cannot be told. `templated` says that ids are rendered by an `id`
/// template; without one an id is the key itself, and a row that a key finds
/// under another id shows that the key was not read back exactly, so that
/// document is not one without a row.
async fn without_a_row(
    reader: &mut TableReader,
    column: &str,
    places: Vec<Place>,
    templated: bool,
) -> Result<(Vec<Place>, Vec<Place>)> {
    let keys: BTreeSet<&str> = places.iter().map(|p| p.key.as_str()).collect();
    let keys: Vec<String> = keys.into_iter().map(str::to_string).collect();
    let (rows, refused) = rows_holding(reader, column, &keys).await?;
    let found = places_of(&rows);
    let held: HashSet<(&str, &str, &Option<String>)> = found
        .iter()
        .map(|p| (p.index.as_str(), p.id.as_str(), &p.routing))
        .collect();
    let (mut without, mut unjudged, mut rowless) = (Vec::new(), Vec::new(), Vec::new());
    for place in &places {
        if held.contains(&(place.index.as_str(), place.id.as_str(), &place.routing)) {
            continue;
        }
        if refused.contains(&place.key) {
            unjudged.push(place.clone());
        } else {
            rowless.push(place.clone());
        }
    }
    // asked for again on their own: most keys without a row find nothing, and
    // where one finds something each is looked at by itself
    let keys: BTreeSet<&str> = rowless.iter().map(|p| p.key.as_str()).collect();
    let keys: Vec<String> = keys.into_iter().map(str::to_string).collect();
    let inexact =
        !templated && !keys.is_empty() && !reader.places_of(column, &keys).await?.is_empty();
    for place in rowless {
        if inexact {
            let alone = reader
                .places_of(column, std::slice::from_ref(&place.key))
                .await?;
            if places_of(&alone).iter().any(|p| p.id != place.id) {
                unjudged.push(place);
                continue;
            }
        }
        without.push(place);
    }
    Ok((without, unjudged))
}

/// Give each place the key its row is looked up by, as [`Identity`] takes it
/// from the document: never from the sort value, which is the key as the
/// mapping holds it. The second list holds the places without one.
async fn keyed(
    sink: &dyn Sink,
    places: Vec<Place>,
    identity: &Identity<'_>,
) -> Result<(Vec<Place>, Vec<Place>)> {
    let (mut keyed, mut without) = (Vec::new(), Vec::new());
    for group in places.chunks(SETTLE_GROUP) {
        let sources = if identity.id_is_the_key() {
            vec![None; group.len()]
        } else {
            let ids: Vec<(String, Option<String>)> = group
                .iter()
                .map(|p| (p.id.clone(), p.routing.clone()))
                .collect();
            let index = &group[0].index;
            sink.get_stored(index, &ids)
                .await
                .with_context(|| format!("cannot read documents of {index}"))?
                .into_iter()
                .map(|document| document.map(|d| d.source))
                .collect()
        };
        for (place, source) in group.iter().zip(sources) {
            // gone since the page was read
            if source.is_none() && !identity.id_is_the_key() {
                continue;
            }
            match identity.key(&place.id, source.as_ref()) {
                // a key that was not text in the table finds no row
                Ok(key) if !key.contains('\u{FFFD}') => keyed.push(Place {
                    key,
                    ..place.clone()
                }),
                _ => without.push(place.clone()),
            }
        }
    }
    Ok((keyed, without))
}

/// How many rows the next range takes: as many as fit half the budget by the
/// weight of the last one, at most twice as many as it had.
fn next_range(size: u64, rows: u64, weight: usize, limit: u64) -> u64 {
    let each = (weight as u64 / rows.max(1)).max(1);
    (BUDGET as u64 / 2 / each)
        .min(size.saturating_mul(2))
        .clamp(1, limit)
}

impl<'a> Pass<'a> {
    async fn run(mut self) -> Result<()> {
        let cfg = self.cfg;
        for (key, table) in &cfg.sync {
            if self.progress.finished_tables.contains(key) {
                continue;
            }
            if self.progress.table.as_ref() != Some(key) {
                self.progress.table = Some(key.clone());
                self.progress.rows_walked = false;
                self.progress.from = None;
                self.progress.index = None;
                self.progress.after = None;
                self.progress.never_equal = 0;
                self.progress.walked = 0;
                self.progress.stopped_at = None;
            }
            if table.append_only {
                self.leave_out(key, "append_only: its documents have no key".into());
            } else {
                let mut reader = TableReader::open(cfg, &self.verifier.source_url, table).await?;
                self.compare(key, table, &mut reader).await?;
                match self.progress.stopped_at.take() {
                    Some(rows) => self.progress.hold.insert(key.clone(), rows),
                    None => self.progress.hold.remove(key),
                };
            }
            self.progress.finished_tables.push(key.clone());
            self.progress.table = None;
            self.save().await?;
        }
        self.progress.completed = Some(now());
        self.progress.active = false;
        self.save().await?;
        self.verifier
            .metrics
            .update_verify(|status| status.last_completed = self.progress.completed);
        for (table, c) in &self.progress.counts {
            tracing::info!(target: "pg2osync::verify",
                "pass complete, [sync.{table}]: {} rows, {} documents; missing {}, different {}, \
                 orphaned {}; repaired {}, waiting for a delete marker {}, too late {}, overtaken {}, unsettled {}, \
                 cannot be judged {}, never equal {}",
                c.rows, c.documents, c.missing, c.different, c.orphan, c.repaired,
                c.awaiting_delete_marker, c.expired, c.superseded, c.unsettled, c.unjudged,
                c.never_equal);
        }
        Ok(())
    }

    /// Both walks of one table.
    async fn compare(
        &mut self,
        key: &str,
        table: &TableSync,
        reader: &mut TableReader,
    ) -> Result<()> {
        if !self.progress.rows_walked {
            if !self.walk_rows(key, reader).await? {
                return Ok(());
            }
            self.progress.rows_walked = true;
            self.save().await?;
        }
        let pk_cols: Vec<String> = if table.primary_key.is_some() || reader.pk_columns().is_empty()
        {
            crate::run::pk_columns_for(table)
        } else {
            reader.pk_columns().to_vec()
        };
        let template = table
            .id
            .as_deref()
            .map(|spec| IdTemplate::parse(spec, &pk_cols))
            .transpose()
            .map_err(|e| anyhow::anyhow!("[sync.{key}] {e}"))?;
        let refusal = second_walk_refusal(
            self.cfg,
            key,
            table,
            reader.key_column(),
            reader.lookup(),
            template.as_ref(),
        );
        match refusal {
            Some(why) => self.leave_out(key, format!("documents without a row: {why}")),
            None => {
                self.walk_documents(key, table, reader, template.as_ref())
                    .await?
            }
        }
        Ok(())
    }

    /// Rows to documents, a key range at a time. `false` when the table is
    /// given up for this pass.
    async fn walk_rows(&mut self, table: &str, reader: &mut TableReader) -> Result<bool> {
        let limit = self.cfg.verify.chunk_rows;
        let mut size = limit.min(FIRST_RANGE);
        loop {
            let began = Instant::now();
            let from = self.progress.from.clone();
            let to = reader.end_of_range(from.as_deref(), size).await?;
            let key_column = reader.key_column().map(str::to_string);
            let mut chunk = self.chunk(reader, key_column, (from.clone(), to.clone()))?;
            chunk.wait_for_pipeline().await?;
            let Some(rows) = chunk
                .reader
                .range(from.as_deref(), to.as_deref(), BUDGET)
                .await?
            else {
                size = (size / 2).max(1);
                continue;
            };
            let count = rows.len() as u64;
            let weight: usize = rows.iter().map(Rendered::weight).sum();
            let mut pending = suspects(&mut chunk, places_of(&rows)).await?;
            drop(rows);
            // a row that was just read and is not found by its own key says
            // that the lookup is wrong, not that the row is gone
            let mut lost = Vec::new();
            if chunk.key_column.is_some() && !pending.is_empty() {
                let found = chunk.rows(&pending).await?;
                let at = |p: &Place| (p.index.clone(), p.id.clone());
                if pending.iter().any(|p| !found.contains_key(&at(p))) {
                    let again: HashSet<(String, String)> = chunk
                        .reader
                        .range(from.as_deref(), to.as_deref(), BUDGET)
                        .await?
                        .map(|rows| places_of(&rows).iter().map(at).collect())
                        .unwrap_or_default();
                    let (there, gone): (Vec<Place>, Vec<Place>) = pending
                        .into_iter()
                        .partition(|p| !found.contains_key(&at(p)) && again.contains(&at(p)));
                    lost = there;
                    pending = gone;
                }
            }
            for place in &lost {
                self.name(
                    place,
                    "cannot be judged: its key does not find its row again",
                );
            }
            let outcome = self.settle(table, &mut chunk, pending, true).await?;
            drop(chunk);
            size = next_range(size, count, weight, limit);
            let mut delta = counted(&outcome);
            delta.rows = count;
            delta.unjudged += lost.len() as u64 + reader.take_unreadable();
            self.account(table, &delta);
            self.progress.walked += count;
            let done = to.is_none();
            self.progress.from = to;
            self.save().await?;
            self.throttle(began, count).await;
            if done {
                return Ok(true);
            }
        }
    }

    /// Documents to rows, a page of each index the section claims at a time.
    async fn walk_documents(
        &mut self,
        key: &str,
        table: &TableSync,
        reader: &mut TableReader,
        template: Option<&IdTemplate>,
    ) -> Result<()> {
        let pk_cols: Vec<String> = if table.primary_key.is_some() || reader.pk_columns().is_empty()
        {
            crate::run::pk_columns_for(table)
        } else {
            reader.pk_columns().to_vec()
        };
        let target = table
            .index_target(key, &pk_cols)
            .map_err(|e| anyhow::anyhow!("[sync.{key}] {e}"))?;
        let indices = match &target {
            IndexTarget::Static(name) => vec![name.clone()],
            IndexTarget::Template { .. } => self.sink.list_indices(&target.pattern()).await?,
        };
        let column = reader
            .key_column()
            .map(str::to_string)
            .with_context(|| format!("[sync.{key}] has no key column to page by"))?;
        let only = table
            .join
            .as_ref()
            .map(|join| (join.field.as_str(), join.name.as_str()));
        for index in indices {
            // the indices are listed in order, so those before the stored one
            // are done
            if self.progress.index.as_ref().is_some_and(|at| index < *at) {
                continue;
            }
            if self.progress.index.as_ref() != Some(&index) {
                self.progress.index = Some(index.clone());
                self.progress.after = None;
            }
            if self.leave_out_if_shared(key, &index).await? {
                continue;
            }
            // Refresh before counting or scanning so deletes already written by
            // the stream are visible and carry current concurrency tokens.
            if count_after_refresh(self.sink.as_ref(), &index, self.cfg.verify.repair).await? == 0 {
                continue;
            }
            loop {
                let began = Instant::now();
                let scanned = self
                    .sink
                    .scan_keys_guarded(
                        &index,
                        &column,
                        only,
                        self.progress.after.as_ref(),
                        PAGE + 1,
                    )
                    .await;
                let page = match scanned {
                    // refused from the start, so for good: the field does not
                    // sort under this mapping
                    Err(CoreError::Sink(why)) if self.progress.after.is_none() => {
                        self.leave_out(key, format!("documents without a row in {index}: {why}"));
                        break;
                    }
                    page => page.with_context(|| format!("cannot page index {index}"))?,
                };
                if page.is_empty() {
                    break;
                }
                let last = page.len() <= PAGE;
                let (judged, next) = match crate::reconcile::settle_page(&page, PAGE) {
                    Ok(cut) => cut,
                    Err(why) => {
                        self.leave_out(key, format!("documents without a row in {index}: {why}"));
                        break;
                    }
                };
                let places = places_found(&index, &page[..judged]);
                drop(page);
                let count = places.len() as u64;
                let mut chunk = self.chunk(reader, Some(column.clone()), (None, None))?;
                chunk.wait_for_pipeline().await?;
                let lookup = chunk.reader.lookup().clone();
                let key_columns = chunk.reader.key_columns().to_vec();
                let identity = Identity {
                    columns: &key_columns,
                    template,
                    column: &column,
                    lookup: &lookup,
                };
                let (places, mut unjudged) = keyed(self.sink.as_ref(), places, &identity).await?;
                let (pending, more) =
                    without_a_row(chunk.reader, &column, places, template.is_some()).await?;
                unjudged.extend(more);
                // An empty table and a full index is a restore gone wrong or a
                // filter that matches nothing far more often than a wish to
                // empty the index, and nothing brings the documents back.
                let has_rows = if pending.is_empty() {
                    Some(true)
                } else {
                    chunk.reader.has_rows().await?
                };
                let empty = has_rows != Some(true);
                if empty && !self.progress.not_compared.contains_key(key) {
                    let why = match has_rows {
                        Some(_) => "the table holds no row the index should have",
                        None => "whether the table is empty could not be told in time",
                    };
                    tracing::error!(target: "pg2osync::verify",
                        "{}: {why}, and {index} holds documents: none of them is deleted. If \
                         they are to go, delete the index or run `pg2osync reconcile --delete`",
                        table.table);
                    self.leave_out(
                        key,
                        format!("documents without a row are reported, not deleted: {why}"),
                    );
                }
                for place in &unjudged {
                    self.name(place, "cannot be judged: no key finds its row for certain");
                }
                let mut delta = VerifyCounts {
                    documents: count,
                    unjudged: unjudged.len() as u64,
                    ..VerifyCounts::default()
                };
                // asked again here: another stream may have begun to write
                // into the index since the walk of it started
                let shared = !pending.is_empty() && self.leave_out_if_shared(key, &index).await?;
                if !shared {
                    for group in pending.chunks(SETTLE_GROUP) {
                        let outcome = self.settle(key, &mut chunk, group.to_vec(), !empty).await?;
                        delta.add(&counted(&outcome));
                    }
                }
                drop(chunk);
                self.account(key, &delta);
                self.progress.after = next.clone();
                self.save().await?;
                self.throttle(began, count).await;
                if shared || last {
                    break;
                }
                if next.is_none_or(|after| after.is_null()) {
                    self.leave_out(
                        key,
                        format!("documents without a row in {index}: its key field does not page"),
                    );
                    break;
                }
            }
        }
        Ok(())
    }

    /// Another stream's documents have no row in these tables.
    async fn leave_out_if_shared(&mut self, key: &str, index: &str) -> Result<bool> {
        let meta = self
            .sink
            .list_state()
            .await
            .context("cannot read which indices other streams write into")?;
        let stream = &self.verifier.stream_id;
        let own = pg2osync_core::stream_state::stream_state_key(stream);
        let shared =
            pg2osync_core::stream_state::find_shared_index_conflict(&own, stream, index, &meta);
        if let Some(why) = &shared {
            self.leave_out(key, format!("documents without a row in {index}: {why}"));
        }
        Ok(shared.is_some())
    }

    fn chunk<'c>(
        &self,
        reader: &'c mut TableReader,
        key_column: Option<String>,
        range: (Option<String>, Option<String>),
    ) -> Result<Chunk<'c>>
    where
        'a: 'c,
    {
        Ok(Chunk {
            reader,
            sink: self.sink.clone(),
            acked: &self.verifier.acked,
            nudge: self.verifier.nudge.as_ref(),
            max_lag: duration(&self.cfg.verify.max_lag)?,
            metrics: self.verifier.metrics.clone(),
            key_column,
            range,
            paused: false,
        })
    }

    async fn window(&mut self, index: &str) -> Result<Option<Duration>> {
        if let Some(window) = self.windows.get(index) {
            return Ok(*window);
        }
        let window = self
            .sink
            .index_gc_deletes(index)
            .await?
            .map(|kept| kept / 2)
            .filter(|window| *window >= Duration::from_secs(1));
        if window.is_none() {
            tracing::warn!(target: "pg2osync::verify",
                "{index} is only reported on, not repaired: its index.gc_deletes is unknown \
                 or shorter than 2s");
        }
        self.windows.insert(index.to_string(), window);
        Ok(window)
    }

    /// Settle one chunk's suspects within what the pass still may repair;
    /// without `repair` they are only reported.
    async fn settle(
        &mut self,
        table: &str,
        sides: &mut dyn Sides,
        pending: Vec<Place>,
        repair: bool,
    ) -> Result<Outcome> {
        if pending.is_empty() {
            return Ok(Outcome::default());
        }
        let mut window = None;
        let repair = repair && self.cfg.verify.repair;
        if repair {
            for (nth, place) in pending.iter().enumerate() {
                let Some(own) = self.window(&place.index).await? else {
                    window = None;
                    break;
                };
                window = Some(if nth == 0 {
                    own
                } else {
                    window.map_or(own, |w: Duration| w.min(own))
                });
            }
        }
        let floor = self
            .verifier
            .shared_state
            .lock()
            .await
            .version_base()?
            .encode(1)?;
        let mut repairs = Repairs {
            window,
            left: self.progress.repairs_left,
            floor,
            rewrite: self.progress.never_equal < NEVER_EQUAL
                && self.progress.walked >= self.progress.hold.get(table).copied().unwrap_or(0),
        };
        let had_repairs = repairs.left > 0;
        let outcome = settle(sides, pending, &mut repairs).await?;
        self.progress.repairs_left = repairs.left;
        for (place, kind) in &outcome.differences {
            self.name(
                place,
                match kind {
                    Kind::Missing => "missing",
                    Kind::Different => "differs from its row",
                    Kind::Orphan => "has no row",
                },
            );
        }
        if let Some(place) = outcome.never_equal.first() {
            let before = self.progress.never_equal;
            self.progress.never_equal += outcome.never_equal.len() as u64;
            if before == 0 {
                tracing::warn!(target: "pg2osync::verify",
                    "[sync.{table}]: {}/{} still differs from its row after being written",
                    place.index, place.id);
            }
            if before < NEVER_EQUAL && self.progress.never_equal >= NEVER_EQUAL {
                self.progress.stopped_at = Some(self.progress.walked + 1);
                tracing::error!(target: "pg2osync::verify",
                    "[sync.{table}]: documents do not take what is written to them, so this \
                     pass writes no more of them that differ; the target's mapping or a \
                     pipeline usually changes them");
            }
        }
        if had_repairs && repairs.left == 0 && window.is_some() {
            tracing::error!(target: "pg2osync::verify",
                "max_repairs_per_pass = {} is reached: the rest of this pass only counts. So \
                 many differences usually mean a changed rule or key, so check before raising it",
                self.cfg.verify.max_repairs_per_pass);
        }
        Ok(outcome)
    }

    /// Name a document in the log, up to the limit of one pass.
    fn name(&mut self, place: &Place, what: &str) {
        if self.progress.logged == LOGGED {
            tracing::warn!(target: "pg2osync::verify",
                "further documents of this pass are counted, not named");
        }
        self.progress.logged += 1;
        if self.progress.logged <= LOGGED {
            tracing::warn!(target: "pg2osync::verify", "{}/{}: {what}", place.index, place.id);
        }
    }

    fn leave_out(&mut self, table: &str, why: String) {
        tracing::warn!(target: "pg2osync::verify", "[sync.{table}] is not compared: {why}");
        self.progress.not_compared.insert(table.into(), why);
        self.publish();
    }

    fn account(&mut self, table: &str, delta: &VerifyCounts) {
        self.progress
            .counts
            .entry(table.into())
            .or_default()
            .add(delta);
        self.verifier.metrics.update_verify(|status| {
            status.totals.entry(table.into()).or_default().add(delta);
        });
        self.publish();
    }

    fn publish(&self) {
        self.verifier.metrics.update_verify(|status| {
            status.pass = self.progress.counts.clone();
            status.not_compared = self.progress.not_compared.clone();
        });
    }

    async fn save(&self) -> Result<()> {
        let doc = self.progress.to_doc()?;
        self.sink
            .write_state(&self.key, &doc)
            .await
            .context("cannot store how far the pass got")?;
        // a changed rule or a new generation starts the pass over
        let generation = self.verifier.shared_state.lock().await.generation;
        if generation != self.progress.generation
            || config_hash(&(self.verifier.config)()) != self.progress.config
        {
            bail!("the configuration or the generation changed; the next pass starts over");
        }
        Ok(())
    }

    /// Keep to `rows_per_sec`: a pass that cannot finish in time goes on at
    /// this rate and is warned about, it never speeds up by itself.
    async fn throttle(&self, began: Instant, rows: u64) {
        let share = Duration::from_secs_f64(rows as f64 / self.cfg.verify.rows_per_sec as f64);
        tokio::time::sleep_until(began + share).await;
    }
}

/// Refresh an index before `count_documents` and `scan_keys_guarded` so
/// `verify` sees writes already acknowledged by the stream.
async fn count_after_refresh(
    sink: &dyn pg2osync_core::sink::Sink,
    index: &str,
    repair: bool,
) -> Result<u64> {
    crate::reconcile::refresh_for_reconcile(sink, index, repair).await?;
    Ok(sink.count_documents(index).await?.unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct OrderSink {
        calls: Mutex<Vec<String>>,
        refresh_result: fn() -> Result<(), CoreError>,
    }

    #[async_trait::async_trait]
    impl pg2osync_core::sink::Sink for OrderSink {
        async fn ensure_ready(
            &self,
            _: &[pg2osync_core::sink::IndexSpec],
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            _: &str,
            _: &[(String, Option<String>)],
        ) -> Result<Vec<Option<serde_json::Value>>, CoreError> {
            Ok(vec![])
        }
        async fn write(
            &self,
            _: Vec<pg2osync_core::sink::LsnOp>,
        ) -> Result<pg2osync_core::sink::SinkAck, CoreError> {
            Ok(pg2osync_core::sink::SinkAck::written(None))
        }
        async fn truncate_index(
            &self,
            _: &str,
            _: Option<u64>,
            _: Option<(&str, &str)>,
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn refresh(&self, indices: &[String]) -> Result<(), CoreError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("refresh:{}", indices.join(",")));
            (self.refresh_result)()
        }
        async fn count_documents(&self, index: &str) -> Result<Option<u64>, CoreError> {
            self.calls.lock().unwrap().push(format!("count:{index}"));
            Ok(Some(3))
        }
        async fn write_checkpoint(
            &self,
            _: &pg2osync_core::checkpoint::Checkpoint,
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn read_checkpoint(
            &self,
            _: &pg2osync_core::checkpoint::StreamId,
        ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, CoreError> {
            Ok(None)
        }
        async fn write_lease(&self, _: &pg2osync_core::checkpoint::Lease) -> Result<(), CoreError> {
            Ok(())
        }
        async fn read_lease(
            &self,
            _: &pg2osync_core::checkpoint::StreamId,
        ) -> Result<Option<pg2osync_core::checkpoint::Lease>, CoreError> {
            Ok(None)
        }
        async fn clear_lease(
            &self,
            _: &pg2osync_core::checkpoint::StreamId,
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn health(&self) -> Result<pg2osync_core::sink::Health, CoreError> {
            Ok(pg2osync_core::sink::Health::Up)
        }
        async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
            Ok(())
        }
        async fn list_rejects(
            &self,
            _: usize,
        ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
            Ok((vec![], 0))
        }
        async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
            Ok(())
        }
        async fn read_lease_guarded(
            &self,
            s: &pg2osync_core::checkpoint::StreamId,
        ) -> Result<
            (
                Option<pg2osync_core::checkpoint::Lease>,
                Option<pg2osync_core::sink::LeaseToken>,
            ),
            CoreError,
        > {
            pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
        }
        async fn write_lease_if_unchanged(
            &self,
            l: &pg2osync_core::checkpoint::Lease,
            e: Option<&pg2osync_core::sink::LeaseToken>,
        ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
            pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
        }
        async fn clear_lease_if_owner(
            &self,
            s: &pg2osync_core::checkpoint::StreamId,
            r: &str,
        ) -> Result<bool, CoreError> {
            pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
        }
        fn set_write_guard(&self, _: pg2osync_core::sink::WriteGuard) {}
        fn set_index_claimer(&self, _: pg2osync_core::sink::IndexClaimer) {}
        async fn read_state(&self, _: &str) -> Result<Option<serde_json::Value>, CoreError> {
            Ok(None)
        }
        async fn write_state(&self, _: &str, _: &serde_json::Value) -> Result<(), CoreError> {
            Ok(())
        }
        async fn clear_state(&self, _: &str) -> Result<(), CoreError> {
            Ok(())
        }
        async fn list_state(&self) -> Result<Vec<(String, serde_json::Value)>, CoreError> {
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
    async fn verify_refreshes_before_counting_and_follows_auth_rule() {
        let ok = OrderSink {
            calls: Mutex::new(Vec::new()),
            refresh_result: || Ok(()),
        };
        assert_eq!(count_after_refresh(&ok, "orders", false).await.unwrap(), 3);
        assert_eq!(
            *ok.calls.lock().unwrap(),
            vec!["refresh:orders".to_string(), "count:orders".to_string()]
        );

        let auth = OrderSink {
            calls: Mutex::new(Vec::new()),
            refresh_result: || Err(CoreError::SinkAuth("http 403".into())),
        };
        assert_eq!(
            count_after_refresh(&auth, "orders", false).await.unwrap(),
            3
        );
        let err = count_after_refresh(&auth, "orders", true)
            .await
            .expect_err("repair mode must refuse on 403");
        assert!(err.to_string().contains("indices:admin/refresh"), "{err}");

        let closed = OrderSink {
            calls: Mutex::new(Vec::new()),
            refresh_result: || Err(CoreError::Sink("http 400 index_closed_exception".into())),
        };
        let err = count_after_refresh(&closed, "orders", false)
            .await
            .expect_err("closed index always errors");
        assert!(
            format!("{err:#}").contains("index_closed_exception"),
            "{err:#}"
        );
    }
}
