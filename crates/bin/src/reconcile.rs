//! Walk an index against its source and remove documents whose row is gone.
//!
//! Streaming replication is at-least-once and idempotent, so the index should
//! never drift — but "should never" is not a guarantee anyone can check. Poll
//! mode genuinely cannot see a hard delete, an incident can leave the two out
//! of step, and until now there was no tool that could say whether they were.
//!
//! Documents are compared by key rather than by content, which is what makes
//! this far cheaper than a reindex. The key is never what the index sorts by:
//! [`crate::keys`] says where it is taken from.

use crate::keys::{self, Identity, KeyLookup};
use anyhow::{Context as _, Result};
use pg2osync_core::sink::{ConditionalDelete, ScannedKey, Sink};
use pg2osync_engine::mapping::{IdTemplate, IndexTarget};
use pg2osync_source::typemap::streamed_text;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;

/// How many documents to read from the index, and check against the source,
/// at a time. Bounds both the query size and the memory this holds.
const PAGE: usize = 1000;
/// Documents read at a time where their `_source` holds the key.
const SOURCES: usize = 50;

pub struct Table {
    /// Whether row level security may filter the rows compared, as it does
    /// for what is synced by polling.
    pub policies_filter_rows: bool,
    pub qualified: String,
    /// The fixed index, or the template each row renders one from. A
    /// template's pattern claims every index it matches, so each of those is
    /// walked — the same claim a TRUNCATE makes.
    pub target: IndexTarget,
    /// The column the index is paged by.
    pub key_column: String,
    /// The `id` template, when the section has one.
    pub id: Option<String>,
    /// The key as the section declares it: what a polled table's ids are made
    /// of, and a table's whose catalog names no primary key.
    pub declared_key: Vec<String>,
    pub polled: bool,
    /// The join field and this table's relation name in it, when the index is
    /// shared: the scan is narrowed to this table's documents, or the other
    /// table's would all read as orphans of this one.
    pub scope: Option<(String, String)>,
    pub soft_delete: Option<String>,
    /// The table's row filter: a row that no longer matches it still exists,
    /// and must still count as gone — the index is not supposed to hold it.
    pub filter: Option<pg2osync_core::filter::Filter>,
}

/// Maximum sample ids kept in a [`Report`] for terminal display so memory
/// stays bounded even when an index has millions of orphans or strays.
const MAX_REPORT_EXAMPLES: usize = 10;

/// What one concrete index held.
pub struct Report {
    pub index: String,
    pub scanned: usize,
    /// Total orphan count observed across every page.
    pub orphaned_count: usize,
    /// Bounded sample of orphan `(id, routing)` pairs for display.
    pub orphaned: Vec<(String, Option<String>)>,
    /// Total stray count observed across every page.
    pub stray_count: usize,
    /// Bounded sample of stray `(id, routing, belongs_in)` tuples for display.
    pub stray: Vec<(String, Option<String>, String)>,
    /// Documents skipped during `--delete` because the row re-appeared or
    /// could not be confirmed absent in the source before delete.
    pub skipped: usize,
    /// Documents skipped during `--delete` because the target document changed
    /// after the scan (`409` conflict on `_seq_no`/`_primary_term`).
    pub conflicts: usize,
    /// Documents actually deleted by the target during `--delete`.
    pub removed_count: usize,
    /// Warning recorded when a read-only report could not refresh the index.
    pub refresh_warning: Option<String>,
    /// Documents of which it cannot be told whether their row is there.
    pub unjudged_count: usize,
    /// Bounded sample of them, with why.
    pub unjudged: Vec<(String, String)>,
    /// Documents whose key still has a live row rendering this index with a
    /// different `_id` not present on the page (possible rendering mismatch).
    /// Never deleted automatically.
    pub mismatched_count: usize,
    /// Bounded sample of them, with the expected live `_id`(s).
    pub mismatched: Vec<(String, String)>,
}

impl Report {
    fn empty(index: String) -> Self {
        Self {
            index,
            scanned: 0,
            orphaned_count: 0,
            orphaned: Vec::new(),
            stray_count: 0,
            stray: Vec::new(),
            skipped: 0,
            conflicts: 0,
            removed_count: 0,
            refresh_warning: None,
            unjudged_count: 0,
            unjudged: Vec::new(),
            mismatched_count: 0,
            mismatched: Vec::new(),
        }
    }

    fn record_mismatch(&mut self, id: String, why: String) {
        self.mismatched_count += 1;
        if self.mismatched.len() < MAX_REPORT_EXAMPLES {
            self.mismatched.push((id, why));
        }
    }

    fn record_unjudged(&mut self, id: String, why: String) {
        self.unjudged_count += 1;
        if self.unjudged.len() < MAX_REPORT_EXAMPLES {
            self.unjudged.push((id, why));
        }
    }

    fn record_orphan(&mut self, id: String, routing: Option<String>) {
        self.orphaned_count += 1;
        if self.orphaned.len() < MAX_REPORT_EXAMPLES {
            self.orphaned.push((id, routing));
        }
    }

    fn record_stray(&mut self, id: String, routing: Option<String>, belongs_in: String) {
        self.stray_count += 1;
        if self.stray.len() < MAX_REPORT_EXAMPLES {
            self.stray.push((id, routing, belongs_in));
        }
    }
}

/// One scanned document flagged for deletion, keeping the key and optimistic
/// concurrency token needed to re-verify it right before deleting.
#[derive(Debug, Clone)]
struct Candidate {
    index: String,
    id: String,
    /// The key its row is looked up by.
    key: String,
    routing: Option<String>,
    concurrency: Option<(u64, u64)>,
}

/// Where a document stands against its row.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    Ok,
    /// The row is gone, filtered out or soft-deleted.
    Orphan,
    /// The row is live, but the stream files it in another index — a copy
    /// left behind by a move nobody saw, or a document written by hand.
    Stray {
        belongs_in: String,
    },
}

/// Judge a document found in `found_in` by the indices its key's live rows
/// render now, `None` when the source holds no row the index should have.
///
/// A set rather than one name, because the key column need not be unique: a
/// composite real key with one declared key column is accepted under
/// `REPLICA IDENTITY FULL`, and then (acme, 1) and (globex, 1) are two live
/// documents sharing key 1. Keeping one name per key would call the other a
/// stray, and `--delete` would remove a document whose row is live.
pub fn classify(found_in: &str, expected: Option<&BTreeSet<String>>) -> Verdict {
    match expected {
        None => Verdict::Orphan,
        Some(indices) if indices.contains(found_in) => Verdict::Ok,
        Some(indices) => Verdict::Stray {
            belongs_in: indices
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(" or "),
        },
    }
}

/// For single-column untemplated keys (`id_columns` empty), `_id` is already
/// the encoded form of `key` (e.g. base64 for `bytea` while `key` is `\x...`),
/// so comparing `key` alone preserves `KeyLookup`'s conversion.
fn doc_id_for_lookup(found: &Rows, id: &str) -> String {
    if found.id_columns.is_empty() {
        String::new()
    } else {
        id.to_string()
    }
}
/// Gather each `(key, doc_id)` pair's rendered indices and each `(key, index)`
/// pair's rendered `_id`s.
fn build_expected(rendered: impl IntoIterator<Item = (String, String, String)>) -> Expected {
    let mut by_doc: HashMap<(String, String), BTreeSet<String>> = HashMap::new();
    let mut by_index: HashMap<(String, String), BTreeSet<String>> = HashMap::new();
    for (key, doc_id, index) in rendered {
        by_doc
            .entry((key.clone(), doc_id.clone()))
            .or_default()
            .insert(index.clone());
        if !doc_id.is_empty() {
            by_index.entry((key, index)).or_default().insert(doc_id);
        }
    }
    Expected { by_doc, by_index }
}

/// For a key that has at least one unmatched document in `index`, return a
/// reason when a live row for that key also renders `index` with a `_id` that
/// is absent from `matched_ids`. That pattern looks like a `_id` rendering
/// difference rather than a stale row, so the key must not be deleted.
fn unmatched_live_id_reason(
    expected: &Expected,
    matched_ids: &HashMap<String, BTreeSet<String>>,
    key: &str,
    index: &str,
) -> Option<String> {
    let live_ids = expected
        .by_index
        .get(&(key.to_string(), index.to_string()))?;
    let matched = matched_ids.get(key);
    let missing: Vec<&str> = live_ids
        .iter()
        .filter(|id| !matched.is_some_and(|m| m.contains(*id)))
        .map(String::as_str)
        .collect();
    if missing.is_empty() {
        return None;
    }
    Some(format!(
        "live row for key {key} renders {} in {index}, not present in target",
        missing.join(", ")
    ))
}

/// How the rows behind the documents of one table are found.
struct Rows {
    /// The columns a key is made of.
    columns: Vec<String>,
    template: Option<IdTemplate>,
    /// The column a row is looked up by.
    column: String,
    lookup: KeyLookup,
    /// Columns read from PostgreSQL to render each row's `_id` (empty when
    /// [`Identity::id_is_the_key`] is true and `key` is already `_id`).
    id_columns: Vec<(String, u32)>,
}

/// Refuse a composite-key table when the single lookup column does not exist
/// (for example `(tenant_id, item_id)` with no `id` column), naming the real
/// primary key and the way out.
fn check_composite_pk_column(
    qualified: &str,
    pk_columns: &[String],
    lookup_column: &str,
    has_column: bool,
) -> Result<()> {
    if pk_columns.len() > 1 && !has_column {
        let pk = pk_columns.join(", ");
        anyhow::bail!(
            "{qualified} has composite primary key ({pk}) and no column {lookup_column}; \
             reconcile pages by a single column. Delete rows through the parent table \
             before removing a partition, or rebuild onto an alias with `pg2osync reindex`"
        );
    }
    Ok(())
}

impl Rows {
    async fn of(client: &tokio_postgres::Client, table: &Table) -> Result<Self> {
        let catalog = crate::backfill::columns_of(client, &table.qualified)
            .await
            .with_context(|| format!("cannot read the columns of {}", table.qualified))?;
        let mut columns: Vec<String> = catalog
            .iter()
            .filter(|c| c.is_pk)
            .map(|c| c.name.clone())
            .collect();
        if table.polled || columns.is_empty() {
            columns = table.declared_key.clone();
        }
        let template = table
            .id
            .as_deref()
            .map(|spec| IdTemplate::parse(spec, &columns))
            .transpose()
            .map_err(|e| anyhow::anyhow!("{}: {e}", table.qualified))?;
        // where the id is the key itself, that column finds the row, whatever
        // the index is paged by
        let column = match (&template, columns.as_slice()) {
            (None, [one]) => one.clone(),
            _ => table.key_column.clone(),
        };
        let found_col = catalog.iter().find(|c| c.name == column);
        if !table.polled && columns.len() > 1 {
            check_composite_pk_column(&table.qualified, &columns, &column, found_col.is_some())?;
        }
        let oid = found_col
            .with_context(|| format!("{} has no column {column}", table.qualified))?
            .type_oid;
        let lookup = keys::lookup_of(client, oid, table.polled).await?;
        let id_is_key = template.is_none() && matches!(columns.as_slice(), [one] if one == &column);
        let id_columns = if id_is_key {
            Vec::new()
        } else {
            let names: Vec<String> = match &template {
                Some(tmpl) => tmpl.columns().into_iter().map(str::to_string).collect(),
                None => columns.clone(),
            };
            names
                .iter()
                .map(|name| {
                    catalog
                        .iter()
                        .find(|col| col.name == *name)
                        .map(|col| (col.name.clone(), col.type_oid))
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "the id template names {name}, which {} does not have",
                                table.qualified
                            )
                        })
                })
                .collect::<Result<Vec<_>>>()?
        };
        Ok(Self {
            columns,
            template,
            column,
            lookup,
            id_columns,
        })
    }

    fn identity(&self) -> Identity<'_> {
        Identity {
            columns: &self.columns,
            template: self.template.as_ref(),
            column: &self.column,
            lookup: &self.lookup,
        }
    }
}

/// The key of each document of a page, or why it has none.
async fn keys_of_page(
    sink: &dyn Sink,
    rows: &Rows,
    index: &str,
    page: &[ScannedKey],
) -> Result<Vec<Result<String, String>>> {
    let identity = rows.identity();
    if identity.id_is_the_key() {
        return Ok(page.iter().map(|e| identity.key(&e.id, None)).collect());
    }
    let mut keys = Vec::with_capacity(page.len());
    for group in page.chunks(SOURCES) {
        let ids: Vec<(String, Option<String>)> = group
            .iter()
            .map(|e| (e.id.clone(), e.routing.clone()))
            .collect();
        let sources = sink
            .get_documents(index, &ids)
            .await
            .with_context(|| format!("cannot read documents of {index}"))?;
        keys.extend(
            group
                .iter()
                .zip(sources)
                .map(|(entry, source)| identity.key(&entry.id, source.as_ref())),
        );
    }
    Ok(keys)
}

/// Refresh an index so `_search` sees writes already acknowledged by the
/// stream and returns current `_seq_no`/`_primary_term` tokens.
///
/// Missing, closed, or failing indices always stop the command. In report mode
/// (`!modifying`), an auth refusal (`401`/`403`) records a visible warning and
/// continues so read-only operators can still inspect the index; when modifying
/// (`--delete` or `verify` repair) it refuses rather than acting against stale
/// concurrency tokens.
pub(crate) async fn refresh_for_reconcile(
    sink: &dyn Sink,
    index: &str,
    modifying: bool,
) -> Result<Option<String>> {
    match sink.refresh(&[index.to_string()]).await {
        Ok(()) => Ok(None),
        Err(pg2osync_core::CoreError::SinkAuth(reason)) if !modifying => {
            let msg = format!(
                "cannot refresh {index} ({reason}); writes not yet refreshed may appear as orphans"
            );
            tracing::warn!(target: "pg2osync::reconcile", "{msg}");
            Ok(Some(msg))
        }
        Err(pg2osync_core::CoreError::SinkAuth(reason)) => {
            anyhow::bail!(
                "cannot refresh {index} before modifying documents ({reason}); grant \
                 indices:admin/refresh or wait for refresh_interval"
            );
        }
        Err(e) => Err(e).with_context(|| format!("cannot refresh index {index}")),
    }
}

/// Counts returned from one index's `--delete` pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct DeleteSummary {
    deleted: usize,
    skipped: usize,
    conflicts: usize,
    rejected: usize,
}

impl DeleteSummary {
    fn add(&mut self, other: Self) {
        self.deleted += other.deleted;
        self.skipped += other.skipped;
        self.conflicts += other.conflicts;
        self.rejected += other.rejected;
    }
}

/// Compare a table's index, or every index its template claims, against the
/// table, one report per concrete index.
///
/// `delete` decides whether anything is removed. Reporting is the default
/// everywhere it is called from: a misconfigured key column would otherwise
/// empty an index, and finding that out afterwards is not a recoverable
/// mistake. An index with nothing in it is reported and left alone: removing
/// one is a decision about the cluster, not about documents.
pub async fn table(
    client: &tokio_postgres::Client,
    sink: &Arc<dyn Sink>,
    table: &Table,
    delete: bool,
) -> Result<Vec<Report>> {
    let rows = &Rows::of(client, table).await?;
    let (indices, columns) = match &table.target {
        IndexTarget::Static(name) => (vec![name.clone()], Vec::new()),
        IndexTarget::Template { template, .. } => {
            let pattern = table.target.pattern();
            let indices = sink
                .list_indices(&pattern)
                .await
                .with_context(|| format!("cannot list the indices {pattern} matches"))?;
            (
                indices,
                template_columns(client, &table.qualified, &template.columns()).await?,
            )
        }
    };
    let columns = &columns;
    walk_then_delete(
        indices,
        |index| async move {
            let refresh_warning = refresh_for_reconcile(sink.as_ref(), &index, false).await?;
            // An index made by hand that matches the pattern may hold nothing,
            // and sorting by a field no document ever mapped is an error rather
            // than an empty page. A fixed index keeps the walk it always had.
            if matches!(table.target, IndexTarget::Template { .. })
                && sink
                    .count_documents(&index)
                    .await
                    .with_context(|| format!("cannot count index {index}"))?
                    .unwrap_or(0)
                    == 0
            {
                let mut report = Report::empty(index);
                report.refresh_warning = refresh_warning;
                return Ok(report);
            }
            let mut report =
                one_index_bounded(client, sink, table, rows, columns, index, None).await?;
            report.refresh_warning = refresh_warning;
            Ok(report)
        },
        delete,
        |index| async move {
            refresh_for_reconcile(sink.as_ref(), &index, true).await?;
            let mut summary = DeleteSummary::default();
            let _ = one_index_bounded(
                client,
                sink,
                table,
                rows,
                columns,
                index,
                Some(&mut summary),
            )
            .await?;
            Ok(summary)
        },
    )
    .await
}

async fn recheck_candidates(
    client: &tokio_postgres::Client,
    table: &Table,
    found: &Rows,
    columns: &[(String, u32)],
    candidates: Vec<Candidate>,
    matched_ids: &HashMap<String, BTreeSet<String>>,
) -> Result<(Vec<Candidate>, usize)> {
    let mut still_doomed = Vec::new();
    let mut skipped = 0usize;
    let mut key_types = pg2osync_source::children::ColumnTypeCache::new();
    for chunk in candidates.chunks(PAGE) {
        let keys: Vec<String> = chunk.iter().map(|c| c.key.clone()).collect();
        let (expected, refused) =
            expected_indices(client, table, found, columns, &keys, &mut key_types).await?;
        for candidate in chunk {
            if refused.contains(&candidate.key) {
                skipped += 1;
                continue;
            }
            match classify(
                &candidate.index,
                expected.by_doc.get(&(
                    candidate.key.clone(),
                    doc_id_for_lookup(found, &candidate.id),
                )),
            ) {
                Verdict::Ok => {
                    tracing::info!(
                        target: "pg2osync::reconcile",
                        "skipping {}/{}: row became live before delete",
                        candidate.index,
                        candidate.id
                    );
                    skipped += 1;
                }
                Verdict::Orphan | Verdict::Stray { .. } => {
                    if let Some(why) = unmatched_live_id_reason(
                        &expected,
                        matched_ids,
                        &candidate.key,
                        &candidate.index,
                    ) {
                        tracing::warn!(
                            target: "pg2osync::reconcile",
                            "skipping {}/{}: {why}",
                            candidate.index,
                            candidate.id
                        );
                        skipped += 1;
                        continue;
                    }
                    still_doomed.push(candidate.clone());
                }
            }
        }
    }
    Ok((still_doomed, skipped))
}

fn build_conditional_deletes(candidates: &[Candidate]) -> Result<Vec<ConditionalDelete>> {
    let mut deletes = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let Some((if_seq_no, if_primary_term)) = candidate.concurrency else {
            anyhow::bail!(
                "cannot safely delete {}/{}: target did not return _seq_no and _primary_term",
                candidate.index,
                candidate.id
            );
        };
        deletes.push(ConditionalDelete {
            index: candidate.index.clone(),
            id: candidate.id.clone(),
            routing: candidate.routing.clone(),
            if_seq_no,
            if_primary_term,
        });
    }
    Ok(deletes)
}

async fn delete_orphans(sink: &dyn Sink, deletes: Vec<ConditionalDelete>) -> Result<DeleteSummary> {
    let outcome = sink
        .delete_if_unchanged(deletes)
        .await
        .context("deleting orphans failed")?;
    if outcome.conflicts > 0 {
        tracing::info!(
            target: "pg2osync::reconcile",
            "skipped {} document(s) whose _seq_no/_primary_term changed after the scan",
            outcome.conflicts
        );
    }
    // The engine logs the pipeline's refusals; this pass writes past it.
    for (index, doc_id, reason) in &outcome.rejected {
        tracing::error!(target: "pg2osync::sink",
            "PERMANENT rejection {index}/{doc_id} while deleting an orphan: {reason}");
    }
    Ok(DeleteSummary {
        deleted: outcome.deleted,
        skipped: 0,
        conflicts: outcome.conflicts,
        rejected: outcome.rejected.len(),
    })
}

/// Judge every index first with bounded report memory; only once every index
/// succeeded without error, delete page by page on the indices that had drift.
async fn walk_then_delete<J, JF, D, DF>(
    indices: Vec<String>,
    mut judge: J,
    delete: bool,
    mut delete_index: D,
) -> Result<Vec<Report>>
where
    J: FnMut(String) -> JF,
    JF: Future<Output = Result<Report>>,
    D: FnMut(String) -> DF,
    DF: Future<Output = Result<DeleteSummary>>,
{
    let mut reports = Vec::with_capacity(indices.len());
    for index in indices {
        reports.push(judge(index).await?);
    }
    if delete {
        let mut total_rejected = 0usize;
        for report in &mut reports {
            if report.orphaned_count + report.stray_count == 0 {
                continue;
            }
            let summary = delete_index(report.index.clone()).await?;
            report.removed_count = summary.deleted;
            report.skipped = summary.skipped;
            report.conflicts = summary.conflicts;
            total_rejected += summary.rejected;
        }
        if total_rejected > 0 {
            anyhow::bail!("{total_rejected} document(s) could not be deleted");
        }
    }
    Ok(reports)
}

async fn one_index_bounded(
    client: &tokio_postgres::Client,
    sink: &Arc<dyn Sink>,
    table: &Table,
    rows: &Rows,
    columns: &[(String, u32)],
    index: String,
    mut delete_state: Option<&mut DeleteSummary>,
) -> Result<Report> {
    let mut report = Report::empty(index);
    let mut after: Option<Value> = None;

    let only = table
        .scope
        .as_ref()
        .map(|(field, name)| (field.as_str(), name.as_str()));
    let mut key_types = pg2osync_source::children::ColumnTypeCache::new();
    loop {
        let page = sink
            .scan_keys_guarded(&report.index, &rows.column, only, after.as_ref(), PAGE + 1)
            .await
            .with_context(|| format!("cannot page index {}", report.index))?;
        if page.is_empty() {
            break;
        }
        let (judged, next) = settle_page(&page, PAGE)
            .with_context(|| format!("cannot page index {}", report.index))?;
        let page = &page[..judged];
        after = next;
        report.scanned += page.len();

        let keys = keys_of_page(sink.as_ref(), rows, &report.index, page).await?;
        let asked: BTreeSet<&String> = keys.iter().filter_map(|k| k.as_ref().ok()).collect();
        let asked: Vec<String> = asked.into_iter().cloned().collect();
        let (expected, refused) =
            expected_indices(client, table, rows, columns, &asked, &mut key_types).await?;
        let mut matched_ids: HashMap<String, BTreeSet<String>> = HashMap::new();
        for (entry, key) in page.iter().zip(keys.iter()) {
            let Ok(key) = key else {
                continue;
            };
            if refused.contains(key) {
                continue;
            }
            let doc_id = doc_id_for_lookup(rows, &entry.id);
            if !doc_id.is_empty()
                && classify(
                    &report.index,
                    expected.by_doc.get(&(key.clone(), doc_id.clone())),
                ) == Verdict::Ok
            {
                matched_ids.entry(key.clone()).or_default().insert(doc_id);
            }
        }
        let mut page_candidates = Vec::new();
        for (entry, key) in page.iter().zip(keys) {
            let key = match key {
                Ok(key) if refused.contains(&key) => {
                    let why = format!("its {} is not one a row can hold", rows.column);
                    report.record_unjudged(entry.id.clone(), why);
                    continue;
                }
                Ok(key) => key,
                Err(why) => {
                    report.record_unjudged(entry.id.clone(), why);
                    continue;
                }
            };
            match classify(
                &report.index,
                expected
                    .by_doc
                    .get(&(key.clone(), doc_id_for_lookup(rows, &entry.id))),
            ) {
                Verdict::Ok => continue,
                Verdict::Orphan => {
                    if let Some(why) =
                        unmatched_live_id_reason(&expected, &matched_ids, &key, &report.index)
                    {
                        report.record_mismatch(entry.id.clone(), why);
                        continue;
                    }
                    report.record_orphan(entry.id.clone(), entry.routing.clone());
                }
                Verdict::Stray { belongs_in } => {
                    if let Some(why) =
                        unmatched_live_id_reason(&expected, &matched_ids, &key, &report.index)
                    {
                        report.record_mismatch(entry.id.clone(), why);
                        continue;
                    }
                    report.record_stray(entry.id.clone(), entry.routing.clone(), belongs_in);
                }
            }
            if delete_state.is_some() {
                page_candidates.push(Candidate {
                    index: report.index.clone(),
                    id: entry.id.clone(),
                    key,
                    routing: entry.routing.clone(),
                    concurrency: entry.concurrency,
                });
            }
        }
        if let Some(summary) = delete_state.as_mut()
            && !page_candidates.is_empty()
        {
            refresh_for_reconcile(sink.as_ref(), &report.index, true).await?;
            let (still_doomed, recheck_skipped) =
                recheck_candidates(client, table, rows, columns, page_candidates, &matched_ids)
                    .await?;
            summary.skipped += recheck_skipped;
            if !still_doomed.is_empty() {
                let deletes = build_conditional_deletes(&still_doomed)?;
                summary.add(delete_orphans(sink.as_ref(), deletes).await?);
            }
        }
    }

    Ok(report)
}

/// How much of a page to judge now, and the key the next page starts after.
///
/// The key column need not be unique within an index — a composite real key
/// with one declared key column puts (acme, 1000) and (globex, 1000) side by
/// side — and `search_after` resumes strictly after a key, so a full page
/// that ends partway through a key's copies would never see the rest. The
/// copies of the last key are held back for the next page instead, which
/// starts after the key before them and so begins with all of them. A short
/// page holds everything left and is judged whole.
///
/// The page is asked for one document past `limit`, so exactly `limit` copies
/// of one key still leave room for what follows them and only more than
/// `limit` fail, as the documented limit says.
pub(crate) fn settle_page(
    page: &[pg2osync_core::sink::ScannedKey],
    limit: usize,
) -> Result<(usize, Option<Value>)> {
    let last = page.last().map(|entry| &entry.key);
    if page.len() <= limit {
        return Ok((page.len(), last.cloned()));
    }
    let judged = page
        .iter()
        .rposition(|entry| Some(&entry.key) != last)
        .map_or(0, |n| n + 1);
    if judged == 0 {
        // moving past this key would skip copies nobody has seen, and a
        // walk that deletes must not pretend it saw the whole index
        anyhow::bail!(
            "more than {limit} documents share key {} in one index, which one page cannot hold",
            last.map(render_key).unwrap_or_default()
        );
    }
    Ok((judged, Some(page[judged - 1].key.clone())))
}

/// The template's columns with the type each has in the source, which is
/// what decides how its text is decoded.
pub(crate) async fn template_columns(
    client: &tokio_postgres::Client,
    qualified: &str,
    names: &[&str],
) -> Result<Vec<(String, u32)>> {
    let catalog = crate::backfill::columns_of(client, qualified)
        .await
        .with_context(|| format!("cannot read the columns of {qualified}"))?;
    names
        .iter()
        .map(|name| {
            catalog
                .iter()
                .find(|col| col.name == *name)
                .map(|col| (col.name.clone(), col.type_oid))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "the index template names {name}, which {qualified} does not have"
                    )
                })
        })
        .collect()
}

/// The indices rendered by live rows for each `(key, doc_id)` pair, plus
/// the rendered `_id`s belonging to each `(key, index)`.
struct Expected {
    by_doc: HashMap<(String, String), BTreeSet<String>>,
    by_index: HashMap<(String, String), BTreeSet<String>>,
}

/// For each of these keys the source still has a row for, the indices each
/// `(key, doc_id)` pair would be filed in, and the keys that are no value of
/// the column's type.
async fn expected_indices(
    client: &tokio_postgres::Client,
    table: &Table,
    found: &Rows,
    columns: &[(String, u32)],
    keys: &[String],
    key_types: &mut pg2osync_source::children::ColumnTypeCache,
) -> Result<(Expected, BTreeSet<String>)> {
    let (mut rendered, mut refused) = (Vec::new(), BTreeSet::new());
    let mut groups = vec![keys];
    while let Some(group) = groups.pop() {
        if group.is_empty() {
            continue;
        }
        match rows_of(client, table, found, columns, group, key_types).await {
            Ok(rows) => rendered.extend(rows),
            // one bad key fails the statement for all of them
            Err(e) if is_data_error(&e) => {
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
    Ok((build_expected(rendered), refused))
}

fn is_data_error(e: &anyhow::Error) -> bool {
    e.downcast_ref::<tokio_postgres::Error>()
        .and_then(|e| e.code())
        .is_some_and(|code| code.code().starts_with("22"))
}

/// The rows of these keys, each under the key as it was asked for and the
/// rendered `_id` of that exact row: matching by `(key, doc_id)` prevents a
/// live row that shares `key` from masking a stale sibling document.
async fn rows_of(
    client: &tokio_postgres::Client,
    table: &Table,
    found: &Rows,
    columns: &[(String, u32)],
    keys: &[String],
    key_types: &mut pg2osync_source::children::ColumnTypeCache,
) -> Result<Vec<(String, String, String)>> {
    let (schema, tbl_name) = crate::backfill::split_qualified(&table.qualified);
    let array_type = pg2osync_source::children::array_type_of(
        client,
        key_types,
        schema,
        tbl_name,
        &found.column,
    )
    .await
    .with_context(|| {
        format!(
            "cannot inspect key type of {}.{}",
            table.qualified, found.column
        )
    })?;
    // a soft-deleted row still exists, and must still count as gone
    let mut filter = match &table.soft_delete {
        Some(predicate) => format!(" AND NOT ({predicate})"),
        None => String::new(),
    };
    if let Some(row_filter) = &table.filter {
        filter.push_str(&format!(
            " AND ({})",
            row_filter.to_sql(&crate::backfill::pg_dialect_bare())
        ));
    }
    let idx_selected: String = columns
        .iter()
        .map(|(name, _)| format!(", {}", streamed_text(&quote_ident(name))))
        .collect();
    let id_selected: String = found
        .id_columns
        .iter()
        .map(|(name, _)| format!(", {}", streamed_text(&quote_ident(name))))
        .collect();
    let tbl = qualify(&table.qualified);
    // the key column stays uncast, so that its index is used
    let sql = format!(
        "SELECT pg2osync_asked.pg2osync_key{idx_selected}{id_selected} \
           FROM unnest($1::text[]) AS pg2osync_asked(pg2osync_key) \
           JOIN {tbl} ON {tbl}.{key} = pg2osync_asked.pg2osync_key::{scalar} \
          WHERE true{filter}",
        key = quote_ident(&found.column),
        scalar = array_type.strip_suffix("[]").unwrap_or(&array_type),
    );
    let read = async {
        pg2osync_source::tls::begin_row_read(client, table.policies_filter_rows).await?;
        let rows = client.query(&sql, &[&keys]).await?;
        pg2osync_source::tls::end_row_read(client).await?;
        Ok::<_, tokio_postgres::Error>(rows)
    };
    let rows = match read.await {
        Ok(rows) => rows,
        Err(e) => {
            // the connection is asked again for the other keys
            client.batch_execute("ROLLBACK").await.ok();
            return Err(e).with_context(|| format!("cannot read keys of {}", table.qualified));
        }
    };
    rows.iter()
        .map(|row| {
            let key: String = row.get(0);
            let idx_end = 1 + columns.len();
            let values: Vec<Option<String>> = (1..idx_end).map(|i| row.get(i)).collect();
            // a live row whose name cannot be rendered is the row the stream
            // halts on; deciding here where its document belongs would be
            // inventing a name, so the walk stops the same way
            let index = render_row(&table.target, columns, &values)
                .map_err(|e| anyhow::anyhow!("{}: the row with key {key}: {e}", table.qualified))?;
            let doc_id = if found.id_columns.is_empty() {
                String::new()
            } else {
                let id_values: Vec<Option<String>> = (idx_end..idx_end + found.id_columns.len())
                    .map(|i| row.get(i))
                    .collect();
                render_id(found, &id_values).map_err(|e| {
                    anyhow::anyhow!("{}: the row with key {key}: {e}", table.qualified)
                })?
            };
            Ok((key, doc_id, index))
        })
        .collect()
}

/// Render a row's document `_id` from its raw text columns, matching the
/// stream and initial load.
fn render_id(found: &Rows, values: &[Option<String>]) -> Result<String> {
    let doc = decode_row(&found.id_columns, values)?;
    match &found.template {
        Some(template) => template.render(&doc).map_err(|e| anyhow::anyhow!(e)),
        None => {
            let pk = keys::key_of(&found.columns, &doc)
                .ok_or_else(|| anyhow::anyhow!("row is missing a primary key column"))?;
            Ok(pg2osync_engine::mapping::pk_to_id(&pk))
        }
    }
}

/// The index one row renders, from its template columns as text.
fn render_row(
    target: &IndexTarget,
    columns: &[(String, u32)],
    values: &[Option<String>],
) -> Result<String> {
    target
        .render(&decode_row(columns, values)?)
        .map_err(|e| anyhow::anyhow!(e))
}

/// A row's template columns as the stream sees them, from their text.
pub(crate) fn decode_row(columns: &[(String, u32)], values: &[Option<String>]) -> Result<Value> {
    let mut doc = serde_json::Map::new();
    for ((name, oid), value) in columns.iter().zip(values) {
        let decoded = pg2osync_source::typemap::convert(*oid, value.as_deref().map(str::as_bytes))
            .map_err(|e| anyhow::anyhow!("column {name}: {e}"))?;
        doc.insert(name.clone(), decoded);
    }
    Ok(Value::Object(doc))
}

/// The index's form of a key as text, matching what `::text` produces.
pub(crate) fn render_key(key: &Value) -> String {
    match key {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn qualify(qualified: &str) -> String {
    match qualified.split_once('.') {
        Some((schema, table)) => format!("{}.{}", quote_ident(schema), quote_ident(table)),
        None => quote_ident(qualified),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn composite_pk_missing_lookup_column_is_refused() {
        let pk = vec!["tenant_id".to_string(), "item_id".to_string()];
        let missing = check_composite_pk_column("public.parents", &pk, "id", false)
            .expect_err("missing lookup column on composite PK must name the key");
        assert!(
            missing.to_string().contains("tenant_id, item_id"),
            "{missing}"
        );
        assert!(missing.to_string().contains("reindex"), "{missing}");

        check_composite_pk_column("public.events", &pk, "tenant_id", true)
            .expect("existing lookup column on composite PK is allowed");
        check_composite_pk_column("public.single", &["id".to_string()], "id", false)
            .expect("single-column PK keeps its existing error path");
    }

    #[test]
    fn duplicate_key_compares_by_rendered_doc_id() {
        let expected = build_expected([(
            "1".into(),
            "1:2026-02-10".into(),
            "events-2026-02-10".into(),
        )]);
        // Deleted sibling in the same static or templated index is an Orphan,
        // never Ok and never mislabelled as Stray belonging to the live sibling.
        assert_eq!(
            classify(
                "events-2026-01-10",
                expected.by_doc.get(&("1".into(), "1:2026-01-10".into()))
            ),
            Verdict::Orphan
        );
        assert_eq!(
            classify(
                "events-2026-02-10",
                expected.by_doc.get(&("1".into(), "1:2026-02-10".into()))
            ),
            Verdict::Ok
        );
        // When a live row renders this index with a `_id` not present on the page,
        // flag a rendering mismatch instead of deleting the other document.
        let same_idx = build_expected([("1".into(), "1:2026-02-10".into(), "events".into())]);
        let empty_matched = HashMap::new();
        assert!(
            unmatched_live_id_reason(&same_idx, &empty_matched, "1", "events").is_some(),
            "missing rendered _id in same index must refuse delete"
        );
        let mut with_live = HashMap::new();
        with_live.insert("1".into(), BTreeSet::from(["1:2026-02-10".into()]));
        assert!(
            unmatched_live_id_reason(&same_idx, &with_live, "1", "events").is_none(),
            "stale sibling may be deleted when the live row's _id is present"
        );
        assert!(
            unmatched_live_id_reason(&expected, &empty_matched, "1", "events-2026-01-10").is_none(),
            "live row in another templated index must not block deleting the orphan"
        );
    }

    #[test]
    fn keys_render_the_way_a_text_cast_does() {
        assert_eq!(render_key(&json!(42)), "42");
        assert_eq!(render_key(&json!("abc")), "abc", "no JSON quotes around it");
        assert_eq!(render_key(&json!("42")), "42");
    }

    #[test]
    fn identifiers_are_quoted() {
        assert_eq!(qualify("we\"ird.tbl"), "\"we\"\"ird\".\"tbl\"");
        assert_eq!(qualify("plain"), "\"plain\"");
    }

    #[test]
    fn a_document_is_judged_by_where_its_row_would_file_it() {
        let acme = BTreeSet::from(["events-acme".to_string()]);
        let globex = BTreeSet::from(["events-globex".to_string()]);
        assert_eq!(classify("events-acme", None), Verdict::Orphan);
        assert_eq!(classify("events-acme", Some(&acme)), Verdict::Ok);
        assert_eq!(
            classify("events-acme", Some(&globex)),
            Verdict::Stray {
                belongs_in: "events-globex".into()
            }
        );
    }

    #[test]
    fn a_key_two_live_rows_share_is_at_home_in_both_their_indices() {
        // a composite real key with one declared key column: (acme, 1) and
        // (globex, 1) are two rows, two documents, one key
        let expected = build_expected([
            (
                "1".to_string(),
                "acme:1".to_string(),
                "events-acme".to_string(),
            ),
            (
                "1".to_string(),
                "globex:1".to_string(),
                "events-globex".to_string(),
            ),
            (
                "2".to_string(),
                "acme:2".to_string(),
                "events-acme".to_string(),
            ),
        ]);
        assert_eq!(
            classify(
                "events-acme",
                expected.by_doc.get(&("1".into(), "acme:1".into()))
            ),
            Verdict::Ok
        );
        assert_eq!(
            classify(
                "events-globex",
                expected.by_doc.get(&("1".into(), "globex:1".into()))
            ),
            Verdict::Ok
        );
        assert_eq!(
            classify(
                "events-globex",
                expected.by_doc.get(&("2".into(), "acme:2".into()))
            ),
            Verdict::Stray {
                belongs_in: "events-acme".into()
            }
        );
        assert_eq!(
            classify(
                "events-acme",
                expected.by_doc.get(&("3".into(), "acme:3".into()))
            ),
            Verdict::Orphan
        );
        assert_eq!(
            classify(
                "events-acme",
                expected.by_doc.get(&("1".into(), "deleted:1".into()))
            ),
            Verdict::Orphan
        );
    }

    fn template(spec: &str) -> IndexTarget {
        IndexTarget::Template {
            spec: spec.into(),
            template: pg2osync_engine::mapping::IdTemplate::parse(spec, &["id".into()])
                .expect("a usable template"),
            alias: None,
        }
    }

    /// The index the stream files a row under, from the bytes pgoutput sends
    /// for it: the same decoder, the same template, the same raw row.
    fn streamed(target: &IndexTarget, oid: u32, wal: &str) -> Result<String, String> {
        use pg2osync_source::pgoutput::{
            Relation, RelationColumn, ReplicaIdentity, Tuple, TupleValue,
        };
        let rel = Relation {
            rel_id: 1,
            schema: "public".into(),
            name: "events".into(),
            replica_identity: ReplicaIdentity::Full,
            columns: vec![
                RelationColumn {
                    name: "id".into(),
                    type_oid: 23,
                    typmod: -1,
                    in_replica_identity: true,
                },
                RelationColumn {
                    name: "tenant".into(),
                    type_oid: oid,
                    typmod: -1,
                    in_replica_identity: true,
                },
            ],
        };
        let tuple = Tuple(vec![
            TupleValue::Text(b"1".to_vec()),
            TupleValue::Text(wal.as_bytes().to_vec()),
        ]);
        let change = pg2osync_source::docbuild::build_row_change(
            &rel,
            pg2osync_source::docbuild::Incoming::Insert(tuple),
            Some(&["id".to_string()]),
            false,
        )
        .expect("a decodable row");
        let pg2osync_core::event::RowKind::Insert { doc, .. } = change.kind else {
            unreachable!("an insert was built");
        };
        target.render(&doc)
    }

    #[test]
    fn reconcile_renders_the_index_the_stream_renders() {
        let target = template("events-{tenant}");
        // (type oid, what pgoutput sends, what a ::text cast reads back):
        // int4, numeric, bool, date, text. A bool is `t` on the wire and
        // `true` as text, which is exactly where two decoders could part.
        let cases: [(u32, &str, &str); 5] = [
            (23, "42", "42"),
            (1700, "10", "10"),
            (16, "t", "true"),
            (1082, "2024-01-31", "2024-01-31"),
            (25, "acme", "acme"),
        ];
        for (oid, wal, text) in cases {
            let ours = render_row(&target, &[("tenant".into(), oid)], &[Some(text.into())])
                .map_err(|e| e.to_string());
            assert_eq!(ours, streamed(&target, oid, wal), "type {oid}");
        }
        assert_eq!(
            render_row(&target, &[("tenant".into(), 16)], &[Some("true".into())])
                .expect("a usable name"),
            "events-true"
        );
        // a fractional numeric renders a name the target refuses, and both
        // sides have to refuse it rather than one of them inventing a name
        let ours = render_row(&target, &[("tenant".into(), 1700)], &[Some("10.5".into())]);
        assert!(ours.is_err());
        assert!(streamed(&target, 1700, "10.5").is_err());
    }

    #[test]
    fn a_row_with_a_null_index_column_is_an_error_not_a_name() {
        let target = template("events-{tenant}");
        assert!(render_row(&target, &[("tenant".into(), 25)], &[None]).is_err());
    }

    #[test]
    fn a_fixed_index_renders_itself_whatever_the_row() {
        let target = IndexTarget::Static("users".into());
        assert_eq!(render_row(&target, &[], &[]).expect("a name"), "users");
    }

    fn hits(keys: &[i64]) -> Vec<pg2osync_core::sink::ScannedKey> {
        keys.iter()
            .enumerate()
            .map(|(n, key)| pg2osync_core::sink::ScannedKey {
                id: format!("doc{n}"),
                key: json!(key),
                routing: None,
                concurrency: Some((n as u64 + 1, 1)),
            })
            .collect()
    }

    #[test]
    fn a_key_split_by_the_page_end_is_left_whole_for_the_next_page() {
        // (acme, 1000) and (globex, 1000) in one index share key 1000; resuming
        // after 1000 would skip whichever copy the page did not reach
        let (judged, after) = settle_page(&hits(&[998, 999, 1000]), 2).expect("progress");
        assert_eq!(judged, 2);
        assert_eq!(after, Some(json!(999)));
        let (judged, after) = settle_page(&hits(&[998, 1000, 1000]), 2).expect("progress");
        assert_eq!(
            judged, 1,
            "every copy of the last key waits for the next page"
        );
        assert_eq!(after, Some(json!(998)));
    }

    #[test]
    fn a_short_page_is_the_last_and_is_judged_whole() {
        let (judged, after) = settle_page(&hits(&[1, 2, 2]), 3).expect("progress");
        assert_eq!(judged, 3);
        assert_eq!(after, Some(json!(2)));
    }

    #[test]
    fn exactly_the_limit_of_one_key_still_fits() {
        // the documented limit is "more than" the page size; a page that is
        // only the limit's worth of one key has to settle, alone or followed
        let (judged, after) = settle_page(&hits(&[7, 7, 7]), 3).expect("fits");
        assert_eq!(judged, 3);
        assert_eq!(after, Some(json!(7)));
        let (judged, after) = settle_page(&hits(&[7, 7, 7, 8]), 3).expect("fits");
        assert_eq!(judged, 3);
        assert_eq!(after, Some(json!(7)));
    }

    #[test]
    fn a_full_page_of_one_key_is_an_error_not_a_skip() {
        assert!(settle_page(&hits(&[7, 7, 7, 7]), 3).is_err());
    }

    fn found(index: &str, orphan: &str, stray: &str) -> Report {
        let mut report = Report::empty(index.into());
        report.scanned = 2;
        report.record_orphan(orphan.into(), None);
        report.record_stray(stray.into(), Some("r".into()), "events-elsewhere".into());
        report
    }

    #[tokio::test]
    async fn a_failing_later_index_deletes_nothing_from_the_earlier_ones() {
        let deleted_indices = std::cell::RefCell::new(Vec::new());
        let outcome = walk_then_delete(
            vec!["events-acme".into(), "events-globex".into()],
            |index| async move {
                if index == "events-acme" {
                    Ok(found(&index, "1", "2"))
                } else {
                    anyhow::bail!("cannot page index {index}")
                }
            },
            true,
            |index| async {
                deleted_indices.borrow_mut().push(index);
                Ok(DeleteSummary::default())
            },
        )
        .await;
        assert!(outcome.is_err());
        assert!(
            deleted_indices.borrow().is_empty(),
            "a walk that did not finish must not act on what it saw so far"
        );
    }

    #[tokio::test]
    async fn a_finished_walk_deletes_every_index_with_drift_and_bounds_examples() {
        let deleted_indices = std::cell::RefCell::new(Vec::new());
        let reports = walk_then_delete(
            vec![
                "events-acme".into(),
                "events-clean".into(),
                "events-globex".into(),
            ],
            |index| async move {
                if index == "events-clean" {
                    return Ok(Report::empty(index));
                }
                let mut report = found(&index, "1", "2");
                for i in 0..50 {
                    report.record_orphan(format!("extra-{i}"), None);
                }
                Ok(report)
            },
            true,
            |index| async {
                deleted_indices.borrow_mut().push(index);
                Ok(DeleteSummary {
                    deleted: 50,
                    skipped: 1,
                    conflicts: 0,
                    rejected: 0,
                })
            },
        )
        .await
        .expect("the walk finished");
        assert_eq!(reports.len(), 3);
        assert_eq!(reports[0].orphaned_count, 51);
        assert_eq!(reports[0].removed_count, 50);
        assert_eq!(reports[0].orphaned.len(), MAX_REPORT_EXAMPLES);
        assert_eq!(
            deleted_indices.into_inner(),
            vec!["events-acme".to_string(), "events-globex".to_string()]
        );
    }

    #[tokio::test]
    async fn skipped_and_conflict_counts_are_recorded_on_the_report() {
        let reports = walk_then_delete(
            vec!["events-acme".into()],
            |index| async move { Ok(found(&index, "1", "2")) },
            true,
            |_index| async {
                Ok(DeleteSummary {
                    deleted: 1,
                    skipped: 2,
                    conflicts: 3,
                    rejected: 0,
                })
            },
        )
        .await
        .expect("recheck spared live row");
        assert_eq!(reports[0].removed_count, 1);
        assert_eq!(reports[0].skipped, 2);
        assert_eq!(reports[0].conflicts, 3);
    }

    #[tokio::test]
    async fn refresh_for_reconcile_handles_auth_and_closed_indices() {
        struct RefreshSink(std::sync::Mutex<Result<(), pg2osync_core::CoreError>>);
        #[async_trait::async_trait]
        impl Sink for RefreshSink {
            async fn ensure_ready(
                &self,
                _: &[pg2osync_core::sink::IndexSpec],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, pg2osync_core::CoreError> {
                Ok(vec![])
            }
            async fn write(
                &self,
                _: Vec<pg2osync_core::sink::LsnOp>,
            ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::SinkAck::written(None))
            }
            async fn truncate_index(
                &self,
                _: &str,
                _: Option<u64>,
                _: Option<(&str, &str)>,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn refresh(&self, _: &[String]) -> Result<(), pg2osync_core::CoreError> {
                match &*self.0.lock().unwrap() {
                    Ok(()) => Ok(()),
                    Err(pg2osync_core::CoreError::SinkAuth(s)) => {
                        Err(pg2osync_core::CoreError::SinkAuth(s.clone()))
                    }
                    Err(e) => Err(pg2osync_core::CoreError::Sink(e.to_string())),
                }
            }
            async fn write_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::Checkpoint,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn write_lease(
                &self,
                _: &pg2osync_core::checkpoint::Lease,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn clear_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn health(
                &self,
            ) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), pg2osync_core::CoreError>
            {
                Ok((vec![], 0))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), pg2osync_core::CoreError> {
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
                pg2osync_core::CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError>
            {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, pg2osync_core::CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, Value)>, pg2osync_core::error::CoreError> {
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

        let auth_sink = RefreshSink(std::sync::Mutex::new(Err(
            pg2osync_core::CoreError::SinkAuth("http 403".into()),
        )));
        let warn = refresh_for_reconcile(&auth_sink, "orders", false)
            .await
            .expect("report mode warns on 403 and continues");
        assert!(warn.unwrap().contains("http 403"));
        let err = refresh_for_reconcile(&auth_sink, "orders", true)
            .await
            .expect_err("delete mode refuses on 403");
        assert!(err.to_string().contains("indices:admin/refresh"), "{err}");

        let closed_sink = RefreshSink(std::sync::Mutex::new(Err(pg2osync_core::CoreError::Sink(
            "http 400 index_closed_exception".into(),
        ))));
        let err = refresh_for_reconcile(&closed_sink, "orders", false)
            .await
            .expect_err("closed index always errors");
        assert!(
            format!("{err:#}").contains("index_closed_exception"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn a_candidate_without_seq_no_is_refused() {
        let err = build_conditional_deletes(&[Candidate {
            index: "orders".into(),
            id: "1".into(),
            key: "1".into(),
            routing: None,
            concurrency: None,
        }])
        .expect_err("must never issue an unguarded delete");
        assert!(err.to_string().contains("_seq_no"), "{err}");
    }

    #[tokio::test]
    async fn without_delete_a_finished_walk_writes_nothing() {
        let deleted_indices = std::cell::RefCell::new(Vec::new());
        walk_then_delete(
            vec!["events-acme".into()],
            |index| async move { Ok(found(&index, "1", "2")) },
            false,
            |index| async {
                deleted_indices.borrow_mut().push(index);
                Ok(DeleteSummary::default())
            },
        )
        .await
        .expect("the walk finished");
        assert!(deleted_indices.borrow().is_empty());
    }

    #[tokio::test]
    async fn permanent_delete_refusals_fail_reconcile() {
        use pg2osync_core::sink::ConditionalDeleteOutcome;
        struct RejectingSink;
        #[async_trait::async_trait]
        impl Sink for RejectingSink {
            async fn ensure_ready(
                &self,
                _: &[pg2osync_core::sink::IndexSpec],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, pg2osync_core::CoreError> {
                Ok(vec![])
            }
            async fn write(
                &self,
                _: Vec<pg2osync_core::sink::LsnOp>,
            ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::SinkAck::written(None))
            }
            async fn delete_if_unchanged(
                &self,
                deletes: Vec<ConditionalDelete>,
            ) -> Result<ConditionalDeleteOutcome, pg2osync_core::CoreError> {
                Ok(ConditionalDeleteOutcome {
                    deleted: 0,
                    conflicts: 0,
                    rejected: vec![(
                        deletes[0].index.clone(),
                        deletes[0].id.clone(),
                        "forbidden".into(),
                    )],
                })
            }
            async fn truncate_index(
                &self,
                _: &str,
                _: Option<u64>,
                _: Option<(&str, &str)>,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn refresh(&self, _: &[String]) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn write_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::Checkpoint,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn write_lease(
                &self,
                _: &pg2osync_core::checkpoint::Lease,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn clear_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn health(
                &self,
            ) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), pg2osync_core::CoreError> {
                Err(pg2osync_core::CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), pg2osync_core::CoreError>
            {
                Err(pg2osync_core::CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), pg2osync_core::CoreError> {
                Err(pg2osync_core::CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                pg2osync_core::CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError>
            {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, pg2osync_core::CoreError> {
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
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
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

        let op = ConditionalDelete {
            index: "orders".into(),
            id: "1".into(),
            routing: None,
            if_seq_no: 1,
            if_primary_term: 1,
        };
        let summary = delete_orphans(&RejectingSink, vec![op])
            .await
            .expect("delete_orphans returns rejected count");
        assert_eq!(
            summary.rejected, 1,
            "reconcile must fail when deletes were refused"
        );
        let err = walk_then_delete(
            vec!["orders".into()],
            |index| async move { Ok(found(&index, "1", "2")) },
            true,
            |_index| async { Ok(summary) },
        )
        .await
        .err()
        .expect("reconcile must exit with an error when deletes were refused");
        assert!(err.to_string().contains("1"), "{err}");
    }

    #[tokio::test]
    async fn reconcile_delete_preserves_reinserted_row_via_concurrency_token() {
        use pg2osync_core::sink::ConditionalDeleteOutcome;
        // Simulate a row scanned as orphan at (seq_no=5, primary_term=1), then
        // re-inserted by the live stream before delete_if_unchanged runs.
        struct ConflictSink;
        #[async_trait::async_trait]
        impl Sink for ConflictSink {
            async fn ensure_ready(
                &self,
                _: &[pg2osync_core::sink::IndexSpec],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, pg2osync_core::CoreError> {
                Ok(vec![])
            }
            async fn write(
                &self,
                _: Vec<pg2osync_core::sink::LsnOp>,
            ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::SinkAck::written(None))
            }
            async fn delete_if_unchanged(
                &self,
                deletes: Vec<ConditionalDelete>,
            ) -> Result<ConditionalDeleteOutcome, pg2osync_core::CoreError> {
                assert_eq!(deletes[0].if_seq_no, 5);
                assert_eq!(deletes[0].if_primary_term, 1);
                Ok(ConditionalDeleteOutcome {
                    deleted: 0,
                    conflicts: 1,
                    rejected: vec![],
                })
            }
            async fn truncate_index(
                &self,
                _: &str,
                _: Option<u64>,
                _: Option<(&str, &str)>,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn refresh(&self, _: &[String]) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn write_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::Checkpoint,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn write_lease(
                &self,
                _: &pg2osync_core::checkpoint::Lease,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn clear_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), pg2osync_core::CoreError>
            {
                Ok((vec![], 0))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), pg2osync_core::CoreError> {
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
                pg2osync_core::CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError>
            {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, pg2osync_core::CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            async fn health(
                &self,
            ) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::Health::Up)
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
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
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

        let candidate = Candidate {
            index: "orders".into(),
            id: "1".into(),
            key: "1".into(),
            routing: None,
            concurrency: Some((5, 1)),
        };
        let deletes = build_conditional_deletes(&[candidate]).expect("guarded delete built");
        let summary = delete_orphans(&ConflictSink, deletes)
            .await
            .expect("version conflict is not an error");
        assert_eq!(summary.deleted, 0);
        assert_eq!(summary.conflicts, 1);
        assert_eq!(summary.rejected, 0);

        let unguarded = Candidate {
            index: "orders".into(),
            id: "2".into(),
            key: "2".into(),
            routing: None,
            concurrency: None,
        };
        let err = build_conditional_deletes(&[unguarded])
            .expect_err("must refuse delete without _seq_no/_primary_term");
        assert!(err.to_string().contains("_seq_no"), "{err}");
    }

    #[tokio::test]
    async fn reconcile_delete_removes_document_resurrected_by_late_bulk() {
        use pg2osync_core::sink::ConditionalDeleteOutcome;
        // Simulate row 42 deleted in source while a late expired resnapshot bulk
        // resurrected it at (seq_no=7, primary_term=1). reconcile --delete scans
        // it, sees it missing from source, and removes it conditionally.
        struct StoreSink(std::sync::Mutex<HashMap<String, (u64, u64)>>);
        #[async_trait::async_trait]
        impl Sink for StoreSink {
            async fn ensure_ready(
                &self,
                _: &[pg2osync_core::sink::IndexSpec],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, pg2osync_core::CoreError> {
                Ok(vec![])
            }
            async fn write(
                &self,
                _: Vec<pg2osync_core::sink::LsnOp>,
            ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::SinkAck::written(None))
            }
            async fn delete_if_unchanged(
                &self,
                deletes: Vec<ConditionalDelete>,
            ) -> Result<ConditionalDeleteOutcome, pg2osync_core::CoreError> {
                let mut docs = self.0.lock().unwrap();
                let mut deleted = 0;
                let mut conflicts = 0;
                for d in deletes {
                    match docs.get(&d.id).copied() {
                        Some((s, t)) if s == d.if_seq_no && t == d.if_primary_term => {
                            docs.remove(&d.id);
                            deleted += 1;
                        }
                        Some(_) => conflicts += 1,
                        None => {}
                    }
                }
                Ok(ConditionalDeleteOutcome {
                    deleted,
                    conflicts,
                    rejected: vec![],
                })
            }
            async fn truncate_index(
                &self,
                _: &str,
                _: Option<u64>,
                _: Option<(&str, &str)>,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn refresh(&self, _: &[String]) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn write_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::Checkpoint,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_checkpoint(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn write_lease(
                &self,
                _: &pg2osync_core::checkpoint::Lease,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn read_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError>
            {
                Ok(None)
            }
            async fn clear_lease(
                &self,
                _: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), pg2osync_core::CoreError> {
                Ok(())
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), pg2osync_core::CoreError>
            {
                Ok((vec![], 0))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), pg2osync_core::CoreError> {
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
                pg2osync_core::CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError>
            {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, pg2osync_core::CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            async fn health(
                &self,
            ) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
                Ok(pg2osync_core::sink::Health::Up)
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
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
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

        let store = StoreSink(std::sync::Mutex::new(HashMap::from([(
            "42".into(),
            (7, 1),
        )])));
        let candidate = Candidate {
            index: "orders".into(),
            id: "42".into(),
            key: "42".into(),
            routing: None,
            concurrency: Some((7, 1)),
        };
        let deletes = build_conditional_deletes(&[candidate]).expect("guarded delete built");
        let summary = delete_orphans(&store, deletes)
            .await
            .expect("orphan delete succeeds");
        assert_eq!(summary.deleted, 1);
        assert_eq!(summary.conflicts, 0);
        assert_eq!(summary.rejected, 0);
        assert!(
            store.0.lock().unwrap().is_empty(),
            "document resurrected by late expired resnapshot bulk must be removed"
        );
    }
}
