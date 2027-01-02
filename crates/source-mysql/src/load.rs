//! Initial load for the MySQL source.
//!
//! A table is read in primary-key chunks, each chunk its own statement, rather
//! than every table inside one `START TRANSACTION WITH CONSISTENT SNAPSHOT`.
//! What makes that safe is not snapshot consistency: it is that the binlog
//! coordinate is read *before* the first chunk and the stream runs from it, so
//! anything a chunk missed or read stale is still in the binlog and is replayed
//! onto an idempotent, versioned write.
//!
//! Chunks are read *in key order*, which is the opposite of the PostgreSQL
//! loader and for the opposite reason: InnoDB's clustered index is the table, so
//! `WHERE key > cursor ORDER BY key LIMIT n` is an ordered walk of the rows
//! themselves. Nothing has to be sampled in advance, and each chunk's last key
//! is the next chunk's cursor — which makes the resume point exact rather than
//! dependent on a sample being reproducible.

use crate::catalog::{self, TableSchema};
use crate::connection::MySqlConnection;
use crate::error::{Context as _, MySqlError, Result};
use crate::typemap::ValueShape;
use pg2osync_core::checkpoint::StreamId;
use pg2osync_core::children::ChildSpec;
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use pg2osync_core::load::{
    LoadCursor, LoadManifest, LoadProgress, LoadScope, load_manifest_key, load_progress_key_gen,
};
use pg2osync_core::sink::Sink;
use tokio::sync::watch;

/// Rows between synthetic commit boundaries. A large chunk would otherwise
/// buffer entirely in the engine before the first flush.
const ROWS_PER_BOUNDARY: u64 = 5_000;

/// Serialises all in-process read-modify-write updates to one stream's
/// `LoadManifest` so a running load can never overwrite a concurrent hot
/// remove or generation change. Cross-process fencing is provided by the
/// sink's write guard (lease).
#[derive(Clone, Debug, Default)]
pub struct ManifestMutex(std::sync::Arc<tokio::sync::Mutex<()>>);

impl ManifestMutex {
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.0.lock().await
    }
}

/// Apply one table's completion to the freshly read manifest under
/// `manifest_lock`, refusing stale completions if the table was removed or its
/// generation or anchor changed while it was loading.
pub async fn complete_table_in_manifest(
    sink: &dyn Sink,
    manifest_key: &str,
    manifest_lock: &ManifestMutex,
    qualified: &str,
    table_gen: u64,
    initial_anchor: Option<&str>,
    sweep_blocked: Option<(u64, String)>,
) -> Result<()> {
    let _guard = manifest_lock.lock().await;
    let mut current = sink
        .read_state(manifest_key)
        .await?
        .as_ref()
        .and_then(LoadManifest::from_doc)
        .ok_or_else(|| {
            MySqlError::Config(format!(
                "refusing load completion for {qualified}: load manifest disappeared while loading"
            ))
        })?;
    let Some(st) = current.table_states.get(qualified) else {
        tracing::warn!(target: "pg2osync::load",
            "refusing load completion for {qualified}: table was removed from the manifest while loading");
        return Err(MySqlError::Config(format!(
            "refusing load completion for {qualified}: table was removed from the manifest while loading"
        )));
    };
    if st.generation != table_gen || st.anchor.as_deref() != initial_anchor {
        tracing::warn!(target: "pg2osync::load",
            "refusing stale load completion for {qualified}: expected gen={table_gen} anchor={initial_anchor:?}, \
             manifest holds gen={} anchor={:?}",
            st.generation, st.anchor);
        return Err(MySqlError::Config(format!(
            "refusing stale load completion for {qualified}: manifest entry changed while loading \
             (gen {} -> {}, anchor {:?} -> {:?})",
            table_gen, st.generation, initial_anchor, st.anchor
        )));
    }
    match sweep_blocked {
        Some((border, reason)) => {
            current.mark_table_loaded_sweep_blocked(qualified, table_gen, border, reason);
        }
        None => {
            current.mark_table_loaded(qualified, table_gen);
        }
    }
    sink.write_state(manifest_key, &current.to_doc()).await?;
    Ok(())
}

/// Stream every configured table into the engine channel, chunk by chunk.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    conn: &mut MySqlConnection,
    tables: &[(String, String)],
    chunk_rows: u64,
    tx: &pg2osync_core::EventSender,
    sink: &dyn Sink,
    stream: &StreamId,
    load_done: watch::Receiver<u64>,
    scope: &LoadScope,
    children: &std::collections::HashMap<(String, String), Vec<ChildSpec>>,
    aggregates: &std::collections::HashMap<
        (String, String),
        Vec<pg2osync_core::aggregate::AggregateSpec>,
    >,
    version_base: u64,
    append_only: &std::collections::HashSet<(String, String)>,
    rate_cap: Option<u32>,
    manifest_lock: &ManifestMutex,
) -> Result<()> {
    run_with_hooks(
        conn,
        tables,
        chunk_rows,
        tx,
        sink,
        stream,
        load_done,
        scope,
        children,
        aggregates,
        version_base,
        append_only,
        rate_cap,
        Some(manifest_lock),
        &|_| {},
        &|| {},
    )
    .await
}

/// Like [`run`], with chunk start/end hooks so a concurrent resnapshot can
/// stop immediately with the active key range before `index.gc_deletes` expires.
#[allow(clippy::too_many_arguments)]
pub async fn run_with_hooks(
    conn: &mut MySqlConnection,
    tables: &[(String, String)],
    chunk_rows: u64,
    tx: &pg2osync_core::EventSender,
    sink: &dyn Sink,
    stream: &StreamId,
    mut load_done: watch::Receiver<u64>,
    scope: &LoadScope,
    children: &std::collections::HashMap<(String, String), Vec<ChildSpec>>,
    // Aggregates keyed by parent, read once per aggregate per chunk — the same
    // grouped query the stream runs, so the number a load writes and the one a
    // re-fetch writes come from one place.
    aggregates: &std::collections::HashMap<
        (String, String),
        Vec<pg2osync_core::aggregate::AggregateSpec>,
    >,
    // Added to every coordinate to make a version, so a load that runs after a
    // failover writes in the same generation the stream does. Without it these
    // rows would carry versions from the previous server's numbering and the
    // target would refuse them.
    version_base: u64,
    // Tables declared `append_only`: read without a primary key, whole, and
    // with no key on their rows.
    append_only: &std::collections::HashSet<(String, String)>,
    // The engine enforces this; the loader only reports it, so a rate far below
    // what the server could give is explained on the line that shows it.
    rate_cap: Option<u32>,
    manifest_lock: Option<&ManifestMutex>,
    on_chunk_start: &(dyn Fn(&str) + Sync),
    on_chunk_done: &(dyn Fn() + Sync),
) -> Result<()> {
    // No explicit transaction, and READ COMMITTED so that an implicit one
    // cannot outlive its statement either. A read view held for the length of a
    // load is what blocks InnoDB's purge, and the purge blocking is not a
    // slowdown — it stops.
    conn.query_text_rows("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await
        .catalog_ctx(|| "cannot set the load session's isolation level".into())?;

    let chunk_rows = chunk_rows.max(1);
    // The version of every row this run copies, taken once, before the first
    // chunk that has anything to read.
    let mut position = None;
    // One sequence for the whole load, and for anything else reading down the
    // same channel: a mark only has to be increasing, and a single sequence
    // keeps the wait condition a comparison.
    let marks = &scope.marks;
    let use_manifest = scope.resumable;
    let configured_names: Vec<String> = tables.iter().map(|(s, t)| format!("{s}.{t}")).collect();
    let manifest_key = load_manifest_key(stream);
    let local_lock = ManifestMutex::default();
    let manifest_lock = manifest_lock.unwrap_or(&local_lock);
    let manifest_snapshot = if use_manifest {
        let _guard = manifest_lock.lock().await;
        let existing = sink
            .read_state(&manifest_key)
            .await?
            .as_ref()
            .and_then(LoadManifest::from_doc);
        if scope.only.is_some() {
            let prev = existing.ok_or_else(|| {
                MySqlError::Config(
                    "load manifest is missing for an added table; reconcile it before loading"
                        .into(),
                )
            })?;
            Some(prev)
        } else {
            let (next, changed) = match existing {
                Some(prev) => {
                    let (m, _, changed) =
                        prev.reconcile_with_anchor(&configured_names, None, scope.anchor.clone());
                    (m, changed)
                }
                None => (
                    LoadManifest::new_for_tables_from(
                        &configured_names,
                        1,
                        None,
                        scope.anchor.clone(),
                    ),
                    true,
                ),
            };
            if changed {
                sink.write_state(&manifest_key, &next.to_doc()).await?;
            }
            Some(next)
        }
    } else {
        None
    };

    for (schema, table) in tables {
        let qualified = format!("{schema}.{table}");
        if !scope.covers(&qualified) {
            continue;
        }
        let sweep_border = manifest_snapshot
            .as_ref()
            .and_then(|m| m.table_sweep_border(&qualified));
        let existing_blocked = manifest_snapshot
            .as_ref()
            .and_then(|m| m.table_sweep_blocked(&qualified))
            .map(str::to_string);
        let table_loaded = manifest_snapshot
            .as_ref()
            .is_some_and(|m| m.is_table_loaded(&qualified));
        if table_loaded && sweep_border.is_none() {
            tracing::info!(target: "pg2osync::load",
                "{qualified} is marked loaded in the manifest; skipping");
            continue;
        }
        let table_gen = match &manifest_snapshot {
            Some(m) => m.table_generation(&qualified),
            None => scope.generation,
        };
        let initial_anchor = manifest_snapshot
            .as_ref()
            .and_then(|m| m.table_anchor(&qualified))
            .map(str::to_string);
        let expected_anchor: Option<String> =
            initial_anchor.clone().or_else(|| scope.anchor.clone());
        let progress_key = load_progress_key_gen(stream, &qualified, table_gen);
        let resolved = catalog::table_schema(
            conn,
            schema,
            table,
            append_only.contains(&(schema.clone(), table.clone())),
        )
        .await?;
        let specs = children
            .get(&(schema.clone(), table.clone()))
            .cloned()
            .unwrap_or_default();
        let agg_specs = aggregates
            .get(&(schema.clone(), table.clone()))
            .cloned()
            .unwrap_or_default();
        let held_back = !specs.is_empty() || !agg_specs.is_empty();

        let stored = if scope.resumable && !table_loaded {
            let raw = sink
                .read_state(&progress_key)
                .await?
                .as_ref()
                .and_then(LoadProgress::from_doc);
            match raw {
                Some(p)
                    if expected_anchor.is_some()
                        && p.anchor.as_deref() != expected_anchor.as_deref() =>
                {
                    tracing::warn!(target: "pg2osync::load",
                        "ignoring load progress {progress_key} for {qualified}: \
                         stored anchor {:?} does not match current load anchor {:?}",
                        p.anchor, expected_anchor);
                    None
                }
                other => other,
            }
        } else {
            None
        };
        let chunks_already_done =
            table_loaded || (use_manifest && stored.as_ref().is_some_and(|p| p.finished));
        let mut cursor: Option<Vec<String>> = match stored {
            // Only the manifest can skip a table in manifest mode; a finished
            // progress doc for the current generation only means chunk reading
            // completed before the sweep/manifest update finished.
            Some(p) if p.finished && !use_manifest => {
                tracing::info!(target: "pg2osync::load",
                    "{qualified} was fully loaded by an earlier run; skipping");
                continue;
            }
            Some(LoadProgress {
                cursor: LoadCursor::After(key),
                ..
            }) if !key.is_empty() && !chunks_already_done => {
                tracing::info!(target: "pg2osync::load",
                    "resuming the load of {qualified} after key {}", key.join(", "));
                Some(key)
            }
            _ => None,
        };

        // A key we cannot carry from one chunk to the next cannot be a cursor,
        // so such a table is read in one statement — as is an append-only
        // table, which has no key at all. One statement is still one read
        // view, which is the whole difference from a snapshot spanning every
        // table.
        let unusable_key: Vec<&str> = resolved
            .pk_columns
            .iter()
            .filter(|name| {
                !resolved
                    .columns
                    .iter()
                    .find(|c| &c.name == *name)
                    .is_some_and(|c| cursor_safe(&c.shape))
            })
            .map(String::as_str)
            .collect();
        let chunked = unusable_key.is_empty() && !resolved.pk_columns.is_empty();
        if !unusable_key.is_empty() {
            tracing::warn!(target: "pg2osync::load",
                "{qualified} is read in one statement: its key column(s) {} cannot carry \
                 a cursor from one chunk to the next",
                unusable_key.join(", "));
        }
        if !chunked {
            cursor = None;
        }

        let started = std::time::Instant::now();
        let mut count: u64 = 0;
        let mut chunks: u64 = 0;
        if !chunks_already_done {
            let (file, pos) = match &position {
                Some(taken) => taken,
                None => {
                    let mut server = crate::position::Server::connect(conn).await?;
                    let taken =
                        crate::position::copy_position(&mut server, scope.waiting.as_deref())
                            .await?;
                    position.insert(taken)
                }
            };
            loop {
                // The position the copy began at becomes the version of every
                // document a chunk produces: everything up to it can be read. A change committed after this point
                // necessarily has a higher position, so it wins at the target
                // whichever order the two arrive in — which is what allows the load
                // to run beside the stream. It is a version only: these rows still
                // never advance the checkpoint.
                let label = match cursor.as_deref() {
                    Some(keys) if !keys.is_empty() => format!("after {}", keys.join(",")),
                    _ => "start".into(),
                };
                on_chunk_start(&label);
                let version = Some(catalog::version(version_base, file, *pos));
                let sql = chunk_statement(
                    schema,
                    table,
                    &resolved,
                    cursor.as_deref(),
                    chunked.then_some(chunk_rows),
                    scope.filter.as_deref(),
                    scope.table_filter(&format!("{schema}.{table}")),
                );

                let mut rows = conn.text_query(&sql).await.catalog_ctx(|| {
                    format!("initial load of {qualified} failed reading a chunk")
                })?;
                let mut in_chunk: u64 = 0;
                let mut last: Option<Vec<String>> = None;
                // Held only when there are collections to attach: their read needs the
                // connection this chunk is still using, and one query for the chunk is
                // the whole point. Without children the rows go straight out, as
                // before.
                let mut held: Vec<RowChange> = Vec::new();
                while let Some(row) = rows.next().await? {
                    in_chunk += 1;
                    count += 1;
                    if chunked {
                        last = key_literals(&resolved, &row);
                    }
                    let (doc, pk) = catalog::build_document(&resolved, &row);
                    let change = RowChange {
                        schema: schema.clone(),
                        table: table.clone(),
                        kind: RowKind::Insert { pk, doc },
                        version,
                    };
                    if !held_back {
                        tx.send(ChangeEvent::Row(change)).await.map_err(|_| {
                            MySqlError::LoadInterrupted(
                                "engine closed during the initial load".into(),
                            )
                        })?;
                        if count.is_multiple_of(ROWS_PER_BOUNDARY) {
                            send_boundary(tx).await?;
                        }
                    } else {
                        held.push(change);
                    }
                }
                // The cursor's borrow of the connection ends with the loop above,
                // which is what leaves the connection free to read the collections.
                if held_back {
                    attach_to_chunk(conn, &specs, &mut held).await?;
                    crate::aggregate::attach_aggregates(conn, &agg_specs, &mut held).await?;
                    for (nth, change) in held.into_iter().enumerate() {
                        tx.send(ChangeEvent::Row(change)).await.map_err(|_| {
                            MySqlError::LoadInterrupted(
                                "engine closed during the initial load".into(),
                            )
                        })?;
                        if (nth as u64 + 1).is_multiple_of(ROWS_PER_BOUNDARY) {
                            send_boundary(tx).await?;
                        }
                    }
                }
                chunks += 1;
                send_boundary(tx).await?;

                // Strict order: rows, then the mark, then the progress document. A
                // crash anywhere in it can only lose the chunk and redo it, which an
                // idempotent write makes free — the reverse order would claim a
                // chunk that was never written.
                let mark = marks.next();
                tx.send(ChangeEvent::LoadMark(mark)).await.map_err(|_| {
                    MySqlError::LoadInterrupted("engine closed during the initial load".into())
                })?;
                load_done
                    .wait_for(|written| *written >= mark)
                    .await
                    .map_err(|_| {
                        MySqlError::LoadInterrupted(
                            "engine stopped before the chunk was written".into(),
                        )
                    })?;
                on_chunk_done();

                // A short chunk is the last one: there is nothing past its final
                // key that this statement could have left behind. A full chunk that
                // yielded no cursor cannot be continued, and treating that as the
                // end would silently load part of a table.
                let finished = !chunked || in_chunk < chunk_rows;
                if !finished && last.is_none() {
                    return Err(MySqlError::Config(format!(
                        "{qualified}: a full chunk produced no key to continue from, \
                     so the rest of the table cannot be read"
                    )));
                }
                cursor = last;
                if scope.resumable {
                    let progress = LoadProgress {
                        cursor: LoadCursor::After(cursor.clone().unwrap_or_default()),
                        finished,
                        anchor: expected_anchor.clone(),
                    };
                    sink.write_state(&progress_key, &progress.to_doc()).await?;
                }
                if finished {
                    break;
                }
            }
        }
        let mut sweep_blocked_reason: Option<(u64, String)> = None;
        if let Some(border) = sweep_border {
            // Once blocked because the index was shared, a sweep must stay
            // blocked even after the other table is removed: its documents may
            // still sit in the index and would be deleted by the sweep.
            if let Some(prev_reason) = existing_blocked {
                tracing::error!(target: "pg2osync::load",
                    "sweep remains blocked for {qualified} (border={border}): {prev_reason}");
                sweep_blocked_reason = Some((border, prev_reason));
            } else if let Some(index) = scope.sweep_indices.get(&qualified) {
                let deleted = sweep_stale_below(sink, index, border).await?;
                if deleted > 0 {
                    tracing::info!(target: "pg2osync::load",
                        "swept {deleted} stale document(s) from {index} below version {border}");
                }
            } else {
                let reason = format!(
                    "index for {qualified} is shared or templated; cannot sweep stale \
                     documents below version {border} without risking other tables' documents — \
                     stays blocked even if the other table is removed; rebuild the index anew \
                     with `pg2osync reindex`"
                );
                tracing::error!(target: "pg2osync::load",
                    "sweep blocked for {qualified} (border={border}): {reason}");
                sweep_blocked_reason = Some((border, reason));
            }
        }
        // Single authoritative completion write: re-read the current manifest
        // under the shared mutex so concurrent hot-removes or generation
        // changes are never overwritten.
        if use_manifest {
            complete_table_in_manifest(
                sink,
                &manifest_key,
                manifest_lock,
                &qualified,
                table_gen,
                initial_anchor.as_deref(),
                sweep_blocked_reason,
            )
            .await?;
        }
        if scope.resumable
            && let Err(e) = sink.clear_state(&progress_key).await
        {
            tracing::warn!(target: "pg2osync::load",
                "could not remove load progress {progress_key}: {e}");
        }
        let secs = started.elapsed().as_secs_f64();
        tracing::info!(target: "pg2osync::load",
            "loaded {count} rows from {qualified} in {secs:.1}s \
             (~{:.0} rows/s) over {chunks} chunk(s){}",
            count as f64 / secs.max(f64::EPSILON),
            pg2osync_core::load::rate_cap_note(rate_cap));
    }

    Ok(())
}

/// Remove documents strictly older than `border` from an exclusive index.
async fn sweep_stale_below(sink: &dyn Sink, index: &str, border: u64) -> Result<usize> {
    use pg2osync_core::sink::ConditionalDelete;
    const PAGE: usize = 500;
    // A delete that met a conflict removed nothing: where a late write below
    // the border caused it, the document is as stale as before. Only a pass
    // without one is the end.
    const PASSES: u32 = 5;
    const WAIT: std::time::Duration = std::time::Duration::from_millis(500);
    let mut deleted = 0usize;
    for pass in 1..=PASSES {
        sink.refresh(&[index.to_string()]).await?;
        let mut cursor: Option<String> = None;
        let mut conflicts = 0usize;
        loop {
            let page = sink
                .scan_versions_page(index, cursor.as_deref(), PAGE)
                .await?;
            if page.hits.is_empty() {
                break;
            }
            let deletes: Vec<ConditionalDelete> = page
                .hits
                .into_iter()
                .filter(|h| h.version < border)
                .map(|h| ConditionalDelete {
                    index: h.index,
                    id: h.id,
                    routing: h.routing,
                    if_seq_no: h.seq_no,
                    if_primary_term: h.primary_term,
                })
                .collect();
            if !deletes.is_empty() {
                let outcome = sink.delete_if_unchanged(deletes).await?;
                deleted += outcome.deleted;
                conflicts += outcome.conflicts;
                if !outcome.rejected.is_empty() {
                    let (r_idx, r_id, r_why) = &outcome.rejected[0];
                    return Err(MySqlError::Config(format!(
                        "sweep of {r_idx}/{r_id} below version {border} was refused: {r_why}"
                    )));
                }
            }
            match page.cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        // one that a newer write met is not found again
        if conflicts == 0 {
            return Ok(deleted);
        }
        if pass < PASSES {
            tokio::time::sleep(WAIT * (1 << (pass - 1))).await;
        }
    }
    Err(MySqlError::LoadInterrupted(format!(
        "documents of {index} were written to while each of {PASSES} sweep passes removed \
         them; the sweep is tried again"
    )))
}

/// Attach every configured collection to one chunk's documents.
///
/// One query per collection for the whole chunk, which is what keeps the load's
/// cost independent of how many parents it walks.
async fn attach_to_chunk(
    conn: &mut MySqlConnection,
    specs: &[ChildSpec],
    held: &mut [RowChange],
) -> Result<()> {
    if held.is_empty() {
        return Ok(());
    }
    let keys: Vec<serde_json::Value> = held.iter().map(|r| r.pk().clone()).collect();
    for spec in specs {
        let by_key = crate::children::fetch_many(spec, conn, &keys).await?;
        let mut cut = 0usize;
        let mut duplicates = pg2osync_core::children::Duplicates::default();
        for change in held.iter_mut() {
            let key = change.pk().clone();
            let Some(doc) = change.doc_mut() else {
                continue;
            };
            let (arr, total) = match by_key.get(&pg2osync_core::children::key_lookup(&key)) {
                Some((arr, total)) => (arr.clone(), *total),
                None => (serde_json::Value::Array(Vec::new()), 0),
            };
            let applied = pg2osync_core::children::apply_collection(doc, spec, arr, total);
            if applied.truncated {
                cut += 1;
            }
            duplicates.record(spec, &key, applied.matched);
        }
        if let Some(message) = duplicates.message(spec) {
            tracing::warn!(target: "pg2osync::load", "{message}");
        }
        if cut > 0 {
            tracing::warn!(target: "pg2osync::load",
                "{cut} document(s) embed only max_rows of {}, and say so in {} and {}",
                spec.qualified(), spec.truncated_field(), spec.total_field());
        }
        let mut collections: Vec<&mut serde_json::Value> = held
            .iter_mut()
            .filter_map(|change| change.doc_mut())
            .filter_map(|doc| doc.get_mut(&spec.field))
            .collect();
        crate::children::attach_second_level(spec, conn, &mut collections).await?;
    }
    Ok(())
}

/// A boundary with no position: it flushes the batch without advancing the
/// checkpoint, because loaded rows have no binlog coordinate of their own.
async fn send_boundary(tx: &pg2osync_core::EventSender) -> Result<()> {
    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: None,
        commit_ts_micros: 0,
    }))
    .await
    .map_err(|_| MySqlError::LoadInterrupted("engine closed during the initial load".into()))
}

/// The statement for one chunk: everything after `cursor`, in key order.
fn chunk_statement(
    schema: &str,
    table: &str,
    resolved: &TableSchema,
    cursor: Option<&[String]>,
    limit: Option<u64>,
    filter: Option<&str>,
    table_filter: Option<&pg2osync_core::filter::Filter>,
) -> String {
    let columns = resolved
        .columns
        .iter()
        .map(|c| catalog::quote_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let key: Vec<String> = resolved
        .pk_columns
        .iter()
        .map(|c| catalog::quote_ident(c))
        .collect();
    let mut sql = format!(
        "SELECT {columns} FROM {}.{}",
        catalog::quote_ident(schema),
        catalog::quote_ident(table)
    );
    // The cursor comparison is an OR chain, so it is wrapped wherever anything
    // else joins it: `a OR b AND c` is `a OR (b AND c)`, which would read a
    // different set of rows without saying so.
    let mut conditions: Vec<String> = Vec::new();
    if let Some(values) = cursor.filter(|v| v.len() == key.len()) {
        conditions.push(format!("({})", after_predicate(&key, values)));
    }
    // the table's own row filter, the same predicate the engine evaluates on
    // every binlog row, so the load never ships a row it would delete
    if let Some(table_filter) = table_filter {
        conditions.push(format!("({})", table_filter.to_sql(&catalog::dialect())));
    }
    if let Some(predicate) = filter {
        conditions.push(format!("({predicate})"));
    }
    if !conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&conditions.join(" AND "));
    }
    if limit.is_some() {
        sql.push_str(&format!(" ORDER BY {}", key.join(", ")));
    }
    if let Some(n) = limit {
        sql.push_str(&format!(" LIMIT {n}"));
    }
    sql
}

/// `key > values`, expanded.
///
/// The row constructor `(a, b) > (x, y)` says exactly this and plans as
/// `type: index` where the expansion plans as `type: range`
/// ([MySQL bug #111952](https://bugs.mysql.com/bug.php?id=111952), closed as
/// not-a-bug with a worklog opened instead), which turns every chunk into a
/// scan of everything before it. No `IS NOT NULL` guard accompanies the
/// comparison even though MySQL sorts NULLs first: a `PRIMARY KEY` column is
/// `NOT NULL` whether it was declared that way or not.
pub(crate) fn after_predicate(key: &[String], values: &[String]) -> String {
    let mut terms: Vec<String> = Vec::with_capacity(key.len());
    for i in 0..key.len() {
        let mut term: Vec<String> = (0..i)
            .map(|j| format!("{} = {}", key[j], values[j]))
            .collect();
        term.push(format!("{} > {}", key[i], values[i]));
        terms.push(format!("({})", term.join(" AND ")));
    }
    terms.join(" OR ")
}

/// The primary key of one row as SQL literals, in key order.
pub(crate) fn key_literals(resolved: &TableSchema, row: &[Option<Vec<u8>>]) -> Option<Vec<String>> {
    resolved
        .pk_columns
        .iter()
        .map(|name| {
            let idx = resolved.columns.iter().position(|c| &c.name == name)?;
            let raw = row.get(idx)?.as_deref()?;
            Some(literal(&resolved.columns[idx].shape, raw))
        })
        .collect()
}

/// A key value as a SQL literal that means exactly what the value means.
///
/// Bytes go in hexadecimal rather than quoted: a `varbinary` column compares
/// under the binary collation, which is what `x'…'` gets compared as, and its
/// bytes are not text to quote in the first place. A number is emitted bare so
/// the plan is not left depending on MySQL converting a string constant back —
/// and it is validated rather than trusted, because a value from the database is
/// otherwise interpolated straight into a statement.
fn literal(shape: &ValueShape, raw: &[u8]) -> String {
    if matches!(shape, ValueShape::Bytes) {
        let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        return format!("x'{hex}'");
    }
    // The text protocol sends BIT(n) values as raw big-endian bytes, not ASCII
    // decimal digits; interpreting 0x30 as '0' loops and non-UTF-8 bytes truncate.
    if matches!(shape, ValueShape::Bits) {
        return crate::typemap::be_uint(raw).to_string();
    }
    let text = String::from_utf8_lossy(raw);
    let digits = text.strip_prefix('-').unwrap_or(&text);
    let (int, frac) = digits.split_once('.').unwrap_or((digits, "0"));
    let numeric = matches!(shape, ValueShape::Int | ValueShape::Decimal)
        && !int.is_empty()
        && !frac.is_empty()
        && int.bytes().all(|b| b.is_ascii_digit())
        && frac.bytes().all(|b| b.is_ascii_digit());
    if numeric {
        text.into_owned()
    } else {
        catalog::quote_str(&text)
    }
}

/// Whether a key column can carry the cursor from one chunk to the next.
///
/// It has to survive the round trip through a SQL literal and order the same way
/// the chunk's `ORDER BY` does. A `float` cannot: its decimal text is a rounding
/// of the stored value. A `json` column cannot be indexed by MySQL at all, and a
/// `set` orders by its bitmask rather than by anything a caller would recognise.
fn cursor_safe(shape: &ValueShape) -> bool {
    matches!(
        shape,
        ValueShape::Int
            | ValueShape::Decimal
            | ValueShape::Bits
            | ValueShape::Text
            | ValueShape::Bytes
            | ValueShape::Enum(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Column;

    fn schema(pk: &[&str]) -> TableSchema {
        TableSchema {
            columns: ["id", "tenant", "name"]
                .iter()
                .map(|n| Column {
                    name: (*n).into(),
                    shape: if *n == "id" {
                        ValueShape::Int
                    } else {
                        ValueShape::Text
                    },
                    unsigned: false,
                })
                .collect(),
            pk_columns: pk.iter().map(|s| (*s).to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_table_filter_joins_the_cursor_in_key_order() {
        let filter =
            pg2osync_core::filter::Filter::parse("status = 'a\\b' AND dec > 10").expect("valid");
        let sql = chunk_statement(
            "shop",
            "orders",
            &schema(&["id", "tenant"]),
            Some(&["5".into(), "'acme'".into()]),
            Some(1000),
            None,
            Some(&filter),
        );
        assert!(
            sql.contains(
                "WHERE ((`id` > 5) OR (`id` = 5 AND `tenant` > 'acme')) \
                 AND ((`status` = 'a\\\\b' AND `dec` > 10))"
            ),
            "the cursor stays parenthesised beside the quoted filter: {sql}"
        );
    }

    #[test]
    fn a_composite_cursor_is_expanded_never_a_row_constructor() {
        let sql = chunk_statement(
            "shop",
            "orders",
            &schema(&["id", "tenant"]),
            Some(&["5".into(), "'acme'".into()]),
            Some(1000),
            None,
            None,
        );
        assert!(
            !sql.contains("(`id`, `tenant`) >"),
            "a row constructor plans as type: index"
        );
        assert!(sql.contains("(`id` > 5) OR (`id` = 5 AND `tenant` > 'acme')"));
        assert!(sql.ends_with("ORDER BY `id`, `tenant` LIMIT 1000"));
    }

    #[test]
    fn a_filter_cannot_rearrange_the_cursor_comparison() {
        // The cursor is an OR chain. Joined unwrapped, `a OR b AND c` parses as
        // `a OR (b AND c)` and the chunk quietly reads a different set of rows.
        let sql = chunk_statement(
            "shop",
            "orders",
            &schema(&["id", "tenant"]),
            Some(&["5".into(), "'acme'".into()]),
            Some(1000),
            Some("tenant = 'acme'"),
            None,
        );
        assert!(
            sql.contains(
                "WHERE ((`id` > 5) OR (`id` = 5 AND `tenant` > 'acme')) AND (tenant = 'acme')"
            ),
            "{sql}"
        );
    }

    #[test]
    fn a_filter_stands_alone_on_the_first_chunk() {
        let sql = chunk_statement(
            "shop",
            "orders",
            &schema(&["id"]),
            None,
            Some(10),
            Some("id > 100"),
            None,
        );
        assert!(
            sql.contains("WHERE (id > 100) ORDER BY `id` LIMIT 10"),
            "{sql}"
        );
    }

    #[test]
    fn the_first_chunk_has_no_cursor() {
        let sql = chunk_statement(
            "shop",
            "orders",
            &schema(&["id"]),
            None,
            Some(10),
            None,
            None,
        );
        assert!(!sql.contains("WHERE"));
        assert!(sql.contains("FROM `shop`.`orders` ORDER BY `id` LIMIT 10"));
    }

    #[test]
    fn an_unchunkable_table_is_one_plain_statement() {
        let sql = chunk_statement("shop", "orders", &schema(&["id"]), None, None, None, None);
        assert!(!sql.contains("LIMIT"), "{sql}");
        assert!(!sql.contains("ORDER BY"), "ordering it would buy nothing");
    }

    #[test]
    fn cursor_literals_are_bare_only_when_they_are_numbers() {
        assert_eq!(literal(&ValueShape::Int, b"42"), "42");
        assert_eq!(literal(&ValueShape::Decimal, b"-1.75"), "-1.75");
        assert_eq!(literal(&ValueShape::Text, b"2024-01-01"), "'2024-01-01'");
        assert_eq!(literal(&ValueShape::Text, b"O'Hara"), "'O''Hara'");
        // never bare, whatever it looks like
        assert_eq!(
            literal(&ValueShape::Text, b"1; DROP TABLE t"),
            "'1; DROP TABLE t'"
        );
        assert_eq!(literal(&ValueShape::Int, b"inf"), "'inf'");
    }

    #[test]
    fn a_binary_key_travels_as_hex_not_as_quoted_text() {
        // its bytes are not text to quote, and x'..' compares under the binary
        // collation, which is the one the column orders by
        assert_eq!(
            literal(&ValueShape::Bytes, &[0x00, 0xFF, 0x10]),
            "x'00ff10'"
        );
        assert_eq!(literal(&ValueShape::Bytes, b""), "x''");
        assert!(cursor_safe(&ValueShape::Bytes), "so it can be chunked");
    }

    #[test]
    fn the_cursor_is_the_last_row_of_the_chunk() {
        let row = [
            Some(b"7".to_vec()),
            Some(b"acme".to_vec()),
            Some(b"x".to_vec()),
        ];
        assert_eq!(
            key_literals(&schema(&["id", "tenant"]), &row),
            Some(vec!["7".to_string(), "'acme'".to_string()])
        );
    }

    #[test]
    fn manifest_reconcile_drops_removed_and_bumps_generation_on_return() {
        let mut m =
            LoadManifest::new_for_tables(&["db.a".into(), "db.b".into(), "db.c".into()], None);
        let ga = m.table_generation("db.a");
        let gb = m.table_generation("db.b");
        m.mark_table_loaded("db.a", ga);
        let (m2, pending2, changed2) = m.reconcile(&["db.a".into(), "db.b".into()], None);
        assert!(changed2);
        assert_eq!(pending2, vec!["db.b".to_string()]);
        assert!(!m2.table_states.contains_key("db.c"));
        let mut m3 = m2;
        m3.mark_table_loaded("db.b", gb);
        let (m4, pending4, changed4) =
            m3.reconcile(&["db.a".into(), "db.b".into(), "db.c".into()], Some(500));
        assert!(changed4);
        assert_eq!(pending4, vec!["db.c".to_string()]);
        assert!(!m4.is_table_loaded("db.c"));
        assert!(m4.table_generation("db.c") > m.table_generation("db.c"));
        assert_eq!(m4.table_sweep_border("db.c"), Some(500));
    }

    #[test]
    fn bit_cursor_literal_decodes_big_endian_bytes() {
        assert_eq!(literal(&ValueShape::Bits, &[0x30]), "48");
        assert_eq!(literal(&ValueShape::Bits, &[0xFF]), "255");
        assert_eq!(literal(&ValueShape::Bits, &[0x01, 0x00]), "256");
    }
}
