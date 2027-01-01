//! Single production generation-recovery executor and version-border sweep.
//!
//! Both production startup/bootstrap/reconnect (`run.rs`) and the exhaustive
//! crash-before/after/answer-lost unit tests drive [`execute_recovery`]
//! through [`RecoverySource`] and [`Sink`]. There is no second test-only copy
//! of the recovery loop.

use anyhow::Result;
use async_trait::async_trait;
use pg2osync_core::checkpoint::StreamId;
use pg2osync_core::sink::{ConditionalDelete, Sink};
use pg2osync_core::stream_state::{
    Decision, DecisionConfig, Observation, SlotObservation, StreamState, SweepDue, VersionBase,
    decide, find_shared_index_conflict, indices_overlap, load_state, stream_state_key,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::Mutex;

pub const SWEEP_PAGE_SIZE: usize = 500;
/// How often a sweep reads an index again after a delete met a conflict, and
/// how long it waits before the second time, doubled after that.
const SWEEP_PASSES: u32 = 5;
const SWEEP_PASS_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// Source-side operations used by [`execute_recovery`].
#[async_trait]
pub trait RecoverySource: Send + Sync {
    /// Ensure the replication slot exists (and replace it if invalidated),
    /// preserving the configured `failover` property on PostgreSQL 17+.
    async fn ensure_slot(&self, auto_recover: bool) -> Result<SlotObservation>;

    /// Read the current slot state without modifying it.
    async fn read_slot(&self) -> Result<SlotObservation>;

    /// Refresh indices before sweeping so recent writes are visible.
    async fn refresh_for_sweep(&self, indices: &[String], sink: &dyn Sink) -> Result<()>;

    /// Load one table at `(generation, version_base)`, persisting chunk cursors
    /// keyed by `table + generation` and encoding every row with
    /// [`VersionBase::encode`].
    async fn load_table(
        &self,
        table: &str,
        generation: u64,
        version_base: VersionBase,
        sink: &dyn Sink,
    ) -> Result<()>;
}

/// Outcome of preparing one stream attempt before streaming starts.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum PlanOutcome {
    Ready {
        state: StreamState,
        tables_to_load: Vec<String>,
        sweep_due: bool,
    },
    Blocked {
        reason: String,
        command: String,
        is_cap: bool,
    },
}

/// Plan and persist the generation decision **before** touching any slot.
/// Used by `pg2osync bootstrap`, `attempt_postgres`, and [`execute_recovery`].
pub async fn prepare_attempt(
    sink: &dyn Sink,
    source: &dyn RecoverySource,
    stream_id: &StreamId,
    obs: &Observation,
    cfg: &DecisionConfig,
) -> Result<PlanOutcome> {
    let state_key = stream_state_key(stream_id);
    let (mut state, created) = load_state(
        sink,
        stream_id,
        &obs.configured_tables,
        obs.checkpoint_lsn.is_some(),
    )
    .await?;
    let prev_base = state.version_base;
    if created {
        sink.write_state(&state_key, &state.to_doc()).await?;
        if state.version_base > 0 {
            let unique: BTreeSet<&str> = obs
                .configured_tables
                .iter()
                .map(|(_, i)| i.as_str())
                .collect();
            for idx in unique {
                sink.write_index_version_base(idx, state.version_base)
                    .await?;
            }
        }
    }

    let mut obs_resolved = obs.clone();
    if obs_resolved.resolved_indices.is_none() {
        obs_resolved.resolved_indices =
            Some(resolve_configured_indices(sink, &obs.configured_tables, &state.indices).await?);
    }
    let obs = &obs_resolved;
    match decide(&state, obs, cfg) {
        Decision::Block {
            reason,
            command,
            is_cap,
        } => {
            let msg = format!("{reason}; {command}");
            state.recovery_blocked = Some(msg);
            if let Err(e) = sink.write_state(&state_key, &state.to_doc()).await {
                tracing::warn!(target: "pg2osync::run",
                    "could not persist blocked recovery state: {e}");
            }
            Ok(PlanOutcome::Blocked {
                reason,
                command,
                is_cap,
            })
        }
        Decision::Run {
            mut next_state,
            state_changed,
            tables_to_load,
            needs_slot_action,
            record_slot_lsn,
            sweep_due,
        } => {
            // Persist the decision AND mirror any raised version_base into index
            // `_meta` BEFORE creating/replacing any slot or writing documents.
            if state_changed {
                sink.write_state(&state_key, &next_state.to_doc()).await?;
            }
            if next_state.version_base > prev_base && next_state.version_base > 0 {
                let unique: BTreeSet<&str> = obs
                    .configured_tables
                    .iter()
                    .map(|(_, i)| i.as_str())
                    .collect();
                for idx in unique {
                    sink.write_index_version_base(idx, next_state.version_base)
                        .await?;
                }
            }
            if needs_slot_action {
                let slot_after = source.ensure_slot(cfg.auto_recover_lost_slot).await?;
                if record_slot_lsn {
                    let pos = slot_after.confirmed_flush_lsn.or(slot_after.current_lsn);
                    next_state.accepted_slot_lsn = pos;
                    if let Some(active) = &mut next_state.active_recovery
                        && active.generation == next_state.generation
                    {
                        active.start_lsn = pos;
                        active.slot_name = obs.slot_name.clone();
                        active.timeline_id = obs.identity.as_ref().map(|i| i.timeline_id);
                    }
                    sink.write_state(&state_key, &next_state.to_doc()).await?;
                }
            } else if record_slot_lsn {
                let slot_now = source.read_slot().await?;
                let pos = slot_now.confirmed_flush_lsn.or(slot_now.current_lsn);
                if pos.is_some() && next_state.accepted_slot_lsn != pos {
                    next_state.accepted_slot_lsn = pos;
                    if let Some(active) = &mut next_state.active_recovery
                        && active.generation == next_state.generation
                    {
                        active.start_lsn = pos;
                        active.slot_name = obs.slot_name.clone();
                        active.timeline_id = obs.identity.as_ref().map(|i| i.timeline_id);
                    }
                    sink.write_state(&state_key, &next_state.to_doc()).await?;
                }
            }
            Ok(PlanOutcome::Ready {
                state: next_state,
                tables_to_load,
                sweep_due,
            })
        }
    }
}

/// Record one table as loaded at `generation` through the single shared
/// `StreamState` mutex (used by both initial load/recovery and SIGHUP).
/// When `publication_fingerprint` is supplied, persists it in the same write.
pub async fn record_table_loaded(
    sink: &dyn Sink,
    stream_id: &StreamId,
    table: &str,
    index: &str,
    generation: u64,
    publication_fingerprint: Option<&str>,
    shared_state: &Mutex<StreamState>,
) -> Result<()> {
    let mut guard = shared_state.lock().await;
    let mut next = guard.clone();
    next.set_table_loaded(table, index, generation);
    if let Some(fp) = publication_fingerprint {
        next.publication_fingerprint = Some(fp.to_string());
    }
    let doc = next.to_doc();
    sink.write_state(&stream_state_key(stream_id), &doc).await?;
    *guard = next;
    Ok(())
}

/// Cache of index names already claimed in this process paired with the
/// `version_base` they were claimed at.
pub type ClaimCache = std::sync::Mutex<std::collections::HashMap<String, u64>>;

/// Resolve `names` (concrete indices, aliases, or globs) to concrete names,
/// ensure `_meta.pg2osync.version_base >= current_base`, and persist the
/// concrete names in `stream-state-*` (`refresh=true`) before any write lands.
pub async fn claim_indices(
    sink: &dyn Sink,
    stream_id: &StreamId,
    names: &[String],
    shared_state: &Mutex<StreamState>,
    cache: &ClaimCache,
) -> Result<(), pg2osync_core::error::CoreError> {
    let base = shared_state.lock().await.version_base;
    let to_claim: Vec<String> = {
        let g = cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        names
            .iter()
            .filter(|n| g.get(n.as_str()).is_none_or(|b| *b < base))
            .cloned()
            .collect()
    };
    if to_claim.is_empty() {
        return Ok(());
    }
    let mut newly_claimed_concrete: Vec<String> = Vec::new();
    let mut resolved_ok: Vec<String> = Vec::new();
    for name in &to_claim {
        let resolved = sink.resolve_indices_with_base(name).await?;
        if resolved.is_empty() {
            // Not created yet; retry on the next write once it exists.
            continue;
        }
        resolved_ok.push(name.clone());
        for (concrete, cur_base) in resolved {
            if base > 0 && cur_base.is_none_or(|b| b < base) {
                sink.write_index_version_base(&concrete, base).await?;
            }
            if !newly_claimed_concrete.contains(&concrete) {
                newly_claimed_concrete.push(concrete.clone());
            }
            resolved_ok.push(concrete);
        }
    }
    if !newly_claimed_concrete.is_empty() {
        let mut guard = shared_state.lock().await;
        let mut next = guard.clone();
        let mut changed = false;
        for concrete in &newly_claimed_concrete {
            if !next.indices.iter().any(|existing| existing == concrete) {
                next.indices.push(concrete.clone());
                changed = true;
            }
        }
        if changed {
            next.indices.sort();
            next.indices.dedup();
            let doc = next.to_doc();
            sink.write_state(&stream_state_key(stream_id), &doc).await?;
            *guard = next;
        }
    }
    if !resolved_ok.is_empty() {
        let mut g = cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for name in resolved_ok {
            g.entry(name)
                .and_modify(|prev| *prev = (*prev).max(base))
                .or_insert(base);
        }
    }
    Ok(())
}

/// Build the per-process [`IndexClaimer`] hook installed on the guarded sink.
/// Holds only a `Weak` reference to `sink` to avoid reference cycles.
pub fn build_index_claimer(
    sink: &Arc<dyn Sink>,
    stream_id: StreamId,
    shared_state: Arc<Mutex<StreamState>>,
) -> pg2osync_core::sink::IndexClaimer {
    let weak = Arc::downgrade(sink);
    let cache = Arc::new(ClaimCache::default());
    Arc::new(move |names: Vec<String>| {
        let Some(sink) = weak.upgrade() else {
            return Box::pin(async { Ok(()) });
        };
        let stream_id = stream_id.clone();
        let shared_state = shared_state.clone();
        let cache = cache.clone();
        Box::pin(async move {
            claim_indices(sink.as_ref(), &stream_id, &names, &shared_state, &cache).await
        })
    })
}

/// Persist a pending [`SweepDue`] entry **before** a table load begins (used
/// by SIGHUP hot-add/re-add so a crash mid-load or before sweeping still runs
/// the sweep at the original border on restart). Optionally records the new
/// `publication_fingerprint` in the same durable write.
pub async fn record_sweep_due(
    sink: &dyn Sink,
    stream_id: &StreamId,
    table: &str,
    entry: SweepDue,
    publication_fingerprint: Option<&str>,
    shared_state: &Mutex<StreamState>,
) -> Result<()> {
    let mut guard = shared_state.lock().await;
    let mut next = guard.clone();
    next.sweeps_due.insert(table.to_string(), entry);
    if let Some(fp) = publication_fingerprint {
        next.publication_fingerprint = Some(fp.to_string());
    }
    let doc = next.to_doc();
    sink.write_state(&stream_state_key(stream_id), &doc).await?;
    *guard = next;
    Ok(())
}

/// Build the initial owned-index set from configuration: resolve aliases to
/// concrete names and keep template patterns (containing `*`) as patterns.
/// When any configured non-glob name fails to resolve right now, keep the
/// previously recorded `prev_indices` as well (union) so we never drop a live
/// concrete index and risk deleting another stream's documents during a sweep.
pub async fn resolve_configured_indices(
    sink: &dyn Sink,
    configured: &[(String, String)],
    prev_indices: &[String],
) -> Result<Vec<String>, pg2osync_core::error::CoreError> {
    let mut out = Vec::new();
    let mut unresolved = false;
    for (_, idx) in configured {
        if idx.contains('*') {
            out.push(idx.clone());
            continue;
        }
        let resolved = sink.resolve_indices_with_base(idx).await?;
        if resolved.is_empty() {
            unresolved = true;
            out.push(idx.clone());
        } else {
            for (concrete, _) in resolved {
                out.push(concrete);
            }
        }
    }
    if unresolved {
        out.extend(prev_indices.iter().cloned());
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Remove a table from `StreamState` through the single shared mutex (SIGHUP).
/// Does not shrink `indices`: during the run the owned-index set only grows,
/// and the next start rebuilds it cleanly from configuration.
pub async fn record_table_removed(
    sink: &dyn Sink,
    stream_id: &StreamId,
    table: &str,
    shared_state: &Mutex<StreamState>,
) -> Result<()> {
    let mut guard = shared_state.lock().await;
    let mut next = guard.clone();
    next.tables.remove(table);
    next.sweeps_due.remove(table);
    let doc = next.to_doc();
    sink.write_state(&stream_state_key(stream_id), &doc).await?;
    *guard = next;
    Ok(())
}

/// Summary of one version-border sweep run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweepSummary {
    pub scanned: usize,
    pub deleted: usize,
    pub conflicts: usize,
    pub incomplete: Vec<(String, String)>,
}

/// Run every eligible entry in `StreamState::sweeps_due`, resolving aliases
/// and globs to concrete index names before checking ownership and deleting
/// documents with `_version < entry.border` using `if_seq_no`/`if_primary_term`.
///
/// An entry is deleted ONLY after its sweep runs to completion. When a sweep
/// must not run (shared index with another stream, sibling table in the same
/// stream on a `single_table` sweep, or non-versioned target), the entry stays
/// in `sweeps_due` with `blocked = Some(...)` so every start retries it and
/// `status`/metrics keep reporting it.
pub async fn run_sweeps_due(
    sink: &dyn Sink,
    source: &dyn RecoverySource,
    stream_id: &StreamId,
    configured: &[(String, String)],
    shared_state: &Mutex<StreamState>,
) -> Result<SweepSummary> {
    let (due_snapshot, pending_loads, prev_indices, prev_tables) = {
        let guard = shared_state.lock().await;
        (
            guard.sweeps_due.clone(),
            guard.tables_to_load(configured),
            guard.indices.clone(),
            guard.tables.clone(),
        )
    };
    if due_snapshot.is_empty() {
        return Ok(SweepSummary::default());
    }
    let own_key = stream_state_key(stream_id);
    let meta_docs = sink.list_state().await?;
    let mut summary = SweepSummary::default();
    let mut completed: Vec<String> = Vec::new();
    let mut blocked_updates: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut index_cache: BTreeMap<(String, u64), Option<String>> = BTreeMap::new();
    let mut concrete_by_cfg: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (_, cfg_idx) in configured {
        if !concrete_by_cfg.contains_key(cfg_idx) {
            let names: Vec<String> = sink
                .resolve_indices_with_base(cfg_idx)
                .await?
                .into_iter()
                .map(|(n, _)| n)
                .collect();
            concrete_by_cfg.insert(cfg_idx.clone(), names);
        }
    }
    let same_target = |a: &str, b: &str| -> bool {
        if indices_overlap(a, b) {
            return true;
        }
        let ac = concrete_by_cfg.get(a).map(Vec::as_slice).unwrap_or(&[]);
        let bc = concrete_by_cfg.get(b).map(Vec::as_slice).unwrap_or(&[]);
        ac.iter().any(|x| bc.contains(x))
    };

    for (table, entry) in &due_snapshot {
        let Some((_, cfg_idx)) = configured.iter().find(|(t, _)| t == table) else {
            continue;
        };
        if pending_loads.contains(table) {
            continue;
        }
        if entry.single_table {
            // Once a single-table sweep is blocked because the index is shared
            // with another table in this stream, keep it blocked even after the
            // sibling table is removed: the removed table's documents may still
            // sit in the index and would be deleted by the sweep.
            if let Some(prev) = entry.blocked.as_deref()
                && prev.contains("is shared with another table in this stream")
            {
                summary.incomplete.push((table.clone(), prev.to_string()));
                continue;
            }
            let sibling_conflict = configured
                .iter()
                .any(|(t, idx)| t != table && same_target(idx, cfg_idx));
            if sibling_conflict {
                let msg = format!(
                    "index {cfg_idx:?} is shared with another table in this stream; \
                     stays blocked even if the other table is removed — rebuild the index \
                     anew with `pg2osync reindex --table {table}`"
                );
                summary.incomplete.push((table.clone(), msg.clone()));
                if entry.blocked.as_deref() != Some(msg.as_str()) {
                    blocked_updates.insert(table.clone(), Some(msg));
                }
                continue;
            }
        } else {
            let sibling_still_loading = configured
                .iter()
                .any(|(t, idx)| pending_loads.contains(t) && same_target(idx, cfg_idx));
            if sibling_still_loading {
                continue;
            }
        }
        let cache_key = (cfg_idx.clone(), entry.border);
        let outcome = if let Some(cached) = index_cache.get(&cache_key) {
            cached.clone()
        } else {
            let border = VersionBase::new(entry.border)?;
            let concrete = concrete_by_cfg
                .get(cfg_idx)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let targets: Vec<(String, bool)> = if concrete.is_empty() {
                vec![(cfg_idx.clone(), false)]
            } else {
                concrete.iter().map(|n| (n.clone(), true)).collect()
            };
            let mut blocked_msg: Option<String> = None;
            for (target, _) in &targets {
                if let Some(reason) =
                    find_shared_index_conflict(&own_key, stream_id, target, &meta_docs)
                {
                    blocked_msg = Some(format!(
                        "{reason}; upgrade the conflicting stream or give {table} an exclusive \
                         index, then run `pg2osync reindex --table {table}`"
                    ));
                    break;
                }
            }
            if blocked_msg.is_none() && border.border() > 0 {
                if concrete.is_empty() {
                    let other_cfg_indices: Vec<&str> = configured
                        .iter()
                        .filter(|(t, _)| t != table)
                        .map(|(_, i)| i.as_str())
                        .collect();
                    let had_claimed_index = prev_tables.get(table).is_some_and(|e| {
                        e.index != *cfg_idx || prev_indices.iter().any(|i| i == &e.index)
                    }) || prev_indices.iter().any(|i| {
                        !i.contains('*') && i != cfg_idx && !other_cfg_indices.contains(&i.as_str())
                    });
                    if had_claimed_index {
                        blocked_msg = Some("index or alias not found".into());
                    }
                } else {
                    for (target, exists) in targets {
                        if !exists || blocked_msg.is_some() {
                            continue;
                        }
                        // A delete that met a conflict removed nothing: a write
                        // arrived between the scan and it, and where that was a
                        // late one of an older generation the document is as
                        // stale as before. Only a pass without one is the end.
                        for pass in 1..=SWEEP_PASSES {
                            source
                                .refresh_for_sweep(std::slice::from_ref(&target), sink)
                                .await?;
                            let mut cursor: Option<String> = None;
                            let mut deleted_any = false;
                            let mut conflicts = 0;
                            let scan_res: Result<()> = async {
                                loop {
                                    let page = sink
                                        .scan_versions_page(
                                            &target,
                                            cursor.as_deref(),
                                            SWEEP_PAGE_SIZE,
                                        )
                                        .await?;
                                    if page.hits.is_empty() {
                                        break;
                                    }
                                    // Re-check ownership by concrete name AFTER scanning the
                                    // page: any document from another stream seen here implies
                                    // its refreshed ownership claim is now visible in
                                    // `.pg2osync_meta`, so stop before deleting.
                                    let fresh_meta = sink.list_state().await?;
                                    if let Some(reason) = find_shared_index_conflict(
                                        &own_key,
                                        stream_id,
                                        &target,
                                        &fresh_meta,
                                    ) {
                                        blocked_msg = Some(format!(
                                            "{reason}; upgrade the conflicting stream or give \
                                         {table} an exclusive index, then run `pg2osync reindex \
                                         --table {table}`"
                                        ));
                                        break;
                                    }
                                    summary.scanned += page.hits.len();
                                    let deletes: Vec<ConditionalDelete> = page
                                        .hits
                                        .into_iter()
                                        .filter(|hit| border.is_stale(hit.version))
                                        .map(|hit| ConditionalDelete {
                                            index: hit.index,
                                            id: hit.id,
                                            routing: hit.routing,
                                            if_seq_no: hit.seq_no,
                                            if_primary_term: hit.primary_term,
                                        })
                                        .collect();
                                    if !deletes.is_empty() {
                                        let out = sink.delete_if_unchanged(deletes).await?;
                                        summary.deleted += out.deleted;
                                        summary.conflicts += out.conflicts;
                                        conflicts += out.conflicts;
                                        if out.deleted > 0 {
                                            deleted_any = true;
                                        }
                                        if !out.rejected.is_empty() {
                                            let first = &out.rejected[0];
                                            anyhow::bail!(
                                                "border sweep delete rejected for {}/{}: {}",
                                                first.0,
                                                first.1,
                                                first.2
                                            );
                                        }
                                    }
                                    cursor = page.cursor;
                                    if cursor.is_none() {
                                        break;
                                    }
                                }
                                Ok(())
                            }
                            .await;
                            if let Some(c) = cursor.as_deref() {
                                let _ = sink.close_version_scan(c).await;
                            }
                            scan_res?;
                            if deleted_any {
                                source
                                    .refresh_for_sweep(std::slice::from_ref(&target), sink)
                                    .await?;
                            }
                            // one that a newer write met is not found again
                            if conflicts == 0 || blocked_msg.is_some() {
                                break;
                            }
                            if pass == SWEEP_PASSES {
                                let msg = format!(
                                    "{conflicts} document(s) of {target} were written to while each \
                                 of {SWEEP_PASSES} passes removed them; the sweep stays due and \
                                 goes on at the next start"
                                );
                                tracing::warn!(target: "pg2osync::run", "{table}: {msg}");
                                blocked_msg = Some(msg);
                            } else {
                                tokio::time::sleep(SWEEP_PASS_WAIT * (1 << (pass - 1))).await;
                            }
                        }
                    }
                }
            }
            index_cache.insert(cache_key, blocked_msg.clone());
            blocked_msg
        };
        match outcome {
            None => completed.push(table.clone()),
            Some(msg) => {
                summary.incomplete.push((table.clone(), msg.clone()));
                if entry.blocked.as_deref() != Some(msg.as_str()) {
                    blocked_updates.insert(table.clone(), Some(msg));
                }
            }
        }
    }

    if !completed.is_empty() || !blocked_updates.is_empty() {
        let mut guard = shared_state.lock().await;
        let mut next = guard.clone();
        for tbl in &completed {
            next.sweeps_due.remove(tbl);
        }
        for (tbl, msg) in blocked_updates {
            if let Some(entry) = next.sweeps_due.get_mut(&tbl) {
                entry.blocked = msg;
            }
        }
        let doc = next.to_doc();
        sink.write_state(&own_key, &doc).await?;
        *guard = next;
    }
    Ok(summary)
}

/// Complete pending table loads and run every eligible entry in `sweeps_due`
/// using the exact production write order.
pub async fn run_pending_loads_and_sweep(
    sink: &dyn Sink,
    source: &dyn RecoverySource,
    stream_id: &StreamId,
    configured: &[(String, String)],
    shared_state: &Arc<Mutex<StreamState>>,
    tables_to_load: &[String],
    _sweep_due: bool,
) -> Result<SweepSummary> {
    let (generation, version_base) = {
        let guard = shared_state.lock().await;
        (guard.generation, guard.version_base()?)
    };
    for tbl in tables_to_load {
        let index = configured
            .iter()
            .find(|(t, _)| t == tbl)
            .map(|(_, i)| i.as_str())
            .unwrap_or(tbl.as_str());
        source
            .load_table(tbl, generation, version_base, sink)
            .await?;
        record_table_loaded(sink, stream_id, tbl, index, generation, None, shared_state).await?;
    }
    // Clear active_recovery once every table load for this generation is done;
    // any unfinished or blocked sweeps remain tracked independently in sweeps_due.
    {
        let mut guard = shared_state.lock().await;
        if guard.active_recovery.is_some() && guard.tables_to_load(configured).is_empty() {
            let mut next = guard.clone();
            next.active_recovery = None;
            let doc = next.to_doc();
            sink.write_state(&stream_state_key(stream_id), &doc).await?;
            *guard = next;
        }
    }
    run_sweeps_due(sink, source, stream_id, configured, shared_state).await
}

/// Full single production executor: `prepare_attempt` -> load pending tables ->
/// version-border sweep.
#[cfg(test)]
pub async fn execute_recovery(
    sink: &dyn Sink,
    source: &dyn RecoverySource,
    stream_id: &StreamId,
    obs: &Observation,
    cfg: &DecisionConfig,
) -> Result<(PlanOutcome, SweepSummary)> {
    let outcome = prepare_attempt(sink, source, stream_id, obs, cfg).await?;
    let PlanOutcome::Ready {
        state,
        tables_to_load,
        sweep_due,
    } = outcome
    else {
        return Ok((outcome, SweepSummary::default()));
    };
    let shared = Arc::new(Mutex::new(state));
    let summary = run_pending_loads_and_sweep(
        sink,
        source,
        stream_id,
        &obs.configured_tables,
        &shared,
        &tables_to_load,
        sweep_due,
    )
    .await?;
    let final_state = shared.lock().await.clone();
    Ok((
        PlanOutcome::Ready {
            state: final_state,
            tables_to_load: Vec::new(),
            sweep_due: false,
        },
        summary,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg2osync_core::checkpoint::{Checkpoint, Lease};
    use pg2osync_core::error::CoreError;
    use pg2osync_core::load::{LoadCursor, LoadProgress, load_progress_key_gen};
    use pg2osync_core::sink::{
        ConditionalDeleteOutcome, DocumentOp, Health, IndexSpec, LsnOp, ScannedVersion, SinkAck,
        VersionScanPage,
    };
    use pg2osync_core::stream_state::{BASE_MARGIN, SourceIdentity};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum FaultMode {
        Before,
        After,
        LostAnswer,
    }

    #[derive(Clone)]
    struct TargetEntry {
        doc: Value,
        version: u64,
        seq_no: u64,
        primary_term: u64,
        deleted: bool,
    }

    struct FakeTargetInner {
        docs: BTreeMap<(String, String, Option<String>), TargetEntry>,
        state_json: BTreeMap<String, String>,
        index_meta: BTreeMap<String, u64>,
        aliases: BTreeMap<String, String>,
        checkpoint: Option<Checkpoint>,
        lease: Option<(Lease, u64)>,
        index_claimer: Option<pg2osync_core::sink::IndexClaimer>,
        seq: u64,
        writes: usize,
        fault: Option<(usize, FaultMode)>,
        crashed: bool,
        /// Writes that arrive between a scan and the delete that follows it:
        /// `(index, id, version)` of each, and how many deletes meet them.
        late: Option<(String, String, u64, usize)>,
    }

    impl FakeTargetInner {
        fn before_write(&mut self) -> Result<(), CoreError> {
            if self.crashed {
                return Err(CoreError::Sink("crashed".into()));
            }
            if matches!(self.fault, Some((at, FaultMode::Before)) if at == self.writes) {
                self.crashed = true;
                return Err(CoreError::Sink("crash before write".into()));
            }
            Ok(())
        }
        fn after_write(&mut self) -> Result<(), CoreError> {
            let idx = self.writes;
            self.writes += 1;
            if let Some((at, mode)) = self.fault
                && at == idx
            {
                self.crashed = true;
                let msg = match mode {
                    FaultMode::After => "crash after write",
                    FaultMode::LostAnswer => "answer lost after write applied",
                    FaultMode::Before => unreachable!(),
                };
                return Err(CoreError::SinkTransient(msg.into()));
            }
            Ok(())
        }
        fn live_rows(&self, index: &str) -> BTreeMap<String, (String, Option<String>)> {
            self.docs
                .iter()
                .filter(|((idx, _, _), e)| idx == index && !e.deleted)
                .map(|((_, id, routing), e)| {
                    (
                        id.clone(),
                        (
                            e.doc["val"].as_str().unwrap_or("").to_string(),
                            routing.clone(),
                        ),
                    )
                })
                .collect()
        }
    }

    #[derive(Clone)]
    struct FakeTarget(Arc<std::sync::Mutex<FakeTargetInner>>);

    impl FakeTarget {
        fn new() -> Self {
            Self(Arc::new(std::sync::Mutex::new(FakeTargetInner {
                docs: BTreeMap::new(),
                state_json: BTreeMap::new(),
                index_meta: BTreeMap::new(),
                aliases: BTreeMap::new(),
                checkpoint: None,
                lease: None,
                index_claimer: None,
                seq: 1,
                writes: 0,
                fault: None,
                crashed: false,
                late: None,
            })))
        }
        fn reset_fault(&self, fault: Option<(usize, FaultMode)>) {
            let mut g = self.0.lock().unwrap();
            g.writes = 0;
            g.fault = fault;
            g.crashed = false;
        }
        fn writes(&self) -> usize {
            self.0.lock().unwrap().writes
        }
        fn put_raw(&self, index: &str, id: &str, routing: Option<&str>, val: &str, version: u64) {
            let mut g = self.0.lock().unwrap();
            let seq = g.seq;
            g.seq += 1;
            let r = routing.map(str::to_string);
            g.docs.insert(
                (index.to_string(), id.to_string(), r),
                TargetEntry {
                    doc: json!({ "id": id, "val": val }),
                    version,
                    seq_no: seq,
                    primary_term: 1,
                    deleted: false,
                },
            );
        }
        fn live_rows(&self, index: &str) -> BTreeMap<String, (String, Option<String>)> {
            self.0.lock().unwrap().live_rows(index)
        }
        fn add_alias(&self, alias: &str, concrete: &str) {
            self.0
                .lock()
                .unwrap()
                .aliases
                .insert(alias.to_string(), concrete.to_string());
        }
        fn resolve_name(&self, name: &str) -> String {
            let g = self.0.lock().unwrap();
            g.aliases
                .get(name)
                .cloned()
                .unwrap_or_else(|| name.to_string())
        }
        fn state_doc(&self, stream: &StreamId) -> Option<StreamState> {
            let raw = self
                .0
                .lock()
                .unwrap()
                .state_json
                .get(&stream_state_key(stream))?
                .clone();
            let val: Value = serde_json::from_str(&raw).ok()?;
            StreamState::from_doc(&val).ok()
        }
    }

    #[async_trait]
    impl Sink for FakeTarget {
        async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            index: &str,
            ids: &[(String, Option<String>)],
        ) -> Result<Vec<Option<Value>>, CoreError> {
            let g = self.0.lock().unwrap();
            Ok(ids
                .iter()
                .map(|(id, routing)| {
                    g.docs
                        .get(&(index.to_string(), id.clone(), routing.clone()))
                        .filter(|e| !e.deleted)
                        .map(|e| e.doc.clone())
                })
                .collect())
        }
        fn set_index_claimer(&self, claimer: pg2osync_core::sink::IndexClaimer) {
            self.0.lock().unwrap().index_claimer = Some(claimer);
        }
        async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
            let claimer = self.0.lock().unwrap().index_claimer.clone();
            if let Some(claimer) = claimer {
                let mut names = Vec::new();
                for item in &batch {
                    let idx = match &item.op {
                        DocumentOp::Upsert { index, .. }
                        | DocumentOp::Delete { index, .. }
                        | DocumentOp::DeleteChildren { index, .. } => index,
                    };
                    if !names.iter().any(|e: &String| e == idx) {
                        names.push(idx.clone());
                    }
                }
                claimer(names).await?;
            }
            let mut g = self.0.lock().unwrap();
            g.before_write()?;
            for item in batch {
                match item.op {
                    DocumentOp::Upsert {
                        index,
                        id,
                        routing,
                        doc,
                        version,
                        ..
                    } => {
                        let real = g
                            .aliases
                            .get(&index)
                            .cloned()
                            .unwrap_or_else(|| index.clone());
                        let ver = version.unwrap_or(0);
                        if ver > i64::MAX as u64 {
                            return Err(CoreError::Sink("version overflow".into()));
                        }
                        let key = (real, id, routing.clone());
                        if let Some(prev) = g.docs.get(&key)
                            && ver < prev.version
                        {
                            continue;
                        }
                        let seq = g.seq;
                        g.seq += 1;
                        g.docs.insert(
                            key,
                            TargetEntry {
                                doc,
                                version: ver,
                                seq_no: seq,
                                primary_term: 1,
                                deleted: false,
                            },
                        );
                    }
                    DocumentOp::Delete {
                        index,
                        id,
                        routing,
                        version,
                        ..
                    } => {
                        let ver = version.unwrap_or(0);
                        let key = (index, id, routing.clone());
                        if let Some(prev) = g.docs.get(&key)
                            && ver < prev.version
                        {
                            continue;
                        }
                        let seq = g.seq;
                        g.seq += 1;
                        g.docs.insert(
                            key,
                            TargetEntry {
                                doc: Value::Null,
                                version: ver,
                                seq_no: seq,
                                primary_term: 1,
                                deleted: true,
                            },
                        );
                    }
                    DocumentOp::DeleteChildren { .. } => {}
                }
            }
            g.after_write()?;
            Ok(SinkAck::written(None))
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
        async fn scan_versions_page(
            &self,
            index: &str,
            cursor: Option<&str>,
            size: usize,
        ) -> Result<VersionScanPage, CoreError> {
            let real = self.resolve_name(index);
            let g = self.0.lock().unwrap();
            let offset: usize = cursor.and_then(|c| c.parse().ok()).unwrap_or(0);
            let all: Vec<ScannedVersion> = g
                .docs
                .iter()
                .filter(|((idx, _, _), e)| idx == &real && !e.deleted)
                .map(|((idx, id, routing), e)| ScannedVersion {
                    index: idx.clone(),
                    id: id.clone(),
                    routing: routing.clone(),
                    version: e.version,
                    seq_no: e.seq_no,
                    primary_term: e.primary_term,
                })
                .collect();
            let end = (offset + size.max(1)).min(all.len());
            let hits = if offset >= all.len() {
                Vec::new()
            } else {
                all[offset..end].to_vec()
            };
            let next = (end < all.len()).then(|| end.to_string());
            Ok(VersionScanPage { cursor: next, hits })
        }
        async fn delete_if_unchanged(
            &self,
            deletes: Vec<ConditionalDelete>,
        ) -> Result<ConditionalDeleteOutcome, CoreError> {
            let late = self.0.lock().unwrap().late.take();
            if let Some((index, id, version, times)) = late {
                self.put_raw(&index, &id, None, "late", version);
                if times > 1 {
                    self.0.lock().unwrap().late = Some((index, id, version, times - 1));
                }
            }
            let mut g = self.0.lock().unwrap();
            g.before_write()?;
            let mut out = ConditionalDeleteOutcome::default();
            for d in deletes {
                let key = (d.index, d.id, d.routing.clone());
                let matched = g
                    .docs
                    .get(&key)
                    .filter(|e| e.seq_no == d.if_seq_no && e.primary_term == d.if_primary_term)
                    .map(|e| e.version);
                if let Some(prev_ver) = matched {
                    let seq = g.seq;
                    g.seq += 1;
                    g.docs.insert(
                        key,
                        TargetEntry {
                            doc: Value::Null,
                            version: prev_ver,
                            seq_no: seq,
                            primary_term: 1,
                            deleted: true,
                        },
                    );
                    out.deleted += 1;
                } else {
                    out.conflicts += 1;
                }
            }
            g.after_write()?;
            Ok(out)
        }
        async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
            let g = self.0.lock().unwrap();
            Ok(g.state_json
                .iter()
                .filter_map(|(k, v)| Some((k.clone(), serde_json::from_str(v).ok()?)))
                .collect())
        }
        async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
            let g = self.0.lock().unwrap();
            match g.state_json.get(key) {
                Some(raw) => Ok(Some(serde_json::from_str(raw).expect("valid JSON"))),
                None => Ok(None),
            }
        }
        async fn write_state(&self, key: &str, value: &Value) -> Result<(), CoreError> {
            let mut g = self.0.lock().unwrap();
            g.before_write()?;
            g.state_json
                .insert(key.to_string(), serde_json::to_string(value).unwrap());
            g.after_write()
        }
        async fn clear_state(&self, key: &str) -> Result<(), CoreError> {
            let mut g = self.0.lock().unwrap();
            g.before_write()?;
            g.state_json.remove(key);
            g.after_write()
        }
        async fn resolve_indices_with_base(
            &self,
            index: &str,
        ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
            let g = self.0.lock().unwrap();
            let real = g
                .aliases
                .get(index)
                .cloned()
                .unwrap_or_else(|| index.to_string());
            let base = g.index_meta.get(&real).copied();
            if base.is_some()
                || g.aliases.contains_key(index)
                || g.docs.keys().any(|(idx, _, _)| idx == &real)
            {
                Ok(vec![(real, base)])
            } else {
                Ok(Vec::new())
            }
        }
        async fn write_index_version_base(
            &self,
            index: &str,
            version_base: u64,
        ) -> Result<(), CoreError> {
            let mut g = self.0.lock().unwrap();
            let real = g
                .aliases
                .get(index)
                .cloned()
                .unwrap_or_else(|| index.to_string());
            g.before_write()?;
            let entry = g.index_meta.entry(real).or_insert(0);
            if *entry >= version_base {
                return Ok(());
            }
            *entry = version_base;
            g.after_write()
        }
        async fn write_checkpoint(&self, ckpt: &Checkpoint) -> Result<(), CoreError> {
            let mut g = self.0.lock().unwrap();
            g.before_write()?;
            g.checkpoint = Some(ckpt.clone());
            g.after_write()
        }
        async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
            Ok(self.0.lock().unwrap().checkpoint.clone())
        }
        async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
            let mut g = self.0.lock().unwrap();
            let rev = g.seq;
            g.seq += 1;
            g.lease = Some((lease.clone(), rev));
            Ok(())
        }
        async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
            Ok(self
                .0
                .lock()
                .unwrap()
                .lease
                .as_ref()
                .map(|(l, _)| l.clone()))
        }
        async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
            self.0.lock().unwrap().lease = None;
            Ok(())
        }
        async fn read_lease_guarded(
            &self,
            _: &StreamId,
        ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
            let g = self.0.lock().unwrap();
            Ok(match &g.lease {
                Some((l, rev)) => (
                    Some(l.clone()),
                    Some(pg2osync_core::sink::LeaseToken::SeqNo {
                        seq_no: *rev,
                        primary_term: 1,
                    }),
                ),
                None => (None, None),
            })
        }
        async fn write_lease_if_unchanged(
            &self,
            lease: &Lease,
            expected: Option<&pg2osync_core::sink::LeaseToken>,
        ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
            let mut g = self.0.lock().unwrap();
            let matches = match (&g.lease, expected) {
                (None, None) => true,
                (
                    Some((_, cur)),
                    Some(pg2osync_core::sink::LeaseToken::SeqNo {
                        seq_no,
                        primary_term,
                    }),
                ) => *cur == *seq_no && *primary_term == 1,
                _ => false,
            };
            if !matches {
                return Ok(None);
            }
            let rev = g.seq;
            g.seq += 1;
            g.lease = Some((lease.clone(), rev));
            Ok(Some(pg2osync_core::sink::LeaseToken::SeqNo {
                seq_no: rev,
                primary_term: 1,
            }))
        }
        async fn clear_lease_if_owner(&self, _: &StreamId, run: &str) -> Result<bool, CoreError> {
            let mut g = self.0.lock().unwrap();
            if g.lease.as_ref().is_some_and(|(l, _)| l.run == run) {
                g.lease = None;
                return Ok(true);
            }
            Ok(false)
        }
        async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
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
        async fn health(&self) -> Result<Health, CoreError> {
            Ok(Health::Up)
        }
        fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
    }

    struct FakeSourceInner {
        wal: u64,
        slot: SlotObservation,
        rows: BTreeMap<String, BTreeMap<String, (String, Option<String>)>>,
    }

    #[derive(Clone)]
    struct FakeSource {
        stream_id: StreamId,
        inner: Arc<std::sync::Mutex<FakeSourceInner>>,
        loads: Arc<AtomicUsize>,
        ensure_calls: Arc<AtomicUsize>,
        fault_target: Arc<std::sync::Mutex<Option<FakeTarget>>>,
    }

    impl FakeSource {
        fn new(stream_id: StreamId, wal: u64, slot: SlotObservation) -> Self {
            Self {
                stream_id,
                inner: Arc::new(std::sync::Mutex::new(FakeSourceInner {
                    wal,
                    slot,
                    rows: BTreeMap::new(),
                })),
                loads: Arc::new(AtomicUsize::new(0)),
                ensure_calls: Arc::new(AtomicUsize::new(0)),
                fault_target: Arc::new(std::sync::Mutex::new(None)),
            }
        }
        fn attach_fault_target(&self, tgt: &FakeTarget) {
            *self.fault_target.lock().unwrap() = Some(tgt.clone());
        }
        fn put(&self, table: &str, id: &str, val: &str, routing: Option<&str>) {
            self.inner
                .lock()
                .unwrap()
                .rows
                .entry(table.to_string())
                .or_default()
                .insert(
                    id.to_string(),
                    (val.to_string(), routing.map(str::to_string)),
                );
        }
        fn rows(&self, table: &str) -> BTreeMap<String, (String, Option<String>)> {
            self.inner
                .lock()
                .unwrap()
                .rows
                .get(table)
                .cloned()
                .unwrap_or_default()
        }
        fn slot(&self) -> SlotObservation {
            self.inner.lock().unwrap().slot.clone()
        }
        fn wal(&self) -> u64 {
            self.inner.lock().unwrap().wal
        }
    }

    #[async_trait]
    impl RecoverySource for FakeSource {
        async fn ensure_slot(&self, _auto_recover: bool) -> Result<SlotObservation> {
            self.ensure_calls.fetch_add(1, Ordering::Relaxed);
            let ft = self.fault_target.lock().unwrap().clone();
            if let Some(t) = &ft {
                t.0.lock().unwrap().before_write()?;
            }
            let slot = {
                let mut g = self.inner.lock().unwrap();
                g.slot = SlotObservation {
                    exists: true,
                    lost: false,
                    reason: None,
                    confirmed_flush_lsn: Some(g.wal),
                    restart_lsn: Some(g.wal),
                    current_lsn: Some(g.wal),
                };
                g.slot.clone()
            };
            if let Some(t) = &ft {
                t.0.lock().unwrap().after_write()?;
            }
            Ok(slot)
        }
        async fn read_slot(&self) -> Result<SlotObservation> {
            Ok(self.inner.lock().unwrap().slot.clone())
        }
        async fn refresh_for_sweep(&self, _: &[String], _: &dyn Sink) -> Result<()> {
            Ok(())
        }
        async fn load_table(
            &self,
            table: &str,
            generation: u64,
            version_base: VersionBase,
            sink: &dyn Sink,
        ) -> Result<()> {
            self.loads.fetch_add(1, Ordering::Relaxed);
            let cursor_key = load_progress_key_gen(&self.stream_id, table, generation);
            let (rows, wal) = {
                let g = self.inner.lock().unwrap();
                (g.rows.get(table).cloned().unwrap_or_default(), g.wal)
            };
            let ver = version_base.encode(wal)?;
            let cur0 = LoadProgress {
                cursor: LoadCursor::Ranges {
                    boundaries: vec!["m".into()],
                    done: 0,
                },
                finished: false,
                anchor: None,
            };
            sink.write_state(&cursor_key, &cur0.to_doc()).await?;
            let batch: Vec<LsnOp> = rows
                .into_iter()
                .map(|(id, (val, routing))| LsnOp {
                    position: None,
                    op: DocumentOp::Upsert {
                        index: table.replace('.', "_"),
                        id: id.clone(),
                        routing,
                        doc: json!({ "id": id, "val": val }),
                        version: Some(ver),
                        pipeline: None,
                        alias: None,
                    },
                })
                .collect();
            if !batch.is_empty() {
                sink.write(batch).await?;
            }
            let cur1 = LoadProgress {
                cursor: LoadCursor::Ranges {
                    boundaries: vec!["m".into()],
                    done: 2,
                },
                finished: false,
                anchor: None,
            };
            sink.write_state(&cursor_key, &cur1.to_doc()).await?;
            sink.clear_state(&cursor_key).await?;
            Ok(())
        }
    }

    fn sid() -> StreamId {
        StreamId {
            source: "pg".into(),
            stream: "s".into(),
            publication: "p".into(),
        }
    }

    fn id(tl: i32) -> SourceIdentity {
        SourceIdentity {
            system_identifier: "sys1".into(),
            timeline_id: tl,
        }
    }

    #[test]
    fn b2_sweep_must_not_delete_another_streams_documents_in_shared_index() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let src = FakeSource::new(
                sid(),
                300,
                SlotObservation {
                    exists: false,
                    current_lsn: Some(300),
                    ..Default::default()
                },
            );
            src.put("public.a", "1", "stream_a", None);
            let tgt = FakeTarget::new();
            tgt.put_raw("public_a", "2", None, "stream_b", 200);
            tgt.0.lock().unwrap().state_json.insert(
                "stream-state-pg-other".into(),
                serde_json::to_string(&json!({
                    "schema_version": 3,
                    "generation": 0,
                    "version_base": 0,
                    "sweeps_due": {},
                    "indices": ["public_a"],
                }))
                .unwrap(),
            );
            let mut st = StreamState::new();
            st.identity = Some(id(1));
            st.accepted_slot_lsn = Some(100);
            st.set_table_loaded("public.a", "public_a", 0);
            tgt.0.lock().unwrap().state_json.insert(
                stream_state_key(&sid()),
                serde_json::to_string(&st.to_doc()).unwrap(),
            );
            let obs = Observation {
                checkpoint_lsn: Some(100),
                current_wal_lsn: Some(300),
                identity: Some(id(1)),
                slot: src.slot(),
                configured_tables: vec![("public.a".into(), "public_a".into())],
                now_epoch: 2000,
                ..Default::default()
            };
            let (_, sum) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                .await
                .unwrap();
            assert!(
                !sum.incomplete.is_empty(),
                "shared index must be reported incomplete"
            );
            assert_eq!(
                tgt.live_rows("public_a").get("2").map(|(v, _)| v.as_str()),
                Some("stream_b")
            );
            // Decision #4: removing conflicting stream heals on next start!
            tgt.0
                .lock()
                .unwrap()
                .state_json
                .remove("stream-state-pg-other");
            let obs2 = Observation {
                slot: src.slot(),
                ..obs
            };
            let _ = execute_recovery(&tgt, &src, &sid(), &obs2, &DecisionConfig::default())
                .await
                .unwrap();
            assert!(tgt.state_doc(&sid()).unwrap().sweeps_due.is_empty());
        });
    }

    #[test]
    fn b3_routing_change_during_slot_loss_sweeps_old_copy() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let src = FakeSource::new(
                sid(),
                300,
                SlotObservation {
                    exists: false,
                    current_lsn: Some(300),
                    ..Default::default()
                },
            );
            src.put("public.a", "1", "new_tenant", Some("tenant_b"));
            let tgt = FakeTarget::new();
            tgt.put_raw("public_a", "1", Some("tenant_a"), "old_tenant", 100);
            let mut st = StreamState::new();
            st.identity = Some(id(1));
            st.accepted_slot_lsn = Some(100);
            st.set_table_loaded("public.a", "public_a", 0);
            tgt.0.lock().unwrap().state_json.insert(
                stream_state_key(&sid()),
                serde_json::to_string(&st.to_doc()).unwrap(),
            );
            let obs = Observation {
                checkpoint_lsn: Some(100),
                current_wal_lsn: Some(300),
                identity: Some(id(1)),
                slot: src.slot(),
                configured_tables: vec![("public.a".into(), "public_a".into())],
                now_epoch: 2000,
                ..Default::default()
            };
            let _ = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                .await
                .unwrap();
            assert_eq!(tgt.live_rows("public_a"), src.rows("public.a"));
            let new_entry = tgt
                .0
                .lock()
                .unwrap()
                .docs
                .get(&("public_a".into(), "1".into(), Some("tenant_b".into())))
                .cloned()
                .unwrap();
            assert!(new_entry.version >= 300 + BASE_MARGIN);
        });
    }

    #[test]
    fn exhaustive_crash_before_after_lost_answer_and_seeded_second_loss_failover() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let seed: u64 = 0x5EED_C0DE_2026;
        println!("crash test seed = {seed:#x}");
        let rng_state = AtomicU64::new(seed);
        let next_rand = || {
            let mut x = rng_state.load(Ordering::Relaxed);
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            rng_state.store(x, Ordering::Relaxed);
            x
        };

        rt.block_on(async {
            let setup = || {
                let src = FakeSource::new(
                    sid(),
                    400,
                    SlotObservation {
                        exists: false,
                        current_lsn: Some(400),
                        ..Default::default()
                    },
                );
                src.put("public.a", "1", "kept", Some("t1"));
                src.put("public.a", "2", "moved", Some("t2"));
                src.put("public.b", "10", "b_live", None);
                let tgt = FakeTarget::new();
                tgt.put_raw("public_a", "2", Some("t1"), "old_route", 100);
                tgt.put_raw("public_a", "3", Some("t1"), "deleted_while_down", 100);
                tgt.put_raw("public_b", "11", None, "b_deleted", 100);
                let mut st = StreamState::new();
                st.identity = Some(id(1));
                st.accepted_slot_lsn = Some(100);
                st.set_table_loaded("public.a", "public_a", 0);
                st.set_table_loaded("public.b", "public_b", 0);
                tgt.0.lock().unwrap().state_json.insert(
                    stream_state_key(&sid()),
                    serde_json::to_string(&st.to_doc()).unwrap(),
                );
                tgt.0.lock().unwrap().checkpoint = Some(Checkpoint {
                    stream: sid(),
                    ordering: pg2osync_core::Position::from_bytes(100u64.to_be_bytes()),
                    position: "0/64".into(),
                    generation: None,
                });
                src.attach_fault_target(&tgt);
                let obs = Observation {
                    checkpoint_lsn: Some(100),
                    current_wal_lsn: Some(400),
                    identity: Some(id(1)),
                    slot: src.slot(),
                    configured_tables: vec![
                        ("public.a".into(), "public_a".into()),
                        ("public.b".into(), "public_b".into()),
                    ],
                    now_epoch: 10_000,
                    ..Default::default()
                };
                (src, tgt, obs)
            };

            // Count durable writes on a clean run.
            let (src, tgt, obs) = setup();
            let _ = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                .await
                .unwrap();
            let total_writes = tgt.writes();
            assert!(
                total_writes >= 10,
                "expected >=10 durable writes, got {total_writes}"
            );
            assert_eq!(tgt.live_rows("public_a"), src.rows("public.a"));
            assert_eq!(tgt.live_rows("public_b"), src.rows("public.b"));

            // Crash before / after / answer lost on EVERY durable write.
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::LostAnswer] {
                for i in 0..total_writes {
                    let (src, tgt, obs) = setup();
                    tgt.reset_fault(Some((i, mode)));
                    let _ = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                        .await;
                    tgt.reset_fault(None);
                    let restart_obs = Observation {
                        current_wal_lsn: Some(src.wal()),
                        slot: src.slot(),
                        ..obs
                    };
                    let _ = execute_recovery(
                        &tgt,
                        &src,
                        &sid(),
                        &restart_obs,
                        &DecisionConfig {
                            auto_recover_lost_slot: true,
                            allow_recovery: true,
                        },
                    )
                    .await
                    .unwrap_or_else(|e| panic!("fault {mode:?} at write {i}/{total_writes}: {e}"));
                    assert_eq!(
                        tgt.live_rows("public_a"),
                        src.rows("public.a"),
                        "fault {mode:?} at write {i}/{total_writes}"
                    );
                    assert_eq!(
                        tgt.live_rows("public_b"),
                        src.rows("public.b"),
                        "fault {mode:?} at write {i}/{total_writes}"
                    );
                }
            }

            // Seeded combined runs: crash + second slot loss + failover to LOWER LSN.
            for trial in 0..24 {
                let (src, tgt, obs) = setup();
                let crash_at = (next_rand() as usize) % total_writes;
                let mode = match next_rand() % 3 {
                    0 => FaultMode::Before,
                    1 => FaultMode::After,
                    _ => FaultMode::LostAnswer,
                };
                tgt.reset_fault(Some((crash_at, mode)));
                let _ =
                    execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default()).await;
                tgt.reset_fault(None);

                // Inject failover to LOWER LSN (50 < 400) + second lost slot.
                src.inner.lock().unwrap().wal = 50;
                src.inner.lock().unwrap().slot = SlotObservation {
                    exists: true,
                    lost: true,
                    reason: Some("wal_removed".into()),
                    current_lsn: Some(50),
                    ..Default::default()
                };
                src.put("public.a", "1", "after_failover", Some("t1"));
                src.inner
                    .lock()
                    .unwrap()
                    .rows
                    .get_mut("public.b")
                    .unwrap()
                    .remove("10");

                let failover_obs = Observation {
                    current_wal_lsn: Some(50),
                    identity: Some(id(2)),
                    slot: src.slot(),
                    now_epoch: 10_050,
                    ..obs
                };
                let _ = execute_recovery(
                    &tgt,
                    &src,
                    &sid(),
                    &failover_obs,
                    &DecisionConfig {
                        auto_recover_lost_slot: true,
                        allow_recovery: true,
                    },
                )
                .await
                .unwrap_or_else(|e| panic!("seed {seed:#x} trial {trial} failed: {e}"));
                assert_eq!(
                    tgt.live_rows("public_a"),
                    src.rows("public.a"),
                    "seed {seed:#x} trial {trial}"
                );
                assert_eq!(
                    tgt.live_rows("public_b"),
                    src.rows("public.b"),
                    "seed {seed:#x} trial {trial}"
                );
            }
        });
    }

    #[tokio::test]
    async fn recovery_and_sweep_stop_when_lease_is_lost() {
        let tgt = FakeTarget::new();
        tgt.put_raw("public_a", "stale-1", None, "old", 10);
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: false,
                lost: true,
                reason: Some("missing".into()),
                confirmed_flush_lsn: None,
                restart_lsn: None,
                current_lsn: Some(200),
            },
        );
        src.put("public.a", "1", "fresh", None);

        let raw: Arc<dyn Sink> = Arc::new(tgt.clone());
        let holder = crate::lease::hold(raw.clone(), sid(), std::time::Duration::from_millis(50));
        holder
            .handle()
            .wait_held_or_lost()
            .await
            .expect("lease acquired");
        let fenced = holder.wrap(raw.clone());

        // Steal the lease so the fenced sink rejects every state write and sweep delete.
        let mut stolen = raw
            .read_lease(&sid())
            .await
            .unwrap()
            .expect("lease must be stored");
        stolen.run = "stolen-run".into();
        stolen.holder = "other-owner".into();
        stolen.counter += 1;
        raw.write_lease(&stolen).await.unwrap();
        let lost_err = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            holder.handle().wait_taken_over(),
        )
        .await
        .expect("holder must notice takeover");
        assert!(lost_err.contains("other-owner"), "{lost_err}");

        let obs = Observation {
            checkpoint_lsn: Some(100),
            current_wal_lsn: Some(200),
            highest_handed_lsn: None,
            identity: Some(id(1)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            slot_name: None,
            configured_tables: vec![("public.a".into(), "public_a".into())],
            resolved_indices: None,
            checkpoint_generation: None,
            non_empty_indices: Vec::new(),
            rebuild_command: "reindex".into(),
            now_epoch: 10_000,
        };
        let err = execute_recovery(
            fenced.as_ref(),
            &src,
            &sid(),
            &obs,
            &DecisionConfig::default(),
        )
        .await
        .expect_err("recovery must fail once the lease is lost");
        assert!(err.to_string().contains("other-owner"), "{err:#}");
        assert_eq!(
            src.ensure_calls.load(Ordering::Relaxed),
            0,
            "lost lease must never create or drop a replication slot"
        );
        assert_eq!(
            tgt.writes(),
            0,
            "lost lease must never write stream state or sweep documents"
        );
        assert_eq!(
            tgt.live_rows("public_a")
                .get("stale-1")
                .map(|(v, _)| v.as_str()),
            Some("old"),
            "lost lease must leave target documents untouched"
        );
        holder.release().await;
    }

    #[tokio::test]
    async fn sweep_stops_when_another_stream_claims_index_after_scan() {
        let tgt = FakeTarget::new();
        tgt.put_raw("public_a", "other-doc", None, "from_b", 10);
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );

        // Wrapper injects a foreign stream claiming `public_a` right after the
        // page scan returns, before `delete_if_unchanged` can run.
        struct ClaimAfterScan(FakeTarget);
        #[async_trait]
        impl Sink for ClaimAfterScan {
            async fn ensure_ready(
                &self,
                i: &[pg2osync_core::sink::IndexSpec],
            ) -> Result<(), CoreError> {
                self.0.ensure_ready(i).await
            }
            async fn get_documents(
                &self,
                i: &str,
                ids: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                self.0.get_documents(i, ids).await
            }
            async fn write(&self, ops: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                self.0.write(ops).await
            }
            async fn truncate_index(
                &self,
                i: &str,
                v: Option<u64>,
                f: Option<(&str, &str)>,
            ) -> Result<(), CoreError> {
                self.0.truncate_index(i, v, f).await
            }
            async fn refresh(&self, i: &[String]) -> Result<(), CoreError> {
                self.0.refresh(i).await
            }
            async fn scan_versions_page(
                &self,
                index: &str,
                cursor: Option<&str>,
                size: usize,
            ) -> Result<VersionScanPage, CoreError> {
                let page = self.0.scan_versions_page(index, cursor, size).await?;
                let foreign = json!({ "schema_version": 3, "generation": 0, "version_base": 0, "indices": ["public_a"] });
                self.0
                    .0
                    .lock()
                    .unwrap()
                    .state_json
                    .insert("stream-state-pg-b".into(), foreign.to_string());
                Ok(page)
            }
            async fn close_version_scan(&self, c: &str) -> Result<(), CoreError> {
                self.0.close_version_scan(c).await
            }
            async fn delete_if_unchanged(
                &self,
                d: Vec<ConditionalDelete>,
            ) -> Result<ConditionalDeleteOutcome, CoreError> {
                self.0.delete_if_unchanged(d).await
            }
            async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
                self.0.list_state().await
            }
            async fn resolve_indices_with_base(
                &self,
                index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
                self.0.resolve_indices_with_base(index).await
            }
            async fn read_state(&self, k: &str) -> Result<Option<Value>, CoreError> {
                self.0.read_state(k).await
            }
            async fn write_state(&self, k: &str, v: &Value) -> Result<(), CoreError> {
                self.0.write_state(k, v).await
            }
            async fn clear_state(&self, k: &str) -> Result<(), CoreError> {
                self.0.clear_state(k).await
            }
            async fn write_checkpoint(&self, c: &Checkpoint) -> Result<(), CoreError> {
                self.0.write_checkpoint(c).await
            }
            async fn read_checkpoint(&self, s: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                self.0.read_checkpoint(s).await
            }
            async fn write_lease(&self, l: &Lease) -> Result<(), CoreError> {
                self.0.write_lease(l).await
            }
            async fn read_lease(&self, s: &StreamId) -> Result<Option<Lease>, CoreError> {
                self.0.read_lease(s).await
            }
            async fn clear_lease(&self, s: &StreamId) -> Result<(), CoreError> {
                self.0.clear_lease(s).await
            }
            async fn read_lease_guarded(
                &self,
                s: &StreamId,
            ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError>
            {
                self.0.read_lease_guarded(s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                self.0.write_lease_if_unchanged(l, e).await
            }
            async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
                self.0.clear_lease_if_owner(s, r).await
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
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
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let wrapped = ClaimAfterScan(tgt.clone());
        let mut st_a = StreamState::new();
        st_a.set_table_loaded("public.a", "public_a", 0);
        st_a.sweeps_due.insert(
            "public.a".into(),
            SweepDue {
                border: BASE_MARGIN,
                reason: "test".into(),
                blocked: None,
                single_table: false,
            },
        );
        let shared_a = Mutex::new(st_a);
        let sum = run_sweeps_due(
            &wrapped,
            &src,
            &sid(),
            &[("public.a".into(), "public_a".into())],
            &shared_a,
        )
        .await
        .unwrap();
        assert_eq!(sum.deleted, 0, "must stop before deleting foreign doc");
        assert!(
            !sum.incomplete.is_empty(),
            "must report shared index incomplete"
        );
        assert_eq!(
            tgt.live_rows("public_a")
                .get("other-doc")
                .map(|(v, _)| v.as_str()),
            Some("from_b"),
            "foreign stream document must survive sweep"
        );
    }

    /// A sweep of one stale document below `BASE_MARGIN`, with a write of it
    /// at `version` arriving before each of the first `times` deletes.
    async fn sweep_beside_late_writes(
        version: u64,
        times: usize,
    ) -> (FakeTarget, SweepSummary, bool) {
        let tgt = FakeTarget::new();
        tgt.put_raw("public_a", "stale", None, "gone", 50);
        tgt.0.lock().unwrap().late = Some(("public_a".into(), "stale".into(), version, times));
        let src = FakeSource::new(
            sid(),
            120,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(120),
                restart_lsn: Some(120),
                current_lsn: Some(120),
            },
        );
        let mut state = StreamState::new();
        state.set_table_loaded("public.a", "public_a", 0);
        state.sweeps_due.insert(
            "public.a".into(),
            SweepDue {
                border: BASE_MARGIN,
                reason: "test".into(),
                blocked: None,
                single_table: false,
            },
        );
        let shared = Mutex::new(state);
        let summary = run_sweeps_due(
            &tgt,
            &src,
            &sid(),
            &[("public.a".into(), "public_a".into())],
            &shared,
        )
        .await
        .unwrap();
        let due = shared.lock().await.sweeps_due.contains_key("public.a");
        (tgt, summary, due)
    }

    /// A request given up before the generation began can arrive while it is
    /// swept. It rewrites the old document, which the sweep has to remove too.
    #[tokio::test(start_paused = true)]
    async fn a_sweep_reads_again_after_a_late_write_met_its_delete() {
        let (tgt, summary, due) = sweep_beside_late_writes(60, 1).await;
        assert!(tgt.live_rows("public_a").is_empty());
        assert_eq!((summary.deleted, summary.conflicts), (1, 1));
        assert!(!due);

        // a write of the new generation meets it as well, and stays
        let (tgt, _, due) = sweep_beside_late_writes(BASE_MARGIN + 60, 1).await;
        assert!(tgt.live_rows("public_a").contains_key("stale"));
        assert!(!due);
    }

    #[tokio::test(start_paused = true)]
    async fn a_sweep_that_keeps_meeting_writes_stays_due() {
        let (_, summary, due) = sweep_beside_late_writes(60, usize::MAX).await;
        assert!(due);
        assert_eq!(summary.incomplete.len(), 1, "{:?}", summary.incomplete);
    }

    #[tokio::test]
    async fn missing_metadata_index_recovers_version_base_from_index_meta() {
        let tgt = FakeTarget::new();
        // Previous gen 1 mirrored its base into the target index mapping `_meta`
        // and wrote live doc `1` at base + 100 and stale doc `stale` at 50.
        let prev_base = BASE_MARGIN + 100;
        tgt.0
            .lock()
            .unwrap()
            .index_meta
            .insert("public_a".into(), prev_base);
        tgt.put_raw("public_a", "1", None, "old_v1", prev_base + 10);
        tgt.put_raw("public_a", "stale", None, "gone", 50);
        let src = FakeSource::new(
            sid(),
            120,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(120),
                restart_lsn: Some(120),
                current_lsn: Some(120),
            },
        );
        src.put("public.a", "1", "fresh_v2", None);
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(120),
            highest_handed_lsn: None,
            identity: Some(id(1)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            slot_name: None,
            configured_tables: vec![("public.a".into(), "public_a".into())],
            resolved_indices: None,
            checkpoint_generation: None,
            non_empty_indices: Vec::new(),
            rebuild_command: "reindex".into(),
            now_epoch: 10_000,
        };
        let (outcome, _) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert_eq!(state.generation, 1);
        assert!(
            state.version_base > prev_base,
            "must recover strictly above mirrored _meta version_base"
        );
        assert_eq!(
            tgt.live_rows("public_a"),
            src.rows("public.a"),
            "fresh row must win and stale doc must be swept"
        );
        assert_eq!(
            tgt.0.lock().unwrap().index_meta.get("public_a").copied(),
            Some(state.version_base),
            "new version_base must be mirrored back into index _meta"
        );
    }

    #[tokio::test]
    async fn restart_mid_recovery_continues_same_generation_without_double_bump() {
        let tgt = FakeTarget::new();
        tgt.write_checkpoint(&Checkpoint {
            stream: sid(),
            ordering: pg2osync_core::Position::from_bytes(1000u64.to_be_bytes()),
            position: "0/3E8".into(),
            generation: None,
        })
        .await
        .unwrap();
        let src = FakeSource::new(
            sid(),
            500,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(500),
                restart_lsn: Some(500),
                current_lsn: Some(500),
            },
        );
        src.put("public.a", "1", "v1", None);
        // Seed state as if a recovery just started for gen 1 with new identity
        // and accepted_slot_lsn=500, then crashed mid-load before clearing checkpoint 1000.
        let mut st = StreamState::new();
        st.generation = 1;
        st.version_base = BASE_MARGIN + 1000;
        st.identity = Some(id(2));
        st.publication_fingerprint = Some("fp1".into());
        st.accepted_slot_lsn = Some(500);
        st.active_recovery = Some(pg2osync_core::stream_state::ActiveRecovery {
            generation: 1,
            start_lsn: Some(500),
            slot_name: Some("slot_a".into()),
            timeline_id: Some(2),
        });
        tgt.0
            .lock()
            .unwrap()
            .state_json
            .insert(stream_state_key(&sid()), st.to_doc().to_string());

        let obs = Observation {
            checkpoint_lsn: Some(1000),
            current_wal_lsn: Some(500),
            highest_handed_lsn: None,
            identity: Some(id(2)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            slot_name: Some("slot_a".into()),
            configured_tables: vec![("public.a".into(), "public_a".into())],
            resolved_indices: None,
            checkpoint_generation: None,
            non_empty_indices: Vec::new(),
            rebuild_command: "reindex".into(),
            now_epoch: 10_010,
        };
        let (outcome, _) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert_eq!(
            state.generation, 1,
            "restart mid-recovery must continue gen 1, not bump to gen 2"
        );
        assert!(
            state.active_recovery.is_none(),
            "completed recovery must clear active_recovery"
        );
    }

    #[tokio::test]
    async fn skipped_sweep_keeps_swept_generation_behind_until_completed() {
        let tgt = FakeTarget::new();
        tgt.put_raw("public_a", "stale", None, "old", 10);
        tgt.0.lock().unwrap().state_json.insert(
            "stream-state-pg-other".into(),
            json!({ "schema_version": 3, "generation": 0, "version_base": 0, "indices": ["public_a"] })
                .to_string(),
        );
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: false,
                lost: true,
                reason: Some("missing".into()),
                confirmed_flush_lsn: None,
                restart_lsn: None,
                current_lsn: Some(200),
            },
        );
        src.put("public.a", "1", "fresh", None);
        let obs = Observation {
            checkpoint_lsn: Some(100),
            current_wal_lsn: Some(200),
            highest_handed_lsn: None,
            identity: Some(id(1)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            slot_name: None,
            configured_tables: vec![("public.a".into(), "public_a".into())],
            resolved_indices: None,
            checkpoint_generation: None,
            non_empty_indices: Vec::new(),
            rebuild_command: "reindex".into(),
            now_epoch: 10_000,
        };
        let (outcome, sum) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert!(!sum.incomplete.is_empty());
        assert_eq!(state.generation, 1);
        assert!(
            state.sweeps_due.contains_key("public.a"),
            "skipped sweep must remain in sweeps_due"
        );
        assert!(state.has_operator_incomplete());

        // Clearing the conflict lets the next start complete the sweep and remove sweeps_due.
        tgt.0
            .lock()
            .unwrap()
            .state_json
            .remove("stream-state-pg-other");
        let obs2 = Observation {
            slot: src.slot(),
            ..obs
        };
        let (outcome2, sum2) =
            execute_recovery(&tgt, &src, &sid(), &obs2, &DecisionConfig::default())
                .await
                .unwrap();
        let PlanOutcome::Ready { state: state2, .. } = outcome2 else {
            panic!("expected Ready");
        };
        assert!(sum2.incomplete.is_empty());
        assert!(state2.sweeps_due.is_empty());
        assert!(!state2.has_operator_incomplete());
        assert!(state2.active_recovery.is_none());
    }

    #[tokio::test]
    async fn second_slot_loss_during_recovery_raises_generation_and_reloads_all_tables() {
        // Review #3: recovery in gen 1 finishes table A and crashes loading B;
        // slot is dropped and recreated at a higher LSN before restart.
        let tgt = FakeTarget::new();
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(190),
                current_lsn: Some(250),
            },
        );
        src.put("public.a", "1", "a_new", None);
        src.put("public.b", "2", "b_new", None);
        let mut st = StreamState::new();
        st.generation = 1;
        st.version_base = BASE_MARGIN + 100;
        st.identity = Some(id(1));
        st.publication_fingerprint = Some("fp1".into());
        st.accepted_slot_lsn = Some(100);
        st.set_table_loaded("public.a", "idx_a", 1);
        st.active_recovery = Some(pg2osync_core::stream_state::ActiveRecovery {
            generation: 1,
            start_lsn: Some(100),
            slot_name: Some("slot_a".into()),
            timeline_id: Some(1),
        });
        tgt.0
            .lock()
            .unwrap()
            .state_json
            .insert(stream_state_key(&sid()), st.to_doc().to_string());

        let obs = Observation {
            checkpoint_lsn: Some(50),
            current_wal_lsn: Some(250),
            identity: Some(id(1)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            slot_name: Some("slot_a".into()),
            configured_tables: vec![
                ("public.a".into(), "idx_a".into()),
                ("public.b".into(), "idx_b".into()),
            ],
            now_epoch: 20_000,
            ..Default::default()
        };
        let (outcome, _) = execute_recovery(
            &tgt,
            &src,
            &sid(),
            &obs,
            &DecisionConfig {
                auto_recover_lost_slot: true,
                allow_recovery: true,
            },
        )
        .await
        .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert_eq!(
            state.generation, 2,
            "recreated slot past active recovery start_lsn must raise generation"
        );
        assert_eq!(state.loaded_generation("public.a"), 2);
        assert_eq!(state.loaded_generation("public.b"), 2);
        assert!(state.active_recovery.is_none());

        // Also test slot_name change and restart_lsn jump during active recovery.
        let mut st_r = StreamState::new();
        st_r.generation = 1;
        st_r.version_base = BASE_MARGIN + 100;
        st_r.identity = Some(id(1));
        st_r.accepted_slot_lsn = Some(100);
        st_r.set_table_loaded("public.a", "idx_a", 1);
        st_r.active_recovery = Some(pg2osync_core::stream_state::ActiveRecovery {
            generation: 1,
            start_lsn: Some(100),
            slot_name: Some("slot_a".into()),
            timeline_id: Some(1),
        });
        let obs_restart = Observation {
            checkpoint_lsn: Some(50),
            current_wal_lsn: Some(250),
            identity: Some(id(1)),
            slot: SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(100),
                restart_lsn: Some(120),
                current_lsn: Some(250),
            },
            slot_name: Some("slot_a".into()),
            configured_tables: vec![("public.a".into(), "idx_a".into())],
            now_epoch: 20_001,
            ..Default::default()
        };
        match decide(
            &st_r,
            &obs_restart,
            &DecisionConfig {
                auto_recover_lost_slot: true,
                allow_recovery: true,
            },
        ) {
            Decision::Run { next_state, .. } => assert_eq!(next_state.generation, 2),
            other => panic!("expected Run bump, got {other:?}"),
        }
        let obs_slot_name = Observation {
            slot: SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(100),
                restart_lsn: Some(100),
                current_lsn: Some(250),
            },
            slot_name: Some("slot_b".into()),
            ..obs_restart
        };
        match decide(
            &st_r,
            &obs_slot_name,
            &DecisionConfig {
                auto_recover_lost_slot: true,
                allow_recovery: true,
            },
        ) {
            Decision::Run { next_state, .. } => assert_eq!(next_state.generation, 2),
            other => panic!("expected Run bump on slot_name change, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn hot_add_persists_publication_fingerprint_so_restart_does_not_bump() {
        // Review #9: after a successful hot-add updates publication membership,
        // the next ordinary restart sees the saved fingerprint and stays at gen 0.
        let tgt = FakeTarget::new();
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let mut st = StreamState::new();
        st.identity = Some(id(1));
        st.publication_fingerprint = Some("fp_before".into());
        st.accepted_slot_lsn = Some(200);
        st.set_table_loaded("public.a", "idx_a", 0);
        let shared = Arc::new(Mutex::new(st));
        record_table_loaded(
            &tgt,
            &sid(),
            "public.extra",
            "extra",
            0,
            Some("fp_after"),
            &shared,
        )
        .await
        .unwrap();
        assert_eq!(
            tgt.state_doc(&sid())
                .unwrap()
                .publication_fingerprint
                .as_deref(),
            Some("fp_after")
        );
        let obs = Observation {
            checkpoint_lsn: Some(200),
            current_wal_lsn: Some(200),
            identity: Some(id(1)),
            publication_fingerprint: Some("fp_after".into()),
            slot: src.slot(),
            slot_name: Some("slot_a".into()),
            configured_tables: vec![
                ("public.a".into(), "idx_a".into()),
                ("public.extra".into(), "extra".into()),
            ],
            now_epoch: 5000,
            ..Default::default()
        };
        let (outcome, _) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready {
            state,
            tables_to_load,
            ..
        } = outcome
        else {
            panic!("expected Ready");
        };
        assert_eq!(state.generation, 0, "hot-add restart must not bump gen");
        assert!(tables_to_load.is_empty());
    }

    #[tokio::test]
    async fn exhaustive_crash_polling_hot_add_and_alias_shared_index() {
        // 1. Hot-add crash before/after/lost-answer at every single durable write.
        let hot_add_step = |tgt: FakeTarget, src: FakeSource| async move {
            let st = tgt.state_doc(&sid()).expect("seeded pre-hot-add state");
            let shared = Arc::new(Mutex::new(st));
            let need_load = !shared.lock().await.tables.contains_key("public.extra");
            if need_load {
                record_sweep_due(
                    &tgt,
                    &sid(),
                    "public.extra",
                    SweepDue {
                        border: 150,
                        reason: "re-added table public.extra".into(),
                        blocked: None,
                        single_table: true,
                    },
                    Some("fp_after"),
                    &shared,
                )
                .await?;
                src.load_table("public.extra", 0, VersionBase::ZERO, &tgt)
                    .await?;
                record_table_loaded(
                    &tgt,
                    &sid(),
                    "public.extra",
                    "public_extra",
                    0,
                    Some("fp_after"),
                    &shared,
                )
                .await?;
            }
            run_sweeps_due(
                &tgt,
                &src,
                &sid(),
                &[
                    ("public.a".into(), "public_a".into()),
                    ("public.extra".into(), "public_extra".into()),
                ],
                &shared,
            )
            .await?;
            Ok::<(), anyhow::Error>(())
        };
        let seed_pre_hot_add = |tgt: &FakeTarget| {
            let mut st = StreamState::new();
            st.identity = Some(id(1));
            st.publication_fingerprint = Some("fp_before".into());
            st.accepted_slot_lsn = Some(200);
            st.set_table_loaded("public.a", "public_a", 0);
            tgt.0
                .lock()
                .unwrap()
                .state_json
                .insert(stream_state_key(&sid()), st.to_doc().to_string());
            tgt.put_raw("public_extra", "stale", None, "old", 50);
        };
        let baseline = FakeTarget::new();
        seed_pre_hot_add(&baseline);
        let src_base = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        src_base.put("public.a", "10", "a_live", None);
        src_base.put("public.extra", "1", "fresh", None);
        hot_add_step(baseline.clone(), src_base.clone())
            .await
            .unwrap();
        let total_writes = baseline.writes();
        assert!(total_writes >= 3);

        for write_idx in 0..total_writes {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::LostAnswer] {
                let tgt = FakeTarget::new();
                seed_pre_hot_add(&tgt);
                let src = FakeSource::new(
                    sid(),
                    200,
                    SlotObservation {
                        exists: true,
                        lost: false,
                        reason: None,
                        confirmed_flush_lsn: Some(200),
                        restart_lsn: Some(200),
                        current_lsn: Some(200),
                    },
                );
                src.put("public.a", "10", "a_live", None);
                src.put("public.extra", "1", "fresh", None);
                tgt.reset_fault(Some((write_idx, mode)));
                let _ = hot_add_step(tgt.clone(), src.clone()).await;

                // Restart using the normal recovery executor and converge.
                tgt.reset_fault(None);
                let obs = Observation {
                    checkpoint_lsn: Some(200),
                    current_wal_lsn: Some(200),
                    identity: Some(id(1)),
                    publication_fingerprint: Some("fp_after".into()),
                    slot: src.slot(),
                    slot_name: Some("slot_a".into()),
                    configured_tables: vec![
                        ("public.a".into(), "public_a".into()),
                        ("public.extra".into(), "public_extra".into()),
                    ],
                    non_empty_indices: if tgt.live_rows("public_extra").is_empty() {
                        Vec::new()
                    } else {
                        vec!["public_extra".into()]
                    },
                    now_epoch: 10_000,
                    ..Default::default()
                };
                let _ = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                    .await
                    .unwrap();
                let live = tgt.live_rows("public_extra");
                assert!(
                    !live.contains_key("stale"),
                    "write={write_idx} mode={mode:?}: stale doc survived"
                );
                assert_eq!(
                    live.get("1").map(|(v, _)| v.as_str()),
                    Some("fresh"),
                    "write={write_idx} mode={mode:?}: live row missing"
                );
                assert!(
                    tgt.state_doc(&sid()).unwrap().sweeps_due.is_empty(),
                    "write={write_idx} mode={mode:?}: sweeps_due not cleared"
                );
            }
        }

        // 2. Polling claim + crash before/after/lost-answer + alias to shared index.
        for mode in [FaultMode::Before, FaultMode::After, FaultMode::LostAnswer] {
            let tgt = FakeTarget::new();
            tgt.add_alias("poll-alias", "shared-v1");
            tgt.add_alias("wal-alias", "shared-v1");
            tgt.put_raw("shared-v1", "wal-stale", None, "old", 10);
            let poll_sid = StreamId {
                source: "pg".into(),
                stream: "poll".into(),
                publication: "poll".into(),
            };
            let poll_state = Arc::new(Mutex::new(StreamState::new()));
            let cache = ClaimCache::default();
            tgt.reset_fault(Some((0, mode)));
            let _ =
                claim_indices(&tgt, &poll_sid, &["poll-alias".into()], &poll_state, &cache).await;
            tgt.reset_fault(None);
            // Retry claim before first polling doc lands.
            claim_indices(&tgt, &poll_sid, &["poll-alias".into()], &poll_state, &cache)
                .await
                .unwrap();
            tgt.put_raw("shared-v1", "poll-1", None, "poll_live", 5);
            let src = FakeSource::new(
                sid(),
                200,
                SlotObservation {
                    exists: true,
                    lost: false,
                    reason: None,
                    confirmed_flush_lsn: Some(200),
                    restart_lsn: Some(200),
                    current_lsn: Some(200),
                },
            );
            let mut st_w = StreamState::new();
            st_w.set_table_loaded("public.orders", "wal-alias", 0);
            st_w.sweeps_due.insert(
                "public.orders".into(),
                SweepDue {
                    border: 100,
                    reason: "test".into(),
                    blocked: None,
                    single_table: false,
                },
            );
            let shared_w = Mutex::new(st_w);
            let sum = run_sweeps_due(
                &tgt,
                &src,
                &sid(),
                &[("public.orders".into(), "wal-alias".into())],
                &shared_w,
            )
            .await
            .unwrap();
            assert_eq!(sum.deleted, 0, "mode={mode:?}: must not delete via alias");
            assert!(!sum.incomplete.is_empty());
            assert!(tgt.live_rows("shared-v1").contains_key("poll-1"));
        }
    }

    #[tokio::test]
    async fn readded_table_sweeps_docs_below_load_start_and_spares_shared_sibling() {
        let tgt = FakeTarget::new();
        tgt.put_raw("extra", "deleted-while-away", None, "old", 50);
        tgt.put_raw("extra", "reloaded", None, "fresh", 200);
        tgt.put_raw("shared", "sibling", None, "keep", 50);
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let mut initial_st = StreamState::new();
        initial_st.identity = Some(id(1));
        initial_st.publication_fingerprint = Some("fp1".into());
        initial_st.accepted_slot_lsn = Some(200);
        initial_st.set_table_loaded("public.extra", "extra", 0);
        let shared = Mutex::new(initial_st);
        record_sweep_due(
            &tgt,
            &sid(),
            "public.extra",
            SweepDue {
                border: 150,
                reason: "re-added table public.extra".into(),
                blocked: None,
                single_table: true,
            },
            None,
            &shared,
        )
        .await
        .unwrap();
        let sum = run_sweeps_due(
            &tgt,
            &src,
            &sid(),
            &[("public.extra".into(), "extra".into())],
            &shared,
        )
        .await
        .unwrap();
        assert_eq!(sum.deleted, 1);
        assert!(sum.incomplete.is_empty());
        assert!(shared.lock().await.sweeps_due.is_empty());
        assert!(!tgt.live_rows("extra").contains_key("deleted-while-away"));
        assert!(tgt.live_rows("extra").contains_key("reloaded"));

        // Shared index with a sibling table in the same stream spares the sibling
        // and keeps the entry blocked across restarts (Review #6).
        shared
            .lock()
            .await
            .set_table_loaded("public.a", "shared", 0);
        shared
            .lock()
            .await
            .set_table_loaded("public.b", "shared", 0);
        record_sweep_due(
            &tgt,
            &sid(),
            "public.b",
            SweepDue {
                border: 150,
                reason: "re-added table public.b".into(),
                blocked: None,
                single_table: true,
            },
            None,
            &shared,
        )
        .await
        .unwrap();
        let cfg_shared = vec![
            ("public.a".into(), "shared".into()),
            ("public.b".into(), "shared".into()),
        ];
        let sum_shared = run_sweeps_due(&tgt, &src, &sid(), &cfg_shared, &shared)
            .await
            .unwrap();
        assert_eq!(sum_shared.deleted, 0);
        assert!(!sum_shared.incomplete.is_empty());
        assert!(tgt.live_rows("shared").contains_key("sibling"));
        // Restarting still sees the sibling conflict and keeps sweeps_due["public.b"].
        let sum_restart = run_sweeps_due(&tgt, &src, &sid(), &cfg_shared, &shared)
            .await
            .unwrap();
        assert_eq!(sum_restart.deleted, 0);
        assert!(!sum_restart.incomplete.is_empty());
        assert!(shared.lock().await.sweeps_due["public.b"].blocked.is_some());
        // Removing sibling public.a afterwards must NOT unblock the sweep and
        // delete public.a's documents left in the shared index.
        let cfg_after_remove = vec![("public.b".into(), "shared".into())];
        let sum_after_remove = run_sweeps_due(&tgt, &src, &sid(), &cfg_after_remove, &shared)
            .await
            .unwrap();
        assert_eq!(sum_after_remove.deleted, 0);
        assert!(!sum_after_remove.incomplete.is_empty());
        assert!(tgt.live_rows("shared").contains_key("sibling"));
        assert!(shared.lock().await.sweeps_due["public.b"].blocked.is_some());
    }

    #[tokio::test]
    async fn hot_add_crash_after_table_loaded_before_sweep_still_sweeps_on_restart() {
        // Review #4: hot-add persists sweeps_due BEFORE backfill; crash after
        // backfill marks the table loaded (before sweep runs). Restart still
        // sees sweeps_due and deletes the stale row.
        let tgt = FakeTarget::new();
        tgt.put_raw("extra", "deleted-while-away", None, "old", 50);
        tgt.put_raw("extra", "reloaded", None, "fresh", 200);
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let mut st = StreamState::new();
        st.identity = Some(id(1));
        st.publication_fingerprint = Some("fp1".into());
        st.accepted_slot_lsn = Some(200);
        let shared = Arc::new(Mutex::new(st));
        record_sweep_due(
            &tgt,
            &sid(),
            "public.extra",
            SweepDue {
                border: 150,
                reason: "re-added table public.extra".into(),
                blocked: None,
                single_table: true,
            },
            None,
            &shared,
        )
        .await
        .unwrap();
        record_table_loaded(&tgt, &sid(), "public.extra", "extra", 0, None, &shared)
            .await
            .unwrap();
        // Simulated crash before sweep runs; restart from durable state.
        let obs = Observation {
            checkpoint_lsn: Some(200),
            current_wal_lsn: Some(200),
            identity: Some(id(1)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            configured_tables: vec![("public.extra".into(), "extra".into())],
            now_epoch: 5000,
            ..Default::default()
        };
        let (outcome, sum) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert_eq!(state.generation, 0, "must not bump generation");
        assert_eq!(sum.deleted, 1);
        assert!(state.sweeps_due.is_empty());
        assert!(!tgt.live_rows("extra").contains_key("deleted-while-away"));
        assert!(tgt.live_rows("extra").contains_key("reloaded"));
    }

    #[tokio::test]
    async fn hot_add_crash_after_first_range_resumes_load_and_keeps_original_border() {
        // Review #5: crash after first range of hot-add load leaves the table
        // unloaded with sweeps_due persisted at load_border=150. Restart resumes
        // loading the table and still sweeps rows below 150.
        let tgt = FakeTarget::new();
        tgt.put_raw("public_extra", "deleted-while-away", None, "old", 50);
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        src.put("public.extra", "reloaded", "fresh", None);
        let mut st = StreamState::new();
        st.identity = Some(id(1));
        st.publication_fingerprint = Some("fp1".into());
        st.accepted_slot_lsn = Some(200);
        let shared = Arc::new(Mutex::new(st));
        record_sweep_due(
            &tgt,
            &sid(),
            "public.extra",
            SweepDue {
                border: 150,
                reason: "re-added table public.extra".into(),
                blocked: None,
                single_table: true,
            },
            None,
            &shared,
        )
        .await
        .unwrap();
        // Mark an unfinished load progress doc (simulating crash after range 1).
        let prog = LoadProgress {
            cursor: LoadCursor::Ranges {
                boundaries: vec!["1".into(), "2".into()],
                done: 1,
            },
            finished: false,
            anchor: None,
        };
        tgt.write_state(
            &load_progress_key_gen(&sid(), "public.extra", 0),
            &prog.to_doc(),
        )
        .await
        .unwrap();

        let obs = Observation {
            checkpoint_lsn: Some(200),
            current_wal_lsn: Some(200),
            identity: Some(id(1)),
            publication_fingerprint: Some("fp1".into()),
            slot: src.slot(),
            configured_tables: vec![("public.extra".into(), "public_extra".into())],
            now_epoch: 5000,
            ..Default::default()
        };
        let (outcome, sum) = execute_recovery(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert_eq!(state.generation, 0);
        assert_eq!(sum.deleted, 1);
        assert!(state.sweeps_due.is_empty());
        assert!(
            !tgt.live_rows("public_extra")
                .contains_key("deleted-while-away")
        );
        assert!(tgt.live_rows("public_extra").contains_key("reloaded"));
    }

    #[tokio::test]
    async fn alias_shared_index_blocks_sweep_and_spares_other_stream_docs() {
        // Review #1: two streams write to the same concrete index via distinct aliases.
        let tgt = FakeTarget::new();
        tgt.add_alias("orders-a", "orders-v1");
        tgt.add_alias("orders-b", "orders-v1");
        tgt.put_raw("orders-v1", "a-stale", None, "old", 10);
        tgt.put_raw("orders-v1", "b-live", None, "live", 20);

        let sid_b = StreamId {
            source: "pg".into(),
            stream: "stream_b".into(),
            publication: "pub_b".into(),
        };
        let state_b = Arc::new(Mutex::new(StreamState::new()));
        let cache_b = ClaimCache::default();
        claim_indices(&tgt, &sid_b, &["orders-b".to_string()], &state_b, &cache_b)
            .await
            .unwrap();
        assert!(
            state_b
                .lock()
                .await
                .indices
                .contains(&"orders-v1".to_string()),
            "claim_indices must store the concrete index name"
        );

        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let mut st_a = StreamState::new();
        st_a.set_table_loaded("public.orders", "orders-a", 0);
        st_a.sweeps_due.insert(
            "public.orders".into(),
            SweepDue {
                border: 100,
                reason: "test".into(),
                blocked: None,
                single_table: false,
            },
        );
        let shared_a = Mutex::new(st_a);
        let sum = run_sweeps_due(
            &tgt,
            &src,
            &sid(),
            &[("public.orders".into(), "orders-a".into())],
            &shared_a,
        )
        .await
        .unwrap();
        assert_eq!(sum.deleted, 0);
        assert_eq!(sum.incomplete.len(), 1);
        assert!(tgt.live_rows("orders-v1").contains_key("b-live"));
        assert!(tgt.live_rows("orders-v1").contains_key("a-stale"));
    }

    #[tokio::test]
    async fn polling_stream_claims_index_before_first_write() {
        // Review #2: before the first document lands from a polling stream, its
        // index claim is persisted so a concurrent WAL sweep sees it and stops.
        let tgt = FakeTarget::new();
        tgt.put_raw("shared", "wal-stale", None, "old", 10);
        let poll_sid = StreamId {
            source: "pg".into(),
            stream: "poller".into(),
            publication: "poll".into(),
        };
        let poll_state = Arc::new(Mutex::new(StreamState::new()));
        let sink_arc: Arc<dyn Sink> = Arc::new(tgt.clone());
        let claimer = build_index_claimer(&sink_arc, poll_sid.clone(), poll_state.clone());
        tgt.set_index_claimer(claimer);

        // First polling write goes through the sink with the claimer installed.
        sink_arc
            .write(vec![LsnOp {
                position: Some(pg2osync_core::position::Position::from_bytes(b"1")),
                op: DocumentOp::Upsert {
                    index: "shared".into(),
                    id: "poll-1".into(),
                    alias: None,
                    routing: None,
                    doc: json!({"id": "poll-1", "val": "live"}),
                    version: Some(5),
                    pipeline: None,
                },
            }])
            .await
            .unwrap();
        assert!(
            poll_state
                .lock()
                .await
                .indices
                .contains(&"shared".to_string()),
            "polling write must claim index before writing"
        );

        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let mut st_w = StreamState::new();
        st_w.set_table_loaded("public.orders", "shared", 0);
        st_w.sweeps_due.insert(
            "public.orders".into(),
            SweepDue {
                border: 100,
                reason: "test".into(),
                blocked: None,
                single_table: false,
            },
        );
        let shared_w = Mutex::new(st_w);
        let sum = run_sweeps_due(
            &tgt,
            &src,
            &sid(),
            &[("public.orders".into(), "shared".into())],
            &shared_w,
        )
        .await
        .unwrap();
        assert_eq!(sum.deleted, 0);
        assert_eq!(sum.incomplete.len(), 1);
        assert!(tgt.live_rows("shared").contains_key("poll-1"));
    }

    #[tokio::test]
    async fn interrupted_meta_mirror_and_template_index_healed_before_first_write() {
        // Review #7: stream state already has version_base = BASE_MARGIN, but
        // _meta mirror is missing on both an existing index and a template index
        // created later. claim_indices heals both before any write lands.
        let tgt = FakeTarget::new();
        tgt.0.lock().unwrap().index_meta.insert("orders".into(), 0);
        let mut st = StreamState::new();
        st.generation = 1;
        st.version_base = BASE_MARGIN;
        let shared = Arc::new(Mutex::new(st));
        let cache = ClaimCache::default();

        // Missing template index: not cached, does not error.
        claim_indices(&tgt, &sid(), &["orders-2027".into()], &shared, &cache)
            .await
            .unwrap();
        // Existing index with stale _meta=0: mirrored to BASE_MARGIN.
        claim_indices(&tgt, &sid(), &["orders".into()], &shared, &cache)
            .await
            .unwrap();
        assert_eq!(
            tgt.0.lock().unwrap().index_meta.get("orders"),
            Some(&BASE_MARGIN)
        );

        // Once the template index appears, the next claim mirrors it too.
        tgt.0
            .lock()
            .unwrap()
            .index_meta
            .insert("orders-2027".into(), 0);
        claim_indices(&tgt, &sid(), &["orders-2027".into()], &shared, &cache)
            .await
            .unwrap();
        assert_eq!(
            tgt.0.lock().unwrap().index_meta.get("orders-2027"),
            Some(&BASE_MARGIN)
        );
    }

    #[tokio::test]
    async fn owned_indices_rebuilt_on_start_and_only_grows_on_hot_remove() {
        // Review #2 & #6 (round 3): hot-remove must not shrink `indices`;
        // next start rebuilds `indices` anew (aliases resolved, `*` kept).
        let tgt = FakeTarget::new();
        tgt.add_alias("orders-alias", "orders-v1");
        tgt.add_alias("dropped-alias", "dropped-v1");
        let mut st = StreamState::new();
        st.identity = Some(id(1));
        st.accepted_slot_lsn = Some(200);
        st.indices = vec!["orders-v1".into(), "dropped-v1".into()];
        st.set_table_loaded("public.orders", "orders-alias", 0);
        st.set_table_loaded("public.dropped", "dropped-alias", 0);
        let shared = Mutex::new(st.clone());

        // Hot-remove keeps `dropped-v1` in `indices` during the run.
        record_table_removed(&tgt, &sid(), "public.dropped", &shared)
            .await
            .unwrap();
        let after_hot_remove = tgt.state_doc(&sid()).unwrap();
        assert!(
            after_hot_remove.indices.contains(&"dropped-v1".to_string()),
            "hot-remove must not shrink owned indices: {:?}",
            after_hot_remove.indices
        );
        assert!(!after_hot_remove.tables.contains_key("public.dropped"));

        // Next start without `public.dropped` rebuilds `indices`: alias resolved,
        // template pattern kept verbatim, dropped index released.
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let obs = Observation {
            checkpoint_lsn: Some(200),
            current_wal_lsn: Some(200),
            identity: Some(id(1)),
            slot: src.slot(),
            slot_name: Some("slot_a".into()),
            configured_tables: vec![
                ("public.orders".into(), "orders-alias".into()),
                ("public.events".into(), "events-*".into()),
            ],
            now_epoch: 5000,
            ..Default::default()
        };
        let outcome = prepare_attempt(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
            .await
            .unwrap();
        let PlanOutcome::Ready { state, .. } = outcome else {
            panic!("expected Ready");
        };
        assert_eq!(state.indices, vec!["events-*", "orders-v1"]);
    }

    #[test]
    fn feedback_during_recovery_does_not_raise_generation() {
        // Review #3 (round 3): WAL batches land during a long first load in
        // generation 1, checkpoint advances to 150 (with generation=1), feedback
        // advances slot confirmed_flush_lsn=150/restart_lsn=140. Reconnecting
        // before the load ends must keep generation 1 without reloading table A.
        let mut st = StreamState::new();
        st.generation = 1;
        st.version_base = BASE_MARGIN + 100;
        st.identity = Some(id(1));
        st.accepted_slot_lsn = Some(100);
        st.set_table_loaded("public.a", "idx_a", 1);
        st.active_recovery = Some(pg2osync_core::stream_state::ActiveRecovery {
            generation: 1,
            start_lsn: Some(100),
            slot_name: Some("slot_a".into()),
            timeline_id: Some(1),
        });
        let obs = Observation {
            checkpoint_lsn: Some(150),
            checkpoint_generation: Some(1),
            current_wal_lsn: Some(180),
            identity: Some(id(1)),
            slot: SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(150),
                restart_lsn: Some(140),
                current_lsn: Some(180),
            },
            slot_name: Some("slot_a".into()),
            configured_tables: vec![
                ("public.a".into(), "idx_a".into()),
                ("public.b".into(), "idx_b".into()),
            ],
            now_epoch: 5000,
            ..Default::default()
        };
        match decide(&st, &obs, &DecisionConfig::default()) {
            Decision::Run {
                next_state,
                tables_to_load,
                ..
            } => {
                assert_eq!(next_state.generation, 1, "own feedback must not bump gen");
                assert_eq!(tables_to_load, vec!["public.b"]);
            }
            other => panic!("expected Run, got {other:?}"),
        }

        // Contrast: a checkpoint from generation 0 (pre-failover) at 500 must
        // NOT hide a slot recreated at 150 > start_lsn (100).
        let obs_old_ckpt = Observation {
            checkpoint_lsn: Some(500),
            checkpoint_generation: Some(0),
            ..obs
        };
        match decide(
            &st,
            &obs_old_ckpt,
            &DecisionConfig {
                auto_recover_lost_slot: true,
                allow_recovery: true,
            },
        ) {
            Decision::Run { next_state, .. } => {
                assert_eq!(next_state.generation, 2);
            }
            other => panic!("expected gen 2 bump on second loss, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn writing_sink_attaches_claimer_before_first_write() {
        // Review #4 (round 3): `attach_writing_sink` wires IndexClaimer onto
        // the sink used by run, resnapshot, and reindex before any write lands.
        let tgt = FakeTarget::new();
        tgt.add_alias("orders-alias", "orders-v1");
        let shared = Arc::new(Mutex::new(StreamState::new()));
        let sink_arc: Arc<dyn Sink> = Arc::new(tgt.clone());
        let writing = crate::run::attach_writing_sink(&sink_arc, sid(), shared.clone());
        writing
            .write(vec![LsnOp {
                position: Some(pg2osync_core::position::Position::from_bytes(b"1")),
                op: DocumentOp::Upsert {
                    index: "orders-alias".into(),
                    id: "1".into(),
                    alias: None,
                    routing: None,
                    doc: json!({"id": "1", "val": "v1"}),
                    version: Some(5),
                    pipeline: None,
                },
            }])
            .await
            .unwrap();
        assert!(
            tgt.state_doc(&sid())
                .unwrap()
                .indices
                .contains(&"orders-v1".to_string()),
            "attach_writing_sink must claim concrete index before writing"
        );
    }

    #[tokio::test]
    async fn unresolved_alias_keeps_previous_concrete_indices_until_all_resolve() {
        // Review #1 (final): if any configured name does not resolve at start,
        // keep previously recorded concrete names (union) until all resolve.
        let tgt = FakeTarget::new();
        tgt.add_alias("orders-alias", "orders-v1");
        let mut st = StreamState::new();
        st.identity = Some(id(1));
        st.accepted_slot_lsn = Some(200);
        st.indices = vec!["orders-v1".into(), "missing-v1".into()];
        st.set_table_loaded("public.orders", "orders-alias", 0);
        st.set_table_loaded("public.missing", "missing-alias", 0);
        tgt.0
            .lock()
            .unwrap()
            .state_json
            .insert(stream_state_key(&sid()), st.to_doc().to_string());

        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let obs = Observation {
            checkpoint_lsn: Some(200),
            checkpoint_generation: Some(0),
            current_wal_lsn: Some(200),
            identity: Some(id(1)),
            slot: src.slot(),
            slot_name: Some("slot_a".into()),
            configured_tables: vec![
                ("public.orders".into(), "orders-alias".into()),
                ("public.missing".into(), "missing-alias".into()),
            ],
            resolved_indices: None,
            now_epoch: 5000,
            ..Default::default()
        };
        let PlanOutcome::Ready { state, .. } =
            prepare_attempt(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                .await
                .unwrap()
        else {
            panic!("expected Ready");
        };
        assert!(
            state.indices.contains(&"missing-v1".to_string()),
            "must keep old concrete index while alias is unresolved: {:?}",
            state.indices
        );
        assert!(state.indices.contains(&"orders-v1".to_string()));

        // Once the alias resolves again, only resolved concrete names remain.
        tgt.add_alias("missing-alias", "missing-v2");
        let PlanOutcome::Ready { state: state2, .. } =
            prepare_attempt(&tgt, &src, &sid(), &obs, &DecisionConfig::default())
                .await
                .unwrap()
        else {
            panic!("expected Ready");
        };
        assert_eq!(state2.indices, vec!["missing-v2", "orders-v1"]);
    }

    #[tokio::test]
    async fn sweep_with_missing_claimed_target_stays_blocked_in_sweeps_due() {
        // Review #2 (final): a sweep whose target does not resolve is NOT done
        // when the state previously recorded a concrete index for that table.
        let tgt = FakeTarget::new();
        let src = FakeSource::new(
            sid(),
            200,
            SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(200),
                restart_lsn: Some(200),
                current_lsn: Some(200),
            },
        );
        let mut st_claimed = StreamState::new();
        st_claimed.indices = vec!["orders-v1".into()];
        st_claimed.set_table_loaded("public.orders", "orders-alias", 0);
        st_claimed.sweeps_due.insert(
            "public.orders".into(),
            SweepDue {
                border: 100,
                reason: "slot lost".into(),
                blocked: None,
                single_table: false,
            },
        );
        let shared_claimed = Mutex::new(st_claimed);
        let sum = run_sweeps_due(
            &tgt,
            &src,
            &sid(),
            &[("public.orders".into(), "orders-alias".into())],
            &shared_claimed,
        )
        .await
        .unwrap();
        assert_eq!(sum.incomplete.len(), 1);
        assert_eq!(sum.incomplete[0].1, "index or alias not found");
        let due = shared_claimed.lock().await.sweeps_due.clone();
        assert_eq!(
            due.get("public.orders").and_then(|e| e.blocked.as_deref()),
            Some("index or alias not found")
        );

        // Contrast: a table for which no index was ever claimed counts as done.
        let mut st_never = StreamState::new();
        st_never.set_table_loaded("public.never", "never-idx", 0);
        st_never.sweeps_due.insert(
            "public.never".into(),
            SweepDue {
                border: 100,
                reason: "slot lost".into(),
                blocked: None,
                single_table: false,
            },
        );
        let shared_never = Mutex::new(st_never);
        let sum_never = run_sweeps_due(
            &tgt,
            &src,
            &sid(),
            &[("public.never".into(), "never-idx".into())],
            &shared_never,
        )
        .await
        .unwrap();
        assert!(sum_never.incomplete.is_empty());
        assert!(shared_never.lock().await.sweeps_due.is_empty());
    }
}
