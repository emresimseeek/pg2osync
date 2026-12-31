//! How far an initial load got, so a restart can carry on instead of starting
//! over.
//!
//! State lives in the target, like the checkpoint, because that is the only
//! place both halves of a restart can see. It is written *behind* a durability
//! barrier, so a crash can lose forward progress but can never claim a range
//! that was not written.

use serde_json::{Value, json};

/// One table's load progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadProgress {
    pub cursor: LoadCursor,
    /// Set once the whole table is written, so a restart skips it without
    /// having to compare counts.
    pub finished: bool,
    /// Position of the load run this cursor belongs to (e.g. `binlog.000003@154`).
    /// When the caller expects a different anchor, this cursor is ignored so a
    /// stale cursor can never pair with a newer stream coordinate.
    pub anchor: Option<String>,
}

/// How a loader says where it got to, which follows how it cuts the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadCursor {
    /// Boundaries cut in advance plus how many leading ranges are durably
    /// written. PostgreSQL reads a heap whose order says nothing about the key,
    /// so the cuts are sampled up front; they are stored rather than recomputed
    /// because a second sample would cut the table elsewhere and `done` would
    /// then name a different span of rows.
    Ranges {
        boundaries: Vec<String>,
        done: usize,
    },
    /// The last key durably written; the next chunk starts after it. InnoDB
    /// stores rows in key order, so chunks are discovered as they are read and
    /// there is nothing to cut in advance — which makes the resume point exact
    /// rather than dependent on a sample being reproducible.
    After(Vec<String>),
}

impl LoadProgress {
    pub fn to_doc(&self) -> Value {
        let mut doc = match &self.cursor {
            LoadCursor::Ranges { boundaries, done } => json!({
                "boundaries": boundaries,
                "done": done,
            }),
            LoadCursor::After(key) => json!({ "after": key }),
        };
        doc["finished"] = Value::Bool(self.finished);
        if let Some(anchor) = &self.anchor {
            doc["anchor"] = Value::String(anchor.clone());
        }
        doc
    }

    /// Parse a stored document. A document we cannot read is treated as absent
    /// by the caller, which costs a reload and never a gap.
    pub fn from_doc(src: &Value) -> Option<Self> {
        let finished = src["finished"].as_bool()?;
        let anchor = src
            .get("anchor")
            .and_then(Value::as_str)
            .map(str::to_string);
        // `after` distinguishes the two shapes, so documents written before
        // there was more than one still read back correctly
        let cursor = match src.get("after") {
            Some(after) => LoadCursor::After(strings(after)?),
            None => LoadCursor::Ranges {
                boundaries: strings(&src["boundaries"])?,
                done: src["done"].as_u64()? as usize,
            },
        };
        Some(Self {
            cursor,
            finished,
            anchor,
        })
    }
}

fn strings(src: &Value) -> Option<Vec<String>> {
    src.as_array()?
        .iter()
        .map(|v| v.as_str().map(str::to_string))
        .collect()
}

/// Per-table durable state inside [`LoadManifest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadTableState {
    /// Generation scoping this table's per-table progress document.
    pub generation: u64,
    /// True after this table's final chunk was durably written. A table with
    /// `loaded == true` and `sweep_border.is_some()` is loaded but still owes
    /// a blocked sweep (its rows are not reloaded on restart).
    pub loaded: bool,
    /// When set, documents in this table's target index with version strictly
    /// below this border must be swept after loading so rows deleted while the
    /// table was removed are removed. Left empty on 2.0.1 upgrades.
    pub sweep_border: Option<u64>,
    /// Why a pending `sweep_border` could not run (for example, shared or
    /// templated index). Kept until the conflict is cleared and the sweep runs.
    pub sweep_blocked: Option<String>,
    /// Position of the load run this table's progress cursor belongs to.
    pub anchor: Option<String>,
}

// Single source of truth for initial-load completion (stored in
// `.pg2osync_meta` under `load-manifest-<source>-<stream>`).
//
// Rule: a table counts as loaded (rows do not need reloading) when
// `table_states[table]` exists with `loaded == true` for its current
// `generation`. If `sweep_border` is still set, the table is loaded but not
// swept; the sweep debt stays recorded with `sweep_blocked` until it can run.
// Per-table progress docs (`load-<source>-<stream>-<table>-g<table_gen>`) are
// only resume cursors for ONE `(table, table_gen, anchor)` — they never prove
// a table is loaded and are never read across generations or anchors.
//
// Write order:
//   1. Reconcile manifest against configured tables and persist BEFORE reading
//      chunks or streaming: removed tables are dropped from `table_states` and
//      `next_gen` advances; returning/new tables get a fresh `generation`
//      above all existing manifest and progress-key generations, with
//      `loaded = false`, optional `sweep_border`, and `anchor`.
//   2. On a fresh start (no checkpoint), persist the manifest BEFORE writing
//      the initial checkpoint coordinate.
//   3. During each table's load, write chunk cursors under
//      `load_progress_key_gen(stream, table, table_gen)` with `anchor` only
//      AFTER the chunk is durably flushed (`load_done`).
//   4. After a table's final chunk is durably flushed: if no sweep is owed or
//      the sweep succeeds, set `loaded = true` and clear `sweep_border` /
//      `sweep_blocked`; if the sweep is blocked (shared/templated index), set
//      `loaded = true` and keep `sweep_border` + `sweep_blocked`.
//   5. Optional cleanup: delete finished per-table progress docs. A failed
//      cleanup cannot cause a reload or skip because step 4 governs.
//   6. Removing a table drops it in step 1 (also on SIGHUP before dropping it
//      from the live filter); when it comes back later it gets a strictly
//      higher `generation` and `sweep_border`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadManifest {
    pub tables: Vec<String>,
    pub finished: bool,
    /// Legacy global generation kept for backward compatibility with older docs.
    pub generation: u64,
    /// Next per-table generation to assign; monotonically increasing so a
    /// removed-and-readded table or fresh load after a lost checkpoint never
    /// reuses an old progress key.
    pub next_gen: u64,
    /// Authoritative per-table load state keyed by qualified table name.
    pub table_states: std::collections::BTreeMap<String, LoadTableState>,
}

impl LoadManifest {
    /// Build a manifest for a fresh set of tables, giving each its own unique
    /// generation starting at `1`.
    pub fn new_for_tables(tables: &[String], sweep_border: Option<u64>) -> Self {
        Self::new_for_tables_from(tables, 1, sweep_border, None)
    }

    /// Build a manifest for a fresh set of tables, giving each its own unique
    /// generation starting at `start_gen.max(1)`.
    pub fn new_for_tables_from(
        tables: &[String],
        start_gen: u64,
        sweep_border: Option<u64>,
        anchor: Option<String>,
    ) -> Self {
        let mut table_states = std::collections::BTreeMap::new();
        let mut next_gen = start_gen.max(1);
        for t in tables {
            if table_states.contains_key(t) {
                continue;
            }
            table_states.insert(
                t.clone(),
                LoadTableState {
                    generation: next_gen,
                    loaded: false,
                    sweep_border,
                    sweep_blocked: None,
                    anchor: anchor.clone(),
                },
            );
            next_gen = next_gen.saturating_add(1);
        }
        let mut manifest = Self {
            tables: Vec::new(),
            finished: false,
            generation: 0,
            next_gen,
            table_states,
        };
        manifest.sync_derived();
        manifest
    }

    /// Reconcile this manifest with the currently configured tables.
    ///
    /// Returns `(next_manifest, tables_to_load_or_sweep, changed)`.
    /// Removed tables are dropped immediately and `next_gen` advances so if
    /// they return later they receive a strictly higher generation and
    /// `sweep_border_for_new`.
    pub fn reconcile(
        &self,
        configured: &[String],
        sweep_border_for_new: Option<u64>,
    ) -> (Self, Vec<String>, bool) {
        self.reconcile_with_anchor(configured, sweep_border_for_new, None)
    }

    /// Like [`Self::reconcile`], binding newly added tables' progress cursors
    /// to `anchor_for_new`.
    pub fn reconcile_with_anchor(
        &self,
        configured: &[String],
        sweep_border_for_new: Option<u64>,
        anchor_for_new: Option<String>,
    ) -> (Self, Vec<String>, bool) {
        let mut next = self.clone();
        if next.table_states.is_empty() && !next.tables.is_empty() {
            for t in &next.tables {
                next.table_states.insert(
                    t.clone(),
                    LoadTableState {
                        generation: next.generation,
                        loaded: next.finished,
                        sweep_border: None,
                        sweep_blocked: None,
                        anchor: None,
                    },
                );
            }
        }
        let max_existing = next
            .table_states
            .values()
            .map(|s| s.generation)
            .max()
            .unwrap_or(next.generation);
        next.next_gen = next.next_gen.max(max_existing.saturating_add(1));

        let configured_set: std::collections::HashSet<&str> =
            configured.iter().map(String::as_str).collect();
        let mut changed = false;
        let before = next.table_states.len();
        next.table_states
            .retain(|t, _| configured_set.contains(t.as_str()));
        if next.table_states.len() != before {
            next.next_gen = next.next_gen.saturating_add(1);
            changed = true;
        }

        let mut pending = Vec::new();
        for t in configured {
            if let Some(st) = next.table_states.get(t) {
                if !st.loaded || st.sweep_border.is_some() {
                    pending.push(t.clone());
                }
                continue;
            }
            let table_gen = next.next_gen;
            next.next_gen = next.next_gen.saturating_add(1);
            next.table_states.insert(
                t.clone(),
                LoadTableState {
                    generation: table_gen,
                    loaded: false,
                    sweep_border: sweep_border_for_new,
                    sweep_blocked: None,
                    anchor: anchor_for_new.clone(),
                },
            );
            pending.push(t.clone());
            changed = true;
        }
        next.sync_derived();
        (next, pending, changed)
    }

    pub fn mark_table_loaded(&mut self, table: &str, generation: u64) {
        self.table_states.insert(
            table.to_string(),
            LoadTableState {
                generation,
                loaded: true,
                sweep_border: None,
                sweep_blocked: None,
                anchor: None,
            },
        );
        self.next_gen = self.next_gen.max(generation.saturating_add(1));
        self.sync_derived();
    }

    /// Record that a table's rows finished loading while its sweep could not
    /// run (e.g. shared or templated index). The sweep debt stays recorded so
    /// logs, `status`, and later restarts keep surfacing and retrying it.
    pub fn mark_table_loaded_sweep_blocked(
        &mut self,
        table: &str,
        generation: u64,
        border: u64,
        reason: String,
    ) {
        self.table_states.insert(
            table.to_string(),
            LoadTableState {
                generation,
                loaded: true,
                sweep_border: Some(border),
                sweep_blocked: Some(reason),
                anchor: None,
            },
        );
        self.next_gen = self.next_gen.max(generation.saturating_add(1));
        self.sync_derived();
    }

    pub fn table_generation(&self, table: &str) -> u64 {
        self.table_states
            .get(table)
            .map_or(self.generation, |st| st.generation)
    }

    pub fn table_sweep_border(&self, table: &str) -> Option<u64> {
        self.table_states.get(table).and_then(|st| st.sweep_border)
    }

    pub fn table_sweep_blocked(&self, table: &str) -> Option<&str> {
        self.table_states
            .get(table)
            .and_then(|st| st.sweep_blocked.as_deref())
    }

    pub fn table_anchor(&self, table: &str) -> Option<&str> {
        self.table_states
            .get(table)
            .and_then(|st| st.anchor.as_deref())
    }

    /// True once the table's rows finished loading (even if a sweep debt is
    /// still blocked, so restarts do not re-read all rows).
    pub fn is_table_loaded(&self, table: &str) -> bool {
        self.table_states.get(table).is_some_and(|st| st.loaded)
    }

    pub fn sync_derived(&mut self) {
        self.tables = self.table_states.keys().cloned().collect();
        self.finished = !self.table_states.is_empty()
            && self
                .table_states
                .values()
                .all(|st| st.loaded && st.sweep_border.is_none());
    }

    pub fn to_doc(&self) -> Value {
        let mut derived = self.clone();
        if !derived.table_states.is_empty() {
            derived.sync_derived();
        }
        // Use `manifest_tables` / `manifest_table_states` instead of `tables`
        // because PostgreSQL's `stream-state-*` document stores `tables` as an
        // array of objects in the same `.pg2osync_meta` index; sharing the
        // field name triggers a mapper_parsing_exception under dynamic mapping
        // when both coexist.
        let mut states_obj = serde_json::Map::new();
        for (name, st) in &derived.table_states {
            let mut entry = serde_json::Map::new();
            entry.insert("generation".into(), json!(st.generation));
            entry.insert("loaded".into(), json!(st.loaded));
            if let Some(border) = st.sweep_border {
                entry.insert("sweep_border".into(), json!(border));
            }
            if let Some(blocked) = &st.sweep_blocked {
                entry.insert("sweep_blocked".into(), json!(blocked));
            }
            if let Some(anchor) = &st.anchor {
                entry.insert("anchor".into(), json!(anchor));
            }
            states_obj.insert(name.clone(), Value::Object(entry));
        }
        let mut doc = json!({
            "manifest_tables": derived.tables,
            "finished": derived.finished,
            "generation": derived.generation,
        });
        if derived.next_gen > 0 || !states_obj.is_empty() {
            doc["next_gen"] = json!(derived.next_gen);
        }
        if !states_obj.is_empty() {
            doc["manifest_table_states"] = Value::Object(states_obj);
        }
        doc
    }

    pub fn from_doc(src: &Value) -> Option<Self> {
        let generation = src.get("generation").and_then(Value::as_u64).unwrap_or(0);
        if let Some(states_obj) = src.get("manifest_table_states").and_then(Value::as_object) {
            let mut table_states = std::collections::BTreeMap::new();
            let mut max_gen = generation;
            for (name, val) in states_obj {
                let table_gen = val
                    .get("generation")
                    .and_then(Value::as_u64)
                    .unwrap_or(generation);
                let loaded = val.get("loaded").and_then(Value::as_bool).unwrap_or(false);
                let sweep_border = val.get("sweep_border").and_then(Value::as_u64);
                let sweep_blocked = val
                    .get("sweep_blocked")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let anchor = val
                    .get("anchor")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                max_gen = max_gen.max(table_gen);
                table_states.insert(
                    name.clone(),
                    LoadTableState {
                        generation: table_gen,
                        loaded,
                        sweep_border,
                        sweep_blocked,
                        anchor,
                    },
                );
            }
            let next_gen = src
                .get("next_gen")
                .and_then(Value::as_u64)
                .unwrap_or_else(|| max_gen.saturating_add(1))
                .max(max_gen.saturating_add(1));
            let mut manifest = Self {
                tables: Vec::new(),
                finished: false,
                generation,
                next_gen,
                table_states,
            };
            manifest.sync_derived();
            return Some(manifest);
        }

        let raw_tables = src.get("manifest_tables").or_else(|| src.get("tables"))?;
        let tables = strings(raw_tables)?;
        let finished = src.get("finished")?.as_bool()?;
        let mut table_states = std::collections::BTreeMap::new();
        for t in &tables {
            table_states.insert(
                t.clone(),
                LoadTableState {
                    generation,
                    loaded: finished,
                    sweep_border: None,
                    sweep_blocked: None,
                    anchor: None,
                },
            );
        }
        let next_gen = src
            .get("next_gen")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| generation.saturating_add(1))
            .max(generation.saturating_add(1));
        Some(Self {
            tables,
            finished,
            generation,
            next_gen,
            table_states,
        })
    }
}

/// What initial-load work the durable manifest and per-table progress require.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadPlan {
    Complete,
    Full {
        generation: u64,
    },
    /// Manifest finished, but newly added or renamed tables must be loaded.
    Tables {
        tables: Vec<String>,
        generation: u64,
    },
}

/// Inspect the durable manifest to decide what to load.
///
/// Single rule: a table counts as loaded ONLY when the durable manifest says
/// `loaded == true && sweep_border == None` for its current generation. A
/// missing manifest (including upgrades from v2.0.1, which deletes all
/// per-table progress docs on completion and leaves no proof that a load ever
/// finished) always returns `LoadPlan::Full { generation: 0 }`.
pub async fn plan_load(
    sink: &dyn crate::sink::Sink,
    stream: &crate::checkpoint::StreamId,
    tables: &[String],
    _has_checkpoint: bool,
) -> Result<LoadPlan, crate::error::CoreError> {
    if let Some(raw) = sink.read_state(&load_manifest_key(stream)).await? {
        let Some(manifest) = LoadManifest::from_doc(&raw) else {
            return Ok(LoadPlan::Full { generation: 0 });
        };
        let mut pending = Vec::new();
        let mut any_loaded = false;
        for table in tables {
            if manifest.is_table_loaded(table) && manifest.table_sweep_border(table).is_none() {
                any_loaded = true;
            } else {
                pending.push(table.clone());
            }
        }
        if pending.is_empty() {
            return Ok(LoadPlan::Complete);
        }
        if !any_loaded && !manifest.finished {
            return Ok(LoadPlan::Full {
                generation: manifest.generation,
            });
        }
        return Ok(LoadPlan::Tables {
            tables: pending,
            generation: manifest.generation,
        });
    }

    // No manifest exists: v2.0.1 deleted per-table progress docs when finished
    // and wrote its checkpoint before chunk 0, so a checkpoint alone cannot
    // prove any load finished. Load once from scratch (Option A).
    Ok(LoadPlan::Full { generation: 0 })
}

/// True when a previous load left a table unfinished, so this run has to carry
/// it on rather than trust the checkpoint and skip it.
///
/// A checkpoint says where streaming got to, which with a load recording its
/// own progress is a separate fact; trusting it alone is what silently skips a
/// load.
pub async fn unfinished(
    sink: &dyn crate::sink::Sink,
    stream: &crate::checkpoint::StreamId,
    tables: &[String],
) -> Result<bool, crate::error::CoreError> {
    for table in tables {
        let stored = sink
            .read_state(&load_progress_key(stream, table))
            .await?
            .as_ref()
            .and_then(LoadProgress::from_doc);
        if stored.is_some_and(|p| !p.finished) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// True when the durable manifest shows an initial load has not completed yet.
///
/// A missing manifest (including upgrades from 2.0.1, which deletes per-table
/// progress documents on completion and leaves no proof that the load finished)
/// returns `true` so the tables reload once with versioned writes only.
pub async fn unfinished_with_manifest(
    sink: &dyn crate::sink::Sink,
    stream: &crate::checkpoint::StreamId,
    tables: &[String],
) -> Result<bool, crate::error::CoreError> {
    Ok(!matches!(
        plan_load(sink, stream, tables, true).await?,
        LoadPlan::Complete
    ))
}

/// Which load marks have been handed out on one channel.
///
/// A loader sends a mark, then waits for the engine to report that everything
/// before it is durably written. The engine reports one number — the highest
/// mark it has written — so two loaders sharing a channel must not both use
/// the number five: one's confirmation would release the other's wait before
/// its rows had landed, and the progress it then recorded would claim a range
/// nothing wrote. One sequence per channel is what keeps a mark the property
/// of the rows sent under it.
#[derive(Clone, Debug, Default)]
pub struct MarkSequence(std::sync::Arc<std::sync::atomic::AtomicU64>);

impl MarkSequence {
    /// The next mark. Never zero, so it is always above the watch channel's
    /// initial value.
    pub fn next(&self) -> u64 {
        self.0
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .saturating_add(1)
    }
}

/// What one load run covers.
///
/// Shared by both sources' loaders so they cannot drift on what a scope means:
/// the initial load reads everything and remembers where it got to, an on-demand
/// re-snapshot reads one table and remembers nothing.
#[derive(Debug, Clone, Default)]
pub struct LoadScope {
    /// Only this qualified table, or every configured one.
    pub only: Option<String>,
    /// When set, load only this subset of tables (e.g. tables newly added to
    /// the configuration after an earlier finished manifest).
    pub only_tables: Option<Vec<String>>,
    /// Recovery generation encoded into per-table progress keys.
    pub generation: u64,
    /// An extra SQL predicate ANDed into every chunk's read, from
    /// `resnapshot --where`. Verbatim SQL: the operator typed it for this one
    /// run and it is theirs to get right.
    pub filter: Option<String>,
    /// The configured row filter of each table, by qualified name. Carried as
    /// the parsed predicate rather than as rendered SQL because each source
    /// spells identifiers and strings its own way, and the loader building
    /// the statement is the only place that knows which.
    pub table_filters: std::collections::HashMap<String, crate::filter::Filter>,
    /// Where this run's load marks come from. Shared with whatever else may
    /// be reading down the same channel; see [`MarkSequence`].
    pub marks: MarkSequence,
    /// Optional target index per qualified table for sweeping stale documents
    /// when a table carries a `sweep_border` in its `LoadManifest`.
    pub sweep_indices: std::collections::HashMap<String, String>,
    /// Position of the load run this scope's progress cursor belongs to.
    pub anchor: Option<String>,
    /// Set to 1 while the load waits for transactions of the source, so that
    /// whoever watches the process sees why nothing moves.
    pub waiting: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    /// Whether progress is recorded, so an interruption resumes instead of
    /// starting over.
    ///
    /// A re-snapshot records none. Its bookkeeping would live under the key the
    /// initial load uses, and leaving it behind would be read as an unfinished
    /// initial load at the next pipeline start — the silent skip that
    /// [`unfinished`] exists to prevent. Restarting a re-snapshot is cheap;
    /// corrupting the load's own state is not.
    pub resumable: bool,
}

impl LoadScope {
    /// Every configured table, resumable.
    pub fn initial_load() -> Self {
        Self {
            resumable: true,
            ..Default::default()
        }
    }

    /// One table that has just joined a running pipeline, resumable.
    ///
    /// Unlike a re-snapshot this records its progress, because there is
    /// nothing else that could: the section is in the file from now on, so a
    /// crash halfway through would leave the pipeline streaming a table whose
    /// older rows were never read, with nothing saying so. Recording it under
    /// the initial load's own key is what makes the next start finish the job.
    pub fn added_table(qualified_table: &str) -> Self {
        Self {
            only: Some(qualified_table.to_string()),
            resumable: true,
            ..Default::default()
        }
    }

    /// One table, optionally narrowed, recording nothing.
    pub fn resnapshot(qualified_table: &str, filter: Option<String>) -> Self {
        Self {
            only: Some(qualified_table.to_string()),
            filter,
            ..Default::default()
        }
    }

    /// Take the marks of a channel something else is already loading down.
    pub fn with_waiting_gauge(
        mut self,
        gauge: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        self.waiting = Some(gauge);
        self
    }

    pub fn with_marks(mut self, marks: MarkSequence) -> Self {
        self.marks = marks;
        self
    }

    /// Builder form, so neither constructor grows an argument every caller
    /// would have to pass.
    pub fn with_table_filters(
        mut self,
        filters: std::collections::HashMap<String, crate::filter::Filter>,
    ) -> Self {
        self.table_filters = filters;
        self
    }

    pub fn table_filter(&self, qualified_table: &str) -> Option<&crate::filter::Filter> {
        self.table_filters.get(qualified_table)
    }

    pub fn with_generation(mut self, generation: u64) -> Self {
        self.generation = generation;
        self
    }

    pub fn with_only_tables(mut self, tables: Vec<String>) -> Self {
        self.only_tables = Some(tables);
        self
    }

    pub fn with_sweep_indices(
        mut self,
        indices: std::collections::HashMap<String, String>,
    ) -> Self {
        self.sweep_indices = indices;
        self
    }

    pub fn with_anchor(mut self, anchor: Option<String>) -> Self {
        self.anchor = anchor;
        self
    }

    /// Whether this run should read `qualified_table` at all.
    pub fn covers(&self, qualified_table: &str) -> bool {
        if let Some(only) = self.only.as_deref() {
            return only == qualified_table;
        }
        if let Some(subset) = &self.only_tables {
            return subset.iter().any(|t| t == qualified_table);
        }
        true
    }
}

/// Where one table's progress is stored, as a document id.
///
/// Two pipelines may share a target, so the stream is part of the name for the
/// same reason it is part of the checkpoint's.
pub fn load_progress_key(stream: &crate::checkpoint::StreamId, qualified_table: &str) -> String {
    format!(
        "load-{}-{}-{}",
        tame_id(&stream.source),
        tame_id(&stream.stream),
        tame_id(qualified_table)
    )
}

/// Progress key scoped to a recovery generation (`0` keeps the legacy key).
pub fn load_progress_key_gen(
    stream: &crate::checkpoint::StreamId,
    qualified_table: &str,
    generation: u64,
) -> String {
    if generation == 0 {
        load_progress_key(stream, qualified_table)
    } else {
        format!(
            "{}-g{generation}",
            load_progress_key(stream, qualified_table)
        )
    }
}

/// Progress key prefix shared by every table and generation of `stream`.
pub fn load_progress_prefix(stream: &crate::checkpoint::StreamId) -> String {
    format!(
        "load-{}-{}-",
        tame_id(&stream.source),
        tame_id(&stream.stream)
    )
}

/// If `key` is a per-table load progress document for `stream`, return its
/// generation (`0` for legacy keys without a `-g<N>` suffix).
pub fn progress_key_generation(stream: &crate::checkpoint::StreamId, key: &str) -> Option<u64> {
    let prefix = load_progress_prefix(stream);
    let rest = key.strip_prefix(&prefix)?;
    // Skip `load-manifest-...` documents, which share the `load-` prefix.
    if key == load_manifest_key(stream) {
        return None;
    }
    if let Some((_, suffix)) = rest.rsplit_once("-g")
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
    {
        return suffix.parse::<u64>().ok();
    }
    Some(0)
}

/// Pick a generation strictly above every generation present in the existing
/// manifest and any surviving per-table progress keys in the target store.
pub async fn next_fresh_generation(
    sink: &dyn crate::sink::Sink,
    stream: &crate::checkpoint::StreamId,
) -> Result<u64, crate::error::CoreError> {
    let mut next = 1u64;
    if let Some(raw) = sink.read_state(&load_manifest_key(stream)).await?
        && let Some(m) = LoadManifest::from_doc(&raw)
    {
        next = next.max(m.next_gen);
        next = next.max(m.generation.saturating_add(1));
        for st in m.table_states.values() {
            next = next.max(st.generation.saturating_add(1));
        }
    }
    for (key, _) in sink.list_state().await? {
        if let Some(g) = progress_key_generation(stream, &key) {
            next = next.max(g.saturating_add(1));
        }
    }
    Ok(next)
}

/// Where a stream's whole-load manifest is stored, as a document id.
pub fn load_manifest_key(stream: &crate::checkpoint::StreamId) -> String {
    format!(
        "load-manifest-{}-{}",
        tame_id(&stream.source),
        tame_id(&stream.stream)
    )
}

fn tame_id(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// How a load's summary line names the operator's ceiling on its rate.
///
/// Shared by both sources so the number an operator configured is spelled the
/// same wherever the load reports itself; an unexpectedly slow load is then
/// explained on the line that shows it, not in another one further up.
pub fn rate_cap_note(max_rows_per_sec: Option<u32>) -> String {
    max_rows_per_sec
        .map(|n| format!(", capped at {n} rows/s"))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::StreamId;

    #[test]
    fn manifest_does_not_collide_with_stream_state_tables_field() {
        let manifest = LoadManifest::new_for_tables(&["db.a".into(), "db.b".into()], None);
        let doc = manifest.to_doc();
        assert!(doc.get("tables").is_none(), "must not emit `tables`: {doc}");
        assert_eq!(LoadManifest::from_doc(&doc), Some(manifest));
        // Legacy manifests written with `tables` still parse.
        let legacy = json!({
            "tables": ["db.a", "db.b"],
            "finished": false,
            "generation": 0,
        });
        let parsed = LoadManifest::from_doc(&legacy).unwrap();
        assert_eq!(parsed.tables, vec!["db.a", "db.b"]);
        assert!(!parsed.finished);
        assert!(!parsed.is_table_loaded("db.a"));
        assert!(!parsed.is_table_loaded("db.b"));
    }

    #[test]
    fn progress_round_trips() {
        for cursor in [
            LoadCursor::Ranges {
                boundaries: vec!["'a'".into(), "'b'".into()],
                done: 1,
            },
            LoadCursor::After(vec!["42".into(), "'acme'".into()]),
        ] {
            let p = LoadProgress {
                cursor,
                finished: false,
                anchor: Some("binlog.000001@154".into()),
            };
            assert_eq!(LoadProgress::from_doc(&p.to_doc()), Some(p));
        }
    }

    #[test]
    fn a_document_written_before_there_were_two_shapes_still_reads() {
        let stored = json!({"boundaries": ["'a'"], "done": 0, "finished": false});
        assert!(matches!(
            LoadProgress::from_doc(&stored).map(|p| p.cursor),
            Some(LoadCursor::Ranges { done: 0, .. })
        ));
    }

    #[test]
    fn an_unreadable_document_is_absent_rather_than_wrong() {
        // an older or corrupt layout must cost a reload, never a skipped range
        assert_eq!(LoadProgress::from_doc(&json!({"done": 3})), None);
    }

    #[test]
    fn a_scope_selects_one_table_or_all_of_them() {
        let all = LoadScope::initial_load();
        assert!(all.covers("public.users") && all.covers("public.orders"));
        assert!(
            all.resumable,
            "an initial load has somewhere to resume from"
        );

        let one = LoadScope::resnapshot("public.users", Some("tenant = 1".into()));
        assert!(one.covers("public.users"));
        assert!(!one.covers("public.orders"));
        assert!(
            !one.resumable,
            "its progress would be read as an unfinished initial load"
        );
    }

    #[test]
    fn two_streams_do_not_share_a_progress_document() {
        let stream = |s: &str| StreamId {
            source: "postgres".into(),
            stream: s.into(),
            publication: "pub".into(),
        };
        assert_ne!(
            load_progress_key(&stream("one"), "public.users"),
            load_progress_key(&stream("two"), "public.users")
        );
    }

    #[test]
    fn a_key_is_safe_as_a_document_id() {
        let key = load_progress_key(
            &StreamId {
                source: "postgres".into(),
                stream: "s".into(),
                publication: "p".into(),
            },
            "we\"ird.tbl",
        );
        assert_eq!(key, "load-postgres-s-we_ird_tbl");
    }

    struct MemorySink(std::sync::Mutex<std::collections::HashMap<String, Value>>);

    impl MemorySink {
        fn with(entries: impl IntoIterator<Item = (String, Value)>) -> Self {
            Self(std::sync::Mutex::new(entries.into_iter().collect()))
        }
    }

    #[async_trait::async_trait]
    impl crate::sink::Sink for MemorySink {
        async fn ensure_ready(
            &self,
            _tables: &[crate::sink::IndexSpec],
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            _index: &str,
            _ids: &[(String, Option<String>)],
        ) -> Result<Vec<Option<Value>>, crate::error::CoreError> {
            Ok(Vec::new())
        }
        async fn write(
            &self,
            _batch: Vec<crate::sink::LsnOp>,
        ) -> Result<crate::sink::SinkAck, crate::error::CoreError> {
            Ok(crate::sink::SinkAck::written(None))
        }
        async fn truncate_index(
            &self,
            _index: &str,
            _version: Option<u64>,
            _only: Option<(&str, &str)>,
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn refresh(&self, _indices: &[String]) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn read_state(&self, key: &str) -> Result<Option<Value>, crate::error::CoreError> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
        async fn write_checkpoint(
            &self,
            _checkpoint: &crate::checkpoint::Checkpoint,
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn read_checkpoint(
            &self,
            _stream: &StreamId,
        ) -> Result<Option<crate::checkpoint::Checkpoint>, crate::error::CoreError> {
            Ok(None)
        }
        async fn write_lease(
            &self,
            _lease: &crate::checkpoint::Lease,
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn read_lease(
            &self,
            _stream: &StreamId,
        ) -> Result<Option<crate::checkpoint::Lease>, crate::error::CoreError> {
            Ok(None)
        }
        async fn clear_lease(&self, _stream: &StreamId) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn quarantine(
            &self,
            _rejected: &[crate::sink::Rejection],
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn list_rejects(
            &self,
            _limit: usize,
        ) -> Result<(Vec<crate::sink::StoredReject>, u64), crate::error::CoreError> {
            Ok((Vec::new(), 0))
        }
        async fn clear_reject(&self, _id: &str) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn read_lease_guarded(
            &self,
            s: &StreamId,
        ) -> Result<
            (
                Option<crate::checkpoint::Lease>,
                Option<crate::sink::LeaseToken>,
            ),
            crate::error::CoreError,
        > {
            crate::sink::read_lease_guarded_snapshot(self, s).await
        }
        async fn write_lease_if_unchanged(
            &self,
            l: &crate::checkpoint::Lease,
            e: Option<&crate::sink::LeaseToken>,
        ) -> Result<Option<crate::sink::LeaseToken>, crate::error::CoreError> {
            crate::sink::write_lease_if_unchanged_snapshot(self, l, e).await
        }
        async fn clear_lease_if_owner(
            &self,
            s: &StreamId,
            r: &str,
        ) -> Result<bool, crate::error::CoreError> {
            crate::sink::clear_lease_if_owner_snapshot(self, s, r).await
        }
        async fn health(&self) -> Result<crate::sink::Health, crate::error::CoreError> {
            Ok(crate::sink::Health::Up)
        }
        fn set_write_guard(&self, _guard: crate::sink::WriteGuard) {}
        fn set_index_claimer(&self, _claimer: crate::sink::IndexClaimer) {}
        async fn write_state(
            &self,
            _key: &str,
            _doc: &serde_json::Value,
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn clear_state(&self, _key: &str) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
        async fn list_state(
            &self,
        ) -> Result<Vec<(String, serde_json::Value)>, crate::error::CoreError> {
            Ok(self
                .0
                .lock()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
        async fn resolve_indices_with_base(
            &self,
            _index: &str,
        ) -> Result<Vec<(String, Option<u64>)>, crate::error::CoreError> {
            Ok(Vec::new())
        }
        async fn write_index_version_base(
            &self,
            _index: &str,
            _version_base: u64,
        ) -> Result<(), crate::error::CoreError> {
            Ok(())
        }
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
        fn noop(_: *const ()) {}
        fn clone(ptr: *const ()) -> RawWaker {
            RawWaker::new(ptr, &VTABLE)
        }
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) };
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("MemorySink futures never yield Pending"),
        }
    }

    #[test]
    fn manifest_catches_crash_before_first_table_and_between_tables() {
        block_on(async {
            let stream = StreamId {
                source: "postgres".into(),
                stream: "s".into(),
                publication: "p".into(),
            };
            let tables = vec!["public.a".to_string(), "public.b".to_string()];

            // No manifest (including v2.0.1 upgrades): checkpoint alone cannot
            // prove any load finished, so load once (Option A).
            let clean = MemorySink::with([]);
            assert!(
                unfinished_with_manifest(&clean, &stream, &tables)
                    .await
                    .unwrap()
            );

            // Crash during key_bounds of the first table: manifest exists, no table doc.
            let during_first = MemorySink::with([(
                load_manifest_key(&stream),
                LoadManifest::new_for_tables(&tables, None).to_doc(),
            )]);
            assert!(
                unfinished_with_manifest(&during_first, &stream, &tables)
                    .await
                    .unwrap()
            );

            // Crash between tables after upgrading from 2.0.1 (no manifest yet).
            let between_201 = MemorySink::with([(
                load_progress_key(&stream, "public.a"),
                LoadProgress {
                    cursor: LoadCursor::Ranges {
                        boundaries: vec![],
                        done: 1,
                    },
                    finished: true,
                    anchor: None,
                }
                .to_doc(),
            )]);
            assert!(
                unfinished_with_manifest(&between_201, &stream, &tables)
                    .await
                    .unwrap()
            );

            // Finished manifest suppresses false reload even if a per-table doc failed to clear.
            let mut finished_manifest = LoadManifest::new_for_tables(&tables, None);
            for t in &tables {
                let g = finished_manifest.table_generation(t);
                finished_manifest.mark_table_loaded(t, g);
            }
            let stale_cleared = MemorySink::with([
                (load_manifest_key(&stream), finished_manifest.to_doc()),
                (
                    load_progress_key(&stream, "public.a"),
                    LoadProgress {
                        cursor: LoadCursor::Ranges {
                            boundaries: vec![],
                            done: 1,
                        },
                        finished: true,
                        anchor: None,
                    }
                    .to_doc(),
                ),
            ]);
            assert!(
                !unfinished_with_manifest(&stale_cleared, &stream, &tables)
                    .await
                    .unwrap()
            );

            // Finished manifest wins even if clearing a finished=false per-table
            // progress doc failed.
            let stale_unfinished = MemorySink::with([
                (load_manifest_key(&stream), finished_manifest.to_doc()),
                (
                    load_progress_key(&stream, "public.a"),
                    LoadProgress {
                        cursor: LoadCursor::Ranges {
                            boundaries: vec![],
                            done: 0,
                        },
                        finished: false,
                        anchor: None,
                    }
                    .to_doc(),
                ),
            ]);
            assert_eq!(
                plan_load(&stale_unfinished, &stream, &tables, true)
                    .await
                    .unwrap(),
                LoadPlan::Complete
            );

            // Adding a new table after a finished manifest loads only the new table.
            let added = vec![
                "public.a".to_string(),
                "public.b".to_string(),
                "public.c".to_string(),
            ];
            assert_eq!(
                plan_load(&stale_cleared, &stream, &added, true)
                    .await
                    .unwrap(),
                LoadPlan::Tables {
                    tables: vec!["public.c".to_string()],
                    generation: 0,
                }
            );

            // Bumped generation ignores an old generation's finished=true progress doc.
            let gen1 = load_progress_key_gen(&stream, "public.a", 1);
            assert_ne!(gen1, load_progress_key(&stream, "public.a"));
            let mut new_gen_m = LoadManifest::new_for_tables(&tables, None);
            new_gen_m.generation = 1;
            let new_gen_manifest = MemorySink::with([
                (load_manifest_key(&stream), new_gen_m.to_doc()),
                (
                    load_progress_key(&stream, "public.a"),
                    LoadProgress {
                        cursor: LoadCursor::Ranges {
                            boundaries: vec![],
                            done: 1,
                        },
                        finished: true,
                        anchor: None,
                    }
                    .to_doc(),
                ),
            ]);
            assert_eq!(
                plan_load(&new_gen_manifest, &stream, &tables, false)
                    .await
                    .unwrap(),
                LoadPlan::Full { generation: 1 }
            );
        });
    }

    #[test]
    fn stop_after_every_durable_write_keeps_all_rows_for_mysql_and_postgres() {
        use std::collections::{BTreeMap, BTreeSet};

        #[derive(Clone, Default)]
        struct FakeStore {
            checkpoint: Option<u64>,
            state: BTreeMap<String, Value>,
            // table -> (doc_id -> version)
            docs: BTreeMap<String, BTreeMap<String, u64>>,
        }

        // Record a snapshot after every durable write so we can restart from
        // every single intermediate state.
        let run_mysql_scenario = |initial: FakeStore,
                                  configured: &[&str],
                                  source: &BTreeMap<String, BTreeSet<String>>,
                                  border: Option<u64>,
                                  resnapshot_only: Option<&str>|
         -> (Vec<FakeStore>, FakeStore) {
            let sid = StreamId {
                source: "mysql".into(),
                stream: "s1".into(),
                publication: "binlog".into(),
            };
            let mkey = load_manifest_key(&sid);
            let cfg: Vec<String> = configured.iter().map(|s| (*s).to_string()).collect();
            let mut st = initial;
            let mut snapshots = Vec::new();
            let mut snap = |s: &FakeStore| snapshots.push(s.clone());

            if let Some(only) = resnapshot_only {
                // Resnapshot touches neither manifest nor progress docs.
                let ver = border.unwrap_or(100);
                for id in source.get(only).unwrap() {
                    let e = st.docs.entry(only.to_string()).or_default();
                    let cur = e.get(id).copied().unwrap_or(0);
                    if ver >= cur {
                        e.insert(id.clone(), ver);
                    }
                }
                snap(&st);
                return (snapshots, st);
            }

            let existing = st.state.get(&mkey).and_then(LoadManifest::from_doc);
            let is_fresh = st.checkpoint.is_none();
            let pos = border.unwrap_or(10);
            let anchor = Some(format!("binlog.000001@{pos}"));
            let (mut manifest, _, changed) = if is_fresh {
                let sweep_if_manifest = existing.is_some().then_some(border).flatten();
                let start_gen = block_on(next_fresh_generation(
                    &MemorySink::with(st.state.clone()),
                    &sid,
                ))
                .unwrap();
                (
                    LoadManifest::new_for_tables_from(
                        &cfg,
                        start_gen,
                        sweep_if_manifest,
                        anchor.clone(),
                    ),
                    cfg.clone(),
                    true,
                )
            } else {
                match existing {
                    Some(prev) => prev.reconcile_with_anchor(&cfg, border, anchor.clone()),
                    None => {
                        let start_gen = block_on(next_fresh_generation(
                            &MemorySink::with(st.state.clone()),
                            &sid,
                        ))
                        .unwrap();
                        (
                            LoadManifest::new_for_tables_from(
                                &cfg,
                                start_gen,
                                None,
                                anchor.clone(),
                            ),
                            cfg.clone(),
                            true,
                        )
                    }
                }
            };
            if changed {
                st.state.insert(mkey.clone(), manifest.to_doc());
                snap(&st);
            }
            if st.checkpoint.is_none() {
                st.checkpoint = Some(pos);
                snap(&st);
            }

            for tbl in &cfg {
                if manifest.is_table_loaded(tbl) && manifest.table_sweep_border(tbl).is_none() {
                    continue;
                }
                let tgen = manifest.table_generation(tbl);
                let pkey = load_progress_key_gen(&sid, tbl, tgen);
                let sweep = manifest.table_sweep_border(tbl);
                let expected_anchor = manifest
                    .table_anchor(tbl)
                    .map(str::to_string)
                    .or_else(|| anchor.clone());
                let raw_stored = st.state.get(&pkey).and_then(LoadProgress::from_doc);
                let stored = raw_stored.filter(|p| {
                    expected_anchor.is_none() || p.anchor.as_deref() == expected_anchor.as_deref()
                });
                let table_loaded = manifest.is_table_loaded(tbl);
                if !table_loaded && !stored.as_ref().is_some_and(|p| p.finished) {
                    let resume_after = stored.and_then(|p| match p.cursor {
                        LoadCursor::After(k) => k.into_iter().next(),
                        LoadCursor::Ranges { .. } => None,
                    });
                    let ver = sweep.unwrap_or(pos);
                    for id in source.get(tbl).unwrap() {
                        if let Some(after) = resume_after.as_deref()
                            && id.as_str() <= after
                        {
                            continue;
                        }
                        let e = st.docs.entry(tbl.clone()).or_default();
                        let cur = e.get(id).copied().unwrap_or(0);
                        if ver >= cur {
                            e.insert(id.clone(), ver);
                        }
                        st.state.insert(
                            pkey.clone(),
                            LoadProgress {
                                cursor: LoadCursor::After(vec![id.clone()]),
                                finished: false,
                                anchor: expected_anchor.clone(),
                            }
                            .to_doc(),
                        );
                        snap(&st);
                    }
                    st.state.insert(
                        pkey.clone(),
                        LoadProgress {
                            cursor: LoadCursor::After(vec![]),
                            finished: true,
                            anchor: expected_anchor.clone(),
                        }
                        .to_doc(),
                    );
                    snap(&st);
                }
                if let Some(b) = sweep {
                    if let Some(docs) = st.docs.get_mut(tbl) {
                        docs.retain(|_, v| *v >= b);
                    }
                    snap(&st);
                }
                manifest.mark_table_loaded(tbl, tgen);
                st.state.insert(mkey.clone(), manifest.to_doc());
                snap(&st);
                st.state.remove(&pkey);
                snap(&st);
            }
            (snapshots, st)
        };

        let mut source: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        source.insert(
            "db.a".into(),
            ["1", "2"].into_iter().map(String::from).collect(),
        );
        source.insert(
            "db.b".into(),
            ["10", "20"].into_iter().map(String::from).collect(),
        );
        source.insert(
            "db.c".into(),
            ["100"].into_iter().map(String::from).collect(),
        );

        // Helper: restarting from any intermediate snapshot reaches exact source state.
        let verify_all_restarts =
            |label: &str,
             snaps: &[FakeStore],
             configured: &[&str],
             border: Option<u64>,
             newer_doc: Option<(&str, &str, u64)>| {
                for (step, snap) in snaps.iter().enumerate() {
                    let (_, after) =
                        run_mysql_scenario(snap.clone(), configured, &source, border, None);
                    for tbl in configured {
                        let got: BTreeSet<String> = after
                            .docs
                            .get(*tbl)
                            .map(|m| m.keys().cloned().collect())
                            .unwrap_or_default();
                        let mut want = source.get(*tbl).unwrap().clone();
                        if let Some((nt, nid, _)) = newer_doc
                            && nt == *tbl
                        {
                            want.insert(nid.to_string());
                        }
                        assert_eq!(got, want, "{label} step={step} table={tbl}");
                    }
                }
            };

        // 1. First load (A, B, C)
        let (snaps1, done1) = run_mysql_scenario(
            FakeStore::default(),
            &["db.a", "db.b", "db.c"],
            &source,
            None,
            None,
        );
        verify_all_restarts("first_load", &snaps1, &["db.a", "db.b", "db.c"], None, None);

        // 2. Added table (A, B loaded -> add C)
        let (_, ab_done) =
            run_mysql_scenario(FakeStore::default(), &["db.a", "db.b"], &source, None, None);
        let (snaps2, _) = run_mysql_scenario(
            ab_done.clone(),
            &["db.a", "db.b", "db.c"],
            &source,
            Some(50),
            None,
        );
        verify_all_restarts(
            "added_table",
            &snaps2,
            &["db.a", "db.b", "db.c"],
            Some(50),
            None,
        );

        // 3. Removed table (A, B loaded -> A only)
        let (snaps3, a_only) = run_mysql_scenario(ab_done.clone(), &["db.a"], &source, None, None);
        let sid = StreamId {
            source: "mysql".into(),
            stream: "s1".into(),
            publication: "binlog".into(),
        };
        let a_manifest =
            LoadManifest::from_doc(a_only.state.get(&load_manifest_key(&sid)).unwrap()).unwrap();
        assert!(!a_manifest.table_states.contains_key("db.b"));
        verify_all_restarts("removed_table", &snaps3, &["db.a"], None, None);

        // 4. Table that comes back (A only -> A, B again, with stale doc 999@5 and newer doc 30@200,
        //    plus stale old finished=true progress doc for B at its old generation).
        let mut returning = a_only;
        returning
            .docs
            .entry("db.b".into())
            .or_default()
            .insert("999".into(), 5); // deleted while B was removed -> must be swept
        returning
            .docs
            .entry("db.b".into())
            .or_default()
            .insert("30".into(), 200); // written later by stream -> must survive
        let old_b_gen =
            LoadManifest::from_doc(ab_done.state.get(&load_manifest_key(&sid)).unwrap())
                .unwrap()
                .table_generation("db.b");
        returning.state.insert(
            load_progress_key_gen(&sid, "db.b", old_b_gen),
            LoadProgress {
                cursor: LoadCursor::After(vec![]),
                finished: true,
                anchor: None,
            }
            .to_doc(),
        );
        let (snaps4, returned_done) =
            run_mysql_scenario(returning, &["db.a", "db.b"], &source, Some(100), None);
        verify_all_restarts(
            "returned_table",
            &snaps4,
            &["db.a", "db.b"],
            Some(100),
            Some(("db.b", "30", 200)),
        );
        assert!(
            !returned_done.docs["db.b"].contains_key("999"),
            "deleted row from while B was removed must be swept"
        );
        assert_eq!(returned_done.docs["db.b"].get("30"), Some(&200));

        // 5. Resnapshot of one table touches no manifest or progress state.
        let (snaps5, after_resnap) = run_mysql_scenario(
            done1.clone(),
            &["db.a", "db.b", "db.c"],
            &source,
            Some(300),
            Some("db.a"),
        );
        assert_eq!(after_resnap.state, done1.state);
        verify_all_restarts(
            "resnapshot",
            &snaps5,
            &["db.a", "db.b", "db.c"],
            Some(300),
            None,
        );

        // 6. Upgrade from v2.0.1 (checkpoint only, no manifest, no progress docs):
        //    versioned writes only, NO sweep (existing documents are NOT deleted).
        let mut v201 = FakeStore {
            checkpoint: Some(10),
            ..Default::default()
        };
        v201.docs
            .entry("db.b".into())
            .or_default()
            .insert("existing".into(), 5);
        v201.docs
            .entry("db.b".into())
            .or_default()
            .insert("live".into(), 200);
        let (snaps6, upgraded) =
            run_mysql_scenario(v201, &["db.a", "db.b"], &source, Some(100), None);
        for (step, snap) in snaps6.iter().enumerate() {
            let (_, after) =
                run_mysql_scenario(snap.clone(), &["db.a", "db.b"], &source, None, None);
            for (tbl, id) in [("db.a", "1"), ("db.a", "2"), ("db.b", "10"), ("db.b", "20")] {
                assert!(
                    after.docs[tbl].contains_key(id),
                    "upgrade_201 step={step} {tbl}/{id}"
                );
            }
            assert!(
                after.docs["db.b"].contains_key("existing"),
                "upgrade_201 step={step} must not delete existing documents"
            );
            assert_eq!(after.docs["db.b"].get("live"), Some(&200));
        }
        assert!(upgraded.docs["db.b"].contains_key("existing"));
        assert_eq!(upgraded.docs["db.b"].get("live"), Some(&200));
        // Second restart after upgrade sees the manifest and does NOT reload again.
        let plan_after = block_on(async {
            let sink = MemorySink::with(upgraded.state.clone());
            plan_load(&sink, &sid, &["db.a".into(), "db.b".into()], true)
                .await
                .unwrap()
        });
        assert_eq!(plan_after, LoadPlan::Complete);

        // 7. Hot remove: B is removed durably from manifest before the stream
        //    drops it; when B is later added back and stops before chunk 0,
        //    it MUST be loaded (never left marked loaded=true).
        let mut hot_rm_state = ab_done.clone();
        let prev_m =
            LoadManifest::from_doc(hot_rm_state.state.get(&load_manifest_key(&sid)).unwrap())
                .unwrap();
        let (m_after_rm, _, changed_rm) =
            prev_m.reconcile_with_anchor(&["db.a".into()], None, None);
        assert!(changed_rm);
        hot_rm_state
            .state
            .insert(load_manifest_key(&sid), m_after_rm.to_doc());
        let after_rm =
            LoadManifest::from_doc(hot_rm_state.state.get(&load_manifest_key(&sid)).unwrap())
                .unwrap();
        assert!(!after_rm.table_states.contains_key("db.b"));
        // Now B is hot-added back and stops right after manifest write (before chunk 0).
        let (snaps7, _) =
            run_mysql_scenario(hot_rm_state, &["db.a", "db.b"], &source, Some(120), None);
        verify_all_restarts(
            "hot_remove_and_readd",
            &snaps7,
            &["db.a", "db.b"],
            Some(120),
            None,
        );

        // 8. Hot add: B is recorded in manifest with loaded=false, sweep_border,
        //    and anchor BEFORE first chunk; stopping after every write finishes B.
        let (_, a_done) = run_mysql_scenario(FakeStore::default(), &["db.a"], &source, None, None);
        let mut hot_add_init = a_done;
        hot_add_init
            .docs
            .entry("db.b".into())
            .or_default()
            .insert("stale_b".into(), 5);
        hot_add_init
            .docs
            .entry("db.b".into())
            .or_default()
            .insert("live_b".into(), 200);
        let (snaps8, hot_add_done) =
            run_mysql_scenario(hot_add_init, &["db.a", "db.b"], &source, Some(100), None);
        verify_all_restarts(
            "hot_add",
            &snaps8,
            &["db.a", "db.b"],
            Some(100),
            Some(("db.b", "live_b", 200)),
        );
        assert!(!hot_add_done.docs["db.b"].contains_key("stale_b"));
        assert_eq!(hot_add_done.docs["db.b"].get("live_b"), Some(&200));

        // 9. Lost checkpoint with surviving `-g1` / `-g2` progress cursors:
        //    fresh load MUST pick a generation above all existing keys and bind
        //    its anchor so stale cursors past row 1 are ignored and NO row is lost.
        let mut lost_ckpt = FakeStore::default();
        lost_ckpt.state.insert(
            load_progress_key_gen(&sid, "db.a", 1),
            LoadProgress {
                cursor: LoadCursor::After(vec!["1".into()]), // would skip row "1"!
                finished: false,
                anchor: Some("binlog.000001@10".into()),
            }
            .to_doc(),
        );
        lost_ckpt.state.insert(
            load_progress_key_gen(&sid, "db.b", 2),
            LoadProgress {
                cursor: LoadCursor::After(vec!["10".into()]), // would skip row "10"!
                finished: false,
                anchor: Some("binlog.000001@10".into()),
            }
            .to_doc(),
        );
        let (snaps9, lost_done) =
            run_mysql_scenario(lost_ckpt, &["db.a", "db.b"], &source, Some(500), None);
        let lost_manifest =
            LoadManifest::from_doc(lost_done.state.get(&load_manifest_key(&sid)).unwrap()).unwrap();
        assert!(lost_manifest.table_generation("db.a") > 2);
        assert!(lost_manifest.table_generation("db.b") > 2);
        verify_all_restarts(
            "lost_checkpoint",
            &snaps9,
            &["db.a", "db.b"],
            Some(500),
            None,
        );

        // 10. Lost checkpoint WITH existing manifest: gets a sweep_border so
        //     stale rows deleted while the checkpoint was gone are swept, while
        //     newer streamed writes survive.
        let mut lost_with_manifest = ab_done.clone();
        lost_with_manifest.checkpoint = None;
        lost_with_manifest
            .docs
            .entry("db.b".into())
            .or_default()
            .insert("deleted_while_lost".into(), 5);
        lost_with_manifest
            .docs
            .entry("db.b".into())
            .or_default()
            .insert("newer_stream".into(), 900);
        let prev_gen_max =
            LoadManifest::from_doc(ab_done.state.get(&load_manifest_key(&sid)).unwrap())
                .unwrap()
                .next_gen;
        let fresh_m = LoadManifest::new_for_tables_from(
            &["db.a".into(), "db.b".into()],
            prev_gen_max,
            Some(500),
            Some("binlog.000001@500".into()),
        );
        lost_with_manifest
            .state
            .insert(load_manifest_key(&sid), fresh_m.to_doc());
        let (snaps10, lost_m_done) = run_mysql_scenario(
            lost_with_manifest,
            &["db.a", "db.b"],
            &source,
            Some(500),
            None,
        );
        assert!(
            !lost_m_done.docs["db.b"].contains_key("deleted_while_lost"),
            "stale doc deleted while checkpoint was lost must be swept when manifest existed"
        );
        assert_eq!(lost_m_done.docs["db.b"].get("newer_stream"), Some(&900));
        verify_all_restarts(
            "lost_checkpoint_with_manifest",
            &snaps10,
            &["db.a", "db.b"],
            Some(500),
            Some(("db.b", "newer_stream", 900)),
        );

        // 11. Blocked sweep stays blocked after sibling table is removed:
        //     the sibling's document is never deleted.
        let mut blocked_m =
            LoadManifest::new_for_tables(&["db.a".into(), "db.b".into()], Some(500));
        let gb_blk = blocked_m.table_generation("db.b");
        blocked_m.mark_table_loaded_sweep_blocked(
            "db.b",
            gb_blk,
            500,
            "shared index; stays blocked".into(),
        );
        let (after_rm_sib, _, _) = blocked_m.reconcile(&["db.b".into()], None);
        assert!(after_rm_sib.is_table_loaded("db.b"));
        assert_eq!(after_rm_sib.table_sweep_border("db.b"), Some(500));
        assert!(after_rm_sib.table_sweep_blocked("db.b").is_some());

        // PostgreSQL StreamState check for the same four table cases:
        // first load, added table, removed table, returned table into non-empty index.
        use crate::stream_state::{
            Decision, DecisionConfig, Observation, SlotObservation, StreamState, decide,
        };
        let pg_cfg = DecisionConfig::default();
        let pg_tables = |list: &[(&str, &str)]| -> Vec<(String, String)> {
            list.iter()
                .map(|(t, i)| ((*t).to_string(), (*i).to_string()))
                .collect()
        };
        let pg_obs = |cfg_t: &[(&str, &str)], non_empty: &[&str]| Observation {
            checkpoint_lsn: Some(100),
            current_wal_lsn: Some(120),
            identity: Some(crate::stream_state::SourceIdentity {
                system_identifier: "sys1".into(),
                timeline_id: 1,
            }),
            slot: SlotObservation {
                exists: true,
                lost: false,
                reason: None,
                confirmed_flush_lsn: Some(100),
                restart_lsn: Some(100),
                current_lsn: Some(120),
            },
            configured_tables: pg_tables(cfg_t),
            non_empty_indices: non_empty.iter().map(|s| (*s).to_string()).collect(),
            now_epoch: 1000,
            ..Default::default()
        };
        // PG 1. First load (A, B)
        let mut pg_st = StreamState::new();
        let mut pg_first_obs = pg_obs(&[("public.a", "idx_a"), ("public.b", "idx_b")], &[]);
        pg_first_obs.checkpoint_lsn = None;
        match decide(&pg_st, &pg_first_obs, &pg_cfg) {
            Decision::Run {
                mut next_state,
                tables_to_load,
                ..
            } => {
                assert_eq!(tables_to_load, vec!["public.a", "public.b"]);
                assert_eq!(next_state.pending_load_tables, vec!["public.a", "public.b"]);
                next_state.set_table_loaded("public.a", "idx_a", 0);
                next_state.set_table_loaded("public.b", "idx_b", 0);
                pg_st = next_state;
            }
            other => panic!("unexpected PG first load: {other:?}"),
        }
        // PG 2. Added table (A, B, C)
        match decide(
            &pg_st,
            &pg_obs(
                &[
                    ("public.a", "idx_a"),
                    ("public.b", "idx_b"),
                    ("public.c", "idx_c"),
                ],
                &[],
            ),
            &pg_cfg,
        ) {
            Decision::Run {
                mut next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert_eq!(tables_to_load, vec!["public.c"]);
                assert!(!sweep_due);
                next_state.set_table_loaded("public.c", "idx_c", 0);
                pg_st = next_state;
            }
            other => panic!("unexpected PG added table: {other:?}"),
        }
        // PG 3. Removed table (A only)
        match decide(&pg_st, &pg_obs(&[("public.a", "idx_a")], &[]), &pg_cfg) {
            Decision::Run { next_state, .. } => {
                assert!(!next_state.tables.contains_key("public.b"));
                pg_st = next_state;
            }
            other => panic!("unexpected PG removed table: {other:?}"),
        }
        // PG 4. Returned table B into non-empty idx_b triggers reload + sweep (B4).
        match decide(
            &pg_st,
            &pg_obs(&[("public.a", "idx_a"), ("public.b", "idx_b")], &["idx_b"]),
            &pg_cfg,
        ) {
            Decision::Run {
                next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert!(sweep_due);
                assert!(next_state.generation > pg_st.generation);
                assert!(tables_to_load.contains(&"public.b".to_string()));
            }
            other => panic!("unexpected PG returned table: {other:?}"),
        }
    }

    #[test]
    fn next_fresh_generation_beats_manifest_and_surviving_progress_keys() {
        block_on(async {
            let stream = StreamId {
                source: "mysql".into(),
                stream: "srv".into(),
                publication: "binlog".into(),
            };
            let other_stream = StreamId {
                source: "mysql".into(),
                stream: "other".into(),
                publication: "binlog".into(),
            };
            let mut m = LoadManifest::new_for_tables_from(
                &["db.a".into()],
                4,
                None,
                Some("binlog.000001@10".into()),
            );
            m.mark_table_loaded("db.a", 4);
            let sink = MemorySink::with([
                (load_manifest_key(&stream), m.to_doc()),
                (load_progress_key_gen(&stream, "db.b", 9), json!({})),
                (load_progress_key_gen(&other_stream, "db.x", 99), json!({})),
            ]);
            assert_eq!(next_fresh_generation(&sink, &stream).await.unwrap(), 10);
            assert_eq!(
                progress_key_generation(&stream, &load_manifest_key(&stream)),
                None
            );
            assert_eq!(
                progress_key_generation(&stream, &load_progress_key(&stream, "db.a")),
                Some(0)
            );
            assert_eq!(
                progress_key_generation(&stream, &load_progress_key_gen(&stream, "db.b", 9)),
                Some(9)
            );
            assert_eq!(
                progress_key_generation(&stream, &load_progress_key_gen(&other_stream, "db.x", 99)),
                None
            );
        });
    }

    #[test]
    fn blocked_sweep_keeps_debt_while_marking_table_loaded() {
        let mut m = LoadManifest::new_for_tables(&["db.a".into()], Some(500));
        let g = m.table_generation("db.a");
        m.mark_table_loaded_sweep_blocked("db.a", g, 500, "shared index".into());
        assert!(m.is_table_loaded("db.a"));
        assert!(!m.finished);
        assert_eq!(m.table_sweep_border("db.a"), Some(500));
        assert_eq!(m.table_sweep_blocked("db.a"), Some("shared index"));
        let round = LoadManifest::from_doc(&m.to_doc()).unwrap();
        assert_eq!(round, m);
    }
}
