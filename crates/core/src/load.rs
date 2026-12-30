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
        doc
    }

    /// Parse a stored document. A document we cannot read is treated as absent
    /// by the caller, which costs a reload and never a gap.
    pub fn from_doc(src: &Value) -> Option<Self> {
        let finished = src["finished"].as_bool()?;
        // `after` distinguishes the two shapes, so documents written before
        // there was more than one still read back correctly
        let cursor = match src.get("after") {
            Some(after) => LoadCursor::After(strings(after)?),
            None => LoadCursor::Ranges {
                boundaries: strings(&src["boundaries"])?,
                done: src["done"].as_u64()? as usize,
            },
        };
        Some(Self { cursor, finished })
    }
}

fn strings(src: &Value) -> Option<Vec<String>> {
    src.as_array()?
        .iter()
        .map(|v| v.as_str().map(str::to_string))
        .collect()
}

/// Durable record of every table an initial load must finish before a
/// checkpoint may stand on its own.
///
/// Written before the stream starts alongside the load, and marked finished
/// only after the last table completes. Without it, a crash during the first
/// table's boundary sample or between two tables leaves a checkpoint with no
/// unfinished per-table progress document, and the next start skips the load.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadManifest {
    pub tables: Vec<String>,
    pub finished: bool,
    /// Monotonically incremented on each continuity-loss recovery so stale
    /// per-table progress documents from an earlier generation can never skip
    /// a table even if clearing them failed.
    pub generation: u64,
}

impl LoadManifest {
    pub fn to_doc(&self) -> Value {
        // Use `manifest_tables` instead of `tables` because PostgreSQL's
        // `stream-state-*` document stores `tables` as an array of objects in
        // the same `.pg2osync_meta` index; sharing the field name triggers a
        // mapper_parsing_exception under dynamic mapping when both coexist.
        json!({
            "manifest_tables": self.tables,
            "finished": self.finished,
            "generation": self.generation,
        })
    }

    pub fn from_doc(src: &Value) -> Option<Self> {
        let raw_tables = src.get("manifest_tables").or_else(|| src.get("tables"))?;
        Some(Self {
            tables: strings(raw_tables)?,
            finished: src.get("finished")?.as_bool()?,
            generation: src.get("generation").and_then(Value::as_u64).unwrap_or(0),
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

/// Inspect the durable manifest and per-table progress to decide what to load.
///
/// - Targets upgraded from 2.0.1 with a checkpoint, no manifest, and no
///   per-table progress are treated as complete (never reloaded).
/// - Once a finished manifest exists, any configured table missing from it is
///   returned in `LoadPlan::Tables` so only the new table loads while the rest
///   keep streaming.
pub async fn plan_load(
    sink: &dyn crate::sink::Sink,
    stream: &crate::checkpoint::StreamId,
    tables: &[String],
    has_checkpoint: bool,
) -> Result<LoadPlan, crate::error::CoreError> {
    if let Some(raw) = sink.read_state(&load_manifest_key(stream)).await? {
        let Some(manifest) = LoadManifest::from_doc(&raw) else {
            return Ok(LoadPlan::Full { generation: 0 });
        };
        if !manifest.finished {
            return Ok(LoadPlan::Full {
                generation: manifest.generation,
            });
        }
        // A finished manifest wins over any leftover per-table progress doc
        // whose cleanup failed; only tables absent from it need loading.
        let missing: Vec<String> = tables
            .iter()
            .filter(|t| !manifest.tables.contains(t))
            .cloned()
            .collect();
        if !missing.is_empty() {
            return Ok(LoadPlan::Tables {
                tables: missing,
                generation: manifest.generation,
            });
        }
        return Ok(LoadPlan::Complete);
    }

    let mut any_finished = false;
    let mut any_missing = false;
    for table in tables {
        let stored = sink
            .read_state(&load_progress_key(stream, table))
            .await?
            .as_ref()
            .and_then(LoadProgress::from_doc);
        match stored {
            Some(p) if !p.finished => return Ok(LoadPlan::Full { generation: 0 }),
            Some(_) => any_finished = true,
            None => any_missing = true,
        }
    }
    if any_finished && any_missing {
        return Ok(LoadPlan::Full { generation: 0 });
    }
    if has_checkpoint {
        Ok(LoadPlan::Complete)
    } else {
        Ok(LoadPlan::Full { generation: 0 })
    }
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

/// True when the durable manifest or per-table progress records show an
/// initial load has not completed yet.
///
/// Handles three cases across upgrades:
/// - A manifest with `finished = false` (or an unreadable manifest) always
///   means the load must run.
/// - A target fully loaded by 2.0.1 has neither a manifest nor per-table
///   progress documents, so it is not reloaded.
/// - A 2.0.1 target interrupted mid-load has no manifest, so an unfinished
///   table or a mix of finished and missing tables triggers a resume.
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
        let manifest = LoadManifest {
            tables: vec!["db.a".into(), "db.b".into()],
            finished: false,
            generation: 0,
        };
        let doc = manifest.to_doc();
        assert!(doc.get("tables").is_none(), "must not emit `tables`: {doc}");
        assert_eq!(LoadManifest::from_doc(&doc), Some(manifest.clone()));
        // Legacy manifests written with `tables` still parse.
        let legacy = json!({
            "tables": ["db.a", "db.b"],
            "finished": false,
            "generation": 0,
        });
        assert_eq!(LoadManifest::from_doc(&legacy), Some(manifest));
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
            Ok(Vec::new())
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

            // Fully loaded by 2.0.1: no manifest and no per-table progress docs.
            let clean = MemorySink::with([]);
            assert!(
                !unfinished_with_manifest(&clean, &stream, &tables)
                    .await
                    .unwrap()
            );

            // Crash during key_bounds of the first table: manifest exists, no table doc.
            let during_first = MemorySink::with([(
                load_manifest_key(&stream),
                LoadManifest {
                    tables: tables.clone(),
                    finished: false,
                    generation: 0,
                }
                .to_doc(),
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
                }
                .to_doc(),
            )]);
            assert!(
                unfinished_with_manifest(&between_201, &stream, &tables)
                    .await
                    .unwrap()
            );

            // Finished manifest suppresses false reload even if a per-table doc failed to clear.
            let stale_cleared = MemorySink::with([
                (
                    load_manifest_key(&stream),
                    LoadManifest {
                        tables: tables.clone(),
                        finished: true,
                        generation: 0,
                    }
                    .to_doc(),
                ),
                (
                    load_progress_key(&stream, "public.a"),
                    LoadProgress {
                        cursor: LoadCursor::Ranges {
                            boundaries: vec![],
                            done: 1,
                        },
                        finished: true,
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
                (
                    load_manifest_key(&stream),
                    LoadManifest {
                        tables: tables.clone(),
                        finished: true,
                        generation: 0,
                    }
                    .to_doc(),
                ),
                (
                    load_progress_key(&stream, "public.a"),
                    LoadProgress {
                        cursor: LoadCursor::Ranges {
                            boundaries: vec![],
                            done: 0,
                        },
                        finished: false,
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
            let new_gen_manifest = MemorySink::with([
                (
                    load_manifest_key(&stream),
                    LoadManifest {
                        tables: tables.clone(),
                        finished: false,
                        generation: 1,
                    }
                    .to_doc(),
                ),
                (
                    load_progress_key(&stream, "public.a"),
                    LoadProgress {
                        cursor: LoadCursor::Ranges {
                            boundaries: vec![],
                            done: 1,
                        },
                        finished: true,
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
}
