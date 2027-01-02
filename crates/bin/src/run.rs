//! Pipeline orchestration: bootstrap, initial load, live streaming.
//!
//! Everything source-specific stays behind `SourceKind`; the engine and sink
//! wiring below is identical for every source.

use anyhow::{Context as _, Result, bail};
use pg2osync_core::Position;
use pg2osync_core::checkpoint::{Checkpoint, StreamId};
use pg2osync_core::event::ChangeEvent;
use pg2osync_core::sink::{IndexSpec, Sink};
use pg2osync_core::tables::OldRow;
use pg2osync_engine::mapping::{
    Constants, DurablePosition, Flattens, IndexTarget, JoinParent, JoinRule, Joins, ParentId,
    Projection, Projections, Rename, Renames, TableMapping, Transforms,
};
use pg2osync_engine::metrics::{SharedMetrics, SourceState};
use pg2osync_engine::task::OwnedTask;
use pg2osync_engine::{PipelineCtx, PositionRenderer};
use pg2osync_source::Lsn;
use pg2osync_source::reconnect::ReconnectPolicy;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::watch;

use crate::backfill::split_qualified;
use crate::config::{AppConfig, ResolvedSecrets};
use crate::supervisor::SourceRuntime;

static ALLOW_RECOVERY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Permit one automatic recovery past the 24-hour cap for this process run.
pub fn set_allow_recovery(allow: bool) {
    ALLOW_RECOVERY.store(allow, Ordering::Release);
}

fn allow_recovery() -> bool {
    ALLOW_RECOVERY.load(Ordering::Acquire)
}

/// How far the CLI takes the pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Create source-side objects and target indices, then exit.
    Bootstrap,
    /// Initial load plus continuous streaming.
    Run,
}

/// Channel depth between source and engine. Bounded channels are the whole
/// backpressure mechanism: a slow sink must stall the source, not buffer.
const EVENT_CHANNEL_DEPTH: usize = 10_000;
/// And how many bytes of them, which is what bounds a backlog of wide rows.
const EVENT_QUEUE_BYTES: usize = 32 * 1024 * 1024;

/// Depth of the separate channel the initial load feeds.
///
/// Two pulls in opposite directions: shallow so the copy paces itself to what
/// the target can absorb rather than piling up ahead of it, deep enough that a
/// bulk batch still fills from one pull instead of one row at a time. Change
/// events jump this queue regardless, so its depth costs the stream nothing.
pub const COPY_CHANNEL_DEPTH: usize = 2_000;
/// The same for the load.
pub const COPY_QUEUE_BYTES: usize = 16 * 1024 * 1024;

/// The streaming attempt's load channel, published for as long as the attempt
/// lasts.
///
/// The initial load used to own this sender and close it on the way out, which
/// made "the channel is open" and "a load is running" the same fact. They are
/// not the same fact any more: a table added to a running pipeline is read down
/// this channel long after the initial load finished, so the attempt holds the
/// sender and a `LoadFinished` event says what closing it used to.
#[derive(Clone, Default)]
pub struct LoadChannel(Arc<std::sync::Mutex<Option<AttemptLoad>>>);

/// What reading a table beside the running stream takes.
#[derive(Clone)]
struct AttemptLoad {
    rows: pg2osync_core::EventSender,
    /// Which load marks are durably written, which is how a loader knows a
    /// chunk landed before it records having read it.
    done: watch::Receiver<u64>,
    /// Shared with the attempt's own load, so two readers of one channel
    /// cannot claim the same mark.
    marks: pg2osync_core::load::MarkSequence,
}

impl AttemptLoad {
    /// Open the engine's window on this load before a row of it is queued.
    async fn start(&self) -> Result<()> {
        self.rows
            .send(ChangeEvent::LoadStarted)
            .await
            .map_err(|_| anyhow::anyhow!("the engine is no longer reading the load channel"))
    }
}

impl LoadChannel {
    fn open(
        &self,
        rows: pg2osync_core::EventSender,
        done: watch::Receiver<u64>,
        marks: pg2osync_core::load::MarkSequence,
    ) {
        *self.lock() = Some(AttemptLoad { rows, done, marks });
    }

    fn close(&self) {
        *self.lock() = None;
    }

    fn current(&self) -> Option<AttemptLoad> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<AttemptLoad>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// What a reload reaches into to put a table on or off a running pipeline.
///
/// Two horizons, and a change has to reach both. The attempt that is streaming
/// right now reads the rules and the admitted tables through handles it shares
/// with this, so a swap reaches it without a rebuild; the attempt after the
/// next reconnect is built from the configuration again, which is why that is
/// held here too rather than owned by whoever started the pipeline.
pub struct Live {
    cfg: watch::Sender<Arc<AppConfig>>,
    rules: watch::Sender<Arc<pg2osync_engine::RuleSet>>,
    tables: pg2osync_core::tables::SharedTables,
    /// The indices `/synced` refreshes before it answers, so a table added to
    /// the pipeline is one the endpoint can promise for.
    indices: watch::Sender<Arc<Vec<String>>>,
    /// Active load state reported by `GET /synced`. Starts blocking until the
    /// first attempt confirms no initial/resumed load or sweep is pending.
    loading: watch::Sender<pg2osync_engine::api::LoadProgress>,
    load: LoadChannel,
}

impl Live {
    fn new(cfg: &AppConfig, tables: pg2osync_core::tables::TableSet) -> Result<Arc<Self>> {
        let initial_loading = pg2osync_engine::api::LoadProgress {
            blocking: true,
            tables: Vec::new(),
        };
        Ok(Arc::new(Self {
            cfg: watch::channel(Arc::new(cfg.clone())).0,
            rules: watch::channel(Arc::new(rule_set(cfg)?)).0,
            tables: pg2osync_core::tables::SharedTables::new(tables),
            indices: watch::channel(Arc::new(index_names(cfg)?)).0,
            loading: watch::channel(initial_loading).0,
            load: LoadChannel::default(),
        }))
    }

    fn begin_blocking_load(&self, mut tables: Vec<String>) {
        tables.sort();
        tables.dedup();
        self.loading
            .send_replace(pg2osync_engine::api::LoadProgress {
                blocking: true,
                tables,
            });
    }

    fn finish_blocking_load(&self, finished: &[String]) {
        self.loading.send_modify(|progress| {
            progress.blocking = false;
            progress.tables.retain(|t| !finished.contains(t));
        });
    }

    fn config(&self) -> Arc<AppConfig> {
        self.cfg.borrow().clone()
    }

    /// Put a configuration into effect: what the engine files rows by, what
    /// `/synced` refreshes, and what the attempt after the next reconnect is
    /// built from.
    ///
    /// One call rather than three, because a reload that swapped the rules but
    /// not the configuration would lose the change at the next reconnect.
    fn adopt(&self, cfg: &AppConfig) -> Result<()> {
        self.rules.send_replace(Arc::new(rule_set(cfg)?));
        self.indices.send_replace(Arc::new(index_names(cfg)?));
        self.cfg.send_replace(Arc::new(cfg.clone()));
        Ok(())
    }
}

/// One source's pipeline, from its own configuration.
///
/// Everything process-wide — the listeners, the exit code, the decision that a
/// failure here is one source's — belongs to [`crate::supervisor`]. What
/// arrives in `rt` is this source's share of it.
pub async fn run_pipeline(
    cfg: AppConfig,
    secrets: ResolvedSecrets,
    rt: SourceRuntime,
) -> Result<()> {
    if cfg.target.flavor == "opensearch" {
        let url = target_url(&cfg)?;
        let mut shutdown = rt.shutdown.clone();
        while let Err(e) = pg2osync_sink::check_name_lookup(&url) {
            tracing::warn!(target: "pg2osync::run", "{e}; retrying");
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
                _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            }
        }
    }
    let sink = build_sink(&cfg, secrets.target_password.clone())?;
    for note in embedded_children_with_own_section(&cfg)
        .into_iter()
        .chain(nested_amplification(&cfg))
    {
        tracing::warn!(target: "pg2osync::run", "{note}");
    }
    let index_specs = index_specs(&cfg)?;

    let stream_id = cfg.stream_id();
    // Deferred until read-only preflight succeeds so bad config never creates
    // metadata or acquires a lease before refusing. Both `run` and `bootstrap`
    // hold the lease while mutating the source or target.
    let mut state_keys: Vec<String> = cfg
        .sync
        .values()
        .map(|t| pg2osync_core::load::load_progress_key(&stream_id, &t.table))
        .collect();
    state_keys.push(pg2osync_core::stream_state::stream_state_key(&stream_id));
    state_keys.sort();
    state_keys.dedup();
    let (probe, lease_mode) = match rt.mode {
        Mode::Run => (
            crate::lease::StreamStateProbe { state_keys },
            crate::lease::WaitMode::WaitForever,
        ),
        Mode::Bootstrap => (
            crate::lease::StreamStateProbe::default(),
            crate::lease::WaitMode::RefuseIfLive,
        ),
    };
    let deferred_lease = crate::lease::DeferredLease::new(
        build_sink(&cfg, secrets.target_password.clone())?,
        stream_id,
        crate::lease::interval(),
        matches!(rt.mode, Mode::Run).then(|| rt.metrics.clone()),
        probe,
        lease_mode,
    );
    match cfg.source.flavor.as_str() {
        "mysql" => {
            run_mysql(
                cfg,
                secrets.source_url,
                sink,
                index_specs,
                rt,
                Some(deferred_lease),
            )
            .await
        }
        "postgres" | "postgresql" => {
            run_postgres(
                cfg,
                secrets.source_url,
                secrets.admin_url,
                sink,
                index_specs,
                rt,
                Some(deferred_lease),
            )
            .await
        }
        other => Err(anyhow::anyhow!(
            "unsupported source.flavor {other:?}; expected \"postgres\" or \"mysql\""
        )),
    }
}

// ---------------------------------------------------------------- shared wiring

/// Tables that are both an embedded child of another section and a section
/// of their own. The replication runner classifies such a table as somebody's
/// child and reads its rows only as a re-fetch of the owner, so the table's
/// own index gets the initial load and then never sees a change. Not refused:
/// a load-once index is a legitimate thing to want, and the dev suites use it
/// to compare an embedded object with the row itself — but it has to be said.
pub fn embedded_children_with_own_section(cfg: &AppConfig) -> Vec<String> {
    let mut notes = Vec::new();
    for (owner, tbl) in &cfg.sync {
        // the junction of a many-to-many collection and the table an aggregate
        // counts are read as somebody's child in exactly the same way
        let watched_tables = embedded_tables(tbl)
            .into_iter()
            .chain(tbl.aggregates.iter().map(|agg| &agg.table));
        for watched in watched_tables {
            if let Some((key, own)) = cfg.sync.iter().find(|(_, t)| &t.table == watched) {
                notes.push(format!(
                    "[sync.{key}] {watched} is also an embedded child of [sync.{owner}]: \
                     the replication runner reads its rows only as a re-fetch of {}, so \
                     index {:?} receives the initial load and no streamed change",
                    tbl.table,
                    own.index_name(key)
                ));
            }
        }
    }
    notes
}

/// Single wiring point for PostgreSQL writing sinks: attaches the per-process
/// `IndexClaimer` so `run`, `resnapshot`, and `reindex` all claim concrete
/// index names and mirror `_meta.pg2osync.version_base` before writing.
pub(crate) fn attach_writing_sink(
    sink: &Arc<dyn Sink>,
    stream_id: StreamId,
    shared_state: Arc<tokio::sync::Mutex<pg2osync_core::stream_state::StreamState>>,
) -> Arc<dyn Sink> {
    sink.set_index_claimer(crate::recovery::build_index_claimer(
        sink,
        stream_id,
        shared_state,
    ));
    sink.clone()
}

fn target_url(cfg: &AppConfig) -> Result<String> {
    match &cfg.target.url_env {
        Some(key) => std::env::var(key)
            .map_err(|_| anyhow::anyhow!("target.url_env={key:?} is set but variable is missing")),
        None => Ok(cfg.target.url.clone()),
    }
}

pub fn build_sink(cfg: &AppConfig, target_password: Option<String>) -> Result<Arc<dyn Sink>> {
    let api_key = cfg
        .target
        .api_key_env
        .as_ref()
        .and_then(|k| std::env::var(k).ok());
    let url = target_url(cfg)?;
    let retry = pg2osync_sink::RetryPolicy::new(
        cfg.engine.retry_max.max(1),
        cfg.engine.retry_backoff_ms.max(1),
        cfg.engine.retry_max_elapsed_ms,
    );
    let sink: Arc<dyn Sink> = match cfg.target.flavor.as_str() {
        "elasticsearch" => Arc::new(pg2osync_sink::elasticsearch::ElasticsearchSink::new(
            pg2osync_sink::elasticsearch::ElasticsearchSinkConfig {
                url: url.clone(),
                username: cfg.target.username.clone(),
                password: target_password,
                api_key,
                tls_verify: cfg.target.tls_verify,
                sslrootcert: cfg.target.sslrootcert.clone(),
                retry,
                require_alias: cfg.target.require_alias,
            },
        )?),
        "opensearch" => Arc::new(pg2osync_sink::OpenSearchSink::new(
            pg2osync_sink::OpenSearchSinkConfig {
                url: url.clone(),
                username: cfg.target.username.clone(),
                password: target_password,
                tls_verify: cfg.target.tls_verify,
                sslrootcert: cfg.target.sslrootcert.clone(),
                retry,
                require_alias: cfg.target.require_alias,
            },
        )?),
        other => bail!(
            "unsupported target.flavor {other:?}; supported targets are OpenSearch, Quorix \
             and Elasticsearch (flavor = \"opensearch\" or \"elasticsearch\")"
        ),
    };
    Ok(sink)
}

/// One spec per target index, in section order.
///
/// Several sections may feed one index — a join pair, or tables that each
/// declare their id — and `ensure_ready` creates it once, so the mapping is
/// kept from whichever section set it: config allows at most one to. A
/// templated section contributes the glob its rows render into, flagged as a
/// pattern: nothing is created for it up front, and the mapping travels with
/// the glob so the index a row chooses can be created with it.
pub fn index_specs(cfg: &AppConfig) -> Result<Vec<IndexSpec>> {
    let mut specs: Vec<IndexSpec> = Vec::with_capacity(cfg.sync.len());
    for (key, tbl) in &cfg.sync {
        let target = index_target(key, tbl)?;
        let (name, pattern) = match &target {
            IndexTarget::Static(name) => (name.clone(), false),
            IndexTarget::Template { .. } => (target.pattern(), true),
        };
        match specs.iter_mut().find(|spec| spec.name == name) {
            Some(spec) => {
                if spec.mapping.is_none() {
                    spec.mapping = tbl.mapping.clone();
                }
            }
            None => specs.push(IndexSpec {
                name,
                mapping: tbl.mapping.clone(),
                pattern,
            }),
        }
    }
    Ok(specs)
}

/// Every target index once, in section order, a templated section standing
/// for its glob. The per-index settings the initial load suspends would
/// otherwise be saved and restored twice for a shared index, the second
/// restore reading the already-suspended values.
pub fn index_names(cfg: &AppConfig) -> Result<Vec<String>> {
    Ok(index_specs(cfg)?
        .into_iter()
        .map(|spec| spec.name)
        .collect())
}

/// The indices whose settings an initial load may relax: the fixed ones.
///
/// A templated section is left out because its glob is not an index:
/// `get_settings` on a glob answers per index, which the lookup by name would
/// miss, and `put_settings` on a glob that matches nothing yet is an error.
/// An index created mid-load takes the target's defaults; relaxing refresh
/// is an optimisation, not correctness.
pub fn fixed_index_names(cfg: &AppConfig) -> Result<Vec<String>> {
    Ok(index_specs(cfg)?
        .into_iter()
        .filter(|spec| !spec.pattern)
        .map(|spec| spec.name)
        .collect())
}

/// The section's target with the section named in the failure, since the
/// grammar is checked here as well as in `validate`.
fn index_target(key: &str, tbl: &crate::config::TableSync) -> Result<IndexTarget> {
    tbl.index_target(key, &pk_columns_for(tbl))
        .map_err(|e| anyhow::anyhow!("[sync.{key}] {e}"))
}

fn table_mapping(cfg: &AppConfig) -> Result<TableMapping> {
    let mut pairs = Vec::with_capacity(cfg.sync.len());
    for (key, tbl) in &cfg.sync {
        let (schema, table) = split_qualified(&tbl.table);
        pairs.push((
            (schema.to_string(), table.to_string()),
            index_target(key, tbl)?,
        ));
    }
    Ok(TableMapping::from_pairs(pairs))
}

fn projections(cfg: &AppConfig) -> Projections {
    Projections::from_pairs(cfg.sync.values().filter_map(|tbl| {
        let (schema, table) = split_qualified(&tbl.table);
        let rule = match (&tbl.columns, tbl.exclude_columns.is_empty()) {
            (Some(cols), _) => Projection::Include(cols.clone()),
            (None, false) => Projection::Exclude(tbl.exclude_columns.clone()),
            (None, true) => return None,
        };
        Some(((schema.to_string(), table.to_string()), rule))
    }))
}

fn transforms(cfg: &AppConfig) -> Result<Transforms> {
    let mut pairs = Vec::new();
    for (key, tbl) in &cfg.sync {
        if tbl.transform.is_empty() {
            continue;
        }
        let (schema, table) = split_qualified(&tbl.table);
        let mut rules = HashMap::new();
        for (col, spec) in &tbl.transform {
            let parsed = spec
                .parse()
                .map_err(|e| anyhow::anyhow!("[sync.{key}.transform] {col}: {e}"))?;
            rules.insert(col.clone(), parsed);
        }
        pairs.push(((schema.to_string(), table.to_string()), rules));
    }
    Transforms::from_pairs(pairs)
        .with_keys(cfg.pseudonym_keys()?)
        .map_err(|e| anyhow::anyhow!("{e}"))
}

/// A child's renames and those of its second level, or nothing when neither
/// renames anything.
fn child_renames(children: &[crate::config::ChildJoin]) -> HashMap<String, Rename> {
    children
        .iter()
        .filter_map(|child| {
            let nested = child_renames(&child.children);
            if child.fields.is_empty() && nested.is_empty() {
                return None;
            }
            Some((
                child.field.clone(),
                Rename {
                    columns: child.fields.clone(),
                    nested,
                },
            ))
        })
        .collect()
}

fn renames(cfg: &AppConfig) -> Renames {
    Renames::from_pairs(cfg.sync.values().filter_map(|tbl| {
        let nested = child_renames(&tbl.children);
        if tbl.fields.is_empty() && nested.is_empty() {
            return None;
        }
        let (schema, table) = split_qualified(&tbl.table);
        Some((
            (schema.to_string(), table.to_string()),
            Rename {
                columns: tbl.fields.clone(),
                nested,
            },
        ))
    }))
}

/// The children whose element is lifted onto the parent, by the field they
/// arrive under: the source nests them as any other one-to-one child, and the
/// engine lifts them once the child's own renames have run.
fn flattens(cfg: &AppConfig) -> Flattens {
    Flattens::from_pairs(cfg.sync.values().filter_map(|tbl| {
        let fields: Vec<String> = tbl
            .children
            .iter()
            .filter(|child| child.flatten)
            .map(|child| child.field.clone())
            .collect();
        if fields.is_empty() {
            return None;
        }
        let (schema, table) = split_qualified(&tbl.table);
        Some(((schema.to_string(), table.to_string()), fields))
    }))
}

/// Rendered once here, so the engine inserts literals and never sees a
/// template. `validate` already refused a bad one, but `run` does not go
/// through `validate`, so the error is mapped rather than assumed away.
fn constants(cfg: &AppConfig) -> Result<Constants> {
    let mut pairs = Vec::new();
    for (key, tbl) in &cfg.sync {
        if tbl.constants.is_empty() {
            continue;
        }
        let (schema, table) = split_qualified(&tbl.table);
        let mut fields = HashMap::new();
        for (name, value) in &tbl.constants {
            let rendered = value
                .render(schema, table)
                .map_err(|e| anyhow::anyhow!("[sync.{key}.constants] {name}: {e}"))?;
            fields.insert(name.clone(), rendered);
        }
        pairs.push(((schema.to_string(), table.to_string()), fields));
    }
    Ok(Constants::from_pairs(pairs))
}

/// The key columns a table's id or index may be rendered from without a
/// before-image, as far as the engine can tell: it has no catalog, and the
/// WAL path takes the key from the replica identity rather than from
/// configuration. The startup check beside it is what makes this declaration
/// true — where the declared key and the database's own key disagree about a
/// template, the table is required to be REPLICA IDENTITY FULL, so the
/// before-image (which carries both) is what a template ever renders from.
///
/// An append-only table has no key at all, so nothing renders from one: a
/// template on it always reads the row.
pub fn pk_columns_for(tbl: &crate::config::TableSync) -> Vec<String> {
    if tbl.append_only {
        return Vec::new();
    }
    if let Some(pk) = &tbl.primary_key {
        return vec![pk.clone()];
    }
    if !tbl.catalog_pk.is_empty() {
        return tbl.catalog_pk.clone();
    }
    vec!["id".to_string()]
}

/// Populate `tbl.catalog_pk` from catalog-discovered primary keys and refuse
/// composite-PK parents with embedded children or aggregates when `primary_key`
/// is unset.
pub(crate) fn resolve_catalog_pks(
    cfg: &mut AppConfig,
    key_columns: &HashMap<(String, String), Vec<String>>,
) -> Result<()> {
    for (section_key, tbl) in &mut cfg.sync {
        if tbl.append_only {
            continue;
        }
        let (schema, table) = split_qualified(&tbl.table);
        let key = (schema.to_string(), table.to_string());
        let Some(cols) = key_columns.get(&key) else {
            continue;
        };
        if tbl.primary_key.is_none()
            && cols.len() > 1
            && (!tbl.children.is_empty() || !tbl.aggregates.is_empty())
        {
            bail!(
                "{} has a composite primary key ({}) and embedded children or aggregates, \
                 so pg2osync cannot guess which column links them. Set `primary_key = \"<column>\"` \
                 in [sync.{section_key}] to name a unique parent key column",
                tbl.table,
                cols.join(", ")
            );
        }
        if tbl.primary_key.is_none() && !cols.is_empty() {
            tbl.catalog_pk = cols.clone();
        }
    }
    Ok(())
}

/// The (schema, table) pairs declared `append_only`, for whoever has to know
/// a row of theirs carries no key.
pub fn append_only_tables(cfg: &AppConfig) -> std::collections::HashSet<(String, String)> {
    cfg.sync
        .values()
        .filter(|tbl| tbl.append_only)
        .map(|tbl| {
            let (schema, table) = split_qualified(&tbl.table);
            (schema.to_string(), table.to_string())
        })
        .collect()
}

fn append_only(cfg: &AppConfig) -> pg2osync_engine::mapping::AppendOnly {
    pg2osync_engine::mapping::AppendOnly::from_iter(append_only_tables(cfg))
}

fn id_templates(cfg: &AppConfig) -> Result<pg2osync_engine::mapping::IdTemplates> {
    let mut pairs = Vec::new();
    for (key, tbl) in &cfg.sync {
        let Some(spec) = &tbl.id else { continue };
        let (schema, table) = split_qualified(&tbl.table);
        let template = pg2osync_engine::mapping::IdTemplate::parse(spec, &pk_columns_for(tbl))
            .map_err(|e| anyhow::anyhow!("[sync.{key}] id {spec:?} is not a usable id: {e}"))?;
        pairs.push(((schema.to_string(), table.to_string()), template));
    }
    Ok(pg2osync_engine::mapping::IdTemplates::from_pairs(pairs))
}

fn fan_outs(cfg: &AppConfig) -> Result<pg2osync_engine::mapping::FanOuts> {
    let mut pairs = Vec::new();
    for (key, tbl) in &cfg.sync {
        let Some(fan) = &tbl.fan_out else { continue };
        let (schema, table) = split_qualified(&tbl.table);
        let id = pg2osync_engine::mapping::IdTemplate::parse(&fan.id, &[]).map_err(|e| {
            anyhow::anyhow!(
                "[sync.{key}.fan_out] id {:?} is not a usable id: {e}",
                fan.id
            )
        })?;
        pairs.push((
            (schema.to_string(), table.to_string()),
            pg2osync_engine::mapping::FanOut {
                field: fan.field.clone(),
                by: fan.by.clone(),
                id,
            },
        ));
    }
    Ok(pg2osync_engine::mapping::FanOuts::from_pairs(pairs))
}

/// The join rules, resolved per index: a child's rule carries its parent
/// section's relation name and id rule, because the parent's id is what the
/// child's routing has to reproduce from its own column.
fn joins(cfg: &AppConfig) -> Result<Joins> {
    let mut by_index: HashMap<String, Vec<(&String, &crate::config::TableSync)>> = HashMap::new();
    for (key, tbl) in &cfg.sync {
        by_index
            .entry(tbl.index_name(key))
            .or_default()
            .push((key, tbl));
    }
    let mut pairs = Vec::new();
    for (index, members) in &by_index {
        let parent = members.iter().find_map(|(key, tbl)| {
            let join = tbl.join.as_ref()?;
            join.parent.is_none().then_some((*key, *tbl, join))
        });
        for (key, tbl) in members {
            let Some(join) = &tbl.join else { continue };
            let parent = match join.parent_column(tbl.fan_out.as_ref()) {
                None => None,
                Some(column) => {
                    let Some((parent_key, parent_tbl, parent_join)) = parent else {
                        bail!(
                            "[sync.{key}] join names a parent through {column}, but no other \
                             [sync.*] section writes index {index:?} as its parent"
                        );
                    };
                    let id = match &parent_tbl.id {
                        None => ParentId::Key,
                        Some(spec) => ParentId::Template(
                            pg2osync_engine::mapping::IdTemplate::parse(
                                spec,
                                &pk_columns_for(parent_tbl),
                            )
                            .map_err(|e| {
                                anyhow::anyhow!(
                                    "[sync.{parent_key}] id {spec:?} is not a usable id: {e}"
                                )
                            })?,
                        ),
                    };
                    Some(JoinParent {
                        column: column.to_string(),
                        name: parent_join.name.clone(),
                        id,
                        // the fan-out field is an array or a delimited
                        // string, which no key is
                        key_column: !join.is_element_parent()
                            && pk_columns_for(tbl).iter().any(|c| c == column),
                        element: join.is_element_parent(),
                    })
                }
            };
            let (schema, table) = split_qualified(&tbl.table);
            pairs.push((
                (schema.to_string(), table.to_string()),
                JoinRule {
                    field: join.field.clone(),
                    name: join.name.clone(),
                    parent,
                },
            ));
        }
    }
    Ok(Joins::from_pairs(pairs))
}

/// The configured row filters, keyed by qualified table for the loaders.
pub fn table_filters(cfg: &AppConfig) -> Result<HashMap<String, pg2osync_core::filter::Filter>> {
    let mut out = HashMap::new();
    for (key, tbl) in &cfg.sync {
        let Some(spec) = &tbl.filter else { continue };
        let filter = pg2osync_core::filter::Filter::parse(spec)
            .map_err(|e| anyhow::anyhow!("[sync.{key}] where {spec:?}: {e}"))?;
        out.insert(tbl.table.clone(), filter);
    }
    Ok(out)
}

/// The same predicates keyed by (schema, table) for the engine.
fn filters(cfg: &AppConfig) -> Result<pg2osync_engine::mapping::Filters> {
    Ok(pg2osync_engine::mapping::Filters::from_pairs(
        table_filters(cfg)?.into_iter().map(|(qualified, filter)| {
            let (schema, table) = split_qualified(&qualified);
            ((schema.to_string(), table.to_string()), filter)
        }),
    ))
}

/// Each section's ingest pipeline keyed by (schema, table) for the engine.
fn pipelines(cfg: &AppConfig) -> pg2osync_engine::mapping::Pipelines {
    pg2osync_engine::mapping::Pipelines::from_pairs(cfg.sync.values().filter_map(|tbl| {
        let pipeline = tbl.pipeline.clone()?;
        let (schema, table) = split_qualified(&tbl.table);
        Some(((schema.to_string(), table.to_string()), pipeline))
    }))
}

/// Each section's routing column keyed by (schema, table) for the engine.
fn routings(cfg: &AppConfig) -> pg2osync_engine::mapping::Routings {
    pg2osync_engine::mapping::Routings::from_pairs(cfg.sync.values().filter_map(|tbl| {
        let column = tbl.routing.clone()?;
        let (schema, table) = split_qualified(&tbl.table);
        let key_column = pk_columns_for(tbl).contains(&column);
        Some((
            (schema.to_string(), table.to_string()),
            pg2osync_engine::mapping::RoutingColumn { column, key_column },
        ))
    }))
}

/// Every synced table's primary key from the catalogue, for the decoder: under
/// REPLICA IDENTITY FULL the WAL flags every column as identity, and the key
/// the load filed a row under is the only thing a streamed change may address
/// it by.
pub(crate) async fn key_columns_for(
    cfg: &AppConfig,
    admin: &tokio_postgres::Client,
) -> Result<HashMap<(String, String), Vec<String>>> {
    let mut out = HashMap::new();
    for tbl in cfg.sync.values() {
        let (schema, table) = split_qualified(&tbl.table);
        // declared keyless, so whatever the catalogue says is not what a
        // document is filed under
        let key = if tbl.append_only {
            Vec::new()
        } else {
            let info = pg2osync_source::catalog::table_info(admin, schema, table)
                .await
                .with_context(|| format!("cannot read the key of {}", tbl.table))?;
            pg2osync_source::catalog::check_no_array_pk(admin, schema, table, &info.pk_columns)
                .await?;
            pg2osync_source::catalog::check_replica_identity_with_partitions(
                admin,
                schema,
                table,
                &info,
                tbl.append_only,
            )
            .await?;
            info.pk_columns
        };
        out.insert((schema.to_string(), table.to_string()), key);
    }
    Ok(out)
}

/// Report what the source's replication slots are holding, for as long as this
/// process runs.
///
/// Started outside the retry loop on purpose: a pipeline that cannot connect is
/// exactly when retention grows, so the number has to keep being reported while
/// the stream is being retried rather than only while it is healthy.
///
/// Its own connection, opened per poll. Holding one for the process's lifetime
/// would pin a backend against a database this is supposed to be cheap for, and
/// reconnecting is what lets it survive a source restart.
fn start_slot_watch(cfg: &AppConfig, admin_url: String, metrics: SharedMetrics) -> Result<()> {
    if !cfg.metrics.enabled || cfg.source.flavor == "mysql" {
        return Ok(());
    }
    let tls = cfg.tls_settings(&admin_url)?;
    let session = cfg.source.sql_session_options();
    let configured_slot = cfg.source.slot_name.clone();
    tokio::spawn(async move {
        // `pg_replication_slots` is a shared-memory read, so this is cheap; the
        // interval is about not being noisy in a log when the source is down,
        // not about the query's cost.
        const EVERY: std::time::Duration = std::time::Duration::from_secs(30);
        let mut complained = false;
        let mut warned_standby_wait = false;
        let mut warned_lost = false;
        let mut found_configured = false;
        loop {
            match slot_snapshot(&tls, &admin_url, &session).await {
                Ok((slots, waiting)) => {
                    complained = false;
                    found_configured = false;
                    if let Some(ours) = slots.iter().find(|s| s.name == configured_slot) {
                        found_configured = true;
                        if ours.is_lost() {
                            metrics.set_slot_lost(true);
                            if !warned_lost {
                                warned_lost = true;
                                tracing::error!(target: "pg2osync::metrics",
                                    "replication slot {} is invalidated (wal_status={}, reason={})",
                                    ours.name,
                                    ours.wal_status,
                                    ours.invalidation_reason.as_deref().unwrap_or("none"));
                            }
                        } else {
                            warned_lost = false;
                        }
                    }
                    if !waiting.is_empty() {
                        if !warned_standby_wait {
                            warned_standby_wait = true;
                            tracing::warn!(target: "pg2osync::metrics",
                                "walsender(s) blocked in WaitForStandbyConfirmation ({waiting:?}); \
                                 a physical slot in synchronized_standby_slots is missing or inactive \
                                 (on a promoted standby, run: ALTER SYSTEM RESET synchronized_standby_slots; \
                                 SELECT pg_reload_conf();)");
                        }
                    } else {
                        warned_standby_wait = false;
                    }
                    metrics.set_slots(slots);
                }
                Err(e) => {
                    if !complained {
                        complained = true;
                        tracing::warn!(target: "pg2osync::metrics",
                            "cannot read what the replication slots are holding: {e}");
                    }
                }
            }
            let wait = if found_configured {
                EVERY
            } else {
                std::time::Duration::from_secs(1)
            };
            tokio::time::sleep(wait).await;
        }
    });
    Ok(())
}

async fn slot_states(
    client: &tokio_postgres::Client,
) -> Result<(Vec<pg2osync_engine::metrics::SlotState>, Vec<(i32, String)>)> {
    let slots = pg2osync_source::catalog::all_slot_pressure(client).await?;
    let waiting = pg2osync_source::catalog::standby_wait_walsenders(client)
        .await
        .unwrap_or_default();
    let states = slots
        .into_iter()
        .map(
            |(name, active, pressure)| pg2osync_engine::metrics::SlotState {
                name,
                active,
                retained_bytes: pressure.retained_bytes.map(|b| b.max(0) as u64),
                confirmed_lag_bytes: pressure.confirmed_lag_bytes.map(|b| b.max(0) as u64),
                safe_wal_size: pressure.safe_wal_size,
                wal_status: pressure.wal_status,
                invalidation_reason: pressure.invalidation_reason,
            },
        )
        .collect();
    Ok((states, waiting))
}

async fn slot_snapshot(
    tls: &pg2osync_source::tls::TlsSettings,
    admin_url: &str,
    session: &pg2osync_source::tls::SqlSessionOptions,
) -> Result<(Vec<pg2osync_engine::metrics::SlotState>, Vec<(i32, String)>)> {
    let client = pg2osync_source::tls::connect_with_options(tls, admin_url, session).await?;
    slot_states(&client).await
}

/// Resolve a bearer token from the environment.
///
/// The token is named by variable rather than written in the config so it never
/// has to live in a file that gets committed or mounted as a ConfigMap.
pub fn read_token(var: Option<&str>, endpoint: &str) -> Result<Option<String>> {
    match var {
        Some(key) => std::env::var(key).map(Some).map_err(|_| {
            anyhow::anyhow!("{endpoint}.token_env={key:?} is set but the variable is missing")
        }),
        None => Ok(None),
    }
}

/// Everything the engine turns the configured tables' rows into.
///
/// Built as one value so a reload swaps one: see [`pg2osync_engine::RuleSet`].
pub fn rule_set(cfg: &AppConfig) -> Result<pg2osync_engine::RuleSet> {
    Ok(pg2osync_engine::RuleSet {
        mapping: table_mapping(cfg)?,
        projections: projections(cfg),
        transforms: transforms(cfg)?,
        renames: renames(cfg),
        flattens: flattens(cfg),
        constants: constants(cfg)?,
        id_templates: id_templates(cfg)?,
        fan_outs: fan_outs(cfg)?,
        joins: joins(cfg)?,
        filters: filters(cfg)?,
        pipelines: pipelines(cfg),
        routings: routings(cfg),
        append_only: append_only(cfg),
    })
}

/// Build the engine context for one attempt.
pub fn pipeline_ctx(
    cfg: &AppConfig,
    sink: Arc<dyn Sink>,
    metrics: SharedMetrics,
    ack_tx: watch::Sender<Option<Position>>,
    load_done_tx: watch::Sender<u64>,
    settings: watch::Receiver<pg2osync_engine::EngineSettings>,
    rules: watch::Receiver<Arc<pg2osync_engine::RuleSet>>,
) -> Result<Arc<PipelineCtx>> {
    Ok(Arc::new(PipelineCtx {
        sink,
        rules,
        cfg: cfg.engine.clone(),
        settings,
        ack_tx,
        load_done_tx,
        metrics,
        project_position: position_projection(cfg),
        generation: None,
    }))
}

/// The number the position gauges show for a position: the LSN on
/// PostgreSQL, the packed binlog coordinate on MySQL.
///
/// None in poll mode, which streams no positions: the gauges would otherwise
/// sit at zero, and a zero lag reads as caught up where the truth is no data.
fn position_projection(cfg: &AppConfig) -> Option<pg2osync_engine::PositionProjection> {
    if cfg.source.flavor == "mysql" {
        Some(Arc::new(pg2osync_source_mysql::catalog::coordinate))
    } else if cfg.source.mode == "poll" {
        None
    } else {
        Some(Arc::new(|position| {
            Lsn::from_position(position).map(|lsn| lsn.0)
        }))
    }
}

/// The tables one source streams as it starts, for the handle a reload edits.
///
/// `key_columns` is only asked for where a source has a catalogue to ask;
/// `admitted` is every table the stream has to let through, which is more than
/// the sections declare — a child and a junction carry half a document each.
fn table_set(
    cfg: &AppConfig,
    admitted: &[(String, String)],
    key_columns: HashMap<(String, String), Vec<String>>,
    old_rows: HashMap<(String, String), OldRow>,
) -> pg2osync_core::tables::TableSet {
    pg2osync_core::tables::TableSet {
        tables: admitted.to_vec(),
        key_columns,
        old_rows,
        append_only: append_only_tables(cfg),
    }
}

/// Refuse to start a pipeline whose sections need more of the old row than the
/// source sends, and return what they need, which the stream asks again of
/// every description of a table.
///
/// An `id` or an `index` that references columns outside the key, and a
/// `fan_out` whose deletes and update-diffs need the row's old values, all
/// depend on the whole old row arriving in the WAL — which only REPLICA
/// IDENTITY FULL guarantees. Finding that out on the first delete, at 3am, is
/// worse than naming the ALTER statement now, the same way child tables are
/// checked. A row filter adds no requirement of its own: a key-only template
/// renders the delete of a row that left the filter from the key, and the
/// other cases are the ones above. A join child is one more: its delete has
/// to name its parent's shard, and its routing comes from the same place its
/// id does, and so is a section routed by a column: an update that changes
/// that column has to delete the document under the routing it had before.
pub(crate) async fn check_derived_identity_requirements(
    cfg: &AppConfig,
    admin: &tokio_postgres::Client,
) -> Result<HashMap<(String, String), OldRow>> {
    let mut old_rows: HashMap<(String, String), OldRow> = HashMap::new();
    let mut add = |qualified: &str, needs: OldRow| {
        let (schema, table) = split_qualified(qualified);
        old_rows
            .entry((schema.to_string(), table.to_string()))
            .or_default()
            .merge(needs);
    };
    for (key, tbl) in &cfg.sync {
        // Rows of these tables are not documents: an update or delete has to
        // say which parent to build again, and a row that moved between
        // parents only the old row can say. A direct child and an aggregated
        // table are located by their foreign key, a junction too; a through
        // child by its own primary key, which every identity holds.
        for child in &tbl.children {
            let located = child.through.as_ref().unwrap_or(&child.table);
            add(located, column_need(&child.foreign_key, "its parent"));
            for grand in &child.children {
                add(&grand.table, column_need(&grand.foreign_key, "its parent"));
            }
        }
        for agg in &tbl.aggregates {
            let what = format!("the count of {}", agg.field);
            add(&agg.table, column_need(&agg.foreign_key, &what));
        }
        if !tbl.children.is_empty() || !tbl.aggregates.is_empty() {
            let (schema, table) = split_qualified(&tbl.table);
            let info = pg2osync_source::catalog::table_info(admin, schema, table)
                .await
                .with_context(|| format!("cannot inspect table {}", tbl.table))?;
            if info.pk_columns.len() > 1 {
                let Some(declared_key) = tbl.primary_key.as_deref() else {
                    bail!(
                        "{} has a composite primary key ({}) and embedded children or aggregates, \
                         so pg2osync cannot guess which column links them. Set `primary_key = \"<column>\"` \
                         in [sync.{key}] to name a unique parent key column",
                        tbl.table,
                        info.pk_columns.join(", ")
                    );
                };
                let has_unique = pg2osync_source::catalog::column_has_unique_index(
                    admin,
                    schema,
                    table,
                    declared_key,
                )
                .await?;
                if let Some(msg) = pg2osync_source::catalog::composite_parent_warning(
                    &tbl.table,
                    &info.pk_columns,
                    declared_key,
                    has_unique,
                ) {
                    static WARNED: std::sync::Mutex<std::collections::BTreeSet<String>> =
                        std::sync::Mutex::new(std::collections::BTreeSet::new());
                    let first = WARNED
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(tbl.table.clone());
                    if first {
                        tracing::warn!(target: "pg2osync::source", "{msg}");
                    }
                }
            }
        }
        // no update or delete ever reaches an append-only table, so nothing
        // on it is ever rendered from a before-image
        if tbl.append_only {
            continue;
        }
        // (option, what it is for, the template): the two templates are one
        // rule, told apart only so the refusal can say which option needs it
        let mut declared: Vec<(&str, &str, &String)> = Vec::new();
        if let Some(spec) = &tbl.id {
            declared.push(("id", "derived id", spec));
        }
        if let Some(spec) = &tbl.index
            && tbl.is_templated()
        {
            declared.push(("index", "per-row index", spec));
        }
        if declared.is_empty()
            && tbl.fan_out.is_none()
            && tbl.join.is_none()
            && tbl.routing.is_none()
        {
            continue;
        }
        let (schema, table) = split_qualified(&tbl.table);
        let info = pg2osync_source::catalog::table_info(admin, schema, table)
            .await
            .with_context(|| format!("cannot inspect table {}", tbl.table))?;
        // "outside the key" is decided twice, because there are two keys to
        // ask: the one the engine sees at write time (`primary_key`, one
        // column defaulting to `id`) and the one the database enforces. With
        // a composite real key and a single declared one, a delete's scalar
        // key could otherwise be bound to a placeholder naming a different
        // column; requiring FULL where the two views disagree is what makes
        // the before-image — already unavoidable for anything outside a key
        // — the only thing a template is ever rendered from.
        let in_both_keys = |column: &str| {
            info.pk_columns.iter().any(|k| k == column)
                && pk_columns_for(tbl).iter().any(|k| k == column)
        };
        let mut needs: Vec<&str> = Vec::new();
        for (option, what, spec) in &declared {
            let from_catalog = pg2osync_engine::mapping::IdTemplate::parse(spec, &info.pk_columns)
                .map_err(|e| anyhow::anyhow!("[sync.{key}] {option} {spec:?}: {e}"))?;
            let from_config =
                pg2osync_engine::mapping::IdTemplate::parse(spec, &pk_columns_for(tbl))
                    .map_err(|e| anyhow::anyhow!("[sync.{key}] {option} {spec:?}: {e}"))?;
            if !(from_catalog.is_pk_only() && from_config.is_pk_only()) {
                needs.push(what);
            }
        }
        if tbl.fan_out.is_some() {
            needs.push("fan-out");
        }
        if let Some(join) = &tbl.join {
            match join.parent.as_deref() {
                // the child carries one column and renders the parent's id
                // from it alone, which a composite key's `col=val` list is not
                None if info.pk_columns.len() > 1 => bail!(
                    "[sync.{key}] {} is a join parent with a composite primary key ({}); a \
                     child carries one column and cannot render `{}`. A join parent needs a \
                     single-column key",
                    tbl.table,
                    info.pk_columns.join(", "),
                    info.pk_columns
                        .iter()
                        .map(|c| format!("{c}=…"))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                None => {}
                // an element parent is read from the element document, and
                // fan-out below already requires the whole old row
                Some(column) if column == crate::config::ELEMENT_PARENT => {}
                // the same two-key rule as an id: a bare key value is bound to
                // the parent column only when both views agree it is the key
                Some(column) if !in_both_keys(column) => needs.push("join parent column"),
                Some(_) => {}
            }
        }
        if let Some(column) = &tbl.routing
            && !in_both_keys(column)
        {
            needs.push("routing column");
        }
        add(
            &tbl.table,
            OldRow {
                whole: needs.iter().map(|what| what.to_string()).collect(),
                columns: Vec::new(),
            },
        );
        if tbl.fan_out.is_some() {
            check_fan_out_column(admin, key, tbl).await?;
        }
    }
    for ((schema, table), needs) in &old_rows {
        let info = pg2osync_source::catalog::table_info(admin, schema, table)
            .await
            .with_context(|| format!("cannot inspect table {schema}.{table}"))?;
        let leaves = pg2osync_source::catalog::leaf_partition_infos(admin, schema, table).await?;
        let held_for = |i: &pg2osync_source::catalog::TableCatalogInfo| -> Vec<String> {
            match i.relreplident {
                'd' => i.pk_columns.clone(),
                'i' => i.replident_columns.clone(),
                _ => Vec::new(),
            }
        };
        let root_held = held_for(&info);
        let leaf_owned: Vec<(String, bool, Vec<String>)> = leaves
            .iter()
            .map(|(ls, ln, linfo)| {
                (
                    format!("{ls}.{ln}"),
                    linfo.relreplident == 'f',
                    held_for(linfo),
                )
            })
            .collect();
        let leaf_refs: Vec<(&str, bool, &[String])> = leaf_owned
            .iter()
            .map(|(name, full, held)| (name.as_str(), *full, held.as_slice()))
            .collect();
        let refusal = needs.refusal_with_partitions(
            &format!("{schema}.{table}"),
            info.relreplident == 'f',
            &root_held,
            &leaf_refs,
        );
        if let Some(refusal) = refusal {
            bail!(refusal);
        }
    }
    Ok(old_rows)
}

fn column_need(column: &str, what: &str) -> OldRow {
    OldRow {
        whole: Vec::new(),
        columns: vec![(column.to_string(), what.to_string())],
    }
}

/// A `fan_out` field must hold an array: a PostgreSQL array column, or a
/// jsonb/json whose value is one — or, with `by`, the delimited string that
/// fan-out cuts itself. Anything else fails per row at write time
/// with a permanent rejection, which is a slow way of saying what the
/// catalog can say at startup.
async fn check_fan_out_column(
    admin: &tokio_postgres::Client,
    key: &str,
    tbl: &crate::config::TableSync,
) -> Result<()> {
    let fan = tbl
        .fan_out
        .as_ref()
        .expect("checked by the caller, which only calls this for fanned tables");
    let dtype: Option<String> = admin
        .query_opt(
            "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
             WHERE a.attrelid = to_regclass($1) AND a.attname = $2 \
               AND a.attnum > 0 AND NOT a.attisdropped",
            &[&tbl.table, &fan.field],
        )
        .await?
        .map(|r| r.get(0));
    match (dtype.as_deref(), fan.by.as_deref()) {
        (None, _) => bail!(
            "[sync.{key}.fan_out] table {} has no column {:?}",
            tbl.table,
            fan.field
        ),
        // a delimited list is text, and an array column with a separator is
        // two answers to the same question
        (Some(t), Some(_)) if is_text_type(t) => Ok(()),
        (Some(t), Some(by)) => bail!(
            "[sync.{key}.fan_out] column {} is of type {t:?}, but by {by:?} splits a \
             delimited string; remove by, or fan out a text column",
            fan.field
        ),
        // json/jsonb is accepted on the promise that the *value* is an array,
        // which is enforced per row when the documents are expanded
        (Some(t), None) if t.ends_with("[]") || t == "json" || t == "jsonb" => Ok(()),
        (Some(t), None) => bail!(
            "[sync.{key}.fan_out] column {} is of type {t:?}; fan-out needs a PostgreSQL \
             array column or a jsonb column holding a JSON array, or a by that says how to \
             split a delimited string",
            fan.field
        ),
    }
}

/// Whether a PostgreSQL type name is one a delimited list arrives in.
fn is_text_type(t: &str) -> bool {
    t == "text" || t.starts_with("character varying") || t.starts_with("character")
}

/// Tell the read-your-writes endpoint what this source answers with.
///
/// The listener belongs to the process and is already accepting requests; a
/// source joins it as soon as it can render a position. Sent once, outside the
/// retry loop: the acknowledged-position channel has to survive a reconnect.
fn publish_endpoints(
    cfg: &AppConfig,
    rt: &SourceRuntime,
    endpoints: pg2osync_engine::api::SourceEndpoints,
) {
    if !cfg.api.enabled {
        return;
    }
    let sender = rt.endpoints.clone();
    let name = rt.name.clone();
    tokio::spawn(async move {
        if sender.send((name.clone(), endpoints)).await.is_err() {
            tracing::warn!(target: "pg2osync::api",
                "the endpoint is not listening; /synced will not answer for {name}");
        }
    });
}

/// How one streaming attempt ended.
pub(crate) enum AttemptEnd {
    /// The shutdown signal fired; nothing to retry.
    Shutdown,
    /// The stream stopped on its own. Streaming for `streamed_for` first is
    /// what separates a healthy connection that dropped from a crash loop.
    Ended { streamed_for: std::time::Duration },
    /// The replication slot was invalidated while auto-recovery is enabled;
    /// immediately start a fresh attempt to recreate it, reload, and sweep.
    SlotLost { error: anyhow::Error },
}

/// How long an attempt whose lease was taken again has to end by itself.
const DISCARDED_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// Run attempts until one shuts down cleanly or the policy gives up.
///
/// Every attempt rebuilds the channels and the engine task from scratch. That
/// is deliberate rather than wasteful: a partially buffered transaction is
/// invalid once the stream repositions, and tearing the pipeline down is what
/// discards it.
async fn wait_for_lease(
    handle: &crate::lease::LeaseHandle,
    metrics: &SharedMetrics,
    shutdown: &watch::Receiver<bool>,
) -> Result<bool> {
    match handle.status() {
        crate::lease::LeaseStatus::Held => return Ok(true),
        crate::lease::LeaseStatus::TakenOver | crate::lease::LeaseStatus::Failed => {
            return Err(anyhow::anyhow!(
                "{}",
                handle
                    .taken_over_reason()
                    .unwrap_or_else(|| "lease lost or failed to initialize".into())
            ));
        }
        crate::lease::LeaseStatus::Pending | crate::lease::LeaseStatus::Fenced => {}
    }
    metrics.set_state(SourceState::Reconnecting);
    let mut rx = shutdown.clone();
    tokio::select! {
        res = handle.wait_held_or_lost() => match res {
            Ok(()) => Ok(true),
            Err(reason) => Err(anyhow::anyhow!("{reason}")),
        },
        _ = rx.changed() => {
            metrics.set_state(SourceState::Stopped);
            Ok(false)
        }
    }
}

#[derive(Default)]
struct StreamingClockState {
    load_done: bool,
    connected: bool,
    started: Option<tokio::time::Instant>,
    stopped: Option<std::time::Duration>,
}

/// Tracks the time an attempt spent both past its initial load/sweep AND with
/// an established replication handshake. Frozen when the stream ends so engine
/// drain or checkpoint flush time never counts as healthy streaming.
#[derive(Clone, Default)]
pub(crate) struct StreamingSince(Arc<std::sync::Mutex<StreamingClockState>>);

impl StreamingSince {
    fn lock(&self) -> std::sync::MutexGuard<'_, StreamingClockState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn maybe_start(state: &mut StreamingClockState) {
        if state.load_done && state.connected && state.stopped.is_none() {
            state.started.get_or_insert_with(tokio::time::Instant::now);
        }
    }

    pub(crate) fn mark_load_done(&self) {
        let mut state = self.lock();
        state.load_done = true;
        Self::maybe_start(&mut state);
    }

    pub(crate) fn mark_connected(&self) {
        let mut state = self.lock();
        state.connected = true;
        Self::maybe_start(&mut state);
    }

    pub(crate) fn freeze(&self) {
        let mut state = self.lock();
        if state.stopped.is_none() {
            state.stopped = Some(
                state
                    .started
                    .map_or(std::time::Duration::ZERO, |since| since.elapsed()),
            );
        }
    }

    pub(crate) fn elapsed(&self) -> std::time::Duration {
        let state = self.lock();
        if let Some(stopped) = state.stopped {
            return stopped;
        }
        state
            .started
            .map_or(std::time::Duration::ZERO, |since| since.elapsed())
    }
}

pub(crate) async fn stream_with_reconnect<A>(
    policy: ReconnectPolicy,
    metrics: SharedMetrics,
    shutdown: &watch::Receiver<bool>,
    lease: Option<crate::lease::LeaseHandle>,
    mut attempt: A,
) -> Result<()>
where
    // A boxed future rather than an opaque one: the supervisor spawns this
    // whole pipeline, and an attempt future that borrows the configuration is
    // only provably Send where its lifetime is written down.
    A: FnMut(StreamingSince) -> futures::future::BoxFuture<'static, Result<AttemptEnd>>,
{
    let mut away_rounds = 0u32;
    let mut failures = 0u32;
    loop {
        if let Some(handle) = &lease
            && !wait_for_lease(handle, &metrics, shutdown).await?
        {
            return Ok(());
        }
        metrics.set_source_connected(true);
        // Stay out of Streaming until the attempt checks continuity, finishes
        // any initial load, and completes any stale-document sweep so /readyz
        // never turns 200 prematurely.
        if metrics.state() == SourceState::Streaming {
            metrics.set_state(SourceState::Starting);
        }
        let streaming_since = StreamingSince::default();
        let mut outcome = match &lease {
            Some(handle) => {
                let handle = handle.clone();
                let pinned = handle.generation();
                tokio::select! {
                    biased;
                    res = attempt(streaming_since.clone()) => res,
                    reason = handle.wait_taken_over() => {
                        metrics.set_source_connected(false);
                        metrics.set_state(SourceState::Halted);
                        return Err(anyhow::anyhow!("{reason}"));
                    }
                    // Nothing else ends an attempt that has nothing to write.
                    // One that has, ends on the refusal by itself, and may
                    // have a better reason to give.
                    error = async {
                        let error = handle.wait_reclaimed(pinned).await;
                        tokio::time::sleep(DISCARDED_GRACE).await;
                        error
                    } => Err(error.into()),
                }
            }
            None => attempt(streaming_since.clone()).await,
        };
        metrics.set_source_connected(false);
        streaming_since.freeze();
        let streamed_for_attempt = streaming_since.elapsed();

        if *shutdown.borrow() {
            metrics.set_state(SourceState::Stopped);
            return Ok(());
        }
        // Preserve a deliberate non-lease halt (e.g. permanent rejection) even if
        // the lease happened to be fenced at the same moment, so waiting for
        // reclaim never discards the rejection and reloads the source.
        if let Err(e) = outcome {
            let non_lease_halt = e
                .downcast_ref::<pg2osync_core::CoreError>()
                .is_some_and(|c| {
                    c.is_halt()
                        && !matches!(
                            c.halt_reason(),
                            Some(pg2osync_core::error::HaltReason::LeaseLost { .. })
                        )
                });
            if non_lease_halt {
                metrics.set_state(SourceState::Halted);
                return Err(e);
            }
            outcome = Err(e);
        }
        if let Some(handle) = &lease {
            match handle.status() {
                crate::lease::LeaseStatus::TakenOver | crate::lease::LeaseStatus::Failed => {
                    metrics.set_state(SourceState::Halted);
                    return Err(anyhow::anyhow!(
                        "{}",
                        handle
                            .taken_over_reason()
                            .unwrap_or_else(|| "lease lost or failed to initialize".into())
                    ));
                }
                crate::lease::LeaseStatus::Pending | crate::lease::LeaseStatus::Fenced => {
                    // Wait indefinitely until the target answers and the lease
                    // is reclaimed without burning reconnect attempts.
                    if !wait_for_lease(handle, &metrics, shutdown).await? {
                        return Ok(());
                    }
                    failures = 0;
                    continue;
                }
                crate::lease::LeaseStatus::Held => {}
            }
        }

        let (error, streamed_for, immediate_slot_recovery) = match outcome {
            Ok(AttemptEnd::Shutdown) => {
                metrics.set_state(SourceState::Stopped);
                return Ok(());
            }
            Ok(AttemptEnd::SlotLost { error }) => (error, std::time::Duration::ZERO, true),
            // the source returning without an error, while nobody asked it to
            // stop, still means the stream is gone
            Ok(AttemptEnd::Ended { streamed_for }) => (
                anyhow::anyhow!("the source closed the stream"),
                streamed_for.max(streamed_for_attempt),
                false,
            ),
            Err(e) => (e, streamed_for_attempt, false),
        };

        if policy.attempt_recovered(streamed_for) {
            failures = 0;
        }
        // Not counted towards reconnect_max: the next attempt starts from the
        // checkpoint under the lease that was taken again.
        if crate::lease::is_lease_interruption(&error) {
            tracing::info!(target: "pg2osync::run", "restarting from the checkpoint: {error:#}");
            continue;
        }
        // Nor is a target that does not answer: an outage shorter than the
        // fence must not halt a source, which in a process with several of
        // them nothing would start again.
        if policy.max_attempts > 0 && target_is_away(&error) {
            let delay = policy.delay_for(away_rounds);
            away_rounds += 1;
            metrics.reconnects_total.fetch_add(1, Ordering::Relaxed);
            metrics.set_state(SourceState::Reconnecting);
            tracing::warn!(target: "pg2osync::run",
                "the target did not answer ({error:#}); retrying in {:.1}s", delay.as_secs_f64());
            let mut shutdown = shutdown.clone();
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.changed() => {}
            }
            continue;
        }
        away_rounds = 0;
        // The source's own verdict comes first: counting attempts cannot tell
        // a dropped connection from a configuration nothing can satisfy, and
        // the second one fails the same way on every attempt.
        if !immediate_slot_recovery && !worth_retrying(&error) {
            metrics.set_state(SourceState::Halted);
            if is_permission_denied(&error) {
                return Err(error.context(
                    "PostgreSQL refused a read and another attempt would be refused too: give \
                     the role SELECT on the table and, where it has row level security, \
                     BYPASSRLS (or take row level security off the table), then start again",
                ));
            }
            return Err(error);
        }
        if !policy.should_retry(failures) {
            return Err(error.context(format!(
                "giving up after {} consecutive source failures",
                failures + 1
            )));
        }

        let delay = if immediate_slot_recovery && failures == 0 {
            std::time::Duration::ZERO
        } else {
            policy.delay_for(failures)
        };
        failures += 1;
        metrics.reconnects_total.fetch_add(1, Ordering::Relaxed);
        metrics.set_state(SourceState::Reconnecting);
        if immediate_slot_recovery {
            tracing::warn!(target: "pg2osync::run",
                "replication slot lost ({error:#}); recovering in {:.1}s (attempt {failures})",
                delay.as_secs_f64());
        } else {
            tracing::warn!(target: "pg2osync::run",
                "source stream failed ({error:#}); reconnecting in {:.1}s (attempt {failures})",
                delay.as_secs_f64());
        }
        if !delay.is_zero() {
            let mut shutdown = shutdown.clone();
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        metrics.set_state(SourceState::Stopped);
                        return Ok(());
                    }
                }
            }
        }
    }
}

/// Whether the failure leaves anything for another attempt to do.
///
/// Only a typed source error can answer. Anything raised by the wiring here is
/// retried, because nothing has claimed it cannot succeed — and a pipeline
/// that stops on an unclassified failure is worse than one that tries again.
fn worth_retrying(error: &anyhow::Error) -> bool {
    if let Some(e) = error.downcast_ref::<pg2osync_core::CoreError>() {
        return !e.is_halt();
    }
    if is_permission_denied(error) {
        return false;
    }
    if let Some(e) = error.downcast_ref::<pg2osync_source::SourceError>() {
        return e.is_retryable();
    }
    if let Some(e) = error.downcast_ref::<pg2osync_source_mysql::MySqlError>() {
        return e.is_retryable();
    }
    true
}

/// Whether PostgreSQL refused a statement for lack of rights (`42501`), which
/// is also its answer to a read that a row level security policy would filter.
fn is_permission_denied(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<tokio_postgres::Error>()
            .and_then(tokio_postgres::Error::code)
            == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
    })
}

/// Whether a setup failure is one that waiting could get past.
///
/// The mirror image of [`worth_retrying`], and deliberately narrower. A stream
/// that has run proves the credentials, the tables and the publication were all
/// good a moment ago, so anything but a hopeless configuration is worth another
/// attempt. Nothing has been proved yet at startup: the failures that dominate
/// there are a table nobody created, a password with a typo in it and an index
/// the target refuses, and retrying one of those for the whole backoff schedule
/// only buries the sentence that says how to fix it. So the rule is inverted —
/// something has to claim it could not reach its server before a wait is worth
/// anything.
fn worth_retrying_setup(error: &anyhow::Error) -> bool {
    if let Some(e) = error.downcast_ref::<pg2osync_source::SourceError>() {
        return e.is_unreachable() || e.is_timeout();
    }
    if let Some(e) = error.downcast_ref::<pg2osync_source_mysql::MySqlError>() {
        return e.is_unreachable();
    }
    if let Some(e) = error.downcast_ref::<pg2osync_core::CoreError>() {
        // the sinks classify at construction time; a target that answered with
        // a refusal is not a target that could not be reached
        return matches!(e, pg2osync_core::CoreError::SinkTransient(_));
    }
    false
}

/// What the setup phase retries under.
///
/// `run` shares the stream's policy rather than owning one: a source that is
/// unreachable at startup and a source that becomes unreachable an hour later
/// are the same outage, and an operator who sized `[source] reconnect_max` for
/// one has sized it for the other. `bootstrap` is a command somebody is waiting
/// on at a terminal, so it still fails on the spot.
/// Whether an attempt failed only because the target did not answer, or
/// answered with one of the statuses that say "not now". Anything else counts
/// towards `reconnect_max`, so that a target which keeps failing one request is
/// not asked for ever.
fn target_is_away(error: &anyhow::Error) -> bool {
    let Some(pg2osync_core::CoreError::SinkTransient(why)) = error.downcast_ref() else {
        return false;
    };
    const UNANSWERED: [&str; 4] = [
        "request failed:",
        "reading response body",
        "error sending request",
        "lease not held",
    ];
    UNANSWERED.iter().any(|said| why.contains(said))
        || ["429", "502", "503", "504"].iter().any(|status| {
            why.contains(&format!("http {status}")) || why.contains(&format!("status {status}"))
        })
}

fn setup_policy(cfg: &AppConfig, mode: Mode) -> ReconnectPolicy {
    match mode {
        Mode::Run => cfg.source.reconnect_policy(),
        Mode::Bootstrap => ReconnectPolicy {
            max_attempts: 0,
            ..cfg.source.reconnect_policy()
        },
    }
}

/// Run the setup phase until it succeeds, the policy gives up, or the process
/// is asked to stop.
///
/// `Ok(None)` is the shutdown: a SIGTERM that arrives between two attempts ends
/// the source rather than waiting out the backoff it was in the middle of.
async fn setup_with_retry<F, Fut, T>(
    policy: ReconnectPolicy,
    metrics: &SharedMetrics,
    shutdown: &watch::Receiver<bool>,
    mut setup: F,
) -> Result<Option<T>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut shutdown = shutdown.clone();
    let mut failures = 0u32;
    // since when the target has not answered, and how often it was asked
    let mut away: Option<(tokio::time::Instant, u32)> = None;
    loop {
        if *shutdown.borrow() {
            return Ok(None);
        }
        let error = match setup().await {
            Ok(ready) => {
                if let Some((since, _)) = away {
                    tracing::info!(target: "pg2osync::run",
                        "the target answered after {}s; starting", since.elapsed().as_secs());
                }
                return Ok(Some(ready));
            }
            Err(e) => e,
        };
        if *shutdown.borrow() {
            return Ok(None);
        }
        if !worth_retrying_setup(&error) {
            return Err(error);
        }
        // A target that is away is waited for without limit, as it is while
        // streaming. `reconnect_max = 0` and `bootstrap` still give up at once.
        if policy.max_attempts > 0 && target_is_away(&error) {
            let (_, rounds) = away.get_or_insert_with(|| {
                tracing::warn!(target: "pg2osync::run",
                    "the target cannot be reached; waiting for it: {error:#}");
                (tokio::time::Instant::now(), 0)
            });
            let delay = policy.delay_for(*rounds);
            *rounds += 1;
            metrics.set_state(SourceState::Reconnecting);
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.changed() => {}
            }
            continue;
        }
        if !policy.should_retry(failures) {
            return Err(error.context(format!(
                "giving up after {} consecutive attempts to start",
                failures + 1
            )));
        }

        let delay = policy.delay_for(failures);
        failures += 1;
        metrics.reconnects_total.fetch_add(1, Ordering::Relaxed);
        // Not halted, and no longer merely starting: the source is retrying,
        // which is the same thing a dropped stream does and is reported the
        // same way.
        metrics.set_state(SourceState::Reconnecting);
        tracing::warn!(target: "pg2osync::run",
            "source setup failed ({error:#}); retrying in {:.1}s (attempt {failures})",
            delay.as_secs_f64());
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown.changed() => {}
        }
    }
}

/// A stored checkpoint is only usable when it belongs to this exact stream.
pub(crate) fn usable_checkpoint(
    stored: Option<Checkpoint>,
    expected: &StreamId,
) -> Option<Checkpoint> {
    let stored = stored?;
    if stored.stream.source != expected.source || stored.stream.stream != expected.stream {
        tracing::warn!(target: "pg2osync::run",
            "checkpoint belongs to {}/{} but this run is {}/{}; ignoring it and \
             running a full initial load",
            stored.stream.source, stored.stream.stream, expected.source, expected.stream);
        return None;
    }
    Some(stored)
}

/// Run read-only preflight checks first so bad configuration refuses right
/// away without starting lease acquisition or touching target metadata; start
/// and acquire the lease only afterwards; run mutating source/target setup
/// only once the lease is held.
/// Verify the instance currently holds its lease before any source-mutating
/// SQL/DDL statement (`CREATE/DROP PUBLICATION`, `CREATE/DROP SLOT`, `ALTER`).
fn ensure_lease_held(lease: Option<&crate::lease::LeaseHandle>, action: &str) -> Result<()> {
    let Some(handle) = lease else {
        return Ok(());
    };
    match handle.status() {
        crate::lease::LeaseStatus::Held => Ok(()),
        other => anyhow::bail!(
            "refusing to {action}: lease is {other:?}{}",
            handle
                .taken_over_reason()
                .map(|r| format!(" ({r})"))
                .unwrap_or_default()
        ),
    }
}

async fn preflight_then_lease_then_prepare<P, PFut, T, W, WFut>(
    policy: ReconnectPolicy,
    metrics: &SharedMetrics,
    shutdown: &watch::Receiver<bool>,
    sink: Arc<dyn Sink>,
    deferred_lease: Option<crate::lease::DeferredLease>,
    preflight: P,
    prepare: W,
) -> Result<Option<(T, Arc<dyn Sink>, Option<crate::lease::Holder>)>>
where
    P: FnMut() -> PFut,
    PFut: std::future::Future<Output = Result<T>>,
    W: FnMut(&T, Arc<dyn Sink>, Option<crate::lease::LeaseHandle>) -> WFut,
    WFut: std::future::Future<Output = Result<()>>,
{
    let Some(ready) = setup_with_retry(policy, metrics, shutdown, preflight).await? else {
        return Ok(None);
    };
    let (sink, holder) = match deferred_lease {
        Some(deferred) => {
            let holder = deferred.start();
            let handle = holder.handle();
            match wait_for_lease(&handle, metrics, shutdown).await {
                Ok(true) => {
                    let wrapped = holder.wrap(sink);
                    (wrapped, Some(holder))
                }
                Ok(false) => {
                    holder.release().await;
                    return Ok(None);
                }
                Err(e) => {
                    holder.release().await;
                    return Err(e);
                }
            }
        }
        None => (sink, None),
    };
    let lease_handle = holder.as_ref().map(crate::lease::Holder::handle);
    let mut prepare = prepare;
    match setup_with_retry(policy, metrics, shutdown, || {
        let lease_handle = lease_handle.clone();
        let sink = sink.clone();
        let metrics = metrics.clone();
        let shutdown = shutdown.clone();
        let ready = &ready;
        let fut = if lease_handle
            .as_ref()
            .is_some_and(|h| h.status() != crate::lease::LeaseStatus::Held)
        {
            None
        } else {
            Some(prepare(ready, sink, lease_handle.clone()))
        };
        async move {
            if let Some(handle) = &lease_handle
                && !wait_for_lease(handle, &metrics, &shutdown).await?
            {
                return Ok(());
            }
            match fut {
                Some(f) => f.await,
                None => Err(pg2osync_core::CoreError::SinkTransient(
                    "lease not held; retrying preparation".into(),
                )
                .into()),
            }
        }
    })
    .await
    {
        Ok(Some(())) => Ok(Some((ready, sink, holder))),
        Ok(None) => {
            if let Some(holder) = holder {
                holder.release().await;
            }
            Ok(None)
        }
        Err(e) => {
            if let Some(holder) = holder {
                holder.release().await;
            }
            Err(e)
        }
    }
}

async fn check_target_reachable(sink: &dyn Sink) -> Result<()> {
    match sink.health().await? {
        pg2osync_core::sink::Health::Up => Ok(()),
        pg2osync_core::sink::Health::Down(why) => Err(pg2osync_core::CoreError::SinkTransient(
            format!("target is not reachable: {why}"),
        )
        .into()),
    }
}

// ------------------------------------------------------------------- PostgreSQL

#[allow(clippy::too_many_arguments)]
async fn run_postgres(
    cfg: AppConfig,
    source_url: String,
    admin_url: String,
    sink: Arc<dyn Sink>,
    index_specs: Vec<IndexSpec>,
    rt: SourceRuntime,
    deferred_lease: Option<crate::lease::DeferredLease>,
) -> Result<()> {
    use pg2osync_source::runner::{WalSource, WalSourceConfig};

    let SourceRuntime {
        metrics,
        shutdown: shutdown_rx,
        durable,
        mode,
        reload,
        ..
    } = rt.clone();

    let polling = cfg.source.mode == "poll";
    let tls = cfg.tls_settings(&source_url)?;
    tracing::info!(target: "pg2osync::run", "source sslmode={} client_cert={}",
        tls.mode.as_str(),
        if tls.presents_client_certificate() { "yes" } else { "no" });
    // Every attempt starts from a connection of its own, because a source that
    // was not there yet left nothing behind that a second attempt could reuse;
    // and none of them outlives the setup, since each streaming attempt opens
    // the SQL connection it needs and holding this one would be a third doing
    // nothing.
    let policy = setup_policy(&cfg, mode);
    let sink_for_preflight = sink.clone();
    let ready = preflight_then_lease_then_prepare(
        policy,
        &metrics,
        &shutdown_rx,
        sink,
        deferred_lease,
        || async {
            let admin = pg2osync_source::tls::connect_with_options(
                &tls,
                &admin_url,
                &cfg.source.sql_session_options(),
            )
            .await
            .context("cannot connect to source PostgreSQL")?;

            let mut cfg = cfg.clone();
            let mut children = child_specs_for(&cfg)?;
            resolve_child_order(&mut children, &admin, cfg.source.carried_by()).await?;
            let mut aggregates = aggregate_specs_for(&cfg)?;
            let admitted = watched_tables(&cfg);
            let key_columns = key_columns_for(&cfg, &admin).await?;
            resolve_catalog_pks(&mut cfg, &key_columns)?;
            apply_catalog_parent_keys(&cfg, &key_columns, &mut children, &mut aggregates, None)?;
            // before anything is written, and asked again by the stream of
            // every description of a table
            let old_rows = if polling {
                HashMap::new()
            } else {
                check_derived_identity_requirements(&cfg, &admin).await?
            };
            let live = Live::new(&cfg, table_set(&cfg, &admitted, key_columns, old_rows))?;
            let mut src_cfg: WalSourceConfig = wal_config(
                &cfg,
                &source_url,
                &admin_url,
                live.tables.clone(),
                &children,
                &aggregates,
                &durable,
                &tls,
            )?;
            src_cfg.toast_readbacks = Some(metrics.toast_readbacks_total.clone());
            src_cfg.waiting_for_commit = Some(metrics.waiting_for_commit.clone());
            if !polling {
                // Read-only preflight: never create/drop a publication or slot
                // or write stream state before this instance holds the lease.
                pg2osync_source::catalog::check_wal_level(&admin).await?;
                check_generated_columns(&cfg, &admin).await?;
                pg2osync_source::catalog::check_row_security(&admin, &admitted).await?;
            } else {
                warn_on_row_security(&admin, &admitted).await?;
            }
            check_target_reachable(sink_for_preflight.as_ref()).await?;
            Ok((children, src_cfg, live))
        },
        |(_, src_cfg, _), sink, lease_handle| {
            let tls = tls.clone();
            let admin_url = admin_url.clone();
            let source = WalSource::new(src_cfg.clone());
            let index_specs = index_specs.clone();
            let cfg = cfg.clone();
            let src_cfg = src_cfg.clone();
            let metrics = metrics.clone();
            async move {
                if !polling {
                    let admin = pg2osync_source::tls::connect_with_options(
                        &tls,
                        &admin_url,
                        &cfg.source.sql_session_options(),
                    )
                    .await
                    .context("cannot connect to source PostgreSQL")?;
                    ensure_lease_held(lease_handle.as_ref(), "bootstrap publication")?;
                    // Never create or replace the replication slot before the
                    // durable generation decision is stored in stream-state-*.
                    source.bootstrap_publication(&admin).await?;
                    sink.ensure_ready(&index_specs).await?;
                    if mode == Mode::Bootstrap {
                        let stream_id = cfg.stream_id();
                        let configured = configured_table_indices(&cfg);
                        let stored =
                            usable_checkpoint(sink.read_checkpoint(&stream_id).await?, &stream_id);
                        let checkpoint_lsn = stored
                            .as_ref()
                            .and_then(|c| Lsn::from_position(&c.ordering));
                        let (prev_state, _) = pg2osync_core::stream_state::load_state(
                            sink.as_ref(),
                            &stream_id,
                            &configured,
                            checkpoint_lsn.is_some(),
                        )
                        .await?;
                        let prev_tl = prev_state.identity.as_ref().map(|i| i.timeline_id);
                        let (ident, _hist) = resolve_identity_lookup(
                            pg2osync_source::catalog::fetch_live_identity_and_history(
                                &src_cfg.host,
                                src_cfg.port,
                                &src_cfg.user,
                                &src_cfg.password,
                                &src_cfg.database,
                                &src_cfg.slot_name,
                                &src_cfg.publication,
                                &src_cfg.tls,
                                src_cfg.application_name.as_deref(),
                                prev_tl,
                            )
                            .await,
                        )?;
                        let pub_fp = pg2osync_source::catalog::publication_membership_fingerprint(
                            &admin,
                            &cfg.source.publication,
                        )
                        .await?;
                        let slot_state = pg2osync_source::catalog::slot_continuity_info(
                            &admin,
                            &cfg.source.slot_name,
                        )
                        .await?;
                        let current_wal_lsn = match slot_state.as_ref().and_then(|s| s.current_lsn)
                        {
                            Some(curr) => Some(curr),
                            None => admin
                                .query_one("SELECT pg_current_wal_lsn()::text", &[])
                                .await
                                .ok()
                                .and_then(|r| r.get::<_, String>(0).parse::<Lsn>().ok()),
                        };
                        let non_empty_indices = non_empty_new_indices(
                            sink.as_ref(),
                            &stream_id,
                            &prev_state,
                            &configured,
                        )
                        .await?;
                        let obs = pg2osync_core::stream_state::Observation {
                            checkpoint_lsn: checkpoint_lsn.map(|l| l.0),
                            checkpoint_generation: stored.as_ref().and_then(|c| c.generation),
                            current_wal_lsn: current_wal_lsn.map(|l| l.0),
                            highest_handed_lsn: None,
                            identity: Some(pg2osync_core::stream_state::SourceIdentity {
                                system_identifier: ident.system_identifier,
                                timeline_id: ident.timeline_id,
                            }),
                            publication_fingerprint: pub_fp,
                            slot: slot_obs(slot_state.as_ref()),
                            slot_name: Some(cfg.source.slot_name.clone()),
                            configured_tables: configured,
                            resolved_indices: None,
                            non_empty_indices,
                            rebuild_command: rebuild_command_for(),
                            now_epoch: now_epoch_secs(),
                        };
                        let dec_cfg = pg2osync_core::stream_state::DecisionConfig {
                            auto_recover_lost_slot: cfg.source.auto_recover_lost_slot,
                            allow_recovery: allow_recovery(),
                        };
                        let pg_src = PgSlotSource {
                            admin: &admin,
                            slot_name: &cfg.source.slot_name,
                            slot_failover: cfg.source.slot_failover,
                            lease: lease_handle.clone(),
                            load_ctx: None,
                        };
                        match crate::recovery::prepare_attempt(
                            sink.as_ref(),
                            &pg_src,
                            &stream_id,
                            &obs,
                            &dec_cfg,
                        )
                        .await?
                        {
                            crate::recovery::PlanOutcome::Blocked {
                                reason,
                                command,
                                is_cap,
                            } => {
                                let msg = format!("{reason}; {command}");
                                metrics.set_recovery_incomplete(true);
                                if obs.slot.lost {
                                    metrics.set_slot_lost(true);
                                }
                                return Err(if is_cap {
                                    pg2osync_source::SourceError::SlotLost(msg).into()
                                } else {
                                    pg2osync_source::SourceError::Config(msg).into()
                                });
                            }
                            crate::recovery::PlanOutcome::Ready { .. } => {}
                        }
                    }
                } else {
                    sink.ensure_ready(&index_specs).await?;
                }
                Ok(())
            }
        },
    )
    .await?;
    let Some(((children, src_cfg, live), sink, holder)) = ready else {
        metrics.set_state(SourceState::Stopped);
        return Ok(());
    };
    let lease_handle = holder.as_ref().map(crate::lease::Holder::handle);

    if mode == Mode::Bootstrap {
        if let Some(holder) = holder {
            holder.release().await;
        }
        println!("✓ source objects and target indices are ready");
        if !polling {
            println!(
                "  publication: {}\n  slot: {}",
                cfg.source.publication, cfg.source.slot_name
            );
        }
        return Ok(());
    }

    let stream_id = cfg.stream_id();
    let render: PositionRenderer = Arc::new(render_lsn);
    let parse: pg2osync_engine::PositionParser =
        Arc::new(|text| text.trim().parse::<Lsn>().ok().map(Lsn::to_position));
    start_slot_watch(&cfg, admin_url.clone(), metrics.clone())?;
    // Reloads are watched from here rather than from `main`, because this is
    // where the settings channel and the sink they reach into exist, and only
    // a pipeline that is actually running has anything to reload.
    let shared_state = Arc::new(tokio::sync::Mutex::new(
        pg2osync_core::stream_state::StreamState::new(),
    ));
    // Claim every target index (resolve alias, mirror _meta.pg2osync.version_base,
    // persist concrete name with refresh=true) before the first write of this
    // process on every path: initial load, polling, hot-add, recovery, templates.
    let sink = attach_writing_sink(&sink, stream_id.clone(), shared_state.clone());
    let (settings_tx, settings_rx) = cfg.engine.settings_channel();
    let (ack_tx, ack_rx) = watch::channel(None);
    crate::reload::spawn(
        reload,
        cfg.clone(),
        crate::reload::Handles {
            settings: settings_tx,
            sink: sink.clone(),
            metrics: metrics.clone(),
            sections: postgres_sections(
                PostgresSections {
                    live: live.clone(),
                    tls: tls.clone(),
                    admin_url: admin_url.clone(),
                    source_url: source_url.clone(),
                    sink: sink.clone(),
                    stream_id: stream_id.clone(),
                    acked: ack_rx.clone(),
                    shared_state: shared_state.clone(),
                    lease: lease_handle.clone(),
                    waiting: metrics.waiting_for_commit.clone(),
                },
                polling,
            ),
        },
    );
    let nudge: Option<pg2osync_engine::api::StreamNudge> = if cfg.api.enabled || cfg.verify.enabled
    {
        let url = admin_url.clone();
        let tls = tls.clone();
        Some(Arc::new(move || {
            let url = url.clone();
            let tls = tls.clone();
            Box::pin(async move {
                if let Err(e) = emit_stream_marker(&tls, &url).await {
                    tracing::warn!(target: "pg2osync::api", "cannot advance the stream: {e:#}");
                }
            })
        }))
    } else {
        None
    };
    let current_position: Option<pg2osync_engine::api::CurrentPosition> = if cfg.api.enabled {
        let url = admin_url.clone();
        let tls = tls.clone();
        Some(Arc::new(move || {
            let url = url.clone();
            let tls = tls.clone();
            Box::pin(async move { read_current_lsn(&tls, &url).await.map(Lsn::to_position) })
        }))
    } else {
        None
    };
    let verify = spawn_verify(
        &cfg,
        polling,
        crate::verify::task::Verifier {
            config: {
                let live = live.clone();
                Box::new(move || live.config())
            },
            source_url: Arc::from(source_url.as_str()),
            sink: sink.clone(),
            lease: lease_handle.clone(),
            acked: ack_rx.clone(),
            nudge: nudge.clone(),
            stream_id: stream_id.clone(),
            shared_state: shared_state.clone(),
            metrics: metrics.clone(),
        },
    );
    publish_endpoints(
        &cfg,
        &rt,
        pg2osync_engine::api::SourceEndpoints {
            acked: ack_rx,
            loading: live.loading.subscribe(),
            parse_position: parse,
            render_position: render.clone(),
            sink: sink.clone(),
            nudge,
            current_position,
            // a templated section's glob is refreshed as one: OpenSearch,
            // Quorix and Elasticsearch take a wildcard
            indices: live.indices.subscribe(),
        },
    );

    // shared with every attempt rather than borrowed by it
    let source_url: Arc<str> = Arc::from(source_url);
    let admin_url: Arc<str> = Arc::from(admin_url);
    let children = Arc::new(children);

    let stream_result = stream_with_reconnect(
        cfg.source.reconnect_policy(),
        metrics.clone(),
        &shutdown_rx,
        lease_handle.clone(),
        |streaming_since| {
            // Read per attempt, not captured once: a reload that added a
            // section has to reach the attempt after the next reconnect as
            // well as the one that is running.
            let attempt_sink = match &lease_handle {
                Some(handle) => handle.wrap_attempt(sink.clone()),
                None => sink.clone(),
            };
            Box::pin(attempt_postgres(
                live.clone(),
                source_url.clone(),
                admin_url.clone(),
                tls.clone(),
                children.clone(),
                src_cfg.clone(),
                attempt_sink,
                metrics.clone(),
                ack_tx.clone(),
                stream_id.clone(),
                render.clone(),
                durable.clone(),
                shutdown_rx.clone(),
                polling,
                settings_rx.clone(),
                shared_state.clone(),
                lease_handle.clone(),
                streaming_since,
            ))
        },
    )
    .await;
    if let Some(verify) = verify {
        verify.abort();
    }
    if let Some(holder) = holder {
        holder.release().await;
    }
    stream_result
}

/// Start comparing beside the stream, when the configuration asks for it. A
/// reload changes what a pass compares, not whether there is one.
fn spawn_verify(
    cfg: &AppConfig,
    polling: bool,
    verifier: crate::verify::task::Verifier,
) -> Option<OwnedTask<()>> {
    if !cfg.verify.enabled {
        return None;
    }
    if polling {
        tracing::warn!(target: "pg2osync::verify",
            "[verify] needs logical replication; nothing is compared under mode = \"poll\"");
        return None;
    }
    Some(OwnedTask::spawn(verifier.run()))
}

fn now_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn resolve_identity_lookup(
    res: std::result::Result<
        (
            pg2osync_source::catalog::ServerIdentity,
            Lsn,
            Option<String>,
        ),
        pg2osync_source::SourceError,
    >,
) -> Result<(pg2osync_source::catalog::ServerIdentity, Option<String>)> {
    // A failed IDENTIFY_SYSTEM/TIMELINE_HISTORY lookup is never proof of
    // divergence: propagate the retryable source error without touching the
    // slot or persisting recovery_blocked.
    match res {
        Ok((ident, _lsn, hist)) => Ok((ident, hist)),
        Err(e) => Err(e.into()),
    }
}

fn slot_obs(
    slot: Option<&pg2osync_source::catalog::SlotState>,
) -> pg2osync_core::stream_state::SlotObservation {
    match slot {
        Some(s) => pg2osync_core::stream_state::SlotObservation {
            exists: true,
            lost: s.is_lost(),
            reason: s
                .invalidation_reason
                .clone()
                .or_else(|| s.is_lost().then(|| s.wal_status.clone())),
            confirmed_flush_lsn: s.confirmed_flush_lsn.map(|l| l.0),
            restart_lsn: s.restart_lsn.map(|l| l.0),
            current_lsn: s.current_lsn.map(|l| l.0),
        },
        None => pg2osync_core::stream_state::SlotObservation::default(),
    }
}

pub(crate) fn configured_table_indices(cfg: &AppConfig) -> Vec<(String, String)> {
    cfg.sync
        .iter()
        .map(|(k, t)| {
            let idx = t
                .index_target(k, &pk_columns_for(t))
                .map(|target| target.pattern())
                .unwrap_or_else(|_| t.index_name(k));
            (t.table.clone(), idx)
        })
        .collect()
}

fn rebuild_command_for() -> String {
    "pg2osync reindex --table <table>".into()
}

async fn non_empty_new_indices(
    sink: &dyn Sink,
    stream_id: &StreamId,
    prev_state: &pg2osync_core::stream_state::StreamState,
    configured: &[(String, String)],
) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for (tbl, idx) in configured {
        if prev_state.tables.contains_key(tbl) || out.contains(idx) {
            continue;
        }
        // An unfinished load progress document for the current generation means
        // this table is resuming an interrupted load, not being re-added.
        let prog_key =
            pg2osync_core::load::load_progress_key_gen(stream_id, tbl, prev_state.generation);
        if let Some(raw) = sink.read_state(&prog_key).await?
            && pg2osync_core::load::LoadProgress::from_doc(&raw).is_some_and(|p| !p.finished)
        {
            continue;
        }
        if idx.contains('*') {
            if !sink.list_indices(idx).await?.is_empty() {
                out.push(idx.clone());
            }
        } else if sink.count_documents(idx).await?.is_some_and(|n| n > 0) {
            out.push(idx.clone());
        }
    }
    Ok(out)
}

struct PgLoadContext<'a> {
    cfg: &'a AppConfig,
    admin_url: &'a str,
    tls: &'a pg2osync_source::tls::TlsSettings,
    children: &'a HashMap<(String, String), Vec<pg2osync_source::children::ChildSpec>>,
    aggregates: &'a HashMap<(String, String), Vec<pg2osync_core::aggregate::AggregateSpec>>,
    copy_tx: pg2osync_core::EventSender,
    stream_id: &'a StreamId,
    load_done_rx: watch::Receiver<u64>,
    marks: pg2osync_core::load::MarkSequence,
    shared_state: Arc<tokio::sync::Mutex<pg2osync_core::stream_state::StreamState>>,
    waiting: Arc<std::sync::atomic::AtomicU64>,
}

struct PgSlotSource<'a> {
    admin: &'a tokio_postgres::Client,
    slot_name: &'a str,
    slot_failover: Option<bool>,
    lease: Option<crate::lease::LeaseHandle>,
    load_ctx: Option<PgLoadContext<'a>>,
}

#[async_trait::async_trait]
impl crate::recovery::RecoverySource for PgSlotSource<'_> {
    async fn ensure_slot(
        &self,
        auto_recover: bool,
    ) -> Result<pg2osync_core::stream_state::SlotObservation> {
        ensure_lease_held(self.lease.as_ref(), "create or replace replication slot")?;
        pg2osync_source::catalog::ensure_slot_with_policy_and_failover(
            self.admin,
            self.slot_name,
            auto_recover,
            self.slot_failover,
        )
        .await?;
        let s = pg2osync_source::catalog::slot_continuity_info(self.admin, self.slot_name).await?;
        Ok(slot_obs(s.as_ref()))
    }
    async fn read_slot(&self) -> Result<pg2osync_core::stream_state::SlotObservation> {
        let s = pg2osync_source::catalog::slot_continuity_info(self.admin, self.slot_name).await?;
        Ok(slot_obs(s.as_ref()))
    }
    async fn refresh_for_sweep(&self, indices: &[String], sink: &dyn Sink) -> Result<()> {
        let mut expanded = Vec::new();
        for idx in indices {
            if idx.contains('*') {
                expanded.extend(sink.list_indices(idx).await?);
            } else {
                expanded.push(idx.clone());
            }
        }
        if !expanded.is_empty() {
            sink.refresh(&expanded).await?;
        }
        Ok(())
    }
    async fn load_table(
        &self,
        table: &str,
        generation: u64,
        _version_base: pg2osync_core::stream_state::VersionBase,
        sink: &dyn Sink,
    ) -> Result<()> {
        let ctx = self
            .load_ctx
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("bootstrap does not load tables"))?;
        let scope = pg2osync_core::load::LoadScope::initial_load()
            .with_marks(ctx.marks.clone())
            .with_generation(generation)
            .with_only_tables(vec![table.to_string()])
            .with_table_filters(table_filters(ctx.cfg)?)
            .with_waiting_gauge(ctx.waiting.clone());
        crate::backfill::run_with_state(
            ctx.cfg,
            ctx.admin_url,
            ctx.tls,
            self.admin,
            ctx.children,
            ctx.aggregates,
            ctx.copy_tx.clone(),
            sink,
            ctx.stream_id,
            ctx.load_done_rx.clone(),
            &scope,
            Some(ctx.shared_state.as_ref()),
        )
        .await
    }
}

/// One PostgreSQL streaming attempt: decide where to resume, build the
/// pipeline, load if needed, stream until it stops.
///
/// The checkpoint is read here rather than once at startup, so a reconnect
/// resumes from wherever the last attempt actually got to.
#[allow(clippy::too_many_arguments)]
async fn attempt_postgres(
    live: Arc<Live>,
    source_url: Arc<str>,
    admin_url: Arc<str>,
    tls: pg2osync_source::tls::TlsSettings,
    children: Arc<HashMap<(String, String), Vec<pg2osync_source::children::ChildSpec>>>,
    src_cfg: pg2osync_source::runner::WalSourceConfig,
    sink: Arc<dyn Sink>,
    metrics: SharedMetrics,
    ack_tx: watch::Sender<Option<Position>>,
    stream_id: StreamId,
    render: PositionRenderer,
    durable: DurablePosition,
    shutdown_rx: watch::Receiver<bool>,
    polling: bool,
    settings: watch::Receiver<pg2osync_engine::EngineSettings>,
    shared_state: Arc<tokio::sync::Mutex<pg2osync_core::stream_state::StreamState>>,
    lease: Option<crate::lease::LeaseHandle>,
    streaming_since: StreamingSince,
) -> Result<AttemptEnd> {
    ensure_lease_held(lease.as_ref(), "start PostgreSQL attempt")?;
    use pg2osync_source::runner::WalSource;

    // Everything an attempt needs is owned by the attempt. A future that
    // borrows the caller's locals cannot be proven `Send`, and this one is
    // spawned: the process runs a pipeline per source, on whatever thread the
    // runtime has free.
    let cfg = live.config();
    let cfg = &*cfg;
    let source_url = &*source_url;
    let admin_url = &*admin_url;
    let tls = &tls;
    let children = &*children;
    let src_cfg = &src_cfg;

    // the stream reads values in the zone its own role is given, which every
    // other session has to share, so it is asked before any of them
    if source_url != admin_url {
        pg2osync_source::tls::connect(tls, source_url)
            .await
            .context("cannot connect to source PostgreSQL")?;
        pg2osync_source::tls::share_pinned_zone(source_url, admin_url);
    }

    // One SQL connection per attempt, shared by the checkpoint check, the
    // initial load and child re-fetch. Opening it here rather than once at
    // startup means a connection lost during an outage is replaced by the
    // reconnect instead of staying dead for the life of the process.
    let admin = pg2osync_source::tls::connect_with_options(
        tls,
        admin_url,
        &cfg.source.sql_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")?;
    let admin = &admin;

    // Poll mode matches 2.0.1: no durable watermark, read initial `(watermark, pk)`
    // before loading, run a full `to_jsonb` load to completion, then poll sequentially.
    // Still load stream state so `claim_index` preserves existing metadata and
    // records concrete index ownership before the first write.
    if polling {
        let configured = configured_table_indices(cfg);
        let (poll_state, created) =
            pg2osync_core::stream_state::load_state(sink.as_ref(), &stream_id, &configured, false)
                .await?;
        if created {
            sink.write_state(
                &pg2osync_core::stream_state::stream_state_key(&stream_id),
                &poll_state.to_doc(),
            )
            .await?;
        }
        *shared_state.lock().await = poll_state;
        let (events_tx, events_rx) =
            pg2osync_core::event_channel(EVENT_CHANNEL_DEPTH, EVENT_QUEUE_BYTES);
        let (copy_tx, copy_rx) = pg2osync_core::event_channel(COPY_CHANNEL_DEPTH, COPY_QUEUE_BYTES);
        let (load_done_tx, mut load_done_rx) = watch::channel(0u64);
        let marks = pg2osync_core::load::MarkSequence::default();
        live.load
            .open(copy_tx.clone(), load_done_rx.clone(), marks.clone());
        let ctx = pipeline_ctx(
            cfg,
            sink,
            metrics.clone(),
            ack_tx,
            load_done_tx,
            settings,
            live.rules.subscribe(),
        )?;
        let engine = spawn_engine(
            events_rx,
            copy_rx,
            ctx,
            stream_id,
            render.clone(),
            render,
            durable,
            shutdown_rx.clone(),
        );
        let poll_keys = src_cfg.tables.snapshot().key_columns.clone();
        let poll_runner = async {
            let init_poll = pg2osync_source::poll::PollSource::new(poll_config(
                cfg,
                source_url,
                tls.clone(),
                HashMap::new(),
                &poll_keys,
            )?);
            let initial_cursors = init_poll.read_initial_cursors().await?;
            let poll_loading: Vec<String> = cfg.sync.values().map(|t| t.table.clone()).collect();
            live.begin_blocking_load(poll_loading.clone());
            metrics.set_state(SourceState::Loading);
            init_poll.load_tables_jsonb(&copy_tx, &shutdown_rx).await?;
            let mark = marks.next();
            copy_tx
                .send(ChangeEvent::LoadMark(mark))
                .await
                .map_err(|_| anyhow::anyhow!("engine stopped before poll initial load mark"))?;
            load_done_rx
                .wait_for(|w| *w >= mark)
                .await
                .map_err(|_| anyhow::anyhow!("engine stopped before poll initial load flushed"))?;
            copy_tx
                .send(ChangeEvent::LoadFinished)
                .await
                .map_err(|_| anyhow::anyhow!("engine stopped before poll initial load finished"))?;
            live.finish_blocking_load(&poll_loading);
            metrics.set_state(SourceState::Streaming);
            streaming_since.mark_load_done();
            streaming_since.mark_connected();
            let mut poll = pg2osync_source::poll::PollSource::new(poll_config(
                cfg,
                source_url,
                tls.clone(),
                initial_cursors,
                &poll_keys,
            )?);
            tokio::select! {
                biased;
                res = poll.stream(events_tx.clone(), shutdown_rx.clone()) => res?,
                _ = events_tx.closed() => {}
            }
            streaming_since.freeze();
            drop(events_tx);
            Ok::<(), anyhow::Error>(())
        };
        let result = poll_runner.await;
        streaming_since.freeze();
        live.load.close();
        drop(copy_tx);
        match engine.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::error!(target: "pg2osync::engine", "engine stopped: {e}");
                return Err(anyhow::Error::from(e).context("engine stopped"));
            }
            Err(join) => {
                let e = pg2osync_core::CoreError::halted(
                    pg2osync_core::error::HaltReason::EngineTaskFailed {
                        error: join.to_string(),
                    },
                );
                tracing::error!(target: "pg2osync::engine", "engine stopped: {e}");
                return Err(anyhow::Error::from(e).context("engine stopped"));
            }
        }
        result?;
        return Ok(if *shutdown_rx.borrow() {
            AttemptEnd::Shutdown
        } else {
            AttemptEnd::Ended {
                streamed_for: streaming_since.elapsed(),
            }
        });
    }

    let configured = configured_table_indices(cfg);
    let stored = usable_checkpoint(sink.read_checkpoint(&stream_id).await?, &stream_id);
    let (pre_state, _) = pg2osync_core::stream_state::load_state(
        sink.as_ref(),
        &stream_id,
        &configured,
        stored.is_some(),
    )
    .await?;
    if pre_state.has_operator_incomplete() {
        metrics.set_recovery_incomplete(true);
    }
    let prev_tl = pre_state.identity.as_ref().map(|m| m.timeline_id);
    let (server_identity, _live_timeline_history) = resolve_identity_lookup(
        pg2osync_source::catalog::fetch_live_identity_and_history(
            &src_cfg.host,
            src_cfg.port,
            &src_cfg.user,
            &src_cfg.password,
            &src_cfg.database,
            &src_cfg.slot_name,
            &src_cfg.publication,
            &src_cfg.tls,
            src_cfg.application_name.as_deref(),
            prev_tl,
        )
        .await,
    )?;
    // Always confirm the SQL connection used for TOAST read-backs reaches the
    // same database, cluster, and timeline as the replication session (primary
    // or streaming standby).
    let expected_read_server = pg2osync_source::catalog::ExpectedReadServer {
        database: src_cfg.database.clone(),
        system_identifier: server_identity.system_identifier.clone(),
        timeline_id: server_identity.timeline_id,
    };
    pg2osync_source::catalog::check_same_server(admin, &expected_read_server).await?;
    let pub_fp = pg2osync_source::catalog::publication_membership_fingerprint(
        admin,
        &cfg.source.publication,
    )
    .await?;
    let slot_state =
        pg2osync_source::catalog::slot_continuity_info(admin, &cfg.source.slot_name).await?;
    let current_wal_lsn = match slot_state.as_ref().and_then(|s| s.current_lsn) {
        Some(curr) => Some(curr),
        None => {
            let row = admin
                .query_one("SELECT pg_current_wal_lsn()::text", &[])
                .await
                .context("cannot read pg_current_wal_lsn()")?;
            Some(
                row.get::<_, String>(0)
                    .parse::<Lsn>()
                    .context("cannot parse pg_current_wal_lsn()")?,
            )
        }
    };
    let checkpoint_lsn = stored
        .as_ref()
        .and_then(|c| Lsn::from_position(&c.ordering));
    let non_empty_indices =
        non_empty_new_indices(sink.as_ref(), &stream_id, &pre_state, &configured).await?;
    let obs = pg2osync_core::stream_state::Observation {
        checkpoint_lsn: checkpoint_lsn.map(|l| l.0),
        checkpoint_generation: stored.as_ref().and_then(|c| c.generation),
        current_wal_lsn: current_wal_lsn.map(|l| l.0),
        highest_handed_lsn: None,
        identity: Some(pg2osync_core::stream_state::SourceIdentity {
            system_identifier: server_identity.system_identifier,
            timeline_id: server_identity.timeline_id,
        }),
        publication_fingerprint: pub_fp,
        slot: slot_obs(slot_state.as_ref()),
        slot_name: Some(cfg.source.slot_name.clone()),
        configured_tables: configured.clone(),
        resolved_indices: None,
        non_empty_indices,
        rebuild_command: rebuild_command_for(),
        now_epoch: now_epoch_secs(),
    };
    let dec_cfg = pg2osync_core::stream_state::DecisionConfig {
        auto_recover_lost_slot: cfg.source.auto_recover_lost_slot,
        allow_recovery: allow_recovery(),
    };
    let pg_src = PgSlotSource {
        admin,
        slot_name: &cfg.source.slot_name,
        slot_failover: cfg.source.slot_failover,
        lease: lease.clone(),
        load_ctx: None,
    };
    let (state, load_tables, sweep_due) =
        match crate::recovery::prepare_attempt(sink.as_ref(), &pg_src, &stream_id, &obs, &dec_cfg)
            .await?
        {
            crate::recovery::PlanOutcome::Blocked {
                reason,
                command,
                is_cap,
            } => {
                let msg = format!("{reason}; {command}");
                metrics.set_recovery_incomplete(true);
                if obs.slot.lost {
                    metrics.set_slot_lost(true);
                }
                tracing::error!(target: "pg2osync::run", "{msg}");
                return Err(if is_cap {
                    pg2osync_source::SourceError::SlotLost(msg).into()
                } else {
                    pg2osync_source::SourceError::Config(msg).into()
                });
            }
            crate::recovery::PlanOutcome::Ready {
                state,
                tables_to_load,
                sweep_due,
            } => (state, tables_to_load, sweep_due),
        };
    if obs.slot.lost {
        metrics.set_slot_lost(true);
    }
    if state.has_operator_incomplete() {
        metrics.set_recovery_incomplete(true);
    }
    // Publish slot metrics right after prepare_attempt ensures the slot exists,
    // so the very first scrape after entering streaming already has them.
    match slot_states(admin).await {
        Ok((slots, _)) => metrics.set_slots(slots),
        Err(e) => tracing::warn!(
            target: "pg2osync::metrics",
            "cannot read initial slot pressure: {e}"
        ),
    }
    let version_base = state.version_base()?;
    if let Some(curr) = current_wal_lsn {
        // Decision #5: encode ceiling using version_base so metadata loss
        // surfaces as a hard 409 error instead of a silent skip.
        if let Ok(ceiling) = version_base.encode(curr.0) {
            sink.note_source_lsn(ceiling);
        }
    }
    let prev_gen = shared_state.lock().await.generation;
    let load_gen = state.generation;
    begin_replay(prev_gen, load_gen, current_wal_lsn, &ack_tx, &durable);
    if load_tables.is_empty() && !sweep_due {
        tracing::info!(target: "pg2osync::run",
            "resuming generation {load_gen} (base={}) at checkpoint {:?}",
            version_base.as_u64(),
            checkpoint_lsn);
    } else {
        tracing::info!(target: "pg2osync::run",
            "generation {load_gen} (base={}, {}): load={:?} sweep_due={sweep_due}",
            version_base.as_u64(),
            state.generation_reason.as_deref().unwrap_or("resume"),
            load_tables);
    }
    let sweep_tables: Vec<String> = state
        .sweeps_due
        .iter()
        .filter(|(_, s)| s.blocked.is_none())
        .map(|(t, _)| t.clone())
        .collect();
    *shared_state.lock().await = state;

    let mut src_cfg = src_cfg.clone();
    src_cfg.version_base = version_base;

    let (events_tx, events_rx) =
        pg2osync_core::event_channel(EVENT_CHANNEL_DEPTH, EVENT_QUEUE_BYTES);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(COPY_CHANNEL_DEPTH, COPY_QUEUE_BYTES);
    let (load_done_tx, load_done_rx) = watch::channel(0u64);
    let load_sink = sink.clone();
    let load_stream_id = stream_id.clone();
    let load_metrics = metrics.clone();
    let marks = pg2osync_core::load::MarkSequence::default();
    live.load
        .open(copy_tx.clone(), load_done_rx.clone(), marks.clone());
    let mut ctx = pipeline_ctx(
        cfg,
        sink,
        metrics,
        ack_tx,
        load_done_tx,
        settings,
        live.rules.subscribe(),
    )?;
    if let Some(c) = Arc::get_mut(&mut ctx) {
        c.generation = Some(load_gen);
    }
    let engine = spawn_engine(
        events_rx,
        copy_rx,
        ctx,
        stream_id,
        render.clone(),
        render,
        durable,
        shutdown_rx.clone(),
    );

    let load_state = shared_state.clone();
    let load_configured = configured.clone();
    let load = async {
        let copy_tx = copy_tx.clone();
        let mut blocking_tables = load_tables.clone();
        if sweep_due {
            blocking_tables.extend(sweep_tables.iter().cloned());
        }
        if !load_tables.is_empty() || sweep_due {
            live.begin_blocking_load(blocking_tables.clone());
            load_metrics.set_state(SourceState::Loading);
        } else {
            live.finish_blocking_load(&[]);
        }
        let exec_src = PgSlotSource {
            admin,
            slot_name: &cfg.source.slot_name,
            slot_failover: cfg.source.slot_failover,
            lease: lease.clone(),
            load_ctx: Some(PgLoadContext {
                cfg,
                admin_url,
                tls,
                children,
                aggregates: &src_cfg.aggregates,
                copy_tx: copy_tx.clone(),
                stream_id: &load_stream_id,
                load_done_rx,
                marks: marks.clone(),
                shared_state: load_state.clone(),
                waiting: load_metrics.waiting_for_commit.clone(),
            }),
        };
        let summary = crate::recovery::run_pending_loads_and_sweep(
            load_sink.as_ref(),
            &exec_src,
            &load_stream_id,
            &load_configured,
            &load_state,
            &load_tables,
            sweep_due,
        )
        .await?;
        if summary.scanned > 0 || summary.deleted > 0 || summary.conflicts > 0 {
            tracing::info!(target: "pg2osync::run",
                "border sweep scanned={} deleted={} conflicts={}",
                summary.scanned, summary.deleted, summary.conflicts);
        }
        for (tbl, reason) in &summary.incomplete {
            tracing::error!(target: "pg2osync::run",
                "table {tbl} sweep blocked: {reason}");
        }
        copy_tx
            .send(ChangeEvent::LoadFinished)
            .await
            .map_err(|_| anyhow::anyhow!("the engine stopped before the load finished"))?;
        load_metrics.set_slot_lost(false);
        let operator_incomplete = load_state.lock().await.has_operator_incomplete();
        load_metrics.set_recovery_incomplete(operator_incomplete);
        live.finish_blocking_load(&blocking_tables);
        load_metrics.set_state(SourceState::Streaming);
        streaming_since.mark_load_done();
        Ok::<(), anyhow::Error>(())
    };

    let (connected_tx, mut connected_rx) = watch::channel(false);
    let mut wal_cfg = src_cfg.clone();
    wal_cfg.expected_read_server = Some(expected_read_server.clone());
    wal_cfg.on_connected = Some(connected_tx);
    let mut source = WalSource::new(wal_cfg);
    let mut connection = None;
    let stream = async {
        let stream_closed = events_tx.clone();
        let watch_connected = async {
            if connected_rx.wait_for(|ready| *ready).await.is_ok() {
                streaming_since.mark_connected();
            }
            std::future::pending::<()>().await;
        };
        let res = tokio::select! {
            biased;
            res = source.stream(&mut connection, events_tx, shutdown_rx.clone(), Some(admin)) => res,
            _ = stream_closed.closed() => Ok(()),
            _ = watch_connected => Ok(()),
        };
        streaming_since.freeze();
        res?;
        Ok(())
    };
    let result = futures::future::try_join(load, stream).await.map(|_| ());
    streaming_since.freeze();
    live.load.close();
    drop(copy_tx);
    match engine.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::error!(target: "pg2osync::engine", "engine stopped: {e}");
            return Err(anyhow::Error::from(e).context("engine stopped"));
        }
        Err(join) => {
            let e = pg2osync_core::CoreError::halted(
                pg2osync_core::error::HaltReason::EngineTaskFailed {
                    error: join.to_string(),
                },
            );
            tracing::error!(target: "pg2osync::engine", "engine stopped: {e}");
            return Err(anyhow::Error::from(e).context("engine stopped"));
        }
    }
    if let Some(mut connection) = connection {
        // A stop that halted, or lost its lease, confirms nothing more. The
        // stream can find the engine gone before it sees the signal.
        let clean = *shutdown_rx.borrow()
            && lease
                .as_ref()
                .is_none_or(|l| l.status() == crate::lease::LeaseStatus::Held)
            && result.as_ref().err().is_none_or(|e| {
                matches!(
                    e.downcast_ref::<pg2osync_source::SourceError>(),
                    Some(pg2osync_source::SourceError::ChannelClosed)
                )
            });
        if clean {
            source.finish(&mut connection, Some(admin)).await;
        } else {
            pg2osync_source::runner::ReplicationConnection::close(&mut connection).await;
        }
    }
    if let Err(e) = result {
        if e.downcast_ref::<pg2osync_source::SourceError>()
            .is_some_and(pg2osync_source::SourceError::is_slot_lost)
        {
            load_metrics.set_slot_lost(true);
            if cfg.source.auto_recover_lost_slot {
                return Ok(AttemptEnd::SlotLost { error: e });
            }
        }
        return Err(e);
    }

    Ok(if *shutdown_rx.borrow() {
        AttemptEnd::Shutdown
    } else {
        AttemptEnd::Ended {
            streamed_for: streaming_since.elapsed(),
        }
    })
}

/// Write a logical decoding message so the stream carries a position past the
/// caller's.
///
/// PostgreSQL omits transactions that touch no published table, so on a quiet
/// database the position a caller reads from `pg_current_wal_lsn()` is one the
/// pipeline would never see. A message is the table-less way to produce one —
/// no schema of ours in the user's database, no DDL privileges required.
async fn emit_stream_marker(
    tls: &pg2osync_source::tls::TlsSettings,
    admin_url: &str,
) -> Result<()> {
    let client = pg2osync_source::tls::connect(tls, admin_url).await?;
    client
        .execute(
            "SELECT pg_logical_emit_message(false, 'pg2osync', 'sync')",
            &[],
        )
        .await
        .context("emitting a logical decoding message failed")?;
    Ok(())
}

/// The source's current WAL position, read on pg2osync's own connection.
async fn read_current_lsn(tls: &pg2osync_source::tls::TlsSettings, admin_url: &str) -> Option<Lsn> {
    let client = pg2osync_source::tls::connect(tls, admin_url).await.ok()?;
    let row = client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .ok()?;
    row.get::<_, String>(0).parse::<Lsn>().ok()
}

/// A PostgreSQL position in PostgreSQL's own `X/Y` form.
///
/// Only ever handed positions this source produced, which are LSNs; anything
/// else is shown as its bytes rather than as a made-up LSN.
pub(crate) fn render_lsn(position: &Position) -> String {
    Lsn::from_position(position).map_or_else(|| position.to_hex(), |lsn| lsn.to_string())
}

#[allow(clippy::too_many_arguments)]
fn wal_config(
    cfg: &AppConfig,
    source_url: &str,
    admin_url: &str,
    tables: pg2osync_core::tables::SharedTables,
    children: &HashMap<(String, String), Vec<pg2osync_source::children::ChildSpec>>,
    aggregates: &HashMap<(String, String), Vec<pg2osync_core::aggregate::AggregateSpec>>,
    durable: &DurablePosition,
    tls: &pg2osync_source::tls::TlsSettings,
) -> Result<pg2osync_source::runner::WalSourceConfig> {
    let url = url::Url::parse(source_url).context("source url is not a valid URL")?;
    let mut child_parents = HashMap::new();
    let key_snapshot = tables.snapshot().key_columns.clone();
    let mut parent_pk_columns = HashMap::new();
    for tbl in cfg.sync.values() {
        let (ps, pt) = split_qualified(&tbl.table);
        let key = (ps.to_string(), pt.to_string());
        let parent_pk = match &tbl.primary_key {
            Some(pk) => pk.clone(),
            None => match key_snapshot.get(&key).map(Vec::as_slice) {
                Some([single]) => single.clone(),
                _ => "id".into(),
            },
        };
        parent_pk_columns.insert(key, parent_pk);
        // the junction and the second level as well as the child: a row of
        // any of them is not a document, and each resolves to this parent
        for table in embedded_tables(tbl) {
            let (cs, ct) = split_qualified(table);
            child_parents.insert(
                (cs.to_string(), ct.to_string()),
                (ps.to_string(), pt.to_string()),
            );
        }
        // An aggregated table takes the same route: its rows are not documents
        // either, and they resolve to this parent.
        for agg in &tbl.aggregates {
            let (cs, ct) = split_qualified(&agg.table);
            child_parents.insert(
                (cs.to_string(), ct.to_string()),
                (ps.to_string(), pt.to_string()),
            );
        }
    }
    let toast_column_filter: HashMap<(String, String), pg2osync_source::runner::ToastColumnFilter> =
        cfg.sync
            .values()
            .map(|t| {
                let (schema, table) = split_qualified(&t.table);
                let index_non_pk = t.index.as_deref().is_some_and(|s| s.contains('{'));
                let id_non_pk = t.id.is_some();
                let needs_all_raw = t.filter.is_some()
                    || index_non_pk
                    || id_non_pk
                    || t.routing.is_some()
                    || t.join.is_some()
                    || t.fan_out.is_some();
                (
                    (schema.to_string(), table.to_string()),
                    pg2osync_source::runner::ToastColumnFilter {
                        include: t.columns.clone(),
                        exclude: t.exclude_columns.clone(),
                        needs_all_raw,
                    },
                )
            })
            .collect();
    Ok(pg2osync_source::runner::WalSourceConfig {
        host: url.host_str().unwrap_or("localhost").into(),
        port: url.port().unwrap_or(5432),
        user: percent_decode(url.username()),
        password: percent_decode(url.password().unwrap_or_default()),
        database: percent_decode(url.path().trim_start_matches('/')),
        slot_name: cfg.source.slot_name.clone(),
        publication: cfg.source.publication.clone(),
        tables,
        start_lsn: None,
        // Feedback to PostgreSQL is clamped to this: acknowledging beyond the
        // durable checkpoint lets PG recycle WAL we have not indexed yet, which
        // loses data on crash-restart.
        durable: Some(durable.subscribe()),
        admin_url: Some(admin_url.to_string()),
        tls: tls.clone(),
        children: children.clone(),
        aggregates: aggregates.clone(),
        child_parents,
        parent_pk_columns,
        application_name: Some(cfg.source.sql_session_options().application_name),
        auto_recover_lost_slot: cfg.source.auto_recover_lost_slot,
        toast_column_filter,
        toast_readbacks: None,
        waiting_for_commit: None,
        expected_read_server: None,
        version_base: pg2osync_core::stream_state::VersionBase::ZERO,
        on_connected: None,
    })
}

/// Replace the `"id"` parent-key fallback with the catalog-discovered
/// single-column primary key wherever `[sync.*]` omitted `primary_key`.
///
/// Refuses a composite-PK parent that embeds children or aggregates without an
/// explicit `primary_key`, rather than silently joining on `"id"`.
pub(crate) fn apply_catalog_parent_keys(
    cfg: &AppConfig,
    key_columns: &HashMap<(String, String), Vec<String>>,
    children: &mut HashMap<(String, String), Vec<pg2osync_source::children::ChildSpec>>,
    aggregates: &mut HashMap<(String, String), Vec<pg2osync_core::aggregate::AggregateSpec>>,
    mut parent_pk_columns: Option<&mut HashMap<(String, String), String>>,
) -> Result<()> {
    for (section_key, tbl) in &cfg.sync {
        if tbl.primary_key.is_some() {
            continue;
        }
        let (schema, table) = split_qualified(&tbl.table);
        let key = (schema.to_string(), table.to_string());
        let Some(cols) = key_columns.get(&key) else {
            continue;
        };
        if cols.len() > 1 && (!tbl.children.is_empty() || !tbl.aggregates.is_empty()) {
            bail!(
                "{} has a composite primary key ({}) and embedded children or aggregates, \
                 so pg2osync cannot guess which column links them. Set `primary_key = \"<column>\"` \
                 in [sync.{section_key}] to name a unique parent key column",
                tbl.table,
                cols.join(", ")
            );
        }
        let [single] = cols.as_slice() else {
            continue;
        };
        if let Some(specs) = children.get_mut(&key) {
            for spec in specs {
                spec.parent_column = single.clone();
            }
        }
        if let Some(specs) = aggregates.get_mut(&key) {
            for spec in specs {
                spec.parent_column = single.clone();
            }
        }
        if let Some(map) = parent_pk_columns.as_deref_mut() {
            map.insert(key, single.clone());
        }
    }
    Ok(())
}

/// Primary-key columns for PostgreSQL `mode = "poll"`, preferring an explicit
/// `primary_key`, then catalog-discovered single or composite key columns.
pub(crate) fn poll_pk_columns_for(
    tbl: &crate::config::TableSync,
    key_columns: &HashMap<(String, String), Vec<String>>,
) -> Vec<String> {
    if tbl.append_only {
        return Vec::new();
    }
    if let Some(pk) = &tbl.primary_key {
        return vec![pk.clone()];
    }
    let (schema, table) = split_qualified(&tbl.table);
    key_columns
        .get(&(schema.to_string(), table.to_string()))
        .cloned()
        .unwrap_or_default()
}

fn poll_config(
    cfg: &AppConfig,
    source_url: &str,
    tls: pg2osync_source::tls::TlsSettings,
    initial_cursors: HashMap<String, (String, Vec<String>)>,
    key_columns: &HashMap<(String, String), Vec<String>>,
) -> Result<pg2osync_source::poll::PollSourceConfig> {
    Ok(pg2osync_source::poll::PollSourceConfig {
        url: source_url.to_string(),
        tables: cfg
            .sync
            .values()
            .map(|t| pg2osync_source::poll::PollTable {
                qualified: t.table.clone(),
                poll_column: t
                    .poll_column
                    .clone()
                    .unwrap_or_else(|| cfg.source.poll_column.clone()),
                pk_columns: poll_pk_columns_for(t, key_columns),
                soft_delete: t.soft_delete.clone(),
            })
            .collect(),
        interval_secs: cfg.source.poll_interval_secs,
        page_size: cfg.source.poll_page_size,
        overlap_secs: cfg.source.poll_overlap_secs,
        session: cfg.source.sql_session_options(),
        tls,
        initial_cursors,
    })
}

/// Ask the catalogue what to order each child collection by.
///
/// Without an order the embedded array is a set in arbitrary order, so the
/// initial load and a streamed re-fetch can hold the same children differently
/// and a re-snapshot changes a document for no reason. With `max_rows` it decides
/// *which* children are kept, so two runs would otherwise keep different ones.
pub async fn resolve_child_order(
    children: &mut HashMap<(String, String), Vec<pg2osync_source::children::ChildSpec>>,
    admin: &tokio_postgres::Client,
    publication: Option<&str>,
) -> Result<()> {
    for specs in children.values_mut() {
        for spec in specs.iter_mut() {
            pg2osync_source::children::resolve_order(spec, admin).await?;
            leave_out_generated(spec, admin, publication).await?;
            for grand in &mut spec.children {
                leave_out_generated(grand, admin, publication).await?;
            }
        }
    }
    Ok(())
}

/// A child read whole leaves out what the stream does not carry, as the row of
/// a section does.
async fn leave_out_generated(
    spec: &mut pg2osync_source::children::ChildSpec,
    admin: &tokio_postgres::Client,
    publication: Option<&str>,
) -> Result<()> {
    if spec.columns.is_none() {
        let left_out = pg2osync_source::catalog::left_out_columns(
            admin,
            &spec.schema,
            &spec.table,
            publication,
        )
        .await?;
        spec.exclude_columns.extend(left_out);
    }
    Ok(())
}

/// Refuses a configuration that names a column no document holds, and says
/// which columns are left out.
pub(crate) async fn check_generated_columns(
    cfg: &AppConfig,
    admin: &tokio_postgres::Client,
) -> Result<()> {
    let publication = cfg.source.carried_by();
    let left_out = async |qualified: &str| {
        let (schema, table) = split_qualified(qualified);
        pg2osync_source::catalog::left_out_columns(admin, schema, table, publication).await
    };
    let refuse = |qualified: &str, left_out: &[String], named: &[(&str, String)]| -> Result<()> {
        for (option, column) in named {
            if left_out.contains(column) {
                bail!(
                    "{qualified}: {option} names {column}, a generated column the replication \
                     stream does not carry. On PostgreSQL 18 make it a stored column and set \
                     publish_generated_columns = 'stored' on the publication; or do without it, \
                     with a transform of the column it is made from"
                );
            }
        }
        Ok(())
    };
    for (key, tbl) in &cfg.sync {
        let own = left_out(&tbl.table).await?;
        if !own.is_empty() {
            tracing::warn!(target: "pg2osync::source",
                "{}: the generated column(s) {} are in no document: the replication stream \
                 does not carry them", tbl.table, own.join(", "));
            let (schema, table) = split_qualified(&tbl.table);
            let keys = pg2osync_source::catalog::table_info(admin, schema, table)
                .await?
                .pk_columns;
            let mut named: Vec<(&str, String)> =
                keys.into_iter().map(|c| ("the primary key", c)).collect();
            let pk = pk_columns_for(tbl);
            for (option, spec) in [
                ("id", tbl.id.as_ref()),
                ("index", tbl.index.as_ref().filter(|_| tbl.is_templated())),
            ] {
                if let Some(spec) = spec {
                    let template = pg2osync_engine::mapping::IdTemplate::parse(spec, &pk)
                        .map_err(|e| anyhow::anyhow!("[sync.{key}] {option}: {e}"))?;
                    named.extend(
                        template
                            .columns()
                            .into_iter()
                            .map(|c| (option, c.to_string())),
                    );
                }
            }
            if let Some(spec) = &tbl.filter {
                let filter = pg2osync_core::filter::Filter::parse(spec)
                    .map_err(|e| anyhow::anyhow!("[sync.{key}] where: {e}"))?;
                named.extend(filter.columns().iter().map(|c| ("where", c.to_string())));
            }
            let single = [
                ("primary_key", tbl.primary_key.as_deref()),
                ("routing", tbl.routing.as_deref()),
                ("fan_out", tbl.fan_out.as_ref().map(|f| f.field.as_str())),
                (
                    "join",
                    tbl.join
                        .as_ref()
                        .and_then(|j| j.parent_column(tbl.fan_out.as_ref())),
                ),
            ];
            named.extend(
                single
                    .into_iter()
                    .filter_map(|(option, c)| c.map(|c| (option, c.to_string()))),
            );
            named.extend(tbl.transform.keys().map(|c| ("transform", c.clone())));
            named.extend(tbl.columns.iter().flatten().map(|c| ("columns", c.clone())));
            refuse(&tbl.table, &own, &named)?;
        }
        for child in &tbl.children {
            let second = child.children.iter().map(|grand| (grand, &child.table));
            for (child, _) in std::iter::once((child, &tbl.table)).chain(second) {
                let named: Vec<(&str, String)> = child
                    .columns
                    .iter()
                    .flatten()
                    .map(|c| ("a child's columns", c.clone()))
                    .collect();
                // of a many-to-many child the keys are the junction's
                let (holder, keys) = match &child.through {
                    Some(junction) => (junction.as_str(), child.through_key.as_ref()),
                    None => (child.table.as_str(), None),
                };
                let mut held: Vec<(&str, String)> =
                    vec![("a child's foreign_key", child.foreign_key.clone())];
                held.extend(keys.map(|c| ("a child's through_key", c.clone())));
                refuse(holder, &left_out(holder).await?, &held)?;
                let gone = left_out(&child.table).await?;
                refuse(&child.table, &gone, &named)?;
            }
        }
        for aggregate in &tbl.aggregates {
            let mut named = vec![("an aggregate's foreign_key", aggregate.foreign_key.clone())];
            if let Some(spec) = &aggregate.filter {
                let filter = pg2osync_core::filter::Filter::parse(spec)
                    .map_err(|e| anyhow::anyhow!("[sync.{key}] aggregate filter: {e}"))?;
                named.extend(
                    filter
                        .columns()
                        .iter()
                        .map(|c| ("an aggregate's filter", c.to_string())),
                );
            }
            refuse(&aggregate.table, &left_out(&aggregate.table).await?, &named)?;
        }
    }
    Ok(())
}

/// Ask MySQL's catalogue what to order each child collection by.
///
/// The same reasoning as the PostgreSQL counterpart: without an order the array
/// is a set, so the load and a re-fetch can embed it differently, and with
/// `max_rows` they would keep different rows.
pub async fn resolve_mysql_child_order(
    children: &mut HashMap<(String, String), Vec<pg2osync_core::children::ChildSpec>>,
    conn: &mut pg2osync_source_mysql::connection::MySqlConnection,
) -> Result<()> {
    for specs in children.values_mut() {
        for spec in specs.iter_mut() {
            pg2osync_source_mysql::children::resolve_order(spec, conn).await?;
        }
    }
    Ok(())
}

/// Discover MySQL/MariaDB primary keys for tables with embedded children or
/// aggregates (or omitted `primary_key`), apply single-column keys, and refuse
/// composite-PK parents without an explicit `primary_key`.
pub(crate) async fn resolve_mysql_parent_keys(
    cfg: &AppConfig,
    conn: &mut pg2osync_source_mysql::connection::MySqlConnection,
    children: &mut HashMap<(String, String), Vec<pg2osync_core::children::ChildSpec>>,
    aggregates: &mut HashMap<(String, String), Vec<pg2osync_core::aggregate::AggregateSpec>>,
) -> Result<()> {
    let mut key_columns = HashMap::new();
    for tbl in cfg.sync.values() {
        if tbl.append_only || tbl.primary_key.is_some() {
            continue;
        }
        if tbl.children.is_empty() && tbl.aggregates.is_empty() {
            continue;
        }
        let (schema, table) = split_qualified(&tbl.table);
        let live =
            pg2osync_source_mysql::catalog::table_schema(conn, schema, table, tbl.append_only)
                .await?;
        key_columns.insert((schema.to_string(), table.to_string()), live.pk_columns);
    }
    apply_catalog_parent_keys(cfg, &key_columns, children, aggregates, None)
}

pub fn child_specs_for(
    cfg: &AppConfig,
) -> Result<HashMap<(String, String), Vec<pg2osync_source::children::ChildSpec>>> {
    let mut map: HashMap<_, Vec<_>> = HashMap::new();
    for tbl in cfg.sync.values() {
        let (schema, table) = split_qualified(&tbl.table);
        for child in &tbl.children {
            let spec = child_spec(
                child,
                &tbl.primary_key.clone().unwrap_or_else(|| "id".into()),
            )?;
            map.entry((schema.to_string(), table.to_string()))
                .or_default()
                .push(spec);
        }
    }
    Ok(map)
}

/// One configured child as the sources read it, with its own second level.
///
/// A second level's `parent_column` is left empty here: it is the
/// intermediate's primary key, which only the catalogue knows, and resolving
/// the order is what fills it in.
fn child_spec(
    child: &crate::config::ChildJoin,
    parent_column: &str,
) -> Result<pg2osync_source::children::ChildSpec> {
    let mut spec = pg2osync_source::children::ChildSpec::new(
        &child.table,
        &child.field,
        &child.foreign_key,
        parent_column,
    )?;
    spec.max_rows = child.max_rows;
    spec.columns = child.columns.clone();
    spec.exclude_columns = child.exclude_columns.clone();
    spec.single = child.single;
    if let (Some(through), Some(through_key)) = (&child.through, &child.through_key) {
        spec.through = Some(pg2osync_source::children::Through::new(
            through,
            through_key,
        )?);
    }
    spec.children = child
        .children
        .iter()
        .map(|grand| child_spec(grand, ""))
        .collect::<Result<_>>()?;
    Ok(spec)
}

/// Every table a section's children are read from, at either level, with the
/// junctions among them.
///
/// Each one has to join the publication or the streamed set, be granted to the
/// source user and be watched: a row of any of them changes a document.
pub fn embedded_tables(tbl: &crate::config::TableSync) -> Vec<&String> {
    tbl.children
        .iter()
        .flat_map(|child| {
            [Some(&child.table), child.through.as_ref()]
                .into_iter()
                .flatten()
                .chain(child.children.iter().map(|grand| &grand.table))
        })
        .collect()
}

/// Sections with a second level whose collections together can put more
/// nested objects on one document than a `nested` mapping accepts.
///
/// Said once at startup rather than per document, because it is a property of
/// the configuration: one changed second-level row rewrites the whole root
/// document, so a chain this wide is a write amplification as much as a
/// mapping limit. The limit counts the whole document, so every collection of
/// the section is added up, flat siblings included. A section without a
/// second level is left to the per-document warning it already has.
pub fn nested_amplification(cfg: &AppConfig) -> Vec<String> {
    use pg2osync_core::children::UNBOUNDED_ARRAY_WARNING;
    let mut notes = Vec::new();
    let mut keys: Vec<&String> = cfg.sync.keys().collect();
    keys.sort();
    for key in keys {
        let tbl = &cfg.sync[key];
        if tbl.children.iter().all(|c| c.children.is_empty()) {
            continue;
        }
        let bound = tbl
            .children
            .iter()
            .filter_map(|c| child_spec(c, "").ok())
            .try_fold(0u64, |acc, spec| {
                Some(acc.saturating_add(pg2osync_core::children::nested_object_bound(&spec)?))
            });
        let reach = match bound {
            Some(n) if n <= UNBOUNDED_ARRAY_WARNING as u64 => continue,
            Some(n) => format!("up to {n}"),
            None => "an unbounded number of".to_string(),
        };
        let fields: Vec<&str> = tbl.children.iter().map(|c| c.field.as_str()).collect();
        notes.push(format!(
            "[sync.{key}.children] {} and the levels below can embed {reach} nested objects \
             in one document of {}; a target mapping them `nested` refuses more than \
             {UNBOUNDED_ARRAY_WARNING}, and every changed row below it rewrites the whole \
             document. Set max_rows on each level, or index a large or busy subtree on its \
             own with join",
            fields.join(", "),
            tbl.table
        ));
    }
    notes
}

/// Every configured aggregate, keyed by the parent whose document carries it.
///
/// The `where` predicate is parsed here rather than in the reader: `validate`
/// already refused a bad one, but `run` does not go through `validate`, so the
/// error is mapped rather than assumed away.
pub fn aggregate_specs_for(
    cfg: &AppConfig,
) -> Result<HashMap<(String, String), Vec<pg2osync_core::aggregate::AggregateSpec>>> {
    let mut map: HashMap<_, Vec<_>> = HashMap::new();
    for (key, tbl) in &cfg.sync {
        let (schema, table) = split_qualified(&tbl.table);
        for agg in &tbl.aggregates {
            let mut spec = pg2osync_core::aggregate::AggregateSpec::new(
                &agg.table,
                &agg.field,
                &agg.foreign_key,
                &tbl.primary_key.clone().unwrap_or_else(|| "id".into()),
            )?;
            if let Some(predicate) = &agg.filter {
                spec.filter = Some(pg2osync_core::filter::Filter::parse(predicate).map_err(
                    |e| {
                        anyhow::anyhow!(
                            "[sync.{key}.aggregates({})] where {predicate:?}: {e}",
                            agg.table
                        )
                    },
                )?);
            }
            map.entry((schema.to_string(), table.to_string()))
                .or_default()
                .push(spec);
        }
    }
    Ok(map)
}

/// Every table whose rows the configuration reads: synced, child, junction and
/// aggregated tables, as `(schema, table)`.
///
/// Children, junctions and aggregated tables must join the publication as the
/// synced ones do, or their changes never reach us: a junction carries half of
/// what a many-to-many collection is made of.
fn watched_tables(cfg: &AppConfig) -> Vec<(String, String)> {
    let mut tables: Vec<String> = cfg.sync.values().map(|t| t.table.clone()).collect();
    let embedded = cfg.sync.values().flat_map(embedded_tables).cloned();
    for table in embedded.chain(aggregated_tables(cfg)) {
        if !tables.contains(&table) {
            tables.push(table);
        }
    }
    tables
        .iter()
        .map(|t| {
            let (schema, table) = split_qualified(t);
            (schema.to_string(), table.to_string())
        })
        .collect()
}

/// Say at startup which tables polling sees only a part of.
///
/// Not refused: a poll reads nothing but `SELECT` results, so a policy narrows
/// what is synced the way a view would, and somebody may mean it to.
async fn warn_on_row_security(
    admin: &tokio_postgres::Client,
    tables: &[(String, String)],
) -> Result<()> {
    let (role, filtered) =
        pg2osync_source::catalog::tables_filtered_by_row_security(admin, tables).await?;
    for (schema, table) in filtered {
        tracing::warn!(target: "pg2osync::run",
            "row level security filters {schema}.{table} for role {role:?}: polling syncs only \
             the rows this role may see");
    }
    Ok(())
}

/// Every table read as somebody's aggregate.
///
/// Watched the way a child table is: its rows are not documents, they name a
/// parent whose number has to be counted again.
fn aggregated_tables(cfg: &AppConfig) -> Vec<String> {
    cfg.sync
        .values()
        .flat_map(|tbl| tbl.aggregates.iter().map(|agg| agg.table.clone()))
        .collect()
}

// ------------------------------------------------------------------------ MySQL

#[allow(clippy::too_many_arguments)]
async fn run_mysql(
    cfg: AppConfig,
    source_url: String,
    sink: Arc<dyn Sink>,
    index_specs: Vec<IndexSpec>,
    rt: SourceRuntime,
    deferred_lease: Option<crate::lease::DeferredLease>,
) -> Result<()> {
    use pg2osync_source_mysql::runner::MySqlSource;

    let SourceRuntime {
        metrics,
        shutdown: shutdown_rx,
        durable,
        mode,
        reload,
        ..
    } = rt.clone();

    // Every attempt opens the connection it needs, because a server that was
    // not up yet left nothing behind for a second attempt to reuse.
    let policy = setup_policy(&cfg, mode);
    let sink_for_preflight = sink.clone();
    let ready = preflight_then_lease_then_prepare(
        policy,
        &metrics,
        &shutdown_rx,
        sink,
        deferred_lease,
        || async {
            let mut src_cfg = mysql_config_for(&cfg, &source_url, None)?;
            let tables = src_cfg.tables.clone();
            let source = MySqlSource::new(src_cfg.clone());
            let mut admin = source.admin_connection().await?;
            // MySQL bootstrap only reads server variables and table schemas.
            source.bootstrap(&mut admin).await?;
            resolve_mysql_parent_keys(
                &cfg,
                &mut admin,
                &mut src_cfg.children,
                &mut src_cfg.aggregates,
            )
            .await?;
            check_target_reachable(sink_for_preflight.as_ref()).await?;
            Ok(tables)
        },
        |_, sink, _| {
            let index_specs = index_specs.clone();
            async move {
                sink.ensure_ready(&index_specs).await?;
                Ok(())
            }
        },
    )
    .await?;
    let Some((tables, sink, holder)) = ready else {
        metrics.set_state(SourceState::Stopped);
        return Ok(());
    };
    let lease_handle = holder.as_ref().map(crate::lease::Holder::handle);

    if mode == Mode::Bootstrap {
        if let Some(holder) = holder {
            holder.release().await;
        }
        println!("✓ MySQL prerequisites met and target indices are ready");
        return Ok(());
    }

    // The endpoints speak binlog coordinates, so the prefix they render with is
    // part of being set up rather than of streaming — and it is one more round
    // trip a server that is not up yet cannot answer. Bootstrap never gets
    // here: it opens no endpoints, so it needs neither the prefix nor the grant
    // that reads one.
    let Some(api_prefix) = setup_with_retry(policy, &metrics, &shutdown_rx, || {
        mysql_binlog_prefix(&cfg, &source_url)
    })
    .await?
    else {
        metrics.set_state(SourceState::Stopped);
        return Ok(());
    };

    let stream_id = cfg.stream_id();
    let live = Live::new(&cfg, (*tables.snapshot()).clone())?;
    // Reloads are watched from here rather than from `main`, because this is
    // where the settings channel and the sink they reach into exist, and only
    // a pipeline that is actually running has anything to reload.
    let (settings_tx, settings_rx) = cfg.engine.settings_channel();
    if cfg.verify.enabled {
        tracing::warn!(target: "pg2osync::verify",
            "[verify] is PostgreSQL only; nothing is compared for this source");
    }
    let (ack_tx, ack_rx) = watch::channel(None);
    // The generation the pipeline is versioning in, shared with a table added
    // by a reload, which loads outside the retry loop: its rows need versions
    // from the generation the stream is in, not from the one it started in.
    let version_base = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let manifest_lock = pg2osync_source_mysql::load::ManifestMutex::default();
    crate::reload::spawn(
        reload,
        cfg.clone(),
        crate::reload::Handles {
            settings: settings_tx,
            sink: sink.clone(),
            metrics: metrics.clone(),
            sections: mysql_sections(MySqlSections {
                live: live.clone(),
                source_url: source_url.clone(),
                sink: sink.clone(),
                stream_id: stream_id.clone(),
                version_base: version_base.clone(),
                manifest_lock: manifest_lock.clone(),
            }),
        },
    );
    {
        let (render, parse) = mysql_api_codec(api_prefix.clone());
        let current_position: Option<pg2osync_engine::api::CurrentPosition> = if cfg.api.enabled {
            let cfg = cfg.clone();
            let url = source_url.clone();
            Some(Arc::new(move || {
                let cfg = cfg.clone();
                let url = url.clone();
                Box::pin(async move { read_current_binlog_position(&cfg, &url).await })
            }))
        } else {
            None
        };
        publish_endpoints(
            &cfg,
            &rt,
            pg2osync_engine::api::SourceEndpoints {
                acked: ack_rx,
                loading: live.loading.subscribe(),
                parse_position: parse,
                render_position: render,
                sink: sink.clone(),
                // MySQL has nothing to write that the binlog would carry
                // without touching a synced table
                nudge: None,
                current_position,
                indices: live.indices.subscribe(),
            },
        );
    }

    // shared with every attempt rather than borrowed by it
    let source_url: Arc<str> = Arc::from(source_url);

    let stream_result = stream_with_reconnect(
        cfg.source.reconnect_policy(),
        metrics.clone(),
        &shutdown_rx,
        lease_handle.clone(),
        |streaming_since| {
            // Read per attempt, not captured once: a reload that added a
            // section has to reach the attempt after the next reconnect as
            // well as the one that is running.
            let attempt_sink = match &lease_handle {
                Some(handle) => handle.wrap_attempt(sink.clone()),
                None => sink.clone(),
            };
            Box::pin(attempt_mysql(
                live.clone(),
                source_url.clone(),
                AttemptWiring {
                    sink: attempt_sink,
                    metrics: metrics.clone(),
                    ack_tx: ack_tx.clone(),
                    stream_id: stream_id.clone(),
                    durable: durable.clone(),
                    shutdown_rx: shutdown_rx.clone(),
                    version_base: version_base.clone(),
                    manifest_lock: manifest_lock.clone(),
                    settings: settings_rx.clone(),
                    streaming_since,
                },
            ))
        },
    )
    .await;
    if let Some(holder) = holder {
        holder.release().await;
    }
    stream_result
}

/// One MySQL streaming attempt.
///
/// Each attempt opens its own administrative connection: whatever broke the
/// binlog stream — a restart, a failover, a killed thread — usually took that
/// connection with it.
/// What one attempt needs beyond the configuration.
struct AttemptWiring {
    sink: Arc<dyn Sink>,
    metrics: SharedMetrics,
    ack_tx: watch::Sender<Option<Position>>,
    stream_id: StreamId,
    durable: DurablePosition,
    shutdown_rx: watch::Receiver<bool>,
    /// Where a reload's load learns which generation the pipeline is in.
    version_base: Arc<std::sync::atomic::AtomicU64>,
    /// Single owner lock for all in-process updates to the MySQL load manifest.
    manifest_lock: pg2osync_source_mysql::load::ManifestMutex,
    /// The `[engine]` settings each batch re-reads, so a reload reaches one
    /// without the attempt being rebuilt.
    settings: watch::Receiver<pg2osync_engine::EngineSettings>,
    streaming_since: StreamingSince,
}

/// Where MySQL document versions are numbered from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VersionBase {
    /// The coordinate space the checkpoint was written in still holds.
    Kept(u64),
    /// The source is behind the checkpoint, so this is a different binlog
    /// history and versions restart above everything already written.
    NewGeneration(u64),
}

/// How far above a checkpoint a new generation of versions opens.
///
/// The margin has to clear the highest version already written but not yet
/// acknowledged, which one unacknowledged transaction bounds to a few file
/// rotations. A thousand rotations of headroom is far past that, and still
/// leaves millions of generations in a u64.
pub(crate) const GENERATION_MARGIN: u64 = 1 << 40;

/// Decide the version base from the checkpoint and the source's coordinate.
///
/// The version is `base + coordinate`, and a version at the target only ever
/// goes up. A failover onto a server whose numbering is lower would therefore
/// have every write refused, leaving the index quietly stale — so when the
/// coordinate the source is at now versions below the checkpoint's own version, a
/// new generation opens above that version instead.
fn version_base_for(base: u64, stored_version: u64, current_coordinate: u64) -> VersionBase {
    if base.saturating_add(current_coordinate) >= stored_version {
        return VersionBase::Kept(base);
    }
    VersionBase::NewGeneration(stored_version.saturating_add(GENERATION_MARGIN))
}

/// The version base a pipeline with no current checkpoint starts in, given the
/// position text a 1.x checkpoint left and the source's coordinate now.
///
/// The 1.x position is never resumed from, but the versions it wrote are in
/// the target: starting at base 0 under a 1.x pipeline that had failed over
/// would have every write refused as older than what is indexed. Either answer
/// of `version_base_for` is the base, because nothing is resumed that would
/// need a GTID to land on.
fn carried_over_base(legacy: Option<&str>, head: u64) -> u64 {
    let Some(old) = legacy.and_then(pg2osync_source_mysql::catalog::parse_stored_position) else {
        return 0;
    };
    match version_base_for(old.base, old.version(), head) {
        VersionBase::Kept(base) | VersionBase::NewGeneration(base) => base,
    }
}

/// Read the 1.x checkpoint `stream` may have left and settle the base it
/// carries over onto the source's current coordinate; `None` when there is
/// none.
///
/// A read that fails is an error rather than a 0: a 0 under a 1.x generation
/// is the silent staleness this exists to prevent.
async fn mysql_base_from_1x(
    sink: &dyn Sink,
    stream: &StreamId,
    admin: &mut pg2osync_source_mysql::connection::MySqlConnection,
) -> Result<Option<u64>> {
    use pg2osync_source_mysql::catalog as mysql_catalog;
    let Some(legacy) = sink
        .read_legacy_position_text(stream)
        .await
        .context("reading the checkpoint 1.x left, for its version generation")?
    else {
        return Ok(None);
    };
    let (file, pos) = mysql_catalog::master_position(admin).await?;
    let base = carried_over_base(Some(&legacy), mysql_catalog::pack_coordinate(&file, pos));
    if base > 0 {
        tracing::info!(target: "pg2osync::run",
            "a 1.x checkpoint is not resumed from, but its versions are in the target: \
             versioning documents from generation {base} so none goes backwards");
    }
    Ok(Some(base))
}

/// What to tell the operator when a MySQL stream starts over from a 1.x
/// checkpoint; `None` when there was no 1.x checkpoint to start over from.
///
/// The load that follows only upserts and the stream starts at the server's
/// coordinate now, so a delete, TRUNCATE or index move made while 1.x was
/// stopped is in neither. MySQL keeps no slot that would replay that gap and
/// `reconcile` does not read MySQL, so a rebuild is the repair, and it waits
/// for this run's checkpoint because that is where the generation is settled.
///
/// Only remedies that still work once this run has started are named. Fresh
/// index names alone no longer are one: this run writes its checkpoint before
/// the first chunk, under an id that names the stream and not the indices, so
/// a restart onto new names would resume from it and the load cursor and leave
/// them missing rows. A new `server_id` is a new stream with neither.
fn mysql_upgrade_gap_warning(found_1x: bool, cfg: &AppConfig) -> Option<String> {
    if !found_1x {
        return None;
    }
    let (mut rebuilds, mut refused) = (Vec::new(), Vec::new());
    for (key, tbl) in &cfg.sync {
        match crate::reindex::rebuild_command(cfg, key, tbl) {
            Ok(command) => rebuilds.push(command),
            Err(_) => refused.push(tbl.table.as_str()),
        }
    }
    let mut warning = String::from(
        "this stream was last checkpointed by 1.x, and that checkpoint is not resumed from: \
         the initial load below rewrites every row the source has now, but a row deleted, \
         truncated or moved to another index since 1.x last checkpointed is not in this load \
         and stays in the index, unless [sync] names indices 1.x never wrote to.",
    );
    if !rebuilds.is_empty() {
        warning.push_str(&format!(
            " Once this run has written its checkpoint, stop it and rebuild with \
             {}, following the steps each prints; readers have to query the name given as \
             --alias, which is what moves onto the rebuilt index.",
            rebuilds.join("; ")
        ));
    }
    let rest = if refused.is_empty() {
        "Where readers cannot move to an alias".to_string()
    } else {
        format!(
            "reindex does not rebuild {} (run it to see why); for those, or where readers \
             cannot move to an alias",
            refused.join(", ")
        )
    };
    warning.push_str(&format!(
        " {rest}, stop the pipeline, give [source] a server_id nothing else uses and point \
         [sync] at fresh index names, then start it: a new server_id is a new stream with no \
         checkpoint, so every table loads into the new names, and readers move to them once \
         the load is done. New index names alone are not enough, because this run's \
         checkpoint would be resumed from."
    ));
    Some(warning)
}

/// The checkpoint a first run writes before its first chunk, in the
/// generation it versions in.
fn first_mysql_checkpoint(
    stream: &StreamId,
    file: &str,
    pos: u32,
    base: u64,
    gtid_baseline: Option<&str>,
) -> Checkpoint {
    use pg2osync_source_mysql::catalog as mysql_catalog;
    Checkpoint {
        stream: stream.clone(),
        ordering: mysql_catalog::position(file, pos),
        position: mysql_catalog::position_text_full(
            &mysql_catalog::split_binlog_file(file)
                .map(|(prefix, _)| prefix)
                .unwrap_or_else(|| "binlog".to_string()),
            mysql_catalog::pack_coordinate(file, pos),
            base,
            gtid_baseline,
        ),
        generation: None,
    }
}

/// Forget what this process acknowledged and made durable under the previous
/// generation.
///
/// Positions carry no generation, and the new server's coordinates are usually
/// below the old one's: kept, the old acknowledgement would outrank them and
/// `/synced` would call a write synced before it is indexed. Only for a new
/// generation, because a reconnect within one has to keep answering for what
/// was already acknowledged.
fn forget_previous_generation(ack_tx: &watch::Sender<Option<Position>>, durable: &DurablePosition) {
    ack_tx.send_replace(None);
    durable.clear();
}

/// Clear `ack` and `durable` whenever PostgreSQL raises its generation or
/// reconnects to a server behind the previous durable LSN, so WAL feedback
/// never acknowledges positions that were not written on the new timeline.
fn reset_durable_if_new_generation(
    prev_gen: u64,
    next_gen: u64,
    current_wal_lsn: Option<Lsn>,
    ack_tx: &watch::Sender<Option<Position>>,
    durable: &DurablePosition,
) {
    let wal_below_durable = durable
        .get()
        .and_then(|p| Lsn::from_position(&p))
        .is_some_and(|d| current_wal_lsn.is_some_and(|curr| curr < d));
    if next_gen > prev_gen || wal_below_durable {
        forget_previous_generation(ack_tx, durable);
    }
}

/// Set the feedback to PostgreSQL up for an attempt, which the server sends
/// everything after the slot's position again.
///
/// The slot lags the checkpoint, so that includes transactions already written
/// once. Written again, one is half applied for a while: a row it inserts and
/// deletes exists between the two. Confirming past it then would mean it is not
/// sent again should the second half fail, so nothing is confirmed until this
/// attempt has persisted a position of its own.
pub(crate) fn begin_replay(
    prev_gen: u64,
    next_gen: u64,
    current_wal_lsn: Option<Lsn>,
    ack_tx: &watch::Sender<Option<Position>>,
    durable: &DurablePosition,
) {
    reset_durable_if_new_generation(prev_gen, next_gen, current_wal_lsn, ack_tx, durable);
    durable.clear();
}

/// Settle the version base for resuming `stored` onto the source's current
/// coordinate, refusing a new history the target could never accept.
///
/// The previous generation's acknowledgement is dropped here and only once the
/// resume is certain: a refused attempt opens nothing, and the next attempt may
/// find the old server back behind the address.
fn resume_generation(
    stored: &pg2osync_source_mysql::catalog::StoredPosition,
    (current_file, current_pos): (&str, u32),
    gtids_usable: bool,
    ack_tx: &watch::Sender<Option<Position>>,
    durable: &DurablePosition,
) -> Result<u64> {
    let (file, pos) = (&stored.file, stored.pos);
    let opened = match version_base_for(
        stored.base,
        stored.version(),
        pg2osync_source_mysql::catalog::pack_coordinate(current_file, current_pos),
    ) {
        VersionBase::Kept(base) => return Ok(base),
        VersionBase::NewGeneration(opened) => opened,
    };
    let Some(position) = &stored.gtid else {
        bail!(
            "the source is at {current_file}@{current_pos}, behind the checkpointed \
             {file}@{pos}, and the checkpoint carries no GTID position to resume from. \
             Either this server's binlog history restarted or it is not the server the \
             checkpoint came from; the target's document versions come from the old \
             numbering and would reject everything written under the new one, so \
             pg2osync will not continue. Turn on GTIDs before the next failover, or \
             point [sync] at a fresh index name to load again from here"
        );
    };
    if !gtids_usable {
        bail!(
            "the source is at {current_file}@{current_pos}, behind the checkpointed \
             {file}@{pos}, and this server cannot resume from the checkpoint's GTID \
             position because GTIDs are off on it. Enable them, or point [sync] at a \
             fresh index name to load again from here"
        );
    }
    forget_previous_generation(ack_tx, durable);
    tracing::warn!(target: "pg2osync::run",
        "the source is behind the checkpoint, so this is a different binlog history: \
         resuming from gtid {} and versioning documents from a new generation at {opened}",
        position.to_text());
    Ok(opened)
}

async fn prepare_fresh_mysql_load(
    sink: &dyn Sink,
    stream_id: &StreamId,
    tables: &[String],
    anchor: Option<String>,
    sweep_border_if_manifest: Option<u64>,
    manifest_lock: &pg2osync_source_mysql::load::ManifestMutex,
) -> Result<bool> {
    let _guard = manifest_lock.lock().await;
    // Clearing stale legacy progress must succeed before persisting the new
    // binlog coordinate; otherwise an old cursor would pair with a newer
    // coordinate and silently lose changes written between the two.
    for table in tables {
        let key = pg2osync_core::load::load_progress_key(stream_id, table);
        sink.clear_state(&key)
            .await
            .with_context(|| format!("could not discard stale load progress {key}"))?;
    }
    // If a manifest already existed, the checkpoint was lost on a known
    // pipeline: sweep stale documents deleted while the checkpoint was gone.
    // Without a manifest (fresh install or 2.0.1 upgrade), keep sweep_border empty.
    let had_manifest = sink
        .read_state(&pg2osync_core::load::load_manifest_key(stream_id))
        .await?
        .as_ref()
        .and_then(pg2osync_core::load::LoadManifest::from_doc)
        .is_some();
    let sweep_border = if had_manifest {
        sweep_border_if_manifest
    } else {
        None
    };
    // Pick a generation strictly above every generation recorded in any prior
    // manifest or surviving `-g<N>` progress key so a lost checkpoint never
    // reuses a stale cursor.
    let start_gen = pg2osync_core::load::next_fresh_generation(sink, stream_id).await?;
    write_mysql_load_manifest(sink, stream_id, tables, start_gen, sweep_border, anchor).await?;
    Ok(had_manifest)
}

async fn write_mysql_load_manifest(
    sink: &dyn Sink,
    stream_id: &StreamId,
    tables: &[String],
    start_gen: u64,
    sweep_border: Option<u64>,
    anchor: Option<String>,
) -> Result<()> {
    let mut planned = tables.to_vec();
    planned.sort();
    planned.dedup();
    let manifest = pg2osync_core::load::LoadManifest::new_for_tables_from(
        &planned,
        start_gen,
        sweep_border,
        anchor,
    );
    sink.write_state(
        &pg2osync_core::load::load_manifest_key(stream_id),
        &manifest.to_doc(),
    )
    .await?;
    Ok(())
}

/// Reconcile the durable MySQL `LoadManifest` with the current configuration
/// before streaming starts or a hot reload changes the table list.
///
/// Returns `(pending_tables, from_v201_without_manifest, keep_target_searchable)`.
async fn reconcile_mysql_load_manifest(
    sink: &dyn Sink,
    stream_id: &StreamId,
    configured: &[String],
    current_border: Option<u64>,
    anchor_for_new: Option<String>,
    manifest_lock: &pg2osync_source_mysql::load::ManifestMutex,
) -> Result<(Vec<String>, bool, bool)> {
    let _guard = manifest_lock.lock().await;
    let key = pg2osync_core::load::load_manifest_key(stream_id);
    let existing = sink
        .read_state(&key)
        .await?
        .as_ref()
        .and_then(pg2osync_core::load::LoadManifest::from_doc);
    match existing {
        None => {
            let mut planned = configured.to_vec();
            planned.sort();
            planned.dedup();
            let start_gen = pg2osync_core::load::next_fresh_generation(sink, stream_id).await?;
            // Upgrading from 2.0.1 runs versioned writes only with no sweep.
            let manifest = pg2osync_core::load::LoadManifest::new_for_tables_from(
                &planned,
                start_gen,
                None,
                anchor_for_new,
            );
            sink.write_state(&key, &manifest.to_doc()).await?;
            Ok((planned, true, true))
        }
        Some(prev) => {
            let was_finished = prev.finished;
            let (next, pending, changed) =
                prev.reconcile_with_anchor(configured, current_border, anchor_for_new);
            if changed {
                sink.write_state(&key, &next.to_doc()).await?;
            }
            let keep_searchable =
                was_finished || next.table_states.values().any(|s| s.sweep_border.is_some());
            Ok((pending, false, keep_searchable))
        }
    }
}

fn exclusive_mysql_sweep_indices(cfg: &AppConfig) -> HashMap<String, String> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut mapped: Vec<(String, String)> = Vec::new();
    for (key, tbl) in &cfg.sync {
        let idx = tbl.index_name(key);
        if idx.contains('*') || idx.contains('{') {
            continue;
        }
        *counts.entry(idx.clone()).or_insert(0) += 1;
        mapped.push((tbl.table.clone(), idx));
    }
    mapped
        .into_iter()
        .filter(|(_, idx)| counts.get(idx).copied().unwrap_or(0) == 1)
        .collect()
}

async fn mysql_initial_load_plan(
    sink: &dyn Sink,
    stream_id: &StreamId,
    tables: &[String],
    has_checkpoint: bool,
) -> Result<pg2osync_core::load::LoadPlan> {
    Ok(pg2osync_core::load::plan_load(sink, stream_id, tables, has_checkpoint).await?)
}

async fn attempt_mysql(
    live: Arc<Live>,
    source_url: Arc<str>,
    wiring: AttemptWiring,
) -> Result<AttemptEnd> {
    // owned for the same reason as the PostgreSQL attempt: the pipeline is
    // spawned, so nothing it holds may borrow the caller
    let cfg = live.config();
    let cfg = &*cfg;
    let source_url = &*source_url;
    use pg2osync_source_mysql::catalog as mysql_catalog;
    use pg2osync_source_mysql::runner::MySqlSource;

    let AttemptWiring {
        sink,
        metrics,
        ack_tx,
        stream_id,
        durable,
        shutdown_rx,
        version_base,
        manifest_lock,
        settings,
        streaming_since,
    } = wiring;
    let source = MySqlSource::new(mysql_config_for(
        cfg,
        source_url,
        Some(live.tables.clone()),
    )?);
    let mut admin = source.admin_connection().await?;

    let stored = usable_checkpoint(sink.read_checkpoint(&stream_id).await?, &stream_id);
    let stored_position = stored
        .as_ref()
        .and_then(|c| mysql_catalog::parse_stored_position(&c.position));
    let resume = stored_position.as_ref().map(|p| (p.file.clone(), p.pos));
    // A checkpoint says where streaming got to; a load records its own progress.
    // Trusting the checkpoint alone is what silently skips an unfinished load.
    // Collected rather than mapped inline: a closure borrowing the config
    // across this await leaves the whole attempt future un-provably Send, and
    // the attempt is what the supervisor spawns.
    let synced_tables: Vec<String> = cfg.sync.values().map(|t| t.table.clone()).collect();
    let load_plan =
        mysql_initial_load_plan(sink.as_ref(), &stream_id, &synced_tables, resume.is_some())
            .await?;
    let load_pending = !matches!(load_plan, pg2osync_core::load::LoadPlan::Complete);
    // The coordinate is a document version as well as a checkpoint, and
    // a version at the target only ever goes up. So a history that restarted —
    // RESET BINARY LOGS AND GTIDS, or a different server behind the same
    // address — would have every write from the new, lower numbering silently
    // rejected as a version conflict, leaving the index quietly stale. Reloading
    // would not fix it either: the old versions are in the target, not here.
    // How many generations of coordinate space this pipeline has lived through.
    // The version is `base + coordinate`, so a failover onto a server whose
    // numbering is lower does not push versions backwards — which would have
    // the target refuse every write and leave the index quietly stale.
    let gtid_support = mysql_catalog::gtid_support(&mut admin).await?;
    let mut gtid_resume = stored_position.as_ref().and_then(|p| p.gtid.clone());
    // What the server had before this stream began, for a first run that has no
    // checkpoint to resume from but still has to leave one that can be resumed.
    let mut gtid_baseline: Option<pg2osync_source_mysql::gtid::GtidPosition> = None;
    let base = if let Some(stored) = &stored_position {
        let (current_file, current_pos) = mysql_catalog::master_position(&mut admin).await?;
        resume_generation(
            stored,
            (&current_file, current_pos),
            gtid_support.usable,
            &ack_tx,
            &durable,
        )?
    } else {
        // Settled before the first checkpoint replaces the 1.x one, which is
        // the last place the generation 1.x reached is written down.
        let carried = mysql_base_from_1x(sink.as_ref(), &stream_id, &mut admin).await?;
        if let Some(warning) = mysql_upgrade_gap_warning(carried.is_some(), cfg) {
            tracing::warn!(target: "pg2osync::run", "{warning}");
        }
        carried.unwrap_or(0)
    };
    version_base.store(base, std::sync::atomic::Ordering::Relaxed);
    if gtid_resume.is_some() && !gtid_support.usable {
        tracing::warn!(target: "pg2osync::run",
            "the checkpoint holds a GTID position but this server has GTIDs off, so the \
             binlog coordinate is what resumes and only this server can honour it");
        gtid_resume = None;
    }
    // The coordinate is read *before* the first chunk, so streaming from it
    // replays anything a chunk missed or read stale onto an idempotent write.
    // That, not a snapshot, is what makes chunked reads correct.
    let load_anchor: Option<String>;
    let (start_file, start_pos) = match &resume {
        Some((file, pos)) => {
            let anchor = Some(format!("{file}@{pos}"));
            let has_manifest = sink
                .read_state(&pg2osync_core::load::load_manifest_key(&stream_id))
                .await?
                .is_some();
            let missing_in_manifest = matches!(
                load_plan,
                pg2osync_core::load::LoadPlan::Full { .. }
                    | pg2osync_core::load::LoadPlan::Tables { .. }
            );
            // Upgrading from 2.0.1 (no manifest) uses versioned writes only with
            // no sweep. Only tables added/returned after a manifest exists get
            // a sweep border.
            let sweep_border = if has_manifest && missing_in_manifest {
                let (cur_file, cur_pos) = mysql_catalog::master_position(&mut admin).await?;
                Some(mysql_catalog::version(base, &cur_file, cur_pos))
            } else {
                None
            };
            let (pending, from_v201, _keep_searchable) = reconcile_mysql_load_manifest(
                sink.as_ref(),
                &stream_id,
                &synced_tables,
                sweep_border,
                anchor.clone(),
                &manifest_lock,
            )
            .await?;
            let _ = _keep_searchable;
            load_anchor = anchor;
            if from_v201 {
                tracing::warn!(target: "pg2osync::run",
                    "upgrading from a 2.0.1 checkpoint with no load manifest; cannot prove \
                     the initial load completed, so reloading table(s) [{}] once \
                     (versioned writes only, older rows will not overwrite newer streamed writes, \
                     the target stays searchable, and no existing documents are deleted)",
                    pending.join(", "));
            }
            tracing::info!(target: "pg2osync::run",
            "resuming binlog from {file}@{pos}{}", if !pending.is_empty() {
                ", with an initial load still to finish"
            } else {
                ""
            });
            (file.clone(), *pos)
        }
        None => {
            tracing::info!(target: "pg2osync::run", "no usable checkpoint; initial load");
            // Progress from an earlier load is unusable without a checkpoint to
            // go with it. The load would carry on from its cursor while the
            // stream could only start from here, and every change made in
            // between to a key the cursor has already passed would be lost.
            // Cleared whether or not a table reads as unfinished: a load stopped
            // between two tables leaves the first marked finished and nothing
            // for the next, and a finished table would be skipped while the
            // stream starts past every change made to it since — which is what
            // an upgrade from 1.x, whose checkpoint is refused, runs into.
            if load_pending {
                tracing::warn!(target: "pg2osync::run",
                    "an unfinished load has no checkpoint to resume its stream from, \
                     so it starts over rather than leaving a gap behind its cursor");
            }
            // Read before the coordinate on purpose: it is the GTID form of
            // "everything that predates this stream", and taking it first can
            // only leave a transaction out, which costs a replay rather than a
            // gap. Without it a later GTID resume would ask for everything the
            // server ever wrote.
            gtid_baseline = mysql_catalog::gtid_baseline(&mut admin, gtid_support).await;
            let (file, pos) = mysql_catalog::master_position(&mut admin).await?;
            let anchor = Some(format!("{file}@{pos}"));
            let sweep_border_if_manifest = Some(mysql_catalog::version(base, &file, pos));
            // Clearing stale per-table progress and writing the unfinished load
            // manifest (with a generation above all prior manifest and progress
            // keys and anchored to this position) must succeed before persisting
            // the new binlog coordinate; otherwise an old cursor would pair with
            // a newer coordinate and silently lose changes written between the two.
            let had_manifest = prepare_fresh_mysql_load(
                sink.as_ref(),
                &stream_id,
                &synced_tables,
                anchor.clone(),
                sweep_border_if_manifest,
                &manifest_lock,
            )
            .await?;
            let _ = had_manifest;
            load_anchor = anchor;
            // PostgreSQL keeps this coordinate in the slot, which survives
            // whether or not a checkpoint was ever written. MySQL has nowhere
            // else to put it, so it is persisted here, before the first chunk:
            // the load's replay argument rests on the stream resuming from a
            // position that predates every chunk, and this is what remembers it.
            sink.write_checkpoint(&first_mysql_checkpoint(
                &stream_id,
                &file,
                pos,
                base,
                gtid_baseline.as_ref().map(|p| p.to_text()).as_deref(),
            ))
            .await?;
            (file, pos)
        }
    };
    // What has been consumed, so a checkpoint can say where to resume on a
    // server that never held this one's binlog files. Only kept when the server
    // can actually answer for it: a position built from an incomplete stream
    // would resume in the wrong place, which is worse than not having one.
    let tracker = gtid_support.usable.then(|| {
        Arc::new(std::sync::Mutex::new(
            pg2osync_source_mysql::gtid::GtidTracker::new(
                gtid_support.mariadb,
                gtid_resume.clone().or_else(|| gtid_baseline.clone()),
            ),
        ))
    });
    let prefix_file = if gtid_resume.is_some() {
        mysql_catalog::master_position(&mut admin)
            .await
            .map(|(file, _)| file)
            .unwrap_or_else(|_| start_file.clone())
    } else {
        start_file.clone()
    };
    let (prefix, _) =
        mysql_catalog::split_binlog_file(&prefix_file).unwrap_or_else(|| ("binlog".to_string(), 0));
    let display = mysql_display_renderer(prefix.clone());
    let render: PositionRenderer = {
        let tracker = tracker.clone();
        Arc::new(move |position| {
            // Asked for the GTID set *as of this position*, never the newest
            // one: the stream runs ahead of what the target has taken, and
            // claiming its set would resume past data that was never written.
            mysql_catalog::checkpoint_text(&prefix, position, base, |at| {
                tracker
                    .as_ref()
                    .and_then(|t| t.lock().expect("not poisoned").position_at(at))
            })
        })
    };

    let mut src_cfg = mysql_config_for(cfg, source_url, Some(live.tables.clone()))?;
    resolve_mysql_child_order(&mut src_cfg.children, &mut admin).await?;
    resolve_mysql_parent_keys(
        cfg,
        &mut admin,
        &mut src_cfg.children,
        &mut src_cfg.aggregates,
    )
    .await?;
    let load_children = src_cfg.children.clone();
    src_cfg.start_file = Some(start_file);
    src_cfg.start_pos = start_pos;
    src_cfg.gtid = tracker.clone();
    src_cfg.gtid_resume = gtid_resume.clone();
    src_cfg.version_base = base;
    src_cfg.waiting_for_commit = Some(metrics.waiting_for_commit.clone());

    let (events_tx, events_rx) =
        pg2osync_core::event_channel(EVENT_CHANNEL_DEPTH, EVENT_QUEUE_BYTES);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(COPY_CHANNEL_DEPTH, COPY_QUEUE_BYTES);
    let (load_done_tx, load_done_rx) = watch::channel(0u64);
    let load_sink = sink.clone();
    let load_stream_id = stream_id.clone();
    let load_metrics = metrics.clone();
    // Open for the attempt's life, not the load's: see the PostgreSQL attempt.
    let marks = pg2osync_core::load::MarkSequence::default();
    live.load
        .open(copy_tx.clone(), load_done_rx.clone(), marks.clone());
    let ctx = pipeline_ctx(
        cfg,
        sink,
        metrics,
        ack_tx,
        load_done_tx,
        settings,
        live.rules.subscribe(),
    )?;
    let engine = spawn_engine(
        events_rx,
        copy_rx,
        ctx,
        stream_id,
        render,
        display,
        durable,
        shutdown_rx.clone(),
    );

    // The load runs *beside* the stream, not before it. What makes the overlap
    // safe is that every document carries the position it became visible at, so
    // a copied row that was already stale loses to the streamed change at the
    // target regardless of which arrives first.
    //
    // Unlike PostgreSQL there is nothing to pause for. A replication slot
    // retains WAL until it is consumed, so a slow consumer is what invalidates
    // it; MySQL purges binlogs on its own time and space policy and ignores
    // consumers entirely. Nothing accumulates because of us, and the hazard runs
    // the other way — the file we still need being purged — which pausing the
    // load would only make likelier.
    let load = async {
        let copy_tx = copy_tx.clone();
        let scope = match (&resume, &load_plan) {
            (None, _) => Some(pg2osync_core::load::LoadScope::initial_load()),
            (Some(_), pg2osync_core::load::LoadPlan::Full { generation }) => {
                Some(pg2osync_core::load::LoadScope::initial_load().with_generation(*generation))
            }
            (Some(_), pg2osync_core::load::LoadPlan::Tables { tables, generation }) => Some(
                pg2osync_core::load::LoadScope::initial_load()
                    .with_only_tables(tables.clone())
                    .with_generation(*generation),
            ),
            (Some(_), pg2osync_core::load::LoadPlan::Complete) => None,
        };
        let mut blocking_tables: Vec<String> = Vec::new();
        if let Some(scope) = scope {
            let admitted = src_cfg.tables.snapshot();
            // Load only configured [sync.*] tables; child, junction, grandchild
            // and aggregate tables are embedded while loading their parents and
            // have no index of their own.
            let synced_set: std::collections::HashSet<(String, String)> = cfg
                .sync
                .values()
                .map(|t| {
                    let (s, tbl) = split_qualified(&t.table);
                    (s.to_string(), tbl.to_string())
                })
                .collect();
            let load_tables: Vec<(String, String)> = admitted
                .tables
                .iter()
                .filter(|t| synced_set.contains(*t))
                .cloned()
                .collect();
            blocking_tables = scope.only_tables.clone().unwrap_or_else(|| {
                load_tables
                    .iter()
                    .map(|(s, t)| format!("{s}.{t}"))
                    .collect()
            });
            live.begin_blocking_load(blocking_tables.clone());
            let sweep_indices = exclusive_mysql_sweep_indices(cfg);
            let scope = scope
                .with_marks(marks.clone())
                .with_table_filters(table_filters(cfg)?)
                .with_sweep_indices(sweep_indices)
                .with_anchor(load_anchor.clone());
            // as on PostgreSQL: the stream is already running, and the state
            // says a whole table has still to arrive
            load_metrics.set_state(SourceState::Loading);
            let copied = pg2osync_source_mysql::load::run(
                &mut admin,
                &load_tables,
                cfg.source.load_chunk_rows.max(1) as u64,
                &copy_tx,
                load_sink.as_ref(),
                &load_stream_id,
                load_done_rx,
                &scope,
                &load_children,
                &src_cfg.aggregates,
                base,
                &admitted.append_only,
                cfg.engine.load_max_rows_per_sec,
                &manifest_lock,
            )
            .await
            .map_err(anyhow::Error::from);
            copied?;
        } else {
            live.finish_blocking_load(&[]);
        }
        // Said rather than implied by the channel closing: see the PostgreSQL
        // attempt.
        copy_tx
            .send(ChangeEvent::LoadFinished)
            .await
            .map_err(|_| anyhow::anyhow!("the engine stopped before the load finished"))?;
        live.finish_blocking_load(&blocking_tables);
        load_metrics.set_state(SourceState::Streaming);
        streaming_since.mark_load_done();
        Ok::<(), anyhow::Error>(())
    };

    let stream = async {
        let (connected_tx, mut connected_rx) = watch::channel(false);
        let mut mysql_cfg = src_cfg.clone();
        mysql_cfg.on_connected = Some(connected_tx);
        let mut streaming = MySqlSource::new(mysql_cfg);
        let stream_closed = events_tx.clone();
        let watch_connected = async {
            if connected_rx.wait_for(|ready| *ready).await.is_ok() {
                streaming_since.mark_connected();
            }
            std::future::pending::<()>().await;
        };
        let res = tokio::select! {
            biased;
            res = streaming.stream(events_tx, shutdown_rx.clone()) => res,
            _ = stream_closed.closed() => Ok(()),
            _ = watch_connected => Ok(()),
        };
        streaming_since.freeze();
        res?;
        Ok(())
    };
    // Either failing abandons the other: a stream error is a reconnect, and the
    // load picks up from its recorded progress on the next attempt.
    let result = futures::future::try_join(load, stream).await.map(|_| ());
    streaming_since.freeze();
    // The attempt owns the load channel, so this is where it closes — and
    // closing both senders is what lets the engine drain and exit.
    // An engine halt closes the change channel, which the source then
    // reports as its own failure; the engine's reason is the one that
    // matters, and the one an operator has to be able to read.
    live.load.close();
    drop(copy_tx);
    match engine.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::error!(target: "pg2osync::engine", "engine stopped: {e}");
            return Err(anyhow::Error::from(e).context("engine stopped"));
        }
        Err(join) => {
            let e = pg2osync_core::CoreError::halted(
                pg2osync_core::error::HaltReason::EngineTaskFailed {
                    error: join.to_string(),
                },
            );
            tracing::error!(target: "pg2osync::engine", "engine stopped: {e}");
            return Err(anyhow::Error::from(e).context("engine stopped"));
        }
    }
    if let Err(e) = result {
        if e.downcast_ref::<pg2osync_source::SourceError>()
            .is_some_and(pg2osync_source::SourceError::is_slot_lost)
        {
            load_metrics.set_slot_lost(true);
            if cfg.source.auto_recover_lost_slot {
                return Ok(AttemptEnd::SlotLost { error: e });
            }
        }
        return Err(e);
    }

    Ok(if *shutdown_rx.borrow() {
        AttemptEnd::Shutdown
    } else {
        AttemptEnd::Ended {
            streamed_for: streaming_since.elapsed(),
        }
    })
}

/// How the endpoints turn binlog text into a position and back.
///
/// Callers speak bare binlog coordinates and so do positions, so neither
/// direction needs the generation the pipeline is versioning in.
fn mysql_api_codec(prefix: String) -> (PositionRenderer, pg2osync_engine::PositionParser) {
    let render: PositionRenderer = Arc::new(move |position| {
        pg2osync_source_mysql::catalog::coordinate(position).map_or_else(
            || position.to_hex(),
            |coordinate| pg2osync_source_mysql::catalog::position_text(&prefix, coordinate),
        )
    });
    let parse: pg2osync_engine::PositionParser = Arc::new(move |text| {
        let (file, pos) = pg2osync_source_mysql::catalog::parse_position(text)?;
        Some(pg2osync_source_mysql::catalog::position(&file, pos))
    });
    (render, parse)
}

/// The source's current binlog coordinate, read on pg2osync's own connection.
///
/// Reading it needs `REPLICATION CLIENT`, which an application account should
/// not hold — so pg2osync reads it instead of asking the caller to.
async fn read_current_binlog_position(cfg: &AppConfig, source_url: &str) -> Option<Position> {
    use pg2osync_source_mysql::catalog as mysql_catalog;
    let source = pg2osync_source_mysql::runner::MySqlSource::new(
        mysql_config_for(cfg, source_url, None).ok()?,
    );
    let mut admin = source.admin_connection().await.ok()?;
    let (file, pos) = mysql_catalog::master_position(&mut admin).await.ok()?;
    Some(mysql_catalog::position(&file, pos))
}

/// The binlog file prefix in use, so positions can be rendered and parsed.
async fn mysql_binlog_prefix(cfg: &AppConfig, source_url: &str) -> Result<String> {
    use pg2osync_source_mysql::catalog as mysql_catalog;
    let source =
        pg2osync_source_mysql::runner::MySqlSource::new(mysql_config_for(cfg, source_url, None)?);
    let mut admin = source.admin_connection().await?;
    let (file, _) = mysql_catalog::master_position(&mut admin).await?;
    Ok(mysql_catalog::split_binlog_file(&file)
        .map(|(prefix, _)| prefix)
        .unwrap_or_else(|| "binlog".to_string()))
}

pub fn mysql_config_for(
    cfg: &AppConfig,
    source_url: &str,
    tables: Option<pg2osync_core::tables::SharedTables>,
) -> Result<pg2osync_source_mysql::runner::MySqlSourceConfig> {
    let url = url::Url::parse(source_url).context("source url is not a valid URL")?;
    let children = child_specs_for(cfg)?;
    let aggregates = aggregate_specs_for(cfg)?;
    let mut child_parents = HashMap::new();
    let mut tables_admitted: Vec<(String, String)> = cfg
        .sync
        .values()
        .map(|t| {
            let (schema, table) = split_qualified(&t.table);
            (schema.to_string(), table.to_string())
        })
        .collect();
    // A child table has to be streamed or its changes never reach us, which is
    // the counterpart of adding it to the publication on PostgreSQL — and so
    // does a junction and a second level, each of which changes a document.
    // Their rows resolve to a parent instead of becoming documents.
    for tbl in cfg.sync.values() {
        let (ps, pt) = split_qualified(&tbl.table);
        let parent = (ps.to_string(), pt.to_string());
        for table in embedded_tables(tbl) {
            let (cs, ct) = split_qualified(table);
            let watched = (cs.to_string(), ct.to_string());
            if !tables_admitted.contains(&watched) {
                tables_admitted.push(watched.clone());
            }
            child_parents.insert(watched, parent.clone());
        }
    }
    // an aggregated table is streamed for the same reason a child table is: its
    // rows resolve to a parent instead of becoming documents
    for (parent, specs) in &aggregates {
        for spec in specs {
            let watched = (spec.schema.clone(), spec.table.clone());
            if !tables_admitted.contains(&watched) {
                tables_admitted.push(watched.clone());
            }
            child_parents.insert(watched, parent.clone());
        }
    }
    Ok(pg2osync_source_mysql::runner::MySqlSourceConfig {
        host: url.host_str().unwrap_or("localhost").into(),
        port: url.port().unwrap_or(3306),
        user: percent_decode(url.username()),
        password: percent_decode(url.password().unwrap_or_default()),
        server_id: cfg.source.server_id,
        tables: tables.unwrap_or_else(|| {
            pg2osync_core::tables::SharedTables::new(table_set(
                cfg,
                &tables_admitted,
                HashMap::new(),
                HashMap::new(),
            ))
        }),
        start_file: None,
        start_pos: 0,
        tls: cfg.tls_settings(source_url)?,
        children,
        aggregates,
        child_parents,
        gtid: None,
        gtid_resume: None,
        version_base: 0,
        on_connected: None,
        waiting_for_commit: None,
    })
}

/// URL-encoded credentials are common in connection strings; MySQL auth needs
/// the decoded bytes.
pub(crate) fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
            if let Ok(b) = u8::from_str_radix(hex, 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ------------------------------------------------- a table joins, or leaves

/// How long a reload waits for the stream to reach the position a table was
/// published at.
///
/// Generous, because what it is waiting for is a round trip through the target
/// and the checkpoint; short enough that a stream which is not moving at all
/// gives the operator a refusal instead of a reload that never returns.
const BARRIER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The file narrowed to one section.
///
/// Every startup check, index spec and loader already takes a whole
/// configuration and walks its sections, so the cheapest way to run exactly
/// those checks for exactly the new table is to hand them a configuration that
/// has only it.
pub(crate) fn only_section(cfg: &AppConfig, key: &str) -> AppConfig {
    let mut one = cfg.clone();
    one.sync.retain(|k, _| k == key);
    one
}

/// Wait until everything the source had committed by `position` has been
/// written and acknowledged.
///
/// The same wait `/synced` makes, for the same reason and against the same
/// channel: an acknowledged position is the only proof this process has that
/// the walsender is past a point, and the walsender being past the `ALTER
/// PUBLICATION` is what makes the table's later changes ours to read.
async fn wait_until_acked(
    mut acked: watch::Receiver<Option<Position>>,
    position: &Position,
) -> bool {
    let deadline = tokio::time::Instant::now() + BARRIER_TIMEOUT;
    loop {
        if acked
            .borrow_and_update()
            .as_ref()
            .is_some_and(|acked| acked >= position)
        {
            return true;
        }
        if tokio::time::timeout_at(deadline, acked.changed())
            .await
            .is_err()
        {
            return false;
        }
    }
}

/// What putting a section on or off a running PostgreSQL pipeline takes.
struct PostgresSections {
    live: Arc<Live>,
    tls: pg2osync_source::tls::TlsSettings,
    admin_url: String,
    source_url: String,
    sink: Arc<dyn Sink>,
    stream_id: StreamId,
    acked: watch::Receiver<Option<Position>>,
    shared_state: Arc<tokio::sync::Mutex<pg2osync_core::stream_state::StreamState>>,
    lease: Option<crate::lease::LeaseHandle>,
    waiting: Arc<std::sync::atomic::AtomicU64>,
}

/// `None` under a polling source: its query names the tables it reads when the
/// attempt is built, so there is nothing here for a section to join.
fn postgres_sections(deps: PostgresSections, polling: bool) -> Option<crate::reload::ApplySection> {
    if polling {
        return None;
    }
    let deps = Arc::new(deps);
    Some(Arc::new(move |edit, file| {
        let deps = deps.clone();
        Box::pin(async move {
            match edit {
                crate::reload::SectionEdit::Add(key) => {
                    add_table_postgres(&deps, &key, &file).await
                }
                crate::reload::SectionEdit::Remove { table, index, .. } => {
                    remove_table_postgres(&deps, &table, &index, &file).await
                }
            }
        })
    }))
}

/// Put a table on the running PostgreSQL pipeline.
///
/// The order is the initial load's own argument, one step at a time. The
/// stream has to be admitting the table before the load reads its first range,
/// or a row changed in between is in no log anybody will read again: the load
/// would not see it, because it changed after the range was read, and the
/// stream would have dropped it, because at that moment the table was not
/// ours. Everything before the swap is about making that admission mean
/// something — the publication carries the table, and the walsender is past
/// the point it started to — and everything after it is reading the rows that
/// were already there.
async fn add_table_postgres(deps: &PostgresSections, key: &str, file: &AppConfig) -> Result<()> {
    let one = only_section(file, key);
    let tbl = one
        .sync
        .get(key)
        .ok_or_else(|| anyhow::anyhow!("the section is not in the file being applied"))?;
    let (schema, table) = split_qualified(&tbl.table);
    let admin = pg2osync_source::tls::connect_with_options(
        &deps.tls,
        &deps.admin_url,
        &file.source.sql_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")?;

    ensure_lease_held(deps.lease.as_ref(), "add table to publication")?;
    pg2osync_source::catalog::add_table_to_publication(
        &admin,
        &file.source.publication,
        &tbl.table,
    )
    .await?;
    // A marker, because PostgreSQL omits transactions that touch no published
    // table: on a quiet database the position the ALTER committed at is one
    // the stream would never be handed.
    emit_stream_marker(&deps.tls, &deps.admin_url).await?;
    let position = read_current_lsn(&deps.tls, &deps.admin_url)
        .await
        .ok_or_else(|| anyhow::anyhow!("cannot read the source's current position"))?;
    if !wait_until_acked(deps.acked.clone(), &position.to_position()).await {
        bail!(
            "the stream did not reach {} within {}s of {} joining publication {}, so a row \
             changed in between could be missed by both the load and the stream. It is in \
             the publication now; the next SIGHUP takes it from there",
            position,
            BARRIER_TIMEOUT.as_secs(),
            tbl.table,
            file.source.publication
        );
    }

    // The same checks a start makes, for exactly this table.
    let key_columns = key_columns_for(&one, &admin).await?;
    let mut old_rows = check_derived_identity_requirements(&one, &admin).await?;
    check_generated_columns(&one, &admin).await?;
    pg2osync_source::catalog::check_row_security(&admin, &watched_tables(&one)).await?;
    deps.sink.ensure_ready(&index_specs(&one)?).await?;

    // The filter first, then the rules. A row admitted before the rules know
    // the table hits the engine's "no index is configured" guard, which is
    // noisy and never wrong; a row read by the load before the filter admits
    // the table is a row nothing will ever correct.
    deps.live.tables.add(
        schema,
        table,
        key_columns
            .get(&(schema.to_string(), table.to_string()))
            .cloned()
            .unwrap_or_default(),
        tbl.append_only,
        old_rows
            .remove(&(schema.to_string(), table.to_string()))
            .unwrap_or_default(),
    );
    deps.live.adopt(file)?;

    let load =
        deps.live.load.current().ok_or_else(|| {
            anyhow::anyhow!("no streaming attempt is running to read the table with")
        })?;
    tracing::info!(target: "pg2osync::reload",
        "[sync.{key}] {} joined the pipeline; reading its rows into index {:?}",
        tbl.table, tbl.index_name(key));
    load.start().await?;
    let load_rows_done = load.rows.clone();
    let add_res = async {
        // No bulk-load settings: the other tables of these indices are live, and
        // suspending refresh on them would make every search against them stale
        // for as long as this takes.
        let (current_gen, current_base) = {
            let guard = deps.shared_state.lock().await;
            (guard.generation, guard.version_base()?)
        };
        let load_start_lsn = read_current_lsn(&deps.tls, &deps.admin_url)
            .await
            .unwrap_or(position);
        let load_border =
            pg2osync_core::stream_state::VersionBase::new(current_base.encode(load_start_lsn.0)?)?;
        let index_name = tbl
            .index_target(key, &pk_columns_for(tbl))
            .map(|t| t.pattern())
            .unwrap_or_else(|_| tbl.index_name(key));
        // Persist the hot-add sweep entry and updated publication fingerprint BEFORE
        // the load starts so a crash mid-load or before sweeping resumes sweeping
        // below `load_border` and a normal restart does not read drift.
        let pub_fp = pg2osync_source::catalog::publication_membership_fingerprint(
            &admin,
            &file.source.publication,
        )
        .await?;
        crate::recovery::record_sweep_due(
            deps.sink.as_ref(),
            &deps.stream_id,
            &tbl.table,
            pg2osync_core::stream_state::SweepDue {
                border: load_border.as_u64(),
                reason: format!("re-added table {}", tbl.table),
                blocked: None,
                single_table: true,
            },
            pub_fp.as_deref(),
            &deps.shared_state,
        )
        .await?;
        let _hot_add = HotAddGuard::enter(deps.live.loading.clone(), tbl.table.clone());
        crate::backfill::run_with_state(
            &one,
            &deps.source_url,
            &deps.tls,
            &admin,
            &HashMap::new(),
            &HashMap::new(),
            load.rows,
            deps.sink.as_ref(),
            &deps.stream_id,
            load.done,
            &pg2osync_core::load::LoadScope::added_table(&tbl.table)
                .with_marks(load.marks.clone())
                .with_generation(current_gen)
                .with_table_filters(table_filters(&one)?)
                .with_waiting_gauge(deps.waiting.clone()),
            Some(deps.shared_state.as_ref()),
        )
        .await?;
        Ok::<_, anyhow::Error>((current_gen, index_name, pub_fp))
    }
    .await;
    // Always close the load window opened by `load.start()`, even on error, so
    // the engine stops retaining every future delete in `superseded`.
    let _ = load_rows_done.send(ChangeEvent::LoadFinished).await;
    let (current_gen, index_name, pub_fp) = add_res?;
    // Update the shared StreamState through the exact same mutex as attempt_postgres,
    // saving the new publication fingerprint in the same write as the table.
    crate::recovery::record_table_loaded(
        deps.sink.as_ref(),
        &deps.stream_id,
        &tbl.table,
        &index_name,
        current_gen,
        pub_fp.as_deref(),
        &deps.shared_state,
    )
    .await?;
    let sweep_src = PgSlotSource {
        admin: &admin,
        slot_name: &file.source.slot_name,
        slot_failover: file.source.slot_failover,
        lease: deps.lease.clone(),
        load_ctx: None,
    };
    let configured = configured_table_indices(file);
    let sum = crate::recovery::run_sweeps_due(
        deps.sink.as_ref(),
        &sweep_src,
        &deps.stream_id,
        &configured,
        &deps.shared_state,
    )
    .await?;
    for (tbl_name, reason) in &sum.incomplete {
        tracing::error!(target: "pg2osync::reload",
            "added table {tbl_name} sweep blocked: {reason}");
    }
    tracing::info!(target: "pg2osync::reload", "[sync.{key}] {} is synced", tbl.table);
    Ok(())
}

/// Take a table off the running PostgreSQL pipeline.
async fn remove_table_postgres(
    deps: &PostgresSections,
    table: &str,
    index: &str,
    file: &AppConfig,
) -> Result<()> {
    // Persist the removal durably BEFORE dropping the table from the live
    // stream filter, so a restart or failed write never leaves stream-state
    // claiming the removed table is still loaded.
    crate::recovery::record_table_removed(
        deps.sink.as_ref(),
        &deps.stream_id,
        table,
        &deps.shared_state,
    )
    .await
    .with_context(|| format!("could not drop {table} from stream-state"))?;
    let (schema, name) = split_qualified(table);
    deps.live.tables.remove(schema, name);
    deps.live.adopt(file)?;
    tracing::info!(target: "pg2osync::reload",
        "{table} is no longer synced; index {index:?} is left exactly as it is — nothing here \
         deletes documents");
    let admin = pg2osync_source::tls::connect_with_options(
        &deps.tls,
        &deps.admin_url,
        &file.source.sql_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")?;
    ensure_lease_held(deps.lease.as_ref(), "drop table from publication")?;
    if let Err(e) = pg2osync_source::catalog::drop_table_from_publication(
        &admin,
        &file.source.publication,
        table,
    )
    .await
    {
        // Not a failure: nothing is being indexed from the table either way.
        // What is left is a publication naming one table more than the file
        // does, which the next start reads as drift.
        tracing::warn!(target: "pg2osync::reload",
            "{table} is still in publication {}: {e}. Run this before the next restart, or the \
             publication and the file will disagree: \
             ALTER PUBLICATION {} DROP TABLE {table};",
            file.source.publication, file.source.publication);
    }
    Ok(())
}

/// What putting a section on or off a running MySQL pipeline takes.
struct MySqlSections {
    live: Arc<Live>,
    source_url: String,
    sink: Arc<dyn Sink>,
    stream_id: StreamId,
    version_base: Arc<std::sync::atomic::AtomicU64>,
    manifest_lock: pg2osync_source_mysql::load::ManifestMutex,
}

fn mysql_sections(deps: MySqlSections) -> Option<crate::reload::ApplySection> {
    let deps = Arc::new(deps);
    Some(Arc::new(move |edit, file| {
        let deps = deps.clone();
        Box::pin(async move {
            match edit {
                crate::reload::SectionEdit::Add(key) => add_table_mysql(&deps, &key, &file).await,
                crate::reload::SectionEdit::Remove { table, index, .. } => {
                    // Durably drop the table from the load manifest BEFORE the
                    // stream continues without it, using the same reconcile
                    // helper as startup.
                    let configured: Vec<String> =
                        file.sync.values().map(|t| t.table.clone()).collect();
                    reconcile_mysql_load_manifest(
                        deps.sink.as_ref(),
                        &deps.stream_id,
                        &configured,
                        None,
                        None,
                        &deps.manifest_lock,
                    )
                    .await
                    .with_context(|| format!("could not drop {table} from load manifest"))?;
                    let (schema, name) = split_qualified(&table);
                    deps.live.tables.remove(schema, name);
                    deps.live.adopt(&file)?;
                    tracing::info!(target: "pg2osync::reload",
                        "{table} is no longer synced; index {index:?} is left exactly as it is \
                         — nothing here deletes documents");
                    Ok(())
                }
            }
        })
    }))
}

/// Put a table on the running MySQL pipeline.
///
/// The same order as PostgreSQL and for the same reason, minus the two steps
/// that are PostgreSQL's: there is no publication to join, because the binlog
/// carries every table whatever we asked for, and so nothing to wait for the
/// stream to pass. What decides whether a table's rows are ours is the filter
/// this swaps, and it is swapped before the load reads a row.
async fn add_table_mysql(deps: &MySqlSections, key: &str, file: &AppConfig) -> Result<()> {
    let one = only_section(file, key);
    let tbl = one
        .sync
        .get(key)
        .ok_or_else(|| anyhow::anyhow!("the section is not in the file being applied"))?;
    let (schema, table) = split_qualified(&tbl.table);
    let source = pg2osync_source_mysql::runner::MySqlSource::new(mysql_config_for(
        &one,
        &deps.source_url,
        None,
    )?);
    let mut conn = source.admin_connection().await?;
    // The same check a start makes: the table exists, and it has a key unless
    // the section says it needs none.
    pg2osync_source_mysql::catalog::table_schema(&mut conn, schema, table, tbl.append_only).await?;
    deps.sink.ensure_ready(&index_specs(&one)?).await?;

    // Durably record the new generation, sweep border, and anchor in the load
    // manifest BEFORE adopting the table or reading its first chunk, using the
    // same reconcile helper as startup.
    let configured: Vec<String> = file.sync.values().map(|t| t.table.clone()).collect();
    let (cur_file, cur_pos) = pg2osync_source_mysql::catalog::master_position(&mut conn).await?;
    let base = deps.version_base.load(Ordering::Relaxed);
    let sweep_border = Some(pg2osync_source_mysql::catalog::version(
        base, &cur_file, cur_pos,
    ));
    let anchor = Some(format!("{cur_file}@{cur_pos}"));
    reconcile_mysql_load_manifest(
        deps.sink.as_ref(),
        &deps.stream_id,
        &configured,
        sweep_border,
        anchor.clone(),
        &deps.manifest_lock,
    )
    .await
    .with_context(|| format!("could not record {} in load manifest", tbl.table))?;

    deps.live.tables.add(
        schema,
        table,
        Vec::new(),
        tbl.append_only,
        Default::default(),
    );
    deps.live.adopt(file)?;

    let load =
        deps.live.load.current().ok_or_else(|| {
            anyhow::anyhow!("no streaming attempt is running to read the table with")
        })?;
    tracing::info!(target: "pg2osync::reload",
        "[sync.{key}] {} joined the pipeline; reading its rows into index {:?}",
        tbl.table, tbl.index_name(key));
    load.start().await?;
    let admitted = [(schema.to_string(), table.to_string())];
    let append_only: std::collections::HashSet<(String, String)> = if tbl.append_only {
        admitted.iter().cloned().collect()
    } else {
        Default::default()
    };
    let _hot_add = HotAddGuard::enter(deps.live.loading.clone(), tbl.table.clone());
    pg2osync_source_mysql::load::run(
        &mut conn,
        &admitted,
        file.source.load_chunk_rows.max(1) as u64,
        &load.rows,
        deps.sink.as_ref(),
        &deps.stream_id,
        load.done,
        &pg2osync_core::load::LoadScope::added_table(&tbl.table)
            .with_marks(load.marks.clone())
            .with_table_filters(table_filters(&one)?)
            .with_anchor(anchor)
            .with_sweep_indices(exclusive_mysql_sweep_indices(file)),
        &HashMap::new(),
        &HashMap::new(),
        base,
        &append_only,
        file.engine.load_max_rows_per_sec,
        &deps.manifest_lock,
    )
    .await?;
    tracing::info!(target: "pg2osync::reload", "[sync.{key}] {} is synced", tbl.table);
    Ok(())
}

struct HotAddGuard {
    tx: watch::Sender<pg2osync_engine::api::LoadProgress>,
    table: String,
}

impl HotAddGuard {
    fn enter(tx: watch::Sender<pg2osync_engine::api::LoadProgress>, table: String) -> Self {
        tx.send_modify(|progress| {
            if !progress.tables.iter().any(|t| t == &table) {
                progress.tables.push(table.clone());
                progress.tables.sort();
            }
        });
        Self { tx, table }
    }
}

impl Drop for HotAddGuard {
    fn drop(&mut self) {
        self.tx.send_modify(|progress| {
            progress.tables.retain(|t| t != &self.table);
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_engine(
    events_rx: pg2osync_core::EventReceiver,
    copy_rx: pg2osync_core::EventReceiver,
    ctx: Arc<PipelineCtx>,
    stream_id: StreamId,
    render: PositionRenderer,
    display: PositionRenderer,
    durable: DurablePosition,
    shutdown: watch::Receiver<bool>,
) -> OwnedTask<Result<(), pg2osync_core::CoreError>> {
    OwnedTask::spawn(async move {
        pg2osync_engine::run(
            events_rx, copy_rx, ctx, stream_id, render, display, durable, shutdown,
        )
        .await
    })
}

/// How a MySQL log line names a stream position: the binlog coordinate alone.
///
/// The checkpoint renderer cannot serve here. It folds GTIDs into the resume
/// position up to the position it is given, and a log names positions the
/// target has not taken yet. A position this source could not have produced is
/// shown as its bytes rather than as a made-up coordinate.
fn mysql_display_renderer(prefix: String) -> PositionRenderer {
    use pg2osync_source_mysql::catalog;
    Arc::new(move |position| {
        catalog::coordinate(position).map_or_else(
            || position.to_hex(),
            |coordinate| catalog::position_text(&prefix, coordinate),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg2osync_core::checkpoint::SOURCE_POSTGRES;

    /// `(file index << 32) | offset`, the coordinate the version is built on.
    fn coordinate(file_index: u64, offset: u64) -> u64 {
        (file_index << 32) | offset
    }

    const MARGIN: u64 = 1 << 40;

    #[test]
    fn a_logged_mysql_position_is_the_bare_binlog_coordinate() {
        let display = mysql_display_renderer("binlog".to_string());
        assert_eq!(
            display(&pg2osync_source_mysql::catalog::position(
                "binlog.000004",
                900
            )),
            "binlog.000004:900",
            "the generation base belongs to the version, not the coordinate"
        );
        assert_eq!(
            mysql_display_renderer("mysql-bin".to_string())(
                &pg2osync_source_mysql::catalog::position("mysql-bin.000004", 900)
            ),
            "mysql-bin.000004:900",
            "no ;gtid= or ;base= suffix in a log line"
        );
    }

    #[test]
    fn a_first_run_versions_from_zero_so_the_version_is_the_bare_coordinate() {
        assert_eq!(
            version_base_for(0, 0, coordinate(1, 4)),
            VersionBase::Kept(0)
        );
    }

    #[test]
    fn a_source_ahead_of_its_checkpoint_keeps_the_generation_it_is_in() {
        let stored = coordinate(7, 120);
        assert_eq!(
            version_base_for(0, stored, coordinate(9, 4)),
            VersionBase::Kept(0),
            "the same server, further along: nothing to renumber"
        );
        // exactly at the checkpoint is a restart, not a different history
        assert_eq!(version_base_for(0, stored, stored), VersionBase::Kept(0));
        // a pipeline already in a later generation compares within it
        assert_eq!(
            version_base_for(MARGIN, MARGIN + stored, coordinate(8, 0)),
            VersionBase::Kept(MARGIN)
        );
    }

    #[test]
    fn a_failover_onto_a_lower_coordinate_opens_a_generation_above_every_stored_version() {
        // the promoted replica rotated fewer times than the old primary, so its
        // own coordinate versions below what the target already holds
        let stored = coordinate(9, 800);
        let promoted = coordinate(2, 40);
        let VersionBase::NewGeneration(base) = version_base_for(0, stored, promoted) else {
            panic!("a lower coordinate has to open a generation");
        };
        assert_eq!(base, stored + MARGIN);
        assert!(
            base + promoted > stored,
            "the first version written after the failover outranks the last one before it"
        );
    }

    #[test]
    fn each_failover_stacks_another_margin_so_versions_never_go_backwards() {
        let first = coordinate(9, 800);
        let VersionBase::NewGeneration(second_base) = version_base_for(0, first, coordinate(2, 40))
        else {
            panic!("the first failover opens a generation");
        };
        // the second failover compares against the version the first generation
        // reached, not against a bare coordinate
        let reached = second_base + coordinate(5, 10);
        let VersionBase::NewGeneration(third_base) =
            version_base_for(second_base, reached, coordinate(1, 0))
        else {
            panic!("the second failover opens another generation");
        };
        assert!(third_base > second_base);
        assert_eq!(third_base, reached + MARGIN);
    }

    #[test]
    fn an_upgrade_from_1x_keeps_the_generation_1x_had_opened() {
        // 1.x had failed over once, so the target holds versions above MARGIN;
        // the same server, further along, keeps numbering in that generation
        let legacy = format!("binlog.000007:120;base={MARGIN}");
        let base = carried_over_base(Some(&legacy), coordinate(9, 4));
        assert_eq!(base, MARGIN);
        assert!(base + coordinate(9, 4) > MARGIN + coordinate(7, 120));
    }

    #[test]
    fn an_upgrade_onto_a_restarted_history_opens_a_generation_above_the_1x_version() {
        let legacy = format!("binlog.000009:800;gtid=0-1-50;base={MARGIN}");
        let old_version = MARGIN + coordinate(9, 800);
        let head = coordinate(1, 4);
        let base = carried_over_base(Some(&legacy), head);
        assert_eq!(base, old_version + MARGIN);
        assert!(base + head > old_version);
    }

    #[test]
    fn an_upgrade_with_no_1x_checkpoint_versions_from_zero() {
        assert_eq!(carried_over_base(None, coordinate(3, 4)), 0);
        // a position 1.x wrote for another source has no binlog coordinate
        assert_eq!(carried_over_base(Some("0/1B4F2A8"), coordinate(3, 4)), 0);
        // and one from before generations existed is the first generation
        assert_eq!(
            carried_over_base(Some("binlog.000002:4"), coordinate(3, 4)),
            0
        );
    }

    fn mysql_cfg(target_extra: &str, sections: &str) -> AppConfig {
        toml::from_str(&format!(
            "[source]\nflavor = \"mysql\"\nurl = \"mysql://u@h/shop\"\nserver_id = 4242\n\
             [target]\nurl = \"http://t\"\n{target_extra}\n{sections}"
        ))
        .expect("parses")
    }

    #[test]
    fn an_upgrade_from_1x_warns_of_the_deletes_its_load_cannot_see() {
        let cfg = mysql_cfg(
            "",
            "[sync.users]\ntable = \"shop.users\"\nindex = \"users\"\n\
             [sync.orders]\ntable = \"shop.orders\"\nindex = \"orders\"\n",
        );
        let warning = mysql_upgrade_gap_warning(true, &cfg).expect("a 1.x checkpoint warns");
        assert!(warning.contains("deleted"), "{warning}");
        assert!(
            warning.contains("Once this run has written its checkpoint"),
            "{warning}"
        );
        for table in ["shop.users", "shop.orders"] {
            assert!(
                warning.contains(&format!("pg2osync reindex --table {table} --alias <alias>")),
                "{warning}"
            );
        }
        assert!(
            warning.contains("query the name given as --alias"),
            "{warning}"
        );
        // fresh names on their own would resume from this run's checkpoint
        assert!(warning.contains("server_id nothing else uses"), "{warning}");
        assert!(
            warning.contains("New index names alone are not enough"),
            "{warning}"
        );
        assert!(!warning.contains("does not rebuild"), "{warning}");
    }

    #[test]
    fn an_upgrade_warning_names_reindex_only_where_reindex_accepts_the_table() {
        let cfg = mysql_cfg(
            "",
            "[sync.users]\ntable = \"shop.users\"\nindex = \"users\"\n\
             [sync.docs]\ntable = \"shop.docs\"\nindex = \"docs\"\n\
             [sync.docs.fan_out]\nfield = \"tags\"\nid = \"{id}-{tag}\"\n\
             [sync.a]\ntable = \"shop.a\"\nindex = \"both\"\nid = \"a-{id}\"\n\
             [sync.b]\ntable = \"shop.b\"\nindex = \"both\"\nid = \"b-{id}\"\n\
             [sync.events]\ntable = \"shop.events\"\nindex = \"events-{tenant}\"\n\
             [sync.live]\ntable = \"shop.live\"\nindex = \"live-{tenant}\"\n\
             alias = \"{tenant}-live\"\n",
        );
        let warning = mysql_upgrade_gap_warning(true, &cfg).expect("warns");
        assert!(
            warning.contains("pg2osync reindex --table shop.users --alias <alias>"),
            "{warning}"
        );
        // a template is rebuilt under its own alias, and only that one
        assert!(
            warning.contains("pg2osync reindex --table shop.live --alias {tenant}-live"),
            "{warning}"
        );
        for refused in ["shop.docs", "shop.a", "shop.b", "shop.events"] {
            assert!(
                !warning.contains(&format!("--table {refused} ")),
                "{refused} is offered a rebuild reindex refuses: {warning}"
            );
        }
        assert!(
            warning.contains("reindex does not rebuild shop.a, shop.b, shop.docs, shop.events"),
            "{warning}"
        );
        assert!(warning.contains("server_id nothing else uses"), "{warning}");
    }

    #[test]
    fn an_upgrade_warning_under_require_alias_offers_no_rebuild() {
        let cfg = mysql_cfg(
            "require_alias = true",
            "[sync.users]\ntable = \"shop.users\"\nindex = \"users\"\n",
        );
        let warning = mysql_upgrade_gap_warning(true, &cfg).expect("warns");
        assert!(!warning.contains("pg2osync reindex --table"), "{warning}");
        assert!(
            warning.contains("reindex does not rebuild shop.users"),
            "{warning}"
        );
    }

    #[test]
    fn a_first_run_with_no_1x_checkpoint_has_no_gap_to_warn_of() {
        let cfg = mysql_cfg(
            "",
            "[sync.users]\ntable = \"shop.users\"\nindex = \"users\"\n",
        );
        assert_eq!(mysql_upgrade_gap_warning(false, &cfg), None);
    }

    #[test]
    fn the_first_checkpoint_carries_the_generation_it_opens_in() {
        // the next start reads its base from here; written as zero, it would
        // put versions back below what 1.x left in the target
        let stream = StreamId {
            source: pg2osync_core::checkpoint::SOURCE_MYSQL.into(),
            stream: "990001".into(),
            publication: String::new(),
        };
        let first = first_mysql_checkpoint(&stream, "binlog.000003", 4, MARGIN, None);
        let stored = pg2osync_source_mysql::catalog::parse_stored_position(&first.position)
            .expect("the first checkpoint parses");
        assert_eq!(stored.base, MARGIN);
        assert_eq!((stored.file.as_str(), stored.pos), ("binlog.000003", 4));
        assert_eq!(
            first.ordering,
            pg2osync_source_mysql::catalog::position("binlog.000003", 4)
        );
        let fresh = first_mysql_checkpoint(&stream, "binlog.000003", 4, 0, Some("0-1-5"));
        assert_eq!(fresh.position, "binlog.000003:4;gtid=0-1-5");
    }

    #[test]
    fn a_synced_position_on_the_promoted_server_waits_for_an_ack_of_its_own_generation() {
        // The ack channel and the durable cell outlive the attempt, so right
        // after an in-place failover they still hold the old server's last
        // position. A write on the new server, at a lower coordinate, must not
        // read as synced against it.
        let (_, parse) = mysql_api_codec("binlog".into());
        let stale = parse("binlog.000900:4000").expect("parses");
        let (ack_tx, acked) = watch::channel(Some(stale.clone()));
        let durable = DurablePosition::default();
        durable.store(stale);

        let stored = pg2osync_source_mysql::catalog::StoredPosition {
            file: "binlog.000900".into(),
            pos: 4000,
            gtid: Some(gtid_position()),
            base: 0,
        };
        let base = resume_generation(&stored, ("binlog.000002", 120), true, &ack_tx, &durable)
            .expect("a GTID position resumes onto the promoted server");
        assert_eq!(
            base,
            coordinate(900, 4000) + MARGIN,
            "a new generation opens"
        );

        let requested = parse("binlog.000002:300").expect("parses");
        assert!(
            !acked.borrow().as_ref().is_some_and(|ack| ack >= &requested),
            "the new server's write is not acknowledged by the old server's ack"
        );
        assert!(
            durable.get().is_none(),
            "nothing is durable in the new generation yet"
        );
    }

    fn gtid_position() -> pg2osync_source_mysql::gtid::GtidPosition {
        pg2osync_source_mysql::gtid::GtidPosition::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
            .expect("parses")
    }

    #[test]
    fn a_resume_within_the_same_history_keeps_what_was_acknowledged() {
        // A reconnect to the same server has to keep answering `/synced` for
        // what this process already acknowledged.
        let (_, parse) = mysql_api_codec("binlog".into());
        let acked_at = parse("binlog.000004:900").expect("parses");
        let (ack_tx, acked) = watch::channel(Some(acked_at.clone()));
        let durable = DurablePosition::default();
        durable.store(acked_at.clone());
        let stored = pg2osync_source_mysql::catalog::StoredPosition {
            file: "binlog.000004".into(),
            pos: 900,
            gtid: None,
            base: 7,
        };

        let base = resume_generation(&stored, ("binlog.000005", 4), false, &ack_tx, &durable)
            .expect("a source ahead of the checkpoint resumes");

        assert_eq!(base, 7, "the generation holds");
        assert_eq!(acked.borrow().as_ref(), Some(&acked_at));
        assert_eq!(durable.get(), Some(acked_at));
    }

    #[test]
    fn a_refused_resume_leaves_the_acknowledgement_alone() {
        // A refusal ends the attempt without opening a generation, so the next
        // attempt may still find the old server behind the address.
        let (_, parse) = mysql_api_codec("binlog".into());
        let acked_at = parse("binlog.000900:4000").expect("parses");
        let behind = ("binlog.000002", 120);
        for (gtid, gtids_usable) in [(None, true), (Some(gtid_position()), false)] {
            let (ack_tx, acked) = watch::channel(Some(acked_at.clone()));
            let durable = DurablePosition::default();
            durable.store(acked_at.clone());
            let stored = pg2osync_source_mysql::catalog::StoredPosition {
                file: "binlog.000900".into(),
                pos: 4000,
                gtid,
                base: 0,
            };

            let refused = resume_generation(&stored, behind, gtids_usable, &ack_tx, &durable);

            assert!(refused.is_err(), "nothing to resume the new history from");
            assert_eq!(acked.borrow().as_ref(), Some(&acked_at));
            assert_eq!(durable.get(), Some(acked_at.clone()));
        }
    }

    #[test]
    fn the_endpoints_speak_the_coordinate_in_any_generation() {
        // The bare `/synced` reads the server's coordinate and acks carry the
        // stream's positions: both are coordinates, so they compare, and a
        // position renders as the coordinate it is rather than one shifted by
        // a generation it never carried.
        let (render, parse) = mysql_api_codec("binlog".into());
        let streamed = pg2osync_source_mysql::catalog::position("binlog.000002", 300);
        assert_eq!(parse("binlog.000002:300"), Some(streamed.clone()));
        assert_eq!(render(&streamed), "binlog.000002:300");
    }

    #[test]
    fn the_margin_leaves_room_for_the_coordinate_space_and_for_millions_of_generations() {
        // 2^40 is 2^8 whole file indexes of coordinate space, and a file caps
        // at MySQL's 1 GiB, so a thousand rotations of headroom
        assert_eq!(MARGIN / coordinate(1, 0), 1 << 8);
        assert_eq!(MARGIN / (1 << 30), 1024, "1 GiB rotations");
        assert_eq!(u64::MAX / MARGIN, (1 << 24) - 1, "millions of generations");
    }

    #[test]
    fn failed_identity_lookup_stays_retryable_and_parses_ceiling_conflict() {
        use pg2osync_source::SourceError;

        // A failed IDENTIFY_SYSTEM/TIMELINE_HISTORY lookup must remain retryable.
        let err = resolve_identity_lookup(Err(SourceError::connect(
            "IDENTIFY_SYSTEM failed",
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused"),
        )))
        .expect_err("lookup failure must be propagated");
        assert!(
            worth_retrying(&err),
            "lookup failure must be retryable: {err}"
        );
        let src_err = err
            .downcast_ref::<SourceError>()
            .expect("must stay a SourceError");
        assert!(!matches!(
            src_err,
            SourceError::Config(_) | SourceError::SlotLost(_)
        ));
    }

    #[test]
    fn only_a_configuration_the_source_cannot_satisfy_stops_the_reconnect_loop() {
        use pg2osync_source::SourceError;

        let transient = SourceError::connect(
            "replication connect failed",
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        );
        assert!(worth_retrying(&anyhow::Error::from(transient)));

        let permanent = SourceError::Config("wal_level is 'replica' but must be 'logical'".into());
        assert!(!worth_retrying(&anyhow::Error::from(permanent)));

        // the context the binary attaches must not hide the verdict
        let wrapped = anyhow::Error::from(pg2osync_source_mysql::MySqlError::Config(
            "binlog_format is \"STATEMENT\" but must be ROW".into(),
        ))
        .context("mysql source");
        assert!(!worth_retrying(&wrapped));

        // an error this module raised itself says nothing, so it is retried
        assert!(worth_retrying(&anyhow::anyhow!(
            "the source closed the stream"
        )));
    }

    #[test]
    fn credentials_are_percent_decoded() {
        assert_eq!(percent_decode("p%40ss%3Aword"), "p@ss:word");
        assert_eq!(percent_decode("plain"), "plain");
        assert_eq!(percent_decode("trailing%"), "trailing%");
    }

    /// customers -> orders -> lines, with what a test adds to the second level.
    fn two_levels(orders: &str, lines: &str) -> AppConfig {
        toml::from_str(&format!(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.customers]
table = "public.customers"
[[sync.customers.children]]
table = "public.orders"
field = "orders"
foreign_key = "customer_id"
{orders}
[[sync.customers.children.children]]
table = "public.lines"
field = "lines"
foreign_key = "order_id"
{lines}
"#
        ))
        .expect("parses")
    }

    #[test]
    fn a_second_level_is_watched_read_and_renamed_like_the_first() {
        let cfg = two_levels(
            "",
            "max_rows = 4\n[sync.customers.children.children.fields]\nqty = \"quantity\"",
        );
        assert_eq!(
            embedded_tables(&cfg.sync["customers"]),
            ["public.orders", "public.lines"],
            "the publication, the grants and the routing all need the second level"
        );
        let specs = child_specs_for(&cfg).expect("specs");
        let orders = &specs[&("public".to_string(), "customers".to_string())][0];
        assert_eq!(orders.children.len(), 1);
        let lines = &orders.children[0];
        assert_eq!(lines.max_rows, Some(4));
        assert_eq!(lines.foreign_key, "order_id");
        assert!(
            lines.parent_column.is_empty(),
            "the intermediate's key comes from the catalogue, never a default"
        );
        let mut doc = serde_json::json!({"orders": [{"lines": [{"qty": 2}]}]});
        renames(&cfg).apply("public", "customers", &mut doc);
        assert_eq!(
            doc,
            serde_json::json!({"orders": [{"lines": [{"quantity": 2}]}]})
        );
    }

    #[test]
    fn mysql_streams_a_second_level_and_routes_it_to_the_root() {
        let mut cfg = two_levels("", "");
        cfg.source.flavor = "mysql".into();
        let src = mysql_config_for(&cfg, "mysql://u:p@localhost:3306/shop", None).expect("config");
        let root = ("public".to_string(), "customers".to_string());
        let lines = ("public".to_string(), "lines".to_string());
        assert!(
            src.tables.snapshot().tables.contains(&lines),
            "a second-level row has to be streamed to change anything"
        );
        assert_eq!(src.child_parents.get(&lines), Some(&root));
        assert_eq!(
            src.child_parents
                .get(&("public".to_string(), "orders".to_string())),
            Some(&root)
        );
    }

    #[test]
    fn a_wide_chain_is_said_at_startup() {
        let unbounded = nested_amplification(&two_levels("", ""));
        assert_eq!(unbounded.len(), 1, "{unbounded:?}");
        assert!(
            unbounded[0].contains("an unbounded number of"),
            "{unbounded:?}"
        );
        assert!(
            unbounded[0].contains("join"),
            "steered to join: {unbounded:?}"
        );
        let wide = nested_amplification(&two_levels("max_rows = 100", "max_rows = 200"));
        assert!(wide[0].contains("up to 20100"), "{wide:?}");
        assert!(
            nested_amplification(&two_levels("max_rows = 50", "max_rows = 100")).is_empty(),
            "5,050 objects fit"
        );
        assert!(
            nested_amplification(&two_levels("single = true", "single = true")).is_empty(),
            "one-to-one all the way down is two objects"
        );
    }

    fn lines_with_options(extra: &str) -> AppConfig {
        toml::from_str(&format!(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.orders]
table = "public.orders"
[[sync.orders.children]]
table = "public.lines"
field = "lines"
foreign_key = "order_id"
max_rows = 50
[[sync.orders.children.children]]
table = "public.options"
field = "options"
foreign_key = "line_id"
max_rows = 100
{extra}
"#
        ))
        .expect("parses")
    }

    #[test]
    fn sibling_chains_are_added_up_to_one_document() {
        let notes = nested_amplification(&lines_with_options(
            r#"
[[sync.orders.children]]
table = "public.shipments"
field = "shipments"
foreign_key = "order_id"
max_rows = 50
[[sync.orders.children.children]]
table = "public.events"
field = "events"
foreign_key = "shipment_id"
max_rows = 100
"#,
        ));
        assert_eq!(notes.len(), 1, "one note per document: {notes:?}");
        assert!(notes[0].contains("up to 10100"), "{notes:?}");
        assert!(
            notes[0].contains("lines") && notes[0].contains("shipments"),
            "names every collection that adds up: {notes:?}"
        );
        assert!(
            nested_amplification(&lines_with_options("")).is_empty(),
            "one chain of 5,050 fits"
        );
    }

    #[test]
    fn a_flat_sibling_shares_the_document_of_a_chain() {
        let bounded = nested_amplification(&lines_with_options(
            r#"
[[sync.orders.children]]
table = "public.notes"
field = "notes"
foreign_key = "order_id"
max_rows = 5000
"#,
        ));
        assert!(
            bounded.len() == 1 && bounded[0].contains("up to 10050"),
            "{bounded:?}"
        );
        let unbounded = nested_amplification(&lines_with_options(
            r#"
[[sync.orders.children]]
table = "public.notes"
field = "notes"
foreign_key = "order_id"
"#,
        ));
        assert!(
            unbounded.len() == 1 && unbounded[0].contains("an unbounded number of"),
            "{unbounded:?}"
        );
    }

    #[test]
    fn a_one_level_section_keeps_its_per_document_warning() {
        let cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.orders]
table = "public.orders"
[[sync.orders.children]]
table = "public.lines"
field = "lines"
foreign_key = "order_id"
[[sync.orders.children]]
table = "public.notes"
field = "notes"
foreign_key = "order_id"
"#,
        )
        .expect("parses");
        assert!(
            nested_amplification(&cfg).is_empty(),
            "unbounded flat arrays are warned per document as they always were"
        );
    }

    #[test]
    fn an_append_only_table_has_no_key_columns() {
        let cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.events]
table = "public.events"
append_only = true
[sync.users]
table = "public.users"
"#,
        )
        .expect("parses");
        // nothing renders from a key the table does not have: an id or index
        // template on it always reads the row
        assert!(pk_columns_for(&cfg.sync["events"]).is_empty());
        assert_eq!(pk_columns_for(&cfg.sync["users"]), ["id"]);
        assert!(append_only(&cfg).contains("public", "events"));
        assert!(!append_only(&cfg).contains("public", "users"));
        let poll = poll_config(
            &cfg,
            "postgres://u:p@localhost/db",
            Default::default(),
            HashMap::new(),
            &HashMap::new(),
        )
        .expect("a poll config");
        let events = poll
            .tables
            .iter()
            .find(|t| t.qualified == "public.events")
            .expect("configured");
        assert!(events.pk_columns.is_empty(), "the poll row carries no key");
    }

    #[test]
    fn catalog_primary_keys_override_id_default_for_children_aggregates_and_poll() {
        let cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"

[sync.customers]
table = "public.customers"
index = "customers"

[[sync.customers.children]]
table = "public.orders"
field = "orders"
foreign_key = "customer_id"

[[sync.customers.aggregates]]
table = "public.orders"
field = "order_count"
foreign_key = "customer_id"

[sync.tenants]
table = "public.tenants"
index = "tenants"
"#,
        )
        .expect("parses");
        let mut children = child_specs_for(&cfg).expect("children");
        let mut aggregates = aggregate_specs_for(&cfg).expect("aggregates");
        let mut parent_pk_columns = HashMap::new();
        parent_pk_columns.insert(("public".into(), "customers".into()), "id".into());
        let mut key_columns = HashMap::new();
        key_columns.insert(
            ("public".into(), "customers".into()),
            vec!["customer_id".to_string()],
        );
        key_columns.insert(
            ("public".into(), "tenants".into()),
            vec!["tenant_id".to_string(), "code".to_string()],
        );
        apply_catalog_parent_keys(
            &cfg,
            &key_columns,
            &mut children,
            &mut aggregates,
            Some(&mut parent_pk_columns),
        )
        .expect("single-column parent succeeds");
        let cust = ("public".to_string(), "customers".to_string());
        assert_eq!(children[&cust][0].parent_column, "customer_id");
        assert_eq!(aggregates[&cust][0].parent_column, "customer_id");
        assert_eq!(parent_pk_columns[&cust], "customer_id");

        let bad_cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.items]
table = "public.items"
[[sync.items.children]]
table = "public.notes"
field = "notes"
foreign_key = "item_id"
"#,
        )
        .expect("parses");
        let mut bad_children = child_specs_for(&bad_cfg).expect("children");
        let mut bad_aggs = aggregate_specs_for(&bad_cfg).expect("aggregates");
        let mut bad_keys = HashMap::new();
        bad_keys.insert(
            ("public".into(), "items".into()),
            vec!["tenant_id".to_string(), "item_id".to_string()],
        );
        let err =
            apply_catalog_parent_keys(&bad_cfg, &bad_keys, &mut bad_children, &mut bad_aggs, None)
                .expect_err("composite parent without primary_key must be refused")
                .to_string();
        assert!(err.contains("composite primary key"), "{err}");
        assert!(err.contains("primary_key"), "{err}");

        // resolve_catalog_pks updates pk_columns_for in one place for every caller.
        let mut resolved_cfg = cfg.clone();
        resolve_catalog_pks(&mut resolved_cfg, &key_columns).expect("resolve pks");
        assert_eq!(
            pk_columns_for(&resolved_cfg.sync["customers"]),
            vec!["customer_id"]
        );
        assert_eq!(
            pk_columns_for(&resolved_cfg.sync["tenants"]),
            vec!["tenant_id", "code"]
        );
        let mut bad_resolved = bad_cfg;
        let err2 = resolve_catalog_pks(&mut bad_resolved, &bad_keys)
            .expect_err("composite parent without primary_key must be refused")
            .to_string();
        assert!(err2.contains("composite primary key"), "{err2}");

        let poll = poll_config(
            &cfg,
            "postgres://u:p@localhost/db",
            Default::default(),
            HashMap::new(),
            &key_columns,
        )
        .expect("poll config");
        let poll_cust = poll
            .tables
            .iter()
            .find(|t| t.qualified == "public.customers")
            .expect("customers");
        let poll_ten = poll
            .tables
            .iter()
            .find(|t| t.qualified == "public.tenants")
            .expect("tenants");
        assert_eq!(poll_cust.pk_columns, vec!["customer_id"]);
        assert_eq!(poll_ten.pk_columns, vec!["tenant_id", "code"]);
    }

    #[test]
    fn wal_config_percent_decodes_credentials_and_database() {
        let cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://user%40org:p%40ss%231@localhost:5432/my%20db"
[target]
url = "http://localhost:9200"
[sync.orders]
table = "public.orders"
"#,
        )
        .expect("parses");
        let wal = wal_config(
            &cfg,
            "postgres://user%40org:p%40ss%231@localhost:5432/my%20db",
            "postgres://user%40org:p%40ss%231@localhost:5432/my%20db",
            pg2osync_core::tables::SharedTables::default(),
            &HashMap::new(),
            &HashMap::new(),
            &DurablePosition::default(),
            &Default::default(),
        )
        .expect("wal config");
        assert_eq!(wal.user, "user@org");
        assert_eq!(wal.password, "p@ss#1");
        assert_eq!(wal.database, "my db");
        assert_eq!(
            crate::backfill::qualify("public.OrderItems"),
            "\"public\".\"OrderItems\""
        );
    }

    #[test]
    fn an_index_two_tables_feed_gets_one_spec_carrying_the_mapping() {
        let mut cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.orders]
table = "public.orders"
index = "search"
id = "order-{id}"
[sync.users]
table = "public.users"
index = "search"
id = "user-{id}"
"#,
        )
        .expect("parses");
        // the mapping is read from a file at load; the test stands in for it,
        // on the later section so an earlier one without cannot shadow it
        cfg.sync.get_mut("users").expect("section").mapping =
            Some(serde_json::json!({"mappings": {}}));

        let specs = index_specs(&cfg).expect("fixed names");
        assert_eq!(specs.len(), 1, "two sections, one index");
        assert_eq!(specs[0].name, "search");
        assert!(specs[0].mapping.is_some());
        assert!(!specs[0].pattern);
        assert_eq!(index_names(&cfg).expect("fixed names"), ["search"]);
    }

    #[test]
    fn a_templated_section_is_listed_as_the_glob_its_rows_render_into() {
        let mut cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.events]
table = "public.events"
index = "events-{tenant}"
[sync.users]
table = "public.users"
"#,
        )
        .expect("parses");
        // the mapping is read from a file at load; the test stands in for it
        cfg.sync.get_mut("events").expect("section").mapping =
            Some(serde_json::json!({"mappings": {}}));

        let specs = index_specs(&cfg).expect("a template with a literal prefix");
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].name, "events-*");
        assert!(specs[0].pattern, "a glob, not an index to create");
        assert!(
            specs[0].mapping.is_some(),
            "the mapping travels with the glob, for the index a row chooses"
        );
        assert_eq!(specs[1].name, "users");
        assert!(!specs[1].pattern);
        assert_eq!(
            index_names(&cfg).expect("names"),
            ["events-*", "users"],
            "the glob stands for every index the template renders"
        );
        assert_eq!(
            fixed_index_names(&cfg).expect("names"),
            ["users"],
            "bulk-load settings are only relaxed on an index that exists to relax"
        );
        let mapping = table_mapping(&cfg).expect("targets");
        assert!(matches!(
            mapping.target_for("public", "events"),
            Some(IndexTarget::Template { spec, .. }) if spec == "events-{tenant}"
        ));
        assert_eq!(
            mapping.target_for("public", "users"),
            Some(&IndexTarget::Static("users".into()))
        );
    }

    #[test]
    fn a_shared_index_is_listed_once_with_the_mapping_its_parent_carries() {
        let mut cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.customers]
table = "public.customers"
index = "shop"
[sync.customers.join]
field = "relation"
name = "customer"
[sync.orders]
table = "public.orders"
index = "shop"
[sync.orders.join]
field = "relation"
name = "order"
parent = "customer_id"
[sync.users]
table = "public.users"
"#,
        )
        .expect("parses");
        // the mapping is read from a file at load; the test stands in for it
        cfg.sync.get_mut("customers").expect("section").mapping =
            Some(serde_json::json!({"mappings": {}}));

        let specs = index_specs(&cfg).expect("fixed names");
        assert_eq!(
            specs.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["shop", "users"],
            "one entry per index, in section order"
        );
        assert!(
            specs[0].mapping.is_some(),
            "the parent's mapping survives the child's section, which has none"
        );
        assert_eq!(index_names(&cfg).expect("fixed names"), ["shop", "users"]);

        let joins = joins(&cfg).expect("resolves");
        let child = joins
            .for_table("public", "orders")
            .expect("the child has a rule");
        let parent = child.parent.as_ref().expect("it names its parent");
        assert_eq!(parent.name, "customer");
        assert!(
            matches!(parent.id, ParentId::Key),
            "a parent without an id files its documents under the key"
        );
        assert!(
            !parent.key_column,
            "customer_id is not the child's declared key"
        );
        assert!(
            joins
                .for_table("public", "customers")
                .expect("the parent has a rule")
                .parent
                .is_none()
        );
    }

    #[test]
    fn the_position_gauges_keep_the_numbers_they_had_before_positions_were_bytes() {
        let config = |flavor: &str| -> AppConfig {
            toml::from_str(&format!(
                r#"
[source]
url = "postgres://u:p@localhost/db"
flavor = "{flavor}"
[target]
url = "http://localhost:9200"
[sync.users]
table = "public.users"
index = "users"
"#
            ))
            .unwrap()
        };
        let lsn: Lsn = "16/B374D848".parse().unwrap();
        let project = position_projection(&config("postgres")).expect("WAL mode projects");
        assert_eq!(project(&lsn.to_position()), Some(lsn.0));

        let project = position_projection(&config("mysql")).expect("the binlog projects");
        let coordinate = pg2osync_source_mysql::catalog::position("binlog.000004", 900);
        assert_eq!(
            project(&coordinate),
            Some((4 << 32) | 900),
            "the packed coordinate, which no generation shifts"
        );
    }

    #[test]
    fn poll_mode_has_no_position_to_project_so_its_gauges_stay_absent() {
        let cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
mode = "poll"
[target]
url = "http://localhost:9200"
[sync.users]
table = "public.users"
index = "users"
"#,
        )
        .unwrap();
        assert!(position_projection(&cfg).is_none());

        let (ack_tx, _) = watch::channel(None);
        let (load_done_tx, _) = watch::channel(0);
        let (_, settings) = watch::channel(cfg.engine.settings());
        let (_, rules) = watch::channel(Arc::new(pg2osync_engine::RuleSet::default()));
        let ctx = pipeline_ctx(
            &cfg,
            build_sink(&cfg, None).expect("builds without connecting"),
            Arc::new(pg2osync_engine::metrics::Metrics::default()),
            ack_tx,
            load_done_tx,
            settings,
            rules,
        )
        .unwrap();
        assert!(
            ctx.project_position.is_none(),
            "a zero lag would read as caught up where the truth is no data"
        );
    }

    #[test]
    fn the_lag_gauge_is_the_projected_gap_between_received_and_checkpointed() {
        let config = |flavor: &str| -> AppConfig {
            toml::from_str(&format!(
                r#"
[source]
url = "postgres://u:p@localhost/db"
flavor = "{flavor}"
[target]
url = "http://localhost:9200"
[sync.users]
table = "public.users"
index = "users"
"#
            ))
            .unwrap()
        };
        let lag = |flavor: &str, current: &Position, confirmed: &Position| {
            let project = position_projection(&config(flavor)).expect("streams project");
            let metrics = pg2osync_engine::metrics::Metrics::default();
            metrics.report_positions();
            metrics.set_current_position(project(current).expect("projects"));
            metrics.set_confirmed_position(project(confirmed).expect("projects"));
            let out = metrics.render("s");
            out.lines()
                .find_map(|l| l.strip_prefix("pg2osync_position_lag{source=\"s\"} "))
                .map(str::to_string)
                .unwrap_or_else(|| panic!("no lag line in {out}"))
        };

        let current: Lsn = "1/10".parse().unwrap();
        let confirmed: Lsn = "0/FFFFFFF0".parse().unwrap();
        assert_eq!(
            lag("postgres", &current.to_position(), &confirmed.to_position()),
            "32",
            "WAL bytes, carried across the 4 GiB boundary"
        );

        use pg2osync_source_mysql::catalog::{pack_coordinate, position};
        let current = position("binlog.000005", 120);
        let confirmed = position("binlog.000004", 900);
        assert_eq!(
            lag("mysql", &current, &confirmed),
            (pack_coordinate("binlog.000005", 120) - pack_coordinate("binlog.000004", 900))
                .to_string(),
            "the packed coordinate, so a rotation reads as a jump in the high half"
        );
    }

    #[test]
    fn a_postgres_position_is_shown_as_an_lsn() {
        let lsn: Lsn = "0/1B4F2A8".parse().unwrap();
        assert_eq!(render_lsn(&lsn.to_position()), "0/1B4F2A8");
        assert_eq!(
            render_lsn(&Position::from_bytes(vec![1, 2])),
            "0102",
            "never a made-up LSN"
        );
    }

    #[test]
    fn an_element_parent_resolves_to_the_fan_out_field() {
        let cfg: AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u:p@localhost/db"
[target]
url = "http://localhost:9200"
[sync.customers]
table = "public.customers"
index = "shop"
id = "customer-{id}"
[sync.customers.join]
field = "relation"
name = "customer"
[sync.links]
table = "public.links"
index = "shop"
id = "link-{id}"
[sync.links.fan_out]
field = "customer_ids"
by = ","
id = "link-{id}-{customer_ids}"
[sync.links.join]
field = "relation"
name = "link"
parent = "{element}"
"#,
        )
        .expect("parses");
        let joins = joins(&cfg).expect("resolves");
        let parent = joins
            .for_table("public", "links")
            .expect("the child has a rule")
            .parent
            .as_ref()
            .expect("it names its parent");
        assert!(parent.element);
        assert_eq!(
            parent.column, "customer_ids",
            "the element arrives under the fan-out field's name"
        );
        assert!(
            !parent.key_column,
            "a delimited list is not part of any key"
        );
        assert!(
            matches!(&parent.id, ParentId::Template(t) if t.render_from_pk(&serde_json::json!("7"))
                .expect("renders") == "customer-7"),
            "the element is rendered with the parent section's own id rule"
        );
        let fan = fan_outs(&cfg).expect("resolves");
        assert_eq!(
            fan.for_table("public", "links")
                .expect("the section fans")
                .by
                .as_deref(),
            Some(",")
        );
    }

    #[test]
    fn checkpoints_from_another_stream_are_rejected() {
        let expected = StreamId {
            source: SOURCE_POSTGRES.into(),
            stream: "slot_a".into(),
            publication: "pub".into(),
        };
        let stored = Checkpoint {
            stream: StreamId {
                source: SOURCE_POSTGRES.into(),
                stream: "slot_b".into(),
                publication: "pub".into(),
            },
            ordering: Lsn(42).to_position(),
            position: "0/2A".into(),
            generation: None,
        };
        assert!(usable_checkpoint(Some(stored.clone()), &expected).is_none());
        let mut same = stored;
        same.stream.stream = "slot_a".into();
        assert!(usable_checkpoint(Some(same), &expected).is_some());
    }

    /// A source that is up on the `n`th attempt, counting the attempts.
    fn flaky(
        failures: usize,
        error: impl Fn() -> anyhow::Error,
    ) -> impl FnMut() -> std::future::Ready<Result<&'static str>> {
        let mut seen = 0usize;
        move || {
            seen += 1;
            std::future::ready(if seen > failures {
                Ok("ready")
            } else {
                Err(error())
            })
        }
    }

    fn unreachable_source() -> anyhow::Error {
        anyhow::Error::new(pg2osync_source::SourceError::Connect {
            context: "connection failed".into(),
            source: None,
        })
        .context("cannot connect to source PostgreSQL")
    }

    fn quick() -> ReconnectPolicy {
        ReconnectPolicy {
            max_attempts: 5,
            base_backoff_ms: 1,
        }
    }

    fn metrics() -> SharedMetrics {
        pg2osync_engine::metrics::Registry::default().register("t")
    }

    #[test]
    fn only_being_unable_to_reach_something_is_waited_out() {
        assert!(worth_retrying_setup(&unreachable_source()));
        assert!(worth_retrying_setup(&anyhow::Error::new(
            pg2osync_source_mysql::MySqlError::connect(
                "mysql admin connection failed",
                std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
            )
        )));
        assert!(worth_retrying_setup(&anyhow::Error::new(
            pg2osync_core::CoreError::SinkTransient("http status 503".into())
        )));

        // the server answered, and it answers the same on every attempt
        assert!(!worth_retrying_setup(&anyhow::Error::new(
            pg2osync_source::SourceError::Refused {
                context: "password authentication failed for user \"repl\"".into(),
                source: None,
            }
        )));
        assert!(!worth_retrying_setup(&anyhow::Error::new(
            pg2osync_source_mysql::MySqlError::connect(
                "mysql admin connection failed",
                pg2osync_source_mysql::MySqlError::auth("access denied for user 'repl'"),
            )
        )));
        assert!(!worth_retrying_setup(&anyhow::Error::new(
            pg2osync_source::SourceError::Catalog {
                context: "relation \"public.orders\" does not exist".into(),
                source: None,
            }
        )));
        assert!(!worth_retrying_setup(&anyhow::Error::new(
            pg2osync_source::SourceError::Config("public.orders has no REPLICA IDENTITY".into())
        )));
        assert!(!worth_retrying_setup(&anyhow::Error::new(
            pg2osync_core::CoreError::Sink("mapping is not valid".into())
        )));
        // where the streaming rule gives an unclassified failure the benefit of
        // the doubt, setup refuses to: nothing has claimed it could recover
        assert!(!worth_retrying_setup(&anyhow::anyhow!("something else")));
    }

    #[tokio::test]
    async fn a_source_that_is_down_at_startup_is_waited_for() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let ready = setup_with_retry(quick(), &metrics, &shutdown, flaky(3, unreachable_source))
            .await
            .expect("the fourth attempt found it up");
        assert_eq!(ready, Some("ready"));
        assert_eq!(metrics.reconnects_total.load(Ordering::Relaxed), 3);
        assert_ne!(
            metrics.state(),
            SourceState::Halted,
            "a source that came up was never halted"
        );
    }

    #[tokio::test]
    async fn a_permanent_rejection_is_not_waited_out() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let refused = || {
            anyhow::Error::new(pg2osync_source::SourceError::Config(
                "public.orders has no primary key".into(),
            ))
        };
        let error = setup_with_retry(quick(), &metrics, &shutdown, flaky(99, refused))
            .await
            .expect_err("a configuration nothing can satisfy halts the source");
        assert!(format!("{error:#}").contains("no primary key"), "{error:#}");
        assert_eq!(
            metrics.reconnects_total.load(Ordering::Relaxed),
            0,
            "the first attempt is the last one"
        );
    }

    #[tokio::test]
    async fn a_source_that_never_comes_up_halts_like_a_stream_that_never_reconnects() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let policy = ReconnectPolicy {
            max_attempts: 2,
            base_backoff_ms: 1,
        };
        let error = setup_with_retry(policy, &metrics, &shutdown, flaky(99, unreachable_source))
            .await
            .expect_err("the policy ran out");
        assert!(
            format!("{error:#}").contains("giving up after 3 consecutive attempts"),
            "{error:#}"
        );
    }

    #[tokio::test]
    async fn a_shutdown_mid_backoff_does_not_wait_it_out() {
        let metrics = metrics();
        let (tx, shutdown) = watch::channel(false);
        let policy = ReconnectPolicy {
            max_attempts: 100,
            // long enough that finishing one sleep would outlast the test
            base_backoff_ms: 30_000,
        };
        let stopping = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            tx.send(true).expect("the receiver is in the retry loop");
        });
        let ready: Option<&str> =
            setup_with_retry(policy, &metrics, &shutdown, flaky(99, unreachable_source))
                .await
                .expect("a drain is not a failure");
        assert!(ready.is_none(), "the source stopped instead of starting");
        stopping.await.expect("the signal task");
    }

    #[tokio::test(start_paused = true)]
    async fn stream_shutdown_mid_backoff_returns_immediately() {
        let metrics = metrics();
        let (tx, shutdown) = watch::channel(false);
        let policy = ReconnectPolicy {
            max_attempts: 100,
            base_backoff_ms: 30_000,
        };
        let stopping = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            tx.send(true).expect("receiver in reconnect loop");
        });
        let started = tokio::time::Instant::now();
        stream_with_reconnect(policy, metrics.clone(), &shutdown, None, |_| {
            Box::pin(async { Err(anyhow::anyhow!("transient stream error")) })
        })
        .await
        .expect("shutdown ends reconnect loop cleanly");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "reconnect backoff did not exit on shutdown: {:?}",
            started.elapsed()
        );
        assert_eq!(metrics.state(), SourceState::Stopped);
        stopping.await.expect("signal task");
    }

    #[tokio::test(start_paused = true)]
    async fn stream_slot_lost_recovers_immediately_and_halts_when_unrecoverable() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let policy = ReconnectPolicy {
            max_attempts: 5,
            base_backoff_ms: 30_000,
        };
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let started = tokio::time::Instant::now();
        let err = stream_with_reconnect(policy, metrics.clone(), &shutdown, None, move |_| {
            let n = calls_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    Ok(AttemptEnd::SlotLost {
                        error: anyhow::Error::from(pg2osync_source::SourceError::SlotLost(
                            "slot lost".into(),
                        )),
                    })
                } else {
                    Err(anyhow::Error::from(pg2osync_source::SourceError::SlotLost(
                        "insufficient privilege to drop slot".into(),
                    )))
                }
            })
        })
        .await
        .expect_err("unrecoverable SlotLost must stop instead of retrying forever");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "first SlotLost recovery waited for backoff: {:?}",
            started.elapsed()
        );
        assert!(format!("{err:#}").contains("insufficient privilege"));
    }

    #[tokio::test]
    async fn stream_with_reconnect_stops_without_retrying_when_lease_is_taken_over() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let sink = Arc::new(crate::lease::tests_support::MockLeaseSink::new());
        let holder = crate::lease::hold_with_metrics(
            sink.clone(),
            pg2osync_core::checkpoint::StreamId {
                source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
                stream: "s".into(),
                publication: "p".into(),
            },
            std::time::Duration::from_millis(50),
            Some(metrics.clone()),
        );
        let handle = holder.handle();
        handle.wait_held_or_lost().await.expect("initial lease");
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let sink_ref = sink.clone();
        let policy = ReconnectPolicy {
            max_attempts: 10,
            base_backoff_ms: 1,
        };
        let err = stream_with_reconnect(policy, metrics, &shutdown, Some(handle), move |_| {
            let calls_ref = calls_ref.clone();
            let sink_ref = sink_ref.clone();
            Box::pin(async move {
                calls_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                sink_ref.set_hang(true);
                tokio::time::sleep(std::time::Duration::from_millis(220)).await;
                sink_ref.take_over("other-owner");
                sink_ref.set_hang(false);
                Err(anyhow::anyhow!("lease fenced"))
            })
        })
        .await
        .expect_err("taken-over lease must stop the run loop");
        assert!(err.to_string().contains("other-owner"), "{err:#}");
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "run loop must not reconnect after another owner took the lease"
        );
        holder.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_waits_for_a_missing_target_without_using_up_its_attempts() {
        let (_tx, shutdown) = watch::channel(false);
        let policy = ReconnectPolicy {
            max_attempts: 2,
            base_backoff_ms: 1000,
        };
        let start = |answer: &'static str, fails: usize| {
            let mut asked = 0;
            move || {
                asked += 1;
                let result = if asked > fails {
                    Ok(asked)
                } else {
                    Err(anyhow::Error::from(
                        pg2osync_core::CoreError::SinkTransient(answer.into()),
                    ))
                };
                std::future::ready(result)
            }
        };
        let metrics = metrics();
        let away = start("http request failed: connection refused", 40);
        let started = setup_with_retry(policy, &metrics, &shutdown, away)
            .await
            .expect("waited");
        assert_eq!(started, Some(41));
        // an answer that refuses the credentials is not an absent target
        let refused = start("target is not reachable: status 401 Unauthorized", 40);
        assert!(
            setup_with_retry(policy, &metrics, &shutdown, refused)
                .await
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswering_target_does_not_use_up_the_reconnect_attempts() {
        let (stop, shutdown) = watch::channel(false);
        let policy = ReconnectPolicy {
            max_attempts: 1,
            base_backoff_ms: 500,
        };
        let failing = |why: &'static str, stop: watch::Sender<bool>| {
            let mut asked = 0;
            move |_| {
                asked += 1;
                if asked > 20 {
                    stop.send_replace(true);
                }
                let error = pg2osync_core::CoreError::SinkTransient(why.into());
                Box::pin(std::future::ready(Err(anyhow::Error::from(error))))
                    as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
            }
        };
        let away = failing(
            "bulk request failed: connection refused",
            watch::channel(false).0,
        );
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(3600),
            stream_with_reconnect(policy, metrics(), &shutdown, None, away),
        )
        .await;
        assert!(waited.is_err(), "still asking after an hour: {waited:?}");
        let broken = failing("bulk: http 500", stop.clone());
        assert!(
            stream_with_reconnect(policy, metrics(), &shutdown, None, broken)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn stream_with_reconnect_waits_for_reclaim_without_burning_retries() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let sink = Arc::new(crate::lease::tests_support::MockLeaseSink::new());
        let holder = crate::lease::hold_with_metrics(
            sink.clone(),
            pg2osync_core::checkpoint::StreamId {
                source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
                stream: "s".into(),
                publication: "p".into(),
            },
            std::time::Duration::from_millis(50),
            Some(metrics.clone()),
        );
        let handle = holder.handle();
        handle.wait_held_or_lost().await.expect("initial lease");
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let sink_ref = sink.clone();
        // Only 0 retries allowed: recovery from a fence must not burn this budget.
        let policy = ReconnectPolicy {
            max_attempts: 0,
            base_backoff_ms: 1,
        };
        let res = stream_with_reconnect(policy, metrics, &shutdown, Some(handle), move |_| {
            let calls_ref = calls_ref.clone();
            let sink_ref = sink_ref.clone();
            Box::pin(async move {
                let n = calls_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 0 {
                    sink_ref.set_hang(true);
                    tokio::time::sleep(std::time::Duration::from_millis(220)).await;
                    sink_ref.set_hang(false);
                    Err(anyhow::anyhow!("lease fenced"))
                } else {
                    Ok(AttemptEnd::Shutdown)
                }
            })
        })
        .await;
        res.expect("run loop must wait for reclaim and resume automatically");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        holder.release().await;
    }

    #[tokio::test]
    async fn stream_with_reconnect_exits_immediately_when_idle_and_lease_is_taken_over() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let sink = Arc::new(crate::lease::tests_support::MockLeaseSink::new());
        let holder = crate::lease::hold_with_metrics(
            sink.clone(),
            pg2osync_core::checkpoint::StreamId {
                source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
                stream: "s".into(),
                publication: "p".into(),
            },
            std::time::Duration::from_millis(50),
            Some(metrics.clone()),
        );
        let handle = holder.handle();
        handle.wait_held_or_lost().await.expect("initial lease");
        let sink_ref = sink.clone();
        tokio::spawn(async move {
            sink_ref.set_hang(true);
            tokio::time::sleep(std::time::Duration::from_millis(220)).await;
            sink_ref.take_over("idle-other");
            sink_ref.set_hang(false);
        });
        let policy = ReconnectPolicy {
            max_attempts: 10,
            base_backoff_ms: 1,
        };
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            stream_with_reconnect(policy, metrics, &shutdown, Some(handle), |_| {
                Box::pin(async { std::future::pending().await })
            }),
        )
        .await
        .expect("idle run loop must exit promptly when lease is taken over")
        .expect_err("must return takeover error");
        assert!(err.to_string().contains("idle-other"), "{err:#}");
        holder.release().await;
    }

    #[tokio::test]
    async fn configuration_error_never_starts_lease_acquisition() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "slot".into(),
            publication: "pub".into(),
        };
        let sink = Arc::new(crate::lease::tests_support::MockLeaseSink::new());
        sink.write_lease(&pg2osync_core::checkpoint::Lease {
            stream: stream.clone(),
            run: "foreign-run".into(),
            counter: 7,
            interval_ms: 5000,
            holder: "other-pod".into(),
            refreshed_at_epoch: 1_764_000_000,
            released: false,
        })
        .await
        .expect("seed foreign lease");
        let reads_before = sink.lease_reads();
        let deferred = crate::lease::DeferredLease::new(
            sink.clone(),
            stream,
            std::time::Duration::from_secs(5),
            Some(metrics.clone()),
            crate::lease::StreamStateProbe::default(),
            crate::lease::WaitMode::WaitForever,
        );

        let prepared = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let prepared_flag = prepared.clone();
        let err = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            preflight_then_lease_then_prepare(
                ReconnectPolicy {
                    max_attempts: 3,
                    base_backoff_ms: 100,
                },
                &metrics,
                &shutdown,
                sink.clone(),
                Some(deferred),
                || async {
                    Err::<(), _>(anyhow::anyhow!(
                        "table requires ALTER TABLE tenanted REPLICA IDENTITY FULL"
                    ))
                },
                |_, _, _| {
                    prepared_flag.store(true, Ordering::SeqCst);
                    async { panic!("mutating setup must not run when preflight fails") }
                },
            ),
        )
        .await
        .expect("preflight must not wait for the foreign lease")
        .err()
        .expect("preflight must refuse immediately");
        assert!(
            err.to_string().contains("REPLICA IDENTITY FULL"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            sink.lease_reads(),
            reads_before,
            "lease task must not start or read metadata when preflight fails"
        );
        assert!(
            !prepared.load(Ordering::SeqCst),
            "mutating setup must not have started"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_instance_does_not_mutate_source_before_holding_lease() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "slot".into(),
            publication: "pub".into(),
        };
        let sink = Arc::new(crate::lease::tests_support::MockLeaseSink::new());
        let holder1 = crate::lease::hold(
            sink.clone(),
            stream.clone(),
            std::time::Duration::from_secs(5),
        );
        // Advance paused clock so holder1 completes its immediate acquire.
        for _ in 0..5 {
            tokio::task::yield_now().await;
            tokio::time::advance(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(holder1.handle().status(), crate::lease::LeaseStatus::Held);
        let deferred = crate::lease::DeferredLease::new(
            sink.clone(),
            stream,
            std::time::Duration::from_secs(5),
            Some(metrics.clone()),
            crate::lease::StreamStateProbe::default(),
            crate::lease::WaitMode::WaitForever,
        );
        let preflight_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let prepare_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pf = preflight_calls.clone();
        let pr = prepare_calls.clone();
        let metrics2 = metrics.clone();
        let shutdown2 = shutdown.clone();
        let sink2 = sink.clone();
        let mut task = tokio::spawn(async move {
            preflight_then_lease_then_prepare(
                ReconnectPolicy {
                    max_attempts: 3,
                    base_backoff_ms: 10,
                },
                &metrics2,
                &shutdown2,
                sink2,
                Some(deferred),
                || {
                    pf.fetch_add(1, Ordering::SeqCst);
                    async { Ok::<(), anyhow::Error>(()) }
                },
                |_, _, lease_handle| {
                    pr.fetch_add(1, Ordering::SeqCst);
                    async move {
                        ensure_lease_held(lease_handle.as_ref(), "bootstrap publication")?;
                        ensure_lease_held(
                            lease_handle.as_ref(),
                            "create or replace replication slot",
                        )
                    }
                },
            )
            .await
        });

        for _ in 0..10 {
            tokio::task::yield_now().await;
            tokio::time::advance(std::time::Duration::from_millis(500)).await;
        }
        assert_eq!(preflight_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            prepare_calls.load(Ordering::SeqCst),
            0,
            "waiting instance must not create or drop slots/publications before acquiring lease"
        );
        assert!(
            !task.is_finished(),
            "waiting instance must remain blocked while first holder owns lease"
        );

        holder1.release().await;
        for _ in 0..20 {
            if task.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
        }
        let ready = (&mut task)
            .await
            .expect("task joins cleanly")
            .expect("second instance acquires lease and prepares");
        let (_, _, holder2) = ready.expect("expected active holder");
        assert_eq!(prepare_calls.load(Ordering::SeqCst), 1);
        if let Some(h) = holder2 {
            h.release().await;
        }
    }

    #[test]
    fn postgres_generation_raise_resets_durable_and_clamps_feedback() {
        let (ack_tx, ack_rx) = watch::channel(Some(Lsn(1000).to_position()));
        let durable = DurablePosition::default();
        durable.store(Lsn(1000).to_position());

        // Raising generation on a lower-LSN server (durable 1000, new server 500)
        // clears both ack and durable positions so WAL feedback stays <= 500.
        reset_durable_if_new_generation(0, 1, Some(Lsn(500)), &ack_tx, &durable);

        assert!(ack_rx.borrow().is_none());
        assert!(durable.get().is_none());
        let sub = durable.subscribe();
        assert_eq!(
            pg2osync_source::runner::feedback_lsn(Lsn(600), Some(&sub)),
            Lsn(0),
            "feedback must stay at or below start LSN 500 until new writes commit"
        );
    }

    struct RejectOrTransientSink {
        mode: std::sync::atomic::AtomicU8, // 0 = permanent reject, 1 = transient, 2 = ok
        writes: std::sync::atomic::AtomicUsize,
    }

    impl RejectOrTransientSink {
        fn new(mode: u8) -> Self {
            Self {
                mode: std::sync::atomic::AtomicU8::new(mode),
                writes: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl Sink for RejectOrTransientSink {
        async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            _: &str,
            _: &[(String, Option<String>)],
        ) -> Result<Vec<Option<serde_json::Value>>, pg2osync_core::CoreError> {
            Ok(vec![])
        }
        async fn write(
            &self,
            batch: Vec<pg2osync_core::sink::LsnOp>,
        ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
            let n = self.writes.fetch_add(1, Ordering::SeqCst);
            match self.mode.load(Ordering::SeqCst) {
                0 => {
                    let first = batch.into_iter().next().expect("non-empty batch");
                    let (index, doc_id) = match &first.op {
                        pg2osync_core::sink::DocumentOp::Upsert { index, id, .. } => {
                            (index.clone(), id.clone())
                        }
                        _ => ("unknown".into(), "unknown".into()),
                    };
                    Ok(pg2osync_core::sink::SinkAck {
                        max_position: None,
                        rejected: vec![pg2osync_core::sink::Rejection {
                            index,
                            doc_id,
                            reason: "mapper_parsing_exception: failed to parse field [payload.arr]"
                                .into(),
                            position: first.position.clone(),
                            source_table: Some("public.items_rich".into()),
                            op: first.op,
                        }],
                    })
                }
                1 if n == 0 => Err(pg2osync_core::CoreError::SinkTransient(
                    "http 503 service unavailable".into(),
                )),
                _ => Ok(pg2osync_core::sink::SinkAck::written(
                    batch.last().and_then(|op| op.position.clone()),
                )),
            }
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
        async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn read_checkpoint(
            &self,
            _: &StreamId,
        ) -> Result<Option<Checkpoint>, pg2osync_core::CoreError> {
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
            _: &StreamId,
        ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError> {
            Ok(None)
        }
        async fn clear_lease(&self, _: &StreamId) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn health(&self) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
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
            Ok((vec![], 0))
        }
        async fn clear_reject(&self, _: &str) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn read_lease_guarded(
            &self,
            s: &StreamId,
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
        ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError> {
            pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
        }
        async fn clear_lease_if_owner(
            &self,
            s: &StreamId,
            r: &str,
        ) -> Result<bool, pg2osync_core::CoreError> {
            pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
        }
        fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
        fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
        async fn read_state(
            &self,
            _key: &str,
        ) -> Result<Option<serde_json::Value>, pg2osync_core::CoreError> {
            Ok(None)
        }
        async fn write_state(
            &self,
            _key: &str,
            _doc: &serde_json::Value,
        ) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn list_state(
            &self,
        ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::CoreError> {
            Ok(Vec::new())
        }
        async fn resolve_indices_with_base(
            &self,
            _index: &str,
        ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::CoreError> {
            Ok(Vec::new())
        }
        async fn write_index_version_base(
            &self,
            _index: &str,
            _version_base: u64,
        ) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
    }

    async fn run_engine_attempt(
        sink: Arc<dyn Sink>,
        in_load: bool,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<AttemptEnd> {
        let cfg = pg2osync_engine::EngineConfig {
            batch_size: 1,
            checkpoint_interval_ms: 100,
            ..pg2osync_engine::EngineConfig::default()
        };
        let (events_tx, events_rx) = pg2osync_core::event_channel(16, EVENT_QUEUE_BYTES);
        let (copy_tx, copy_rx) = pg2osync_core::event_channel(16, COPY_QUEUE_BYTES);
        let (ack_tx, _) = watch::channel(None);
        let (load_done_tx, mut load_done_rx) = watch::channel(0u64);
        let (_settings_tx, settings_rx) = cfg.settings_channel();
        let (_rules_tx, rules_rx) = watch::channel(Arc::new(pg2osync_engine::RuleSet {
            mapping: pg2osync_engine::mapping::TableMapping::from_pairs([(
                ("public".to_string(), "items_rich".to_string()),
                "items_rich".to_string(),
            )]),
            ..Default::default()
        }));
        let ctx = Arc::new(PipelineCtx {
            sink,
            rules: rules_rx,
            cfg,
            settings: settings_rx,
            ack_tx,
            load_done_tx,
            metrics: metrics(),
            project_position: None,
            generation: Some(0),
        });
        let stream_id = StreamId {
            source: SOURCE_POSTGRES.into(),
            stream: "slot".into(),
            publication: "pub".into(),
        };
        let render: PositionRenderer = Arc::new(|p| p.to_hex());
        let engine = spawn_engine(
            events_rx,
            copy_rx,
            ctx,
            stream_id,
            render.clone(),
            render,
            DurablePosition::default(),
            shutdown_rx.clone(),
        );
        let ev = ChangeEvent::Row(pg2osync_core::event::RowChange {
            schema: "public".into(),
            table: "items_rich".into(),
            kind: pg2osync_core::event::RowKind::Insert {
                pk: serde_json::json!(42),
                doc: serde_json::json!({"id": 42}),
            },
            version: Some(1),
        });
        if in_load {
            copy_tx.send(ev).await.unwrap();
            let _ = copy_tx.send(ChangeEvent::LoadMark(1)).await;
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                load_done_rx.wait_for(|w| *w >= 1),
            )
            .await
            .expect("load_done_rx timed out waiting for engine/sink to finish or halt");
            drop(copy_tx);
            drop(events_tx);
        } else {
            drop(copy_tx);
            events_tx
                .send(ChangeEvent::Transaction(
                    pg2osync_core::event::TransactionBoundary::Begin {
                        position: Lsn(10).to_position(),
                    },
                ))
                .await
                .unwrap();
            let _ = events_tx.send(ev).await;
            let _ = events_tx
                .send(ChangeEvent::Transaction(
                    pg2osync_core::event::TransactionBoundary::Commit {
                        position: Some(Lsn(10).to_position()),
                        commit_ts_micros: 0,
                    },
                ))
                .await;
            // Wait until the engine stops on a quiet stream before dropping sender.
            tokio::time::timeout(std::time::Duration::from_secs(5), events_tx.closed())
                .await
                .expect("engine timed out keeping events_rx open after sink stopped");
            drop(events_tx);
        }
        let joined = tokio::time::timeout(std::time::Duration::from_secs(5), engine)
            .await
            .expect("engine task did not exit after channels closed");
        if let Ok(Err(e)) = joined {
            return Err(anyhow::Error::from(e).context("engine stopped"));
        }
        Ok(AttemptEnd::Shutdown)
    }

    #[tokio::test]
    async fn permanent_rejection_in_first_load_halts_after_one_attempt_with_reason() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_ref = attempts.clone();
        let sink = Arc::new(RejectOrTransientSink::new(0));
        let sink_ref = sink.clone();
        let shutdown_ref = shutdown.clone();
        let err = stream_with_reconnect(quick(), metrics.clone(), &shutdown, None, move |_| {
            let attempts_ref = attempts_ref.clone();
            let sink_ref = sink_ref.clone();
            let shutdown = shutdown_ref.clone();
            Box::pin(async move {
                attempts_ref.fetch_add(1, Ordering::SeqCst);
                run_engine_attempt(sink_ref, true, shutdown).await
            })
        })
        .await
        .expect_err("permanent rejection must halt");
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "must not retry or reload"
        );
        assert_eq!(sink.writes.load(Ordering::SeqCst), 1);
        assert_eq!(metrics.state(), SourceState::Halted);
        let msg = format!("{err:#}");
        assert!(msg.contains("items_rich/42"), "{msg}");
        assert!(msg.contains("mapper_parsing_exception"), "{msg}");
        assert!(msg.contains("on_permanent_rejection"), "{msg}");
    }

    #[tokio::test]
    async fn permanent_rejection_in_stream_halts_after_one_attempt_with_reason() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_ref = attempts.clone();
        let sink = Arc::new(RejectOrTransientSink::new(0));
        let sink_ref = sink.clone();
        let shutdown_ref = shutdown.clone();
        let err = stream_with_reconnect(quick(), metrics.clone(), &shutdown, None, move |_| {
            let attempts_ref = attempts_ref.clone();
            let sink_ref = sink_ref.clone();
            let shutdown = shutdown_ref.clone();
            Box::pin(async move {
                attempts_ref.fetch_add(1, Ordering::SeqCst);
                run_engine_attempt(sink_ref, false, shutdown).await
            })
        })
        .await
        .expect_err("permanent rejection must halt");
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "must not retry");
        assert_eq!(sink.writes.load(Ordering::SeqCst), 1);
        assert_eq!(metrics.state(), SourceState::Halted);
        let msg = format!("{err:#}");
        assert!(msg.contains("items_rich/42"), "{msg}");
        assert!(msg.contains("mapper_parsing_exception"), "{msg}");
        assert!(msg.contains("on_permanent_rejection"), "{msg}");
    }

    #[tokio::test]
    async fn transient_sink_error_is_still_retried() {
        let metrics = metrics();
        let (_tx, shutdown) = watch::channel(false);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_ref = attempts.clone();
        let sink = Arc::new(RejectOrTransientSink::new(1));
        let sink_ref = sink.clone();
        let shutdown_ref = shutdown.clone();
        stream_with_reconnect(quick(), metrics.clone(), &shutdown, None, move |_| {
            let attempts_ref = attempts_ref.clone();
            let sink_ref = sink_ref.clone();
            let shutdown = shutdown_ref.clone();
            Box::pin(async move {
                attempts_ref.fetch_add(1, Ordering::SeqCst);
                run_engine_attempt(sink_ref, true, shutdown).await
            })
        })
        .await
        .expect("transient sink error must retry and recover on second attempt");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(sink.writes.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn worth_retrying_stops_only_for_halts_and_non_retryable_source_errors() {
        use pg2osync_core::error::{CoreError, HaltReason};
        assert!(!worth_retrying(&anyhow::Error::from(CoreError::halted(
            HaltReason::PermanentRejection {
                index: "users".into(),
                doc_id: "1".into(),
                reason: "mapper_parsing_exception".into(),
                policy: "halt".into(),
            }
        ))));
        assert!(!worth_retrying(&anyhow::Error::from(CoreError::halted(
            HaltReason::QuarantineLimitReached {
                quarantined: 100,
                max_rejects: 100,
                index: "users".into(),
                doc_id: "1".into(),
                reason: "mapper_parsing_exception".into(),
                policy: "quarantine".into(),
            }
        ))));
        assert!(!worth_retrying(&anyhow::Error::from(CoreError::halted(
            HaltReason::LeaseLost {
                reason: "taken over".into(),
            }
        ))));
        assert!(worth_retrying(&anyhow::Error::from(
            CoreError::SinkTransient("http 503".into())
        )));
        assert!(worth_retrying(&anyhow::Error::from(CoreError::SinkAuth(
            "http 401".into()
        ))));
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_stream_error_resets_failure_streak_but_long_load_does_not() {
        let policy = ReconnectPolicy {
            max_attempts: 2,
            base_backoff_ms: 1000,
        };

        // Load finished but replication handshake never succeeded: must keep counting.
        let (_tx1, shutdown1) = watch::channel(false);
        let calls1 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls1_ref = calls1.clone();
        let err1 = stream_with_reconnect(policy, metrics(), &shutdown1, None, move |since| {
            calls1_ref.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                since.mark_load_done();
                tokio::time::advance(std::time::Duration::from_secs(60)).await;
                Err(unreachable_source())
            })
        })
        .await
        .expect_err("failing before handshake must give up");
        assert_eq!(calls1.load(Ordering::SeqCst), 3);
        assert!(format!("{err1:#}").contains("giving up after 3 consecutive source failures"));

        // Handshake succeeded but initial load never finished: must keep counting.
        let (_tx2, shutdown2) = watch::channel(false);
        let calls2 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls2_ref = calls2.clone();
        let err2 = stream_with_reconnect(policy, metrics(), &shutdown2, None, move |since| {
            calls2_ref.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                since.mark_connected();
                tokio::time::advance(std::time::Duration::from_secs(60)).await;
                Err(unreachable_source())
            })
        })
        .await
        .expect_err("failing long load after handshake must give up");
        assert_eq!(calls2.load(Ordering::SeqCst), 3);
        assert!(format!("{err2:#}").contains("giving up after 3 consecutive source failures"));

        // Short stream followed by a long engine drain: frozen clock must not reset.
        let (_tx3, shutdown3) = watch::channel(false);
        let calls3 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls3_ref = calls3.clone();
        let err3 = stream_with_reconnect(policy, metrics(), &shutdown3, None, move |since| {
            calls3_ref.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                since.mark_load_done();
                since.mark_connected();
                tokio::time::advance(std::time::Duration::from_secs(5)).await;
                since.freeze();
                tokio::time::advance(std::time::Duration::from_secs(60)).await;
                Err(unreachable_source())
            })
        })
        .await
        .expect_err("drain time after stream end must not reset failure streak");
        assert_eq!(calls3.load(Ordering::SeqCst), 3);
        assert!(format!("{err3:#}").contains("giving up after 3 consecutive source failures"));

        // Both load done and handshake succeeded, idle stream healthy for 60s then fails:
        // resets the streak even on Err (gives up at attempt 4 instead of 3).
        let (_tx4, shutdown4) = watch::channel(false);
        let calls4 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls4_ref = calls4.clone();
        let err4 = stream_with_reconnect(policy, metrics(), &shutdown4, None, move |since| {
            let n = calls4_ref.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                match n {
                    0 => {
                        since.mark_load_done();
                        tokio::time::advance(std::time::Duration::from_secs(60)).await;
                        Err(unreachable_source())
                    }
                    1 => {
                        since.mark_load_done();
                        since.mark_connected();
                        tokio::time::advance(std::time::Duration::from_secs(60)).await;
                        Err(unreachable_source())
                    }
                    _ => Err(unreachable_source()),
                }
            })
        })
        .await
        .expect_err("fresh streak of three failures must give up");
        assert_eq!(
            calls4.load(Ordering::SeqCst),
            4,
            "attempt 1's healthy stream error must reset the streak (without reset it gives up at 3)"
        );
        assert!(format!("{err4:#}").contains("giving up after 3 consecutive source failures"));
    }

    struct MemoryStateSink {
        checkpoint: std::sync::Mutex<Option<Checkpoint>>,
        state: std::sync::Mutex<HashMap<String, serde_json::Value>>,
        fail_clear: bool,
    }

    impl MemoryStateSink {
        fn new() -> Self {
            Self {
                checkpoint: std::sync::Mutex::new(None),
                state: std::sync::Mutex::new(HashMap::new()),
                fail_clear: false,
            }
        }
    }

    #[async_trait::async_trait]
    impl Sink for MemoryStateSink {
        async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            _: &str,
            _: &[(String, Option<String>)],
        ) -> Result<Vec<Option<serde_json::Value>>, pg2osync_core::CoreError> {
            Ok(vec![])
        }
        async fn write(
            &self,
            batch: Vec<pg2osync_core::sink::LsnOp>,
        ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
            Ok(pg2osync_core::sink::SinkAck::written(
                batch.last().and_then(|op| op.position.clone()),
            ))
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
        async fn write_checkpoint(&self, cp: &Checkpoint) -> Result<(), pg2osync_core::CoreError> {
            *self.checkpoint.lock().unwrap() = Some(cp.clone());
            Ok(())
        }
        async fn read_checkpoint(
            &self,
            _: &StreamId,
        ) -> Result<Option<Checkpoint>, pg2osync_core::CoreError> {
            Ok(self.checkpoint.lock().unwrap().clone())
        }
        async fn write_lease(
            &self,
            _: &pg2osync_core::checkpoint::Lease,
        ) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn read_lease(
            &self,
            _: &StreamId,
        ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError> {
            Ok(None)
        }
        async fn clear_lease(&self, _: &StreamId) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
        async fn health(&self) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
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
            s: &StreamId,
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
        ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError> {
            pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
        }
        async fn clear_lease_if_owner(
            &self,
            s: &StreamId,
            r: &str,
        ) -> Result<bool, pg2osync_core::CoreError> {
            pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
        }
        fn set_write_guard(&self, _: pg2osync_core::sink::WriteGuard) {}
        fn set_index_claimer(&self, _: pg2osync_core::sink::IndexClaimer) {}
        async fn read_state(
            &self,
            key: &str,
        ) -> Result<Option<serde_json::Value>, pg2osync_core::CoreError> {
            Ok(self.state.lock().unwrap().get(key).cloned())
        }
        async fn write_state(
            &self,
            key: &str,
            doc: &serde_json::Value,
        ) -> Result<(), pg2osync_core::CoreError> {
            self.state
                .lock()
                .unwrap()
                .insert(key.to_string(), doc.clone());
            Ok(())
        }
        async fn clear_state(&self, key: &str) -> Result<(), pg2osync_core::CoreError> {
            if self.fail_clear {
                return Err(pg2osync_core::CoreError::SinkTransient(
                    "connection reset".into(),
                ));
            }
            self.state.lock().unwrap().remove(key);
            Ok(())
        }
        async fn list_state(
            &self,
        ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::CoreError> {
            Ok(self
                .state
                .lock()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
        async fn resolve_indices_with_base(
            &self,
            _: &str,
        ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::CoreError> {
            Ok(vec![])
        }
        async fn write_index_version_base(
            &self,
            _: &str,
            _: u64,
        ) -> Result<(), pg2osync_core::CoreError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn mysql_restart_after_chunk0_failure_must_not_skip_unstarted_tables() {
        use pg2osync_core::load::{
            LoadCursor, LoadPlan, LoadProgress, load_manifest_key, load_progress_key,
        };
        let stream_id = StreamId {
            source: "mysql".into(),
            stream: "srv1".into(),
            publication: "binlog".into(),
        };
        for tables in [
            vec!["db.a".to_string(), "db.b".to_string()],
            vec!["db.a".to_string(), "db.b".to_string(), "db.c".to_string()],
        ] {
            for cause in ["halt", "kill", "lost_connection"] {
                // Case 1: table 1 finished, table 2 failed in chunk 0 before
                // sink.write_state ran.
                let sink = MemoryStateSink::new();
                write_mysql_load_manifest(
                    &sink,
                    &stream_id,
                    &tables,
                    1,
                    None,
                    Some("mysql-bin.000001@154".into()),
                )
                .await
                .unwrap();
                sink.write_checkpoint(&first_mysql_checkpoint(
                    &stream_id,
                    "mysql-bin.000001",
                    154,
                    0,
                    None,
                ))
                .await
                .unwrap();
                sink.write_state(
                    &load_progress_key(&stream_id, &tables[0]),
                    &LoadProgress {
                        cursor: LoadCursor::After(vec!["10".into()]),
                        finished: true,
                        anchor: None,
                    }
                    .to_doc(),
                )
                .await
                .unwrap();
                let plan = mysql_initial_load_plan(&sink, &stream_id, &tables, true)
                    .await
                    .unwrap();
                assert_eq!(
                    plan,
                    LoadPlan::Full { generation: 0 },
                    "tables={} cause={cause}: table 2 chunk 0 failure must resume load",
                    tables.len()
                );

                // Case 2: table 1 itself failed in chunk 0 before any progress
                // document existed.
                let sink_t1 = MemoryStateSink::new();
                write_mysql_load_manifest(
                    &sink_t1,
                    &stream_id,
                    &tables,
                    1,
                    None,
                    Some("mysql-bin.000001@154".into()),
                )
                .await
                .unwrap();
                sink_t1
                    .write_checkpoint(&first_mysql_checkpoint(
                        &stream_id,
                        "mysql-bin.000001",
                        154,
                        0,
                        None,
                    ))
                    .await
                    .unwrap();
                assert_eq!(
                    mysql_initial_load_plan(&sink_t1, &stream_id, &tables, true)
                        .await
                        .unwrap(),
                    LoadPlan::Full { generation: 0 },
                    "tables={} cause={cause}: table 1 chunk 0 failure must resume load",
                    tables.len()
                );
            }
        }

        let two = vec!["db.a".to_string(), "db.b".to_string()];
        // Crash between writing the manifest and writing first_mysql_checkpoint.
        let between = MemoryStateSink::new();
        write_mysql_load_manifest(&between, &stream_id, &two, 1, None, None)
            .await
            .unwrap();
        assert_eq!(
            mysql_initial_load_plan(&between, &stream_id, &two, false)
                .await
                .unwrap(),
            LoadPlan::Full { generation: 0 }
        );

        // Finished manifest prevents a false reload even if a per-table doc survived.
        let finished = MemoryStateSink::new();
        let mut finished_manifest = pg2osync_core::load::LoadManifest::new_for_tables(&two, None);
        for t in &two {
            let g = finished_manifest.table_generation(t);
            finished_manifest.mark_table_loaded(t, g);
        }
        finished
            .write_state(&load_manifest_key(&stream_id), &finished_manifest.to_doc())
            .await
            .unwrap();
        finished
            .write_state(
                &load_progress_key(&stream_id, "db.a"),
                &LoadProgress {
                    cursor: LoadCursor::After(vec!["10".into()]),
                    finished: true,
                    anchor: None,
                }
                .to_doc(),
            )
            .await
            .unwrap();
        assert_eq!(
            mysql_initial_load_plan(&finished, &stream_id, &two, true)
                .await
                .unwrap(),
            LoadPlan::Complete
        );

        // Adding a table after a finished manifest loads only the new table.
        let three = vec!["db.a".to_string(), "db.b".to_string(), "db.c".to_string()];
        assert_eq!(
            mysql_initial_load_plan(&finished, &stream_id, &three, true)
                .await
                .unwrap(),
            LoadPlan::Tables {
                tables: vec!["db.c".to_string()],
                generation: 0,
            }
        );

        // Upgraded 2.0.1 target with checkpoint, no manifest, and no progress docs
        // cannot prove the load completed (v2.0.1 clears progress docs on finish
        // and writes its checkpoint before chunk 0), so it reloads once (Option A).
        let legacy_clean = MemoryStateSink::new();
        assert_eq!(
            mysql_initial_load_plan(&legacy_clean, &stream_id, &two, true)
                .await
                .unwrap(),
            LoadPlan::Full { generation: 0 }
        );
        // After reconcile persists the manifest and the reload finishes, no later
        // restart reloads again. On 2.0.1 upgrades no sweep_border is set.
        let (pending, from_v201, keep_searchable) = reconcile_mysql_load_manifest(
            &legacy_clean,
            &stream_id,
            &two,
            None,
            None,
            &pg2osync_source_mysql::load::ManifestMutex::default(),
        )
        .await
        .unwrap();
        assert!(from_v201);
        assert!(keep_searchable);
        assert_eq!(pending, two);
        let mut loaded_manifest = pg2osync_core::load::LoadManifest::from_doc(
            &legacy_clean
                .read_state(&load_manifest_key(&stream_id))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        for t in &two {
            assert_eq!(loaded_manifest.table_sweep_border(t), None);
            let g = loaded_manifest.table_generation(t);
            loaded_manifest.mark_table_loaded(t, g);
        }
        legacy_clean
            .write_state(&load_manifest_key(&stream_id), &loaded_manifest.to_doc())
            .await
            .unwrap();
        assert_eq!(
            mysql_initial_load_plan(&legacy_clean, &stream_id, &two, true)
                .await
                .unwrap(),
            LoadPlan::Complete
        );

        // Upgraded 2.0.1 target interrupted between tables is resumed.
        let legacy_partial = MemoryStateSink::new();
        legacy_partial
            .write_state(
                &load_progress_key(&stream_id, "db.a"),
                &LoadProgress {
                    cursor: LoadCursor::After(vec!["10".into()]),
                    finished: true,
                    anchor: None,
                }
                .to_doc(),
            )
            .await
            .unwrap();
        assert_eq!(
            mysql_initial_load_plan(&legacy_partial, &stream_id, &two, true)
                .await
                .unwrap(),
            LoadPlan::Full { generation: 0 }
        );
    }

    #[tokio::test]
    async fn prepare_fresh_mysql_load_aborts_before_manifest_when_clear_fails() {
        let stream_id = StreamId {
            source: "mysql".into(),
            stream: "srv1".into(),
            publication: "binlog".into(),
        };
        let mut sink = MemoryStateSink::new();
        sink.fail_clear = true;
        let tables = vec!["db.a".to_string(), "db.b".to_string()];
        let err = prepare_fresh_mysql_load(
            &sink,
            &stream_id,
            &tables,
            None,
            Some(999),
            &pg2osync_source_mysql::load::ManifestMutex::default(),
        )
        .await
        .expect_err("failed clear_state must abort fresh load setup");
        assert!(format!("{err:#}").contains("connection reset"), "{err:#}");
        assert!(
            sink.read_state(&pg2osync_core::load::load_manifest_key(&stream_id))
                .await
                .unwrap()
                .is_none(),
            "manifest must not be written when clearing stale progress failed"
        );
    }

    #[tokio::test]
    async fn prepare_fresh_mysql_load_picks_gen_above_existing_progress_keys() {
        use pg2osync_core::load::{LoadCursor, LoadManifest, LoadProgress, load_manifest_key};
        let stream_id = StreamId {
            source: "mysql".into(),
            stream: "srv1".into(),
            publication: "binlog".into(),
        };
        let sink = MemoryStateSink::new();
        let old_key = pg2osync_core::load::load_progress_key_gen(&stream_id, "db.a", 3);
        sink.write_state(
            &old_key,
            &LoadProgress {
                cursor: LoadCursor::After(vec!["50".into()]),
                finished: false,
                anchor: Some("mysql-bin.000001@100".into()),
            }
            .to_doc(),
        )
        .await
        .unwrap();
        let tables = vec!["db.a".to_string(), "db.b".to_string()];
        let had_manifest = prepare_fresh_mysql_load(
            &sink,
            &stream_id,
            &tables,
            Some("mysql-bin.000002@200".into()),
            Some(500),
            &pg2osync_source_mysql::load::ManifestMutex::default(),
        )
        .await
        .unwrap();
        assert!(
            !had_manifest,
            "no manifest existed so no sweep border is set"
        );
        let m = LoadManifest::from_doc(
            &sink
                .read_state(&load_manifest_key(&stream_id))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(m.table_generation("db.a") > 3);
        assert!(m.table_generation("db.b") > 3);
        assert_eq!(m.table_sweep_border("db.a"), None);
        assert_eq!(m.table_anchor("db.a"), Some("mysql-bin.000002@200"));
        assert_eq!(m.table_anchor("db.b"), Some("mysql-bin.000002@200"));
    }

    #[tokio::test]
    async fn lost_checkpoint_with_existing_manifest_sets_sweep_border() {
        use pg2osync_core::load::{LoadManifest, load_manifest_key};
        let stream_id = StreamId {
            source: "mysql".into(),
            stream: "srv1".into(),
            publication: "binlog".into(),
        };
        let sink = MemoryStateSink::new();
        let tables = vec!["db.a".to_string(), "db.b".to_string()];
        let mut prev = LoadManifest::new_for_tables(&tables, None);
        for t in &tables {
            let g = prev.table_generation(t);
            prev.mark_table_loaded(t, g);
        }
        sink.write_state(&load_manifest_key(&stream_id), &prev.to_doc())
            .await
            .unwrap();
        let lock = pg2osync_source_mysql::load::ManifestMutex::default();
        let had_manifest = prepare_fresh_mysql_load(
            &sink,
            &stream_id,
            &tables,
            Some("mysql-bin.000005@900".into()),
            Some(900),
            &lock,
        )
        .await
        .unwrap();
        assert!(had_manifest);
        let next = LoadManifest::from_doc(
            &sink
                .read_state(&load_manifest_key(&stream_id))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(next.table_generation("db.a") > prev.table_generation("db.b"));
        assert_eq!(next.table_sweep_border("db.a"), Some(900));
        assert_eq!(next.table_sweep_border("db.b"), Some(900));
        assert_eq!(next.table_anchor("db.a"), Some("mysql-bin.000005@900"));
    }

    #[tokio::test]
    async fn complete_table_in_manifest_keeps_concurrent_remove_and_refuses_stale_entry() {
        use pg2osync_core::load::{LoadManifest, load_manifest_key};
        use pg2osync_source_mysql::load::{ManifestMutex, complete_table_in_manifest};
        let sid = StreamId {
            source: "mysql".into(),
            stream: "s".into(),
            publication: "binlog".into(),
        };
        let mkey = load_manifest_key(&sid);
        let lock = ManifestMutex::default();
        let sink = MemoryStateSink::new();

        let initial = LoadManifest::new_for_tables_from(
            &["db.a".into(), "db.b".into()],
            1,
            None,
            Some("binlog.000001@10".into()),
        );
        let ga = initial.table_generation("db.a");
        sink.write_state(&mkey, &initial.to_doc()).await.unwrap();

        // While A loads, B is removed from the manifest.
        let (after_rm, _, _) = initial.reconcile(&["db.a".into()], None);
        sink.write_state(&mkey, &after_rm.to_doc()).await.unwrap();

        complete_table_in_manifest(
            &sink,
            &mkey,
            &lock,
            "db.a",
            ga,
            Some("binlog.000001@10"),
            None,
        )
        .await
        .unwrap();
        let cur = LoadManifest::from_doc(&sink.read_state(&mkey).await.unwrap().unwrap()).unwrap();
        assert!(cur.is_table_loaded("db.a"));
        assert!(
            !cur.table_states.contains_key("db.b"),
            "concurrent remove of db.b must not be undone by db.a finishing"
        );

        // If db.a's generation or anchor changes while loading, completion is refused.
        assert!(
            complete_table_in_manifest(
                &sink,
                &mkey,
                &lock,
                "db.a",
                ga + 1,
                Some("binlog.000001@10"),
                None,
            )
            .await
            .is_err()
        );
        assert!(
            complete_table_in_manifest(
                &sink,
                &mkey,
                &lock,
                "db.a",
                ga,
                Some("binlog.000001@999"),
                None,
            )
            .await
            .is_err()
        );
    }
}
