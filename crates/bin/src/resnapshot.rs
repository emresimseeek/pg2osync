//! Read one table again, into the index it is configured to write to.
//!
//! There used to be exactly one way to rebuild an index: delete the checkpoint
//! and let the process reload every configured table. After a mapping change, or
//! after fixing a decoding bug that touched one field, that is hours of work
//! nobody asked for.
//!
//! This is the chunked reader the initial load already uses, pointed at a single
//! table, and it goes through the whole ordinary write path — mapping,
//! projections, transforms, child collections, id derivation. That is the point:
//! a document written here has to be indistinguishable from one the load wrote,
//! and a second write path would drift from the first immediately.
//!
//! Two things it deliberately does not do. It does not delete: a row that is gone
//! from the source stays in the index, because deciding that is `reconcile`'s job
//! and keeping the two separate keeps each one explainable. And it does not touch
//! the checkpoint — its rows carry position `0`, so nothing acknowledges a
//! position and the checkpoint task has nothing to persist. That is what makes it
//! safe to run against a live pipeline.

use anyhow::{Context as _, Result, bail};
use pg2osync_core::load::LoadScope;
use pg2osync_core::sink::IndexSpec;
use std::sync::Arc;
use tokio::sync::watch;

use crate::config::AppConfig;
use crate::run;

pub(crate) const PAGE_EXPIRED_MARKER: &str = "resnapshot page expired before gc_deletes window";

/// Per-wave monotonic deadline installed as a `WriteGuard` while a versioned
/// non-templated resnapshot runs beside a live stream. If a wave exceeds half of
/// `index.gc_deletes`, the command stops: a write that lands later can bring back
/// a deleted row, and only a rebuilt index is certain to be free of it.
#[derive(Clone)]
pub(crate) struct PageGuard {
    max_age: std::time::Duration,
    deadline: Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
    range: Arc<std::sync::Mutex<String>>,
    changed: tokio::sync::watch::Sender<Option<tokio::time::Instant>>,
}

impl PageGuard {
    pub(crate) fn new(max_age: std::time::Duration) -> Self {
        let (changed, _) = tokio::sync::watch::channel(None);
        Self {
            max_age,
            deadline: Arc::new(std::sync::Mutex::new(None)),
            range: Arc::new(std::sync::Mutex::new("whole table".into())),
            changed,
        }
    }

    pub(crate) fn arm_range(&self, range: &str) {
        let until = tokio::time::Instant::now() + self.max_age;
        *self.range.lock().expect("not poisoned") = range.to_string();
        *self.deadline.lock().expect("not poisoned") = Some(until);
        self.changed.send_replace(Some(until));
    }

    pub(crate) fn clear(&self) {
        *self.deadline.lock().expect("not poisoned") = None;
        self.changed.send_replace(None);
    }

    fn current_range(&self) -> String {
        self.range.lock().expect("not poisoned").clone()
    }

    pub(crate) fn write_guard(&self) -> pg2osync_core::sink::WriteGuard {
        let deadline = self.deadline.clone();
        let changed = self.changed.clone();
        pg2osync_core::sink::WriteGuard::new(
            move || {
                if let Some(until) = *deadline.lock().expect("not poisoned")
                    && tokio::time::Instant::now() >= until
                {
                    return Err(pg2osync_core::CoreError::Sink(PAGE_EXPIRED_MARKER.into()));
                }
                Ok(())
            },
            move || {
                let mut rx = changed.subscribe();
                Box::pin(async move {
                    loop {
                        let current = *rx.borrow_and_update();
                        match current {
                            Some(until) => {
                                tokio::select! {
                                    _ = tokio::time::sleep_until(until) => {
                                        return pg2osync_core::CoreError::Sink(
                                            PAGE_EXPIRED_MARKER.into(),
                                        );
                                    }
                                    res = rx.changed() => {
                                        if res.is_err() {
                                            std::future::pending::<()>().await;
                                        }
                                    }
                                }
                            }
                            None => {
                                if rx.changed().await.is_err() {
                                    std::future::pending::<()>().await;
                                }
                            }
                        }
                    }
                })
            },
        )
    }
}

/// What tells whether a table was emptied while it was being read.
enum TableMark {
    /// The files behind the table and its partitions.
    Postgres(String),
    /// Where the binlog stood.
    MySql(String, u32),
}

impl TableMark {
    async fn take(cfg: &AppConfig, source_url: &str, admin_url: &str, table: &str) -> Result<Self> {
        if cfg.source.flavor == "mysql" {
            let mut conn = mysql_connection(cfg, source_url).await?;
            let (file, pos) = pg2osync_source_mysql::catalog::master_position(&mut conn).await?;
            return Ok(Self::MySql(file, pos));
        }
        Ok(Self::Postgres(
            postgres_files(cfg, source_url, admin_url, table).await?,
        ))
    }

    /// Fails when the copy just written may hold rows the table has dropped.
    async fn check(
        &self,
        cfg: &AppConfig,
        source_url: &str,
        admin_url: &str,
        table: &str,
    ) -> Result<()> {
        let rebuild = format!(
            "documents of removed rows may have been written back, and running resnapshot \
             again does not remove them. Stop the pipeline and rebuild the index with \
             `pg2osync reindex --table {table} --alias <alias>`"
        );
        match self {
            Self::MySql(file, pos) => {
                let mut conn = mysql_connection(cfg, source_url).await?;
                let (schema, name) = table.split_once('.').unwrap_or(("", table));
                let truncated = pg2osync_source_mysql::catalog::truncated_since(
                    &mut conn,
                    (file, *pos),
                    schema,
                    name,
                )
                .await
                .with_context(|| {
                    format!("cannot tell whether {table} was truncated while it was read")
                })?;
                if truncated {
                    bail!("{table} was truncated while resnapshot ran: {rebuild}");
                }
            }
            Self::Postgres(files) => {
                if *files != postgres_files(cfg, source_url, admin_url, table).await? {
                    bail!(
                        "the storage of {table} was replaced while resnapshot ran: TRUNCATE, \
                         VACUUM FULL, CLUSTER, a rewriting ALTER TABLE or a change of its \
                         partitions. After a TRUNCATE or a removed partition, {rebuild}. After \
                         the others, run resnapshot again"
                    );
                }
            }
        }
        Ok(())
    }
}

async fn mysql_connection(
    cfg: &AppConfig,
    source_url: &str,
) -> Result<pg2osync_source_mysql::connection::MySqlConnection> {
    let src_cfg = run::mysql_config_for(cfg, source_url, None)?;
    Ok(pg2osync_source_mysql::runner::MySqlSource::new(src_cfg)
        .admin_connection()
        .await?)
}

async fn postgres_files(
    cfg: &AppConfig,
    source_url: &str,
    admin_url: &str,
    table: &str,
) -> Result<String> {
    let admin = pg2osync_source::tls::connect_with_options(
        &cfg.tls_settings(source_url)?,
        admin_url,
        &cfg.source.sql_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")?;
    let (schema, name) = table.split_once('.').unwrap_or(("public", table));
    // a partitioned table has no file of its own, only its leaves do
    let row = admin
        .query_one(
            "SELECT coalesce(string_agg(oid::text || ':' || \
                    coalesce(pg_relation_filenode(oid)::text, ''), ',' ORDER BY oid), '') \
             FROM (SELECT format('%I.%I', $1::text, $2::text)::regclass::oid AS oid \
                   UNION SELECT relid::oid \
                   FROM pg_partition_tree(format('%I.%I', $1::text, $2::text)::regclass)) t",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("cannot read the storage of {table}"))?;
    Ok(row.get(0))
}

fn is_page_expired(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|c| c.to_string().contains(PAGE_EXPIRED_MARKER))
}

/// Decide the safe page age for a lease-free concurrent resnapshot, or `None`
/// when the command must hold the stream lease.
///
/// Templated tables take the lease because indices created during the run can
/// carry a different `index.gc_deletes` than any index known beforehand.
fn resnapshot_safe_page_age(
    is_templated: bool,
    gc_deletes: Option<std::time::Duration>,
) -> Option<std::time::Duration> {
    if is_templated {
        return None;
    }
    gc_deletes
        .map(|d| d / 2)
        .filter(|d| *d >= std::time::Duration::from_secs(1))
}

fn format_page_expiry_error(table: &str, range: &str) -> String {
    format!(
        "resnapshot of {table} stopped on key range [{range}]: the page exceeded half of \
         index.gc_deletes, so a late write may have brought back rows deleted meanwhile, and \
         running resnapshot again does not remove them. Stop the pipeline and rebuild the \
         index with `pg2osync reindex --table {table} --alias <alias>`, and use a smaller \
         load_chunk_rows for the next resnapshot"
    )
}

/// Join reader and engine results, preferring the engine's error so a
/// `PageGuard` expiry is never masked by `"engine closed during backfill"`.
async fn join_read_and_engine(
    read_res: Result<()>,
    engine: pg2osync_engine::task::OwnedTask<Result<(), pg2osync_core::CoreError>>,
) -> Result<()> {
    let engine_res = engine
        .await
        .context("engine task failed")
        .and_then(|r| r.context("engine stopped before the read finished"));
    match (read_res, engine_res) {
        (_, Err(engine_err)) => Err(engine_err),
        (Err(read_err), Ok(())) => Err(read_err),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Re-read `qualified_table`, optionally narrowed by `filter`.
pub async fn run_for(
    cfg: &AppConfig,
    source_url: &str,
    admin_url: &str,
    target_password: Option<String>,
    qualified_table: &str,
    filter: Option<String>,
) -> Result<()> {
    let Some((key, tbl)) = cfg.sync.iter().find(|(_, t)| t.table == qualified_table) else {
        bail!(
            "{qualified_table} is not in this config; a re-snapshot writes into the index the \
             table is mapped to, so there is nowhere to put it. Configured: {}",
            cfg.sync
                .values()
                .map(|t| t.table.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    };
    let is_templated = tbl.is_templated();
    // The spec as written is what the operator sees; the glob is what the
    // target is asked about, and for a fixed index the two are the same name.
    let index = tbl.index_name(key);
    let pattern = tbl
        .index_target(key, &run::pk_columns_for(tbl))
        .map_err(|e| anyhow::anyhow!("[sync.{key}] {e}"))?
        .pattern();
    // A re-snapshot upserts rows; on a fanned table a row that shrank its
    // array would leave the dropped element documents behind, because the
    // delete half of fan-out comes from the WAL and a load has no log to
    // read. reconcile is the tool for the difference, and it refuses too.
    if tbl.fan_out.is_some() {
        anyhow::bail!(
            "{qualified_table} configures fan_out: a re-snapshot can only rewrite the \
             documents a row has now, not remove the ones it used to have, so a fanned \
             table is re-indexed by reloading its index"
        );
    }

    let sink = run::build_sink(cfg, target_password.clone())?;
    // Before anything is read or written: without a position the stream goes on
    // from, what is deleted during the read is never taken out again. Polling
    // has no such position to begin with.
    if cfg.source.flavor == "mysql" {
        // says so itself where only the checkpoint 1.x left is there
        mysql_version_base(sink.as_ref(), &cfg.stream_id()).await?;
        if sink.read_checkpoint(&cfg.stream_id()).await?.is_none() {
            bail!(
                "this stream has no checkpoint, so rows deleted while a table is read would keep \
                 their documents. Start `pg2osync run`, which loads the tables"
            );
        }
    } else if cfg.source.mode != "poll" {
        let client = crate::connect_pg(cfg, source_url).await?;
        pg2osync_source::catalog::check_slot_follows(&client, &cfg.source.slot_name).await?;
        let one = run::only_section(cfg, key);
        run::key_columns_for(&one, &client).await?;
        run::check_derived_identity_requirements(&one, &client).await?;
    }
    let specs: Vec<IndexSpec> = run::index_specs(cfg)?
        .into_iter()
        .filter(|spec| spec.name == pattern)
        .collect();
    let pattern_for_run = pattern.clone();
    let do_resnapshot = |sink: Arc<dyn pg2osync_core::sink::Sink>,
                         page_guard: Option<PageGuard>| async move {
        // So a config pointed at a *new* index name gets its mapping first, which is
        // what the re-index recipe does before switching an alias onto it. The
        // mapping may belong to a different section feeding this index, so the
        // spec comes from the same place the pipeline's does.
        sink.ensure_ready(&specs).await?;

        let scope = LoadScope::resnapshot(qualified_table, filter)
            .with_table_filters(run::table_filters(cfg)?);
        // Beside a running pipeline a `TRUNCATE` can be applied before the last
        // row read ahead of it is written. With the pipeline stopped it is
        // applied afterwards, and there is nothing to watch for.
        let before = match page_guard {
            Some(_) => Some(TableMark::take(cfg, source_url, admin_url, qualified_table).await?),
            None => None,
        };
        println!(
            "re-reading {qualified_table} into {index}{}",
            scope
                .filter
                .as_deref()
                .map(|f| format!(" where {f}"))
                .unwrap_or_default()
        );
        let started = std::time::Instant::now();
        if let Some(guard) = page_guard {
            sink.set_write_guard(guard.write_guard());
            let res = load_one_guarded(
                cfg,
                source_url,
                admin_url,
                sink.clone(),
                &scope,
                Some(&guard),
            )
            .await;
            let range = guard.current_range();
            guard.clear();
            if let Err(e) = res {
                if is_page_expired(&e) {
                    bail!(format_page_expiry_error(qualified_table, &range));
                }
                return Err(e);
            }
        } else {
            load_one(cfg, source_url, admin_url, sink.clone(), &scope).await?;
        }

        // `refresh_interval` is left alone throughout, unlike an initial load's:
        // this repairs an index that is in use, and hiding its ordinary writes for
        // the duration would be the wrong trade. One refresh at the end so whoever
        // ran the command can see the result immediately. A templated table's rows
        // landed wherever they rendered, so the glob is what gets refreshed.
        if let Err(e) = sink.refresh(&[pattern_for_run]).await {
            tracing::warn!(target: "pg2osync::resnapshot",
                "the re-snapshot is written, but the index could not be refreshed, so it \
                 may not be searchable yet: {e}");
        }
        // only now is every row that was read also written
        if let Some(before) = before {
            before
                .check(cfg, source_url, admin_url, qualified_table)
                .await?;
        }
        println!(
            "re-snapshot of {qualified_table} finished in {:.1}s",
            started.elapsed().as_secs_f64()
        );
        Ok(())
    };
    let gc_deletes = if !is_templated {
        sink.index_gc_deletes(&pattern).await?
    } else {
        None
    };
    if let Some(safe_age) = resnapshot_safe_page_age(is_templated, gc_deletes) {
        do_resnapshot(sink, Some(PageGuard::new(safe_age))).await
    } else {
        // Templated tables, missing indices, or indices whose
        // `index.gc_deletes` is unknown or shorter than 2s hold the stream lease.
        let lease_sink = run::build_sink(cfg, target_password)?;
        crate::lease::with_lease(
            sink,
            lease_sink,
            cfg.stream_id(),
            crate::lease::interval(),
            |guarded| do_resnapshot(guarded, None),
        )
        .await
    }
}

/// Read one table through the ordinary write path, into whatever indices the
/// config in hand maps it to.
///
/// Shared with `reindex`, which passes a config whose section names a fresh
/// index: everything that decides where a document lands is derived from the
/// config here, so redirecting a load is a config change rather than a second
/// code path. Nothing in it can move the checkpoint — the rows carry position
/// `0` and no source stream is attached — which is what both callers rest on.
pub(crate) async fn load_one(
    cfg: &AppConfig,
    source_url: &str,
    admin_url: &str,
    sink: Arc<dyn pg2osync_core::sink::Sink>,
    scope: &LoadScope,
) -> Result<()> {
    load_one_guarded(cfg, source_url, admin_url, sink, scope, None).await
}

async fn load_one_guarded(
    cfg: &AppConfig,
    source_url: &str,
    admin_url: &str,
    sink: Arc<dyn pg2osync_core::sink::Sink>,
    scope: &LoadScope,
    page_guard: Option<&PageGuard>,
) -> Result<()> {
    let stream_id = cfg.stream_id();
    let (events_tx, events_rx) = pg2osync_core::event_channel(1, run::COPY_QUEUE_BYTES);
    // no source stream in this process: closing it leaves the engine reading only
    // the copy channel
    drop(events_tx);
    let (copy_tx, copy_rx) =
        pg2osync_core::event_channel(run::COPY_CHANNEL_DEPTH, run::COPY_QUEUE_BYTES);
    let (load_done_tx, load_done_rx) = watch::channel(0u64);
    let (ack_tx, _ack_rx) = watch::channel(None);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    // A bare counter rather than `start_metrics`: binding the metrics port would
    // collide with the pipeline this is most likely running beside.
    let metrics = Arc::new(pg2osync_engine::metrics::Metrics::default());
    // A one-shot read has no signal to reload from, so the settings are the
    // file's for its whole duration. Dropping the sender is what says so: a
    // receiver keeps answering with the last value sent.
    let settings_rx = cfg.engine.settings_channel().1;
    let pg_shared_state = if cfg.source.flavor != "mysql" {
        let configured = run::configured_table_indices(cfg);
        let has_ckpt = sink.read_checkpoint(&stream_id).await?.is_some();
        let (state, _) = pg2osync_core::stream_state::load_state(
            sink.as_ref(),
            &stream_id,
            &configured,
            has_ckpt,
        )
        .await?;
        Some(Arc::new(tokio::sync::Mutex::new(state)))
    } else {
        None
    };
    let writing_sink = match &pg_shared_state {
        Some(st) => run::attach_writing_sink(&sink, stream_id.clone(), st.clone()),
        None => sink.clone(),
    };
    let ctx = run::pipeline_ctx(
        cfg,
        writing_sink.clone(),
        metrics,
        ack_tx,
        load_done_tx,
        settings_rx,
        // a one-shot read has nothing to reload, so the rules are the file's
        // for its whole duration
        watch::channel(Arc::new(run::rule_set(cfg)?)).1,
    )?;
    let engine = run::spawn_engine(
        events_rx,
        copy_rx,
        ctx,
        stream_id.clone(),
        Arc::new(|position| position.to_hex()),
        Arc::new(|position| position.to_hex()),
        pg2osync_engine::mapping::DurablePosition::default(),
        shutdown_rx,
    );

    let read = async {
        // moved in, so the channel closes when the read is done and the engine
        // can finish
        let copy_tx = copy_tx;
        match cfg.source.flavor.as_str() {
            "mysql" => {
                mysql(
                    cfg,
                    source_url,
                    &copy_tx,
                    sink.as_ref(),
                    &stream_id,
                    load_done_rx,
                    scope,
                    page_guard,
                )
                .await
            }
            _ => {
                postgres(
                    cfg,
                    source_url,
                    admin_url,
                    &copy_tx,
                    writing_sink.as_ref(),
                    &stream_id,
                    load_done_rx,
                    scope,
                    page_guard,
                    pg_shared_state.as_deref(),
                )
                .await
            }
        }
    };
    let read_res = read.await;
    // `read.await` consumes `read` (and drops `copy_tx` captured inside it),
    // so the engine closes promptly and we preserve its error (e.g.
    // `PAGE_EXPIRED_MARKER`) instead of `"engine closed during backfill"`.
    join_read_and_engine(read_res, engine).await
}

#[allow(clippy::too_many_arguments)]
async fn postgres(
    cfg: &AppConfig,
    source_url: &str,
    admin_url: &str,
    copy_tx: &pg2osync_core::EventSender,
    sink: &dyn pg2osync_core::sink::Sink,
    stream_id: &pg2osync_core::checkpoint::StreamId,
    load_done: watch::Receiver<u64>,
    scope: &LoadScope,
    page_guard: Option<&PageGuard>,
    shared_state: Option<&tokio::sync::Mutex<pg2osync_core::stream_state::StreamState>>,
) -> Result<()> {
    let tls = cfg.tls_settings(source_url)?;
    // the zone rows read in is the one the stream's role is given
    if source_url != admin_url {
        pg2osync_source::tls::connect(&tls, source_url)
            .await
            .context("cannot connect to source PostgreSQL")?;
    }
    let admin = pg2osync_source::tls::connect_with_options(
        &tls,
        admin_url,
        &cfg.source.sql_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")?;
    let mut children = run::child_specs_for(cfg)?;
    run::resolve_child_order(&mut children, &admin, cfg.source.carried_by()).await?;
    run::check_generated_columns(cfg, &admin).await?;
    let mut aggregates = run::aggregate_specs_for(cfg)?;
    let key_columns = run::key_columns_for(cfg, &admin).await?;
    run::apply_catalog_parent_keys(cfg, &key_columns, &mut children, &mut aggregates, None)?;
    crate::backfill::run_guarded(
        cfg,
        source_url,
        &tls,
        &admin,
        &children,
        &aggregates,
        copy_tx.clone(),
        sink,
        stream_id,
        load_done,
        scope,
        shared_state,
        page_guard,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn mysql(
    cfg: &AppConfig,
    source_url: &str,
    copy_tx: &pg2osync_core::EventSender,
    sink: &dyn pg2osync_core::sink::Sink,
    stream_id: &pg2osync_core::checkpoint::StreamId,
    load_done: watch::Receiver<u64>,
    scope: &LoadScope,
    page_guard: Option<&PageGuard>,
) -> Result<()> {
    let src_cfg = run::mysql_config_for(cfg, source_url, None)?;
    let admitted = src_cfg.tables.snapshot();
    let mut children = src_cfg.children.clone();
    let mut src_aggregates = src_cfg.aggregates.clone();
    let source = pg2osync_source_mysql::runner::MySqlSource::new(src_cfg);
    let mut conn = source.admin_connection().await?;
    run::resolve_mysql_child_order(&mut children, &mut conn).await?;
    run::resolve_mysql_parent_keys(cfg, &mut conn, &mut children, &mut src_aggregates).await?;
    let version_base = mysql_version_base(sink, stream_id).await?;
    let on_start = |range: &str| {
        if let Some(g) = page_guard {
            g.arm_range(range);
        }
    };
    let on_done = || {
        if let Some(g) = page_guard {
            g.clear();
        }
    };
    Ok(pg2osync_source_mysql::load::run_with_hooks(
        &mut conn,
        &admitted.tables,
        cfg.source.load_chunk_rows.max(1) as u64,
        copy_tx,
        sink,
        stream_id,
        load_done,
        scope,
        &children,
        &src_aggregates,
        version_base,
        &admitted.append_only,
        cfg.engine.load_max_rows_per_sec,
        None,
        &on_start,
        &on_done,
    )
    .await?)
}

/// The generation the pipeline is versioning in, as the target records it.
///
/// A re-snapshot writing under an older one would have every document refused
/// by the target and repair nothing, which is the one outcome worse than doing
/// nothing at all. `reindex` asks this before it creates its fresh index, so a
/// refusal leaves nothing behind on the target.
pub(crate) async fn mysql_version_base(
    sink: &dyn pg2osync_core::sink::Sink,
    stream_id: &pg2osync_core::checkpoint::StreamId,
) -> Result<u64> {
    let current = sink.read_checkpoint(stream_id).await?.map(|c| c.position);
    // Read only where the run would read it: when no current checkpoint
    // gives the base.
    let legacy = match current
        .as_deref()
        .and_then(pg2osync_source_mysql::catalog::parse_stored_position)
    {
        Some(_) => None,
        None => sink
            .read_legacy_position_text(stream_id)
            .await
            .context("reading the checkpoint 1.x left, for its version generation")?,
    };
    version_base(current.as_deref(), legacy.as_deref())
}

/// The MySQL version base a re-snapshot or re-index writes in, from the current
/// checkpoint's position text and, when that gives none, the 1.x one's.
///
/// Before the first run after an upgrade only the 1.x checkpoint exists, and
/// the generation carried over from it is settled against the server's
/// coordinate at the moment it is asked for. Nothing records that answer until
/// the run's first checkpoint, and a re-snapshot must not write one, so a
/// re-snapshot and the run after it could settle different generations; the
/// run's, if lower, would have every later change to these documents refused.
/// The run's initial load reads every table anyway, so there is nothing for a
/// re-snapshot to repair yet.
fn version_base(current: Option<&str>, legacy: Option<&str>) -> Result<u64> {
    use pg2osync_source_mysql::catalog::parse_stored_position;
    if let Some(stored) = current.and_then(parse_stored_position) {
        return Ok(stored.base);
    }
    if legacy.is_some() {
        bail!(
            "this stream still has only the checkpoint 1.x left, so the version generation \
             it carries over is not settled yet and a one-shot load could write under a \
             different one than the pipeline will; start `pg2osync run` first, whose initial \
             load reads every table, and run this again once it has written its checkpoint"
        );
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const MARGIN: u64 = run::GENERATION_MARGIN;

    #[test]
    fn a_resnapshot_versions_in_the_generation_the_checkpoint_records() {
        let current = format!("binlog.000004:120;base={MARGIN}");
        assert_eq!(version_base(Some(&current), None).unwrap(), MARGIN);
        // the current checkpoint has replaced whatever 1.x left
        let legacy = "binlog.000300:4;base=7";
        assert_eq!(version_base(Some(&current), Some(legacy)).unwrap(), MARGIN);
    }

    #[test]
    fn a_resnapshot_with_no_checkpoint_at_all_versions_from_zero() {
        assert_eq!(version_base(None, None).unwrap(), 0);
    }

    #[test]
    fn a_resnapshot_before_the_first_run_after_a_1x_upgrade_is_refused() {
        // the generation carried over from 1.x is settled against the server's
        // coordinate when it is needed, so this read and the run after it could
        // settle different ones and the run's would be refused by the target
        let err = version_base(None, Some("binlog.000300:4;base=7")).unwrap_err();
        assert!(err.to_string().contains("pg2osync run"), "{err}");
    }

    #[test]
    fn resnapshot_takes_lease_for_templated_and_unknown_or_short_gc_deletes() {
        assert_eq!(
            resnapshot_safe_page_age(false, Some(Duration::from_secs(60))),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            resnapshot_safe_page_age(true, Some(Duration::from_secs(60))),
            None,
            "templated tables must always hold the lease"
        );
        assert_eq!(resnapshot_safe_page_age(false, None), None);
        assert_eq!(
            resnapshot_safe_page_age(false, Some(Duration::from_secs(1))),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn expired_page_stops_immediately_with_table_range_and_recovery_hints() {
        let guard = PageGuard::new(Duration::from_secs(10));
        let wg = guard.write_guard();
        guard.arm_range("'100'..'200'");
        let started = tokio::time::Instant::now();
        let err = tokio::select! {
            biased;
            e = wg.wait_lost() => e,
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("expected PageGuard expiry"),
        };
        assert_eq!(started.elapsed(), Duration::from_secs(10));
        let range = guard.current_range();
        guard.clear();
        assert!(err.to_string().contains(PAGE_EXPIRED_MARKER), "{err}");
        let msg = format_page_expiry_error("public.orders", &range);
        assert!(msg.contains("public.orders"), "{msg}");
        assert!(msg.contains("'100'..'200'"), "{msg}");
        assert!(
            msg.contains("pg2osync reindex --table public.orders"),
            "{msg}"
        );
        assert!(msg.contains("load_chunk_rows"), "{msg}");
    }

    #[tokio::test]
    async fn join_read_and_engine_preserves_engine_expiry_error() {
        let engine = pg2osync_engine::task::OwnedTask::spawn(async {
            Err(pg2osync_core::CoreError::Sink(PAGE_EXPIRED_MARKER.into()))
        });
        let read_res = Err(anyhow::anyhow!("engine closed during backfill"));
        let err = join_read_and_engine(read_res, engine)
            .await
            .expect_err("must propagate engine's expiry error instead of reader's channel closed");
        assert!(
            is_page_expired(&err),
            "expected PAGE_EXPIRED_MARKER, got: {err}"
        );
    }
}
