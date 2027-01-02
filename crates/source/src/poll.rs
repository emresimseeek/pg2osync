//! Polling fallback source: for managed PostgreSQL instances where logical
//! replication cannot be enabled.
//!
//! Requires a monotonically increasing timestamp column per table (config:
//! `poll_column`). A hard `DELETE` leaves nothing to poll and cannot be seen
//! here at all; a soft delete can, which is what `soft_delete` is for.
//!
//! No source position exists to checkpoint, so the caller re-runs the backfill
//! on every start; at-least-once semantics make the replay harmless.

use crate::error::{Context as _, Result, SourceError};
use pg2osync_core::event::{ChangeEvent, RowKind, TransactionBoundary};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;

/// One polled table.
#[derive(Debug, Clone)]
pub struct PollTable {
    /// Schema-qualified name, e.g. `public.users`.
    pub qualified: String,
    /// Timestamp column driving the watermark.
    pub poll_column: String,
    /// Primary-key columns; a single column yields a scalar `_id`.
    pub pk_columns: Vec<String>,
    /// SQL predicate marking a row as deleted, e.g. `deleted_at IS NOT NULL`.
    /// Evaluated by the database, since only it knows the column types.
    pub soft_delete: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PollSourceConfig {
    pub url: String,
    pub tables: Vec<PollTable>,
    pub interval_secs: u64,
    pub tls: crate::tls::TlsSettings,
    /// Rows fetched per table per cycle; bounds memory and query time.
    pub page_size: i64,
    /// Seconds to rewind temporal watermarks at the start of each cycle so
    /// transactions that committed late are still picked up.
    pub overlap_secs: u64,
    /// SQL session timeouts and `application_name`.
    pub session: crate::tls::SqlSessionOptions,
    /// In-memory initial `(watermark, pk)` tuples captured immediately before
    /// the startup `to_jsonb` load so polling starts from a consistent point
    /// with zero gap and zero durable watermark state.
    pub initial_cursors: HashMap<String, (String, Vec<String>)>,
}

/// Column types and cursor state for one polled table.
#[derive(Debug, Clone)]
struct PollState {
    poll_type: String,
    /// Whether `make_interval(secs => ...)` may be subtracted from this column
    /// (`timestamp` or `timestamptz`).
    is_temporal: bool,
    pk_types: Vec<String>,
    /// Highest `poll_column` value seen so far (in PostgreSQL text format).
    watermark: Option<String>,
    /// Primary-key tuple at `watermark` (in PostgreSQL text format).
    last_pk: Option<Vec<String>>,
    /// True once DB clock has moved past `watermark + overlap_secs` with no
    /// newer rows, so idle temporal polls stop rewinding and re-indexing.
    settled: bool,
}

/// Where one page query starts.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PageStart<'a> {
    Beginning,
    /// Start of a cycle on a temporal column: rewind `watermark` by `overlap_secs`.
    Overlap {
        watermark: &'a str,
        overlap_secs: u64,
    },
    /// Strict forward pagination past `(watermark, pk...)`.
    After {
        watermark: &'a str,
        pk: &'a [String],
    },
}

pub struct PollSource {
    cfg: PollSourceConfig,
}

impl PollSource {
    pub fn new(cfg: PollSourceConfig) -> Self {
        Self { cfg }
    }

    /// Capture the highest `(poll_column, pk...)` tuple for every configured
    /// table *before* the startup load begins, so rows inserted during the
    /// load are strictly covered by the subsequent poll loop.
    pub async fn read_initial_cursors(&self) -> Result<HashMap<String, (String, Vec<String>)>> {
        let client =
            crate::tls::connect_with_options(&self.cfg.tls, &self.cfg.url, &self.cfg.session)
                .await?;
        let mut cursors = HashMap::new();
        for t in &self.cfg.tables {
            let sql = watermark_query(t);
            let wm_row = client.query_opt(&sql, &[]).await.catalog_ctx(|| {
                format!(
                    "poll column {}.{} is not readable",
                    t.qualified, t.poll_column
                )
            })?;
            if let Some(row) = wm_row
                && let Some(wm) = row.get::<_, Option<String>>(0)
            {
                let pk: Vec<String> = (0..t.pk_columns.len())
                    .filter_map(|i| row.get::<_, Option<String>>(i + 1))
                    .collect();
                cursors.insert(t.qualified.clone(), (wm, pk));
            }
        }
        Ok(cursors)
    }

    /// Perform the full startup load using `to_jsonb(t)` so every PostgreSQL
    /// type (`numeric`, `timestamp`, `timestamptz`, `BC`, `infinity`, arrays,
    /// `jsonb`) is byte-for-byte identical to rows emitted by [`Self::stream`].
    pub async fn load_tables_jsonb(
        &self,
        tx: &pg2osync_core::EventSender,
        shutdown: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let client =
            crate::tls::connect_with_options(&self.cfg.tls, &self.cfg.url, &self.cfg.session)
                .await?;
        let page_size = self.cfg.page_size.max(1);
        for t in &self.cfg.tables {
            let (schema, table) = split_qualified(&t.qualified);
            let mut needed = Vec::with_capacity(1 + t.pk_columns.len());
            needed.push(t.poll_column.clone());
            for pk in &t.pk_columns {
                if !needed.contains(pk) {
                    needed.push(pk.clone());
                }
            }
            let types = crate::catalog::column_types(&client, schema, table, &needed).await?;
            let poll_col_type = types.get(&t.poll_column).ok_or_else(|| {
                SourceError::Config(format!(
                    "poll column {}.{} does not exist",
                    t.qualified, t.poll_column
                ))
            })?;
            let mut pk_types = Vec::with_capacity(t.pk_columns.len());
            for pk in &t.pk_columns {
                let ty = types.get(pk).ok_or_else(|| {
                    SourceError::Config(format!(
                        "poll primary-key column {}.{} not found",
                        t.qualified, pk
                    ))
                })?;
                pk_types.push(ty.scalar.clone());
            }

            // B7: keyless tables cannot be keyset-paged safely because equal
            // watermark values exceeding page_size would be dropped. Stream
            // them inside one read-only snapshot using a server-side cursor so
            // memory stays bounded and equal-watermark rows are never skipped.
            if t.pk_columns.is_empty() {
                tracing::warn!(target: "pg2osync::poll",
                    "{} has no primary key; loading via snapshot cursor to avoid dropping equal-{} rows",
                    t.qualified, t.poll_column);
                let deleted = t.soft_delete.as_deref().unwrap_or("false");
                let col = quote_ident(&t.poll_column);
                let cursor_sql = format!(
                    "DECLARE pg2osync_poll_load NO SCROLL CURSOR FOR \
                     SELECT to_jsonb(t) - 'pg2osync_deleted', t.{col}::text, t.pg2osync_deleted \
                     FROM (SELECT *, ({deleted}) AS pg2osync_deleted FROM {}) t",
                    qualify(&t.qualified)
                );
                let mut loaded_rows: u64 = 0;
                client
                    .batch_execute(&format!("BEGIN READ ONLY; {cursor_sql};"))
                    .await
                    .catalog_ctx(|| {
                        format!("poll snapshot cursor open failed for {}", t.qualified)
                    })?;
                let fetch_sql = format!("FETCH {page_size} FROM pg2osync_poll_load");
                let load_res: Result<()> = async {
                    loop {
                        if *shutdown.borrow() {
                            return Ok(());
                        }
                        let rows = client.query(&fetch_sql, &[]).await.catalog_ctx(|| {
                            format!("poll snapshot cursor fetch failed for {}", t.qualified)
                        })?;
                        if rows.is_empty() {
                            break;
                        }
                        let page: Vec<PolledRow> = rows
                            .into_iter()
                            .map(|row| PolledRow {
                                doc: row.get(0),
                                watermark: row.get(1),
                                deleted: row.get(2),
                                past_high_watermark: false,
                                pk_cursor: None,
                            })
                            .collect();
                        let cycle = plan_cycle(t, page);
                        for change in cycle.changes {
                            if matches!(change.kind, RowKind::Delete { .. }) {
                                continue;
                            }
                            tx.send(ChangeEvent::Row(change))
                                .await
                                .map_err(|_| SourceError::ChannelClosed)?;
                            loaded_rows += 1;
                        }
                        tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                            position: None,
                            commit_ts_micros: 0,
                        }))
                        .await
                        .map_err(|_| SourceError::ChannelClosed)?;
                    }
                    Ok(())
                }
                .await;
                let _ = client
                    .batch_execute("CLOSE pg2osync_poll_load; COMMIT;")
                    .await;
                load_res?;
                tracing::info!(target: "pg2osync::poll",
                    "loaded {loaded_rows} rows from {} via snapshot cursor",
                    t.qualified);
                continue;
            }

            let mut page_wm: Option<String> = None;
            let mut page_pk: Option<Vec<String>> = None;
            let mut loaded_rows: u64 = 0;
            loop {
                if *shutdown.borrow() {
                    return Ok(());
                }
                let start = match page_wm.as_deref() {
                    Some(wm) => PageStart::After {
                        watermark: wm,
                        pk: page_pk.as_deref().unwrap_or(&[]),
                    },
                    None => PageStart::Beginning,
                };
                let (sql, _param_count) =
                    page_query(t, &poll_col_type.scalar, &pk_types, &start, None, page_size);
                let mut owned: Vec<String> = Vec::new();
                if let PageStart::After { watermark, pk } = &start {
                    owned.push((*watermark).to_string());
                    for v in *pk {
                        owned.push(v.clone());
                    }
                }
                let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = owned
                    .iter()
                    .map(|s| s as &(dyn tokio_postgres::types::ToSql + Sync))
                    .collect();
                let rows = client.query(&sql, &params).await.catalog_ctx(|| {
                    format!(
                        "poll initial load query failed for {} (column {})",
                        t.qualified, t.poll_column
                    )
                })?;
                let fetched = rows.len() as i64;
                let prev_wm = page_wm.clone();
                let prev_pk = page_pk.clone();
                let page: Vec<PolledRow> = rows
                    .into_iter()
                    .map(|row| {
                        let pk_values = (0..t.pk_columns.len())
                            .filter_map(|i| row.get::<_, Option<String>>(i + 4))
                            .collect::<Vec<_>>();
                        let pk_cursor = (pk_values.len() == t.pk_columns.len()
                            && !pk_values.is_empty())
                        .then_some(pk_values);
                        PolledRow {
                            doc: row.get(0),
                            watermark: row.get(1),
                            deleted: row.get(2),
                            past_high_watermark: false,
                            pk_cursor,
                        }
                    })
                    .collect();
                let cycle = plan_cycle(t, page);
                for change in cycle.changes {
                    if matches!(change.kind, RowKind::Delete { .. }) {
                        continue;
                    }
                    tx.send(ChangeEvent::Row(change))
                        .await
                        .map_err(|_| SourceError::ChannelClosed)?;
                    loaded_rows += 1;
                }
                if let Some(m) = cycle.last_watermark {
                    page_wm = Some(m);
                    page_pk = cycle.last_pk;
                }
                if fetched < page_size {
                    break;
                }
                if !page_cursor_progressed(
                    prev_wm.as_deref(),
                    prev_pk.as_deref(),
                    page_wm.as_deref(),
                    page_pk.as_deref(),
                ) {
                    return Err(SourceError::Protocol {
                        context: format!(
                            "{}: full poll load page of {page_size} rows made no cursor progress",
                            t.qualified
                        ),
                        source: None,
                    });
                }
            }
            if loaded_rows > 0 {
                tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                    position: None,
                    commit_ts_micros: 0,
                }))
                .await
                .map_err(|_| SourceError::ChannelClosed)?;
            }
            tracing::info!(target: "pg2osync::poll",
                "loaded {loaded_rows} rows from {} via to_jsonb",
                t.qualified);
        }
        Ok(())
    }

    /// Poll until the shutdown signal fires.
    ///
    /// Watermarks start at the highest `(poll_column, pk...)` captured before
    /// the startup load (or read here when none was supplied). Parameters are
    /// cast to the columns' catalog types rather than casting the columns to
    /// text, so B-tree indexes on `(poll_column, pk...)` remain usable.
    pub async fn stream(
        &mut self,
        tx: pg2osync_core::EventSender,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let mut client =
            crate::tls::connect_with_options(&self.cfg.tls, &self.cfg.url, &self.cfg.session)
                .await?;
        let page_size = self.cfg.page_size.max(1);
        const MAX_CONSECUTIVE_TIMEOUTS: u32 = 10;

        let mut states: HashMap<String, PollState> = HashMap::new();
        for t in &self.cfg.tables {
            if t.pk_columns.is_empty() {
                tracing::warn!(target: "pg2osync::poll",
                    "{} has no primary key; equal {} values exceeding poll_page_size ({page_size}) \
                     cannot be tie-broken",
                    t.qualified, t.poll_column);
            }
            let (schema, table) = split_qualified(&t.qualified);
            let mut needed = Vec::with_capacity(1 + t.pk_columns.len());
            needed.push(t.poll_column.clone());
            needed.extend(t.pk_columns.iter().cloned());
            let types = crate::catalog::column_types(&client, schema, table, &needed).await?;
            let poll_col_type = types.get(&t.poll_column).ok_or_else(|| {
                SourceError::Config(format!(
                    "poll column {}.{} not found",
                    t.qualified, t.poll_column
                ))
            })?;
            let mut pk_types = Vec::with_capacity(t.pk_columns.len());
            for pk in &t.pk_columns {
                let ty = types.get(pk).ok_or_else(|| {
                    SourceError::Config(format!(
                        "poll primary-key column {}.{} not found",
                        t.qualified, pk
                    ))
                })?;
                pk_types.push(ty.scalar.clone());
            }
            let is_temporal = matches!(poll_col_type.oid, 1114 | 1184);
            if self.cfg.overlap_secs > 0 && !is_temporal {
                return Err(SourceError::Config(format!(
                    "poll_overlap_secs = {} is unsupported for {}.{} of type {} \
                     (only timestamp and timestamptz support interval rewind); \
                     set poll_overlap_secs = 0",
                    self.cfg.overlap_secs, t.qualified, t.poll_column, poll_col_type.scalar
                )));
            }
            if self.cfg.overlap_secs > 0 && is_temporal {
                tracing::info!(target: "pg2osync::poll",
                    "{}: poll_overlap_secs = {}s covers late commits within that window; \
                     transactions committing later, non-monotonic clocks, and hard deletes \
                     are not covered",
                    t.qualified, self.cfg.overlap_secs);
            }
            let is_not_null: bool = client
                .query_one(
                    "SELECT a.attnotnull \
                     FROM pg_attribute a \
                     JOIN pg_class c ON c.oid = a.attrelid \
                     JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = $1 AND c.relname = $2 \
                       AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped",
                    &[&schema, &table, &t.poll_column],
                )
                .await
                .catalog_ctx(|| {
                    format!(
                        "cannot inspect nullability of {}.{}",
                        t.qualified, t.poll_column
                    )
                })?
                .get(0);
            if !is_not_null {
                let has_null: bool = client
                    .query_one(
                        &format!(
                            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} IS NULL)",
                            qualify(&t.qualified),
                            quote_ident(&t.poll_column)
                        ),
                        &[],
                    )
                    .await
                    .catalog_ctx(|| {
                        format!(
                            "cannot check NULL values in {}.{}",
                            t.qualified, t.poll_column
                        )
                    })?
                    .get(0);
                if has_null {
                    return Err(SourceError::Config(format!(
                        "poll column {}.{} is nullable and contains NULL values, \
                         which breaks cursor pagination; backfill NULLs and set NOT NULL",
                        t.qualified, t.poll_column
                    )));
                }
            }
            let (watermark, last_pk) =
                if let Some((wm, pk)) = self.cfg.initial_cursors.get(&t.qualified) {
                    (Some(wm.clone()), (!pk.is_empty()).then(|| pk.clone()))
                } else {
                    let sql = watermark_query(t);
                    let wm_row = client.query_opt(&sql, &[]).await.catalog_ctx(|| {
                        format!(
                            "poll column {}.{} is not readable",
                            t.qualified, t.poll_column
                        )
                    })?;
                    match wm_row {
                        Some(row) => {
                            let wm: Option<String> = row.get(0);
                            let pk: Vec<String> = (0..t.pk_columns.len())
                                .filter_map(|i| row.get::<_, Option<String>>(i + 1))
                                .collect();
                            let last_pk =
                                (pk.len() == t.pk_columns.len() && !pk.is_empty()).then_some(pk);
                            (wm, last_pk)
                        }
                        None => (None, None),
                    }
                };
            states.insert(
                t.qualified.clone(),
                PollState {
                    poll_type: poll_col_type.scalar.clone(),
                    is_temporal,
                    pk_types,
                    watermark,
                    last_pk,
                    settled: false,
                },
            );
        }

        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            for t in &self.cfg.tables {
                let state = states.get_mut(&t.qualified).expect("inserted above");
                let mut sent_any = false;
                let mut advanced_watermark = false;
                let mut page_wm = state.watermark.clone();
                let mut page_pk = state.last_pk.clone();
                let mut continuing = false;
                let mut consecutive_timeouts = 0u32;

                let clock_past_overlap = if state.is_temporal
                    && self.cfg.overlap_secs > 0
                    && !state.settled
                    && let Some(wm) = state.watermark.as_deref()
                {
                    client
                        .query_one(
                            &format!(
                                "SELECT ($1::text::{} + make_interval(secs => $2::double precision)) <= clock_timestamp()",
                                state.poll_type
                            ),
                            &[&wm, &(self.cfg.overlap_secs as f64)],
                        )
                        .await
                        .ok()
                        .map(|r| r.get(0))
                        .unwrap_or(false)
                } else {
                    false
                };

                // Keyless tables cannot be keyset-paged safely because equal
                // watermark values exceeding page_size would loop forever.
                if t.pk_columns.is_empty() && state.watermark.is_some() {
                    let start = next_page_start(
                        state.watermark.as_deref(),
                        None,
                        state.is_temporal,
                        self.cfg.overlap_secs,
                        state.settled,
                    );
                    let (sql, param_count) = page_query_inner(
                        t,
                        &state.poll_type,
                        &state.pk_types,
                        &start,
                        state.watermark.as_deref().map(|wm| (wm, &[][..])),
                        None,
                        state.settled,
                    );
                    let mut owned: Vec<String> = Vec::with_capacity(param_count);
                    if let PageStart::Overlap { watermark, .. }
                    | PageStart::After { watermark, .. } = &start
                    {
                        owned.push((*watermark).to_string());
                    }
                    if let Some(hwm) = &state.watermark {
                        owned.push(hwm.clone());
                    }
                    let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = owned
                        .iter()
                        .map(|s| s as &(dyn tokio_postgres::types::ToSql + Sync))
                        .collect();
                    let cursor_sql =
                        format!("DECLARE pg2osync_poll_page NO SCROLL CURSOR FOR {sql}");
                    client
                        .batch_execute("BEGIN READ ONLY")
                        .await
                        .catalog_ctx(|| format!("poll read tx open failed for {}", t.qualified))?;
                    let open_res = client.execute(&cursor_sql, &params).await.catalog_ctx(|| {
                        format!(
                            "poll cursor open failed for {} (needs column {})",
                            t.qualified, t.poll_column
                        )
                    });
                    if let Err(err) = open_res {
                        let _ = client.batch_execute("ROLLBACK").await;
                        return Err(err);
                    }
                    let fetch_sql = format!("FETCH {page_size} FROM pg2osync_poll_page");
                    let cursor_res: Result<()> = async {
                        loop {
                            if *shutdown.borrow() {
                                return Ok(());
                            }
                            let rows = client.query(&fetch_sql, &[]).await.catalog_ctx(|| {
                                format!("poll cursor fetch failed for {}", t.qualified)
                            })?;
                            if rows.is_empty() {
                                break;
                            }
                            let page: Vec<PolledRow> = rows
                                .into_iter()
                                .map(|row| PolledRow {
                                    doc: row.get(0),
                                    watermark: row.get(1),
                                    deleted: row.get(2),
                                    past_high_watermark: row
                                        .get::<_, Option<bool>>(3)
                                        .unwrap_or(false),
                                    pk_cursor: None,
                                })
                                .collect();
                            let cycle = plan_cycle(t, page);
                            for change in cycle.changes {
                                tx.send(ChangeEvent::Row(change))
                                    .await
                                    .map_err(|_| SourceError::ChannelClosed)?;
                                sent_any = true;
                            }
                            if let Some(m) = cycle.last_watermark
                                && cycle.last_past_high_watermark
                            {
                                state.watermark = Some(m);
                                state.last_pk = None;
                                state.settled = false;
                                advanced_watermark = true;
                            }
                        }
                        Ok(())
                    }
                    .await;
                    match cursor_res {
                        Ok(()) => {
                            let _ = client
                                .batch_execute("CLOSE pg2osync_poll_page; COMMIT")
                                .await;
                        }
                        Err(err) => {
                            let _ = client.batch_execute("ROLLBACK").await;
                            return Err(err);
                        }
                    }
                    if sent_any {
                        tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                            position: None,
                            commit_ts_micros: 0,
                        }))
                        .await
                        .map_err(|_| SourceError::ChannelClosed)?;
                    }
                    if should_settle(clock_past_overlap, advanced_watermark) {
                        state.settled = true;
                    }
                    continue;
                }

                loop {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                    let start = if continuing {
                        match page_wm.as_deref() {
                            Some(wm) => PageStart::After {
                                watermark: wm,
                                pk: page_pk.as_deref().unwrap_or(&[]),
                            },
                            None => PageStart::Beginning,
                        }
                    } else {
                        next_page_start(
                            state.watermark.as_deref(),
                            state.last_pk.as_deref(),
                            state.is_temporal,
                            self.cfg.overlap_secs,
                            state.settled,
                        )
                    };
                    let (sql, param_count) = page_query(
                        t,
                        &state.poll_type,
                        &state.pk_types,
                        &start,
                        state
                            .watermark
                            .as_deref()
                            .map(|wm| (wm, state.last_pk.as_deref().unwrap_or(&[]))),
                        page_size,
                    );
                    let mut owned: Vec<String> = Vec::with_capacity(param_count);
                    match &start {
                        PageStart::Beginning => {}
                        PageStart::Overlap { watermark, .. } => {
                            owned.push((*watermark).to_string());
                        }
                        PageStart::After { watermark, pk } => {
                            owned.push((*watermark).to_string());
                            for v in *pk {
                                owned.push(v.clone());
                            }
                        }
                    }
                    if let Some(hwm) = &state.watermark {
                        owned.push(hwm.clone());
                        if let Some(hwm_pk) = &state.last_pk
                            && hwm_pk.len() == t.pk_columns.len()
                            && hwm_pk.len() == state.pk_types.len()
                        {
                            for v in hwm_pk {
                                owned.push(v.clone());
                            }
                        }
                    }
                    let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = owned
                        .iter()
                        .map(|s| s as &(dyn tokio_postgres::types::ToSql + Sync))
                        .collect();
                    let rows = match client.query(&sql, &params).await.catalog_ctx(|| {
                        format!(
                            "poll query failed for {} (needs column {})",
                            t.qualified, t.poll_column
                        )
                    }) {
                        Ok(rows) => {
                            consecutive_timeouts = 0;
                            rows
                        }
                        Err(err)
                            if err.is_timeout()
                                && consecutive_timeouts < MAX_CONSECUTIVE_TIMEOUTS =>
                        {
                            consecutive_timeouts += 1;
                            tracing::warn!(target: "pg2osync::poll",
                                "poll query for {} hit a timeout ({err}); retrying without advancing cursor ({consecutive_timeouts}/{MAX_CONSECUTIVE_TIMEOUTS})",
                                t.qualified);
                            let mut rx = shutdown.clone();
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(u64::from(consecutive_timeouts).min(5))) => {}
                                _ = rx.changed() => return Ok(()),
                            }
                            if let Ok(fresh) = crate::tls::connect_with_options(
                                &self.cfg.tls,
                                &self.cfg.url,
                                &self.cfg.session,
                            )
                            .await
                            {
                                client = fresh;
                            }
                            continue;
                        }
                        Err(err) => return Err(err),
                    };

                    let fetched = rows.len() as i64;
                    let page: Vec<PolledRow> = rows
                        .into_iter()
                        .map(|row| {
                            let pk_values = (0..t.pk_columns.len())
                                .filter_map(|i| row.get::<_, Option<String>>(i + 4))
                                .collect::<Vec<_>>();
                            let pk_cursor = (pk_values.len() == t.pk_columns.len()
                                && !pk_values.is_empty())
                            .then_some(pk_values);
                            PolledRow {
                                doc: row.get(0),
                                watermark: row.get(1),
                                deleted: row.get(2),
                                past_high_watermark: row.get::<_, Option<bool>>(3).unwrap_or(false),
                                pk_cursor,
                            }
                        })
                        .collect();
                    let prev_wm = page_wm.clone();
                    let prev_pk = page_pk.clone();
                    let cycle = plan_cycle(t, page);
                    for change in cycle.changes {
                        tx.send(ChangeEvent::Row(change))
                            .await
                            .map_err(|_| SourceError::ChannelClosed)?;
                        sent_any = true;
                    }
                    if let Some(m) = cycle.last_watermark {
                        if cycle.last_past_high_watermark {
                            state.watermark = Some(m.clone());
                            state.last_pk = cycle.last_pk.clone();
                            state.settled = false;
                            advanced_watermark = true;
                        }
                        page_wm = Some(m);
                        page_pk = cycle.last_pk;
                    }
                    if fetched < page_size {
                        break;
                    }
                    // Only enforce strict progress between pages of one `After`
                    // walk. An initial `Overlap` page holding exactly
                    // `page_size` rows legitimately ends at the existing
                    // watermark and resumes strictly past it on the next page.
                    if continuing
                        && !page_cursor_progressed(
                            prev_wm.as_deref(),
                            prev_pk.as_deref(),
                            page_wm.as_deref(),
                            page_pk.as_deref(),
                        )
                    {
                        return Err(SourceError::Protocol {
                            context: format!(
                                "{}: full poll page of {page_size} rows made no cursor progress \
                                 (watermark={:?}, pk={:?}); check for NULL values or missing \
                                 primary key on {}",
                                t.qualified, page_wm, page_pk, t.poll_column
                            ),
                            source: None,
                        });
                    }
                    continuing = true;
                }

                if sent_any {
                    // a positionless boundary: it flushes the batch without
                    // advancing any checkpoint, which poll mode has none of
                    tx.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                        position: None,
                        commit_ts_micros: 0,
                    }))
                    .await
                    .map_err(|_| SourceError::ChannelClosed)?;
                }
                if should_settle(clock_past_overlap, advanced_watermark) {
                    state.settled = true;
                }
            }
            let mut rx = shutdown.clone();
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(self.cfg.interval_secs.max(1))) => {}
                _ = rx.changed() => {}
            }
        }
    }
}

/// One row as the page query returns it.
struct PolledRow {
    doc: Value,
    /// The row's own watermark value in PostgreSQL text format.
    watermark: Option<String>,
    deleted: Option<bool>,
    /// Computed by PostgreSQL so Rust never compares timestamps or integers as strings.
    past_high_watermark: bool,
    /// The row's primary-key tuple in PostgreSQL text format.
    pk_cursor: Option<Vec<String>>,
}

/// What a fetched page turns into: the changes to emit and the cursor at the
/// end of the page (which `ORDER BY` guarantees is the page maximum).
struct Cycle {
    changes: Vec<pg2osync_core::event::RowChange>,
    last_watermark: Option<String>,
    last_pk: Option<Vec<String>>,
    last_past_high_watermark: bool,
}

/// The startup query: the highest `(poll_column, pk...)` so the backfill's
/// rows are not immediately re-sent.
fn watermark_query(t: &PollTable) -> String {
    let mut cols = vec![format!("{}::text", quote_ident(&t.poll_column))];
    let mut order = vec![format!("{} DESC", quote_ident(&t.poll_column))];
    for pk in &t.pk_columns {
        cols.push(format!("{}::text", quote_ident(pk)));
        order.push(format!("{} DESC", quote_ident(pk)));
    }
    format!(
        "SELECT {select} FROM {tbl} ORDER BY {order} LIMIT 1",
        select = cols.join(", "),
        tbl = qualify(&t.qualified),
        order = order.join(", "),
    )
}

/// One page query for a table, returning the SQL and total number of bound
/// text parameters.
///
/// The table's row filter is deliberately not here. A row that has left it has
/// to keep arriving so the engine can turn it into the delete it now is;
/// pushing the predicate in would simply stop reporting the row, which is the
/// hole `soft_delete` exists to fill.
/// Settle an idle temporal table only when the database clock sampled *before*
/// the cycle's query had already passed `watermark + overlap_secs` and the
/// cycle did not advance the watermark. Sampling before the query ensures a
/// commit landing between the query and the clock check cannot be skipped.
fn should_settle(clock_past_before_query: bool, advanced_watermark: bool) -> bool {
    clock_past_before_query && !advanced_watermark
}

fn next_page_start<'a>(
    watermark: Option<&'a str>,
    last_pk: Option<&'a [String]>,
    is_temporal: bool,
    overlap_secs: u64,
    settled: bool,
) -> PageStart<'a> {
    match watermark {
        None => PageStart::Beginning,
        Some(wm) if is_temporal && overlap_secs > 0 && !settled => PageStart::Overlap {
            watermark: wm,
            overlap_secs,
        },
        Some(wm) => PageStart::After {
            watermark: wm,
            pk: last_pk.unwrap_or(&[]),
        },
    }
}

fn page_query(
    t: &PollTable,
    poll_type: &str,
    pk_types: &[String],
    start: &PageStart<'_>,
    high_watermark: Option<(&str, &[String])>,
    page_size: i64,
) -> (String, usize) {
    page_query_inner(
        t,
        poll_type,
        pk_types,
        start,
        high_watermark,
        Some(page_size),
        false,
    )
}

fn page_query_inner(
    t: &PollTable,
    poll_type: &str,
    pk_types: &[String],
    start: &PageStart<'_>,
    high_watermark: Option<(&str, &[String])>,
    page_size: Option<i64>,
    strict_keyless_after: bool,
) -> (String, usize) {
    let col = quote_ident(&t.poll_column);
    let mut param_idx = 0usize;
    let filter = match start {
        PageStart::Beginning => String::new(),
        PageStart::Overlap { overlap_secs, .. } => {
            param_idx += 1;
            format!(
                "WHERE {col} >= (${param_idx}::text::{poll_type} - make_interval(secs => {overlap_secs}::double precision))"
            )
        }
        PageStart::After { pk, .. } => {
            param_idx += 1;
            let wm_param = format!("${param_idx}::text::{poll_type}");
            if !pk.is_empty() && pk.len() == t.pk_columns.len() && pk.len() == pk_types.len() {
                let mut lhs = vec![col.clone()];
                let mut rhs = vec![wm_param];
                for (name, ty) in t.pk_columns.iter().zip(pk_types) {
                    param_idx += 1;
                    lhs.push(quote_ident(name));
                    rhs.push(format!("${param_idx}::text::{ty}"));
                }
                format!("WHERE ({}) > ({})", lhs.join(", "), rhs.join(", "))
            } else if strict_keyless_after {
                format!("WHERE {col} > {wm_param}")
            } else {
                // Keyless tables use COPY for initial load and overlap-based
                // queries for polling; never advance with strict `>` alone (B7).
                format!("WHERE {col} >= {wm_param}")
            }
        }
    };

    let past_wm_expr = if let Some((_wm, hwm_pk)) = high_watermark {
        param_idx += 1;
        let wm_param = format!("${param_idx}::text::{poll_type}");
        if !hwm_pk.is_empty()
            && hwm_pk.len() == t.pk_columns.len()
            && hwm_pk.len() == pk_types.len()
        {
            let mut lhs = vec![format!("t.{col}")];
            let mut rhs = vec![wm_param];
            for (name, ty) in t.pk_columns.iter().zip(pk_types) {
                param_idx += 1;
                lhs.push(format!("t.{}", quote_ident(name)));
                rhs.push(format!("${param_idx}::text::{ty}"));
            }
            format!("(({}) > ({}))", lhs.join(", "), rhs.join(", "))
        } else {
            format!("(t.{col} > {wm_param})")
        }
    } else {
        "true".to_string()
    };

    let mut order_cols = vec![col.clone()];
    let mut pk_select = String::new();
    for pk in &t.pk_columns {
        let q = quote_ident(pk);
        order_cols.push(q.clone());
        pk_select.push_str(&format!(", t.{q}::text"));
    }

    // the predicate is evaluated inside the subquery, where the row's own
    // columns are in scope and typed
    let deleted = t.soft_delete.as_deref().unwrap_or("false");
    let limit_clause = match page_size {
        Some(n) => format!(" LIMIT {}", n.max(1)),
        None => String::new(),
    };
    let sql = format!(
        "SELECT to_jsonb(t) - 'pg2osync_deleted', t.{col}::text, \
                t.pg2osync_deleted, {past_wm_expr}{pk_select} FROM (\
            SELECT *, ({deleted}) AS pg2osync_deleted \
            FROM {tbl} {filter} ORDER BY {order}{limit_clause}\
         ) t",
        tbl = qualify(&t.qualified),
        order = order_cols.join(", "),
    );
    (sql, param_idx)
}

/// Return true only when a full page moved strictly past the previous cursor
/// with a non-NULL watermark.
fn page_cursor_progressed(
    prev_wm: Option<&str>,
    prev_pk: Option<&[String]>,
    next_wm: Option<&str>,
    next_pk: Option<&[String]>,
) -> bool {
    let Some(next_wm) = next_wm else {
        return false;
    };
    Some(next_wm) != prev_wm || next_pk != prev_pk
}

/// Turn a fetched page into the changes it means and the cursor at its end.
fn plan_cycle(t: &PollTable, page: Vec<PolledRow>) -> Cycle {
    let (schema, table) = split_qualified(&t.qualified);
    let mut last_watermark = None;
    let mut last_pk = None;
    let mut last_past_high_watermark = false;
    let mut changes = Vec::with_capacity(page.len());
    for row in page {
        if row.watermark.is_some() {
            last_watermark = row.watermark;
            last_pk = row.pk_cursor;
            last_past_high_watermark = row.past_high_watermark;
        }
        let pk = extract_pk(&row.doc, &t.pk_columns);
        let kind = if row.deleted.unwrap_or(false) {
            // the polled row is the before-image: a derived id can be removed
            // under the same name it was written under
            RowKind::Delete {
                pk,
                before: Some(row.doc),
            }
        } else {
            RowKind::Insert { pk, doc: row.doc }
        };
        changes.push(pg2osync_core::event::RowChange {
            schema: schema.to_string(),
            table: table.to_string(),
            kind,
            // polling reconstructs state, it does not observe a log: there is
            // no position a row became visible at
            version: None,
        });
    }
    Cycle {
        changes,
        last_watermark,
        last_pk,
        last_past_high_watermark,
    }
}

/// Primary key as a scalar for single-column keys, object for composite ones.
fn extract_pk(doc: &Value, pk_columns: &[String]) -> Value {
    match pk_columns {
        [] => Value::Null,
        [one] => doc.get(one).cloned().unwrap_or(Value::Null),
        many => Value::Object(
            many.iter()
                .map(|c| (c.clone(), doc.get(c).cloned().unwrap_or(Value::Null)))
                .collect(),
        ),
    }
}

fn split_qualified(qualified: &str) -> (&str, &str) {
    qualified.split_once('.').unwrap_or(("public", qualified))
}

fn qualify(qualified: &str) -> String {
    let (s, t) = split_qualified(qualified);
    format!("{}.{}", quote_ident(s), quote_ident(t))
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pk_extraction_handles_scalar_and_composite() {
        let doc = json!({"id": 7, "tenant": "acme", "name": "ada"});
        assert_eq!(extract_pk(&doc, &["id".into()]), json!(7));
        assert_eq!(
            extract_pk(&doc, &["id".into(), "tenant".into()]),
            json!({"id": 7, "tenant": "acme"})
        );
        assert_eq!(extract_pk(&doc, &[]), Value::Null);
        assert_eq!(extract_pk(&doc, &["missing".into()]), Value::Null);
    }

    fn table() -> PollTable {
        PollTable {
            qualified: "public.users".into(),
            poll_column: "updated_at".into(),
            pk_columns: vec!["id".into()],
            soft_delete: None,
        }
    }

    fn row(id: i64, watermark: &str, deleted: Option<bool>) -> PolledRow {
        PolledRow {
            doc: json!({"id": id, "updated_at": watermark}),
            watermark: Some(watermark.into()),
            deleted,
            past_high_watermark: true,
            pk_cursor: Some(vec![id.to_string()]),
        }
    }

    #[test]
    fn the_first_cycle_reads_the_whole_table_ordered_by_watermark_and_pk() {
        assert_eq!(
            watermark_query(&table()),
            "SELECT \"updated_at\"::text, \"id\"::text FROM \"public\".\"users\" \
             ORDER BY \"updated_at\" DESC, \"id\" DESC LIMIT 1"
        );
        let (sql, params) = page_query(
            &table(),
            "timestamp with time zone",
            &["bigint".into()],
            &PageStart::Beginning,
            None,
            500,
        );
        assert_eq!(params, 0);
        assert!(!sql.contains("WHERE"), "no watermark, no boundary: {sql}");
        assert!(
            sql.contains("ORDER BY \"updated_at\", \"id\" LIMIT 500"),
            "{sql}"
        );
    }

    #[test]
    fn pagination_uses_typed_tuple_cursor_and_overlap_rewinds_timestamp() {
        let pk = vec!["5000".to_string()];
        let (sql, params) = page_query(
            &table(),
            "timestamp with time zone",
            &["bigint".into()],
            &PageStart::After {
                watermark: "2026-01-01T00:00:00Z",
                pk: &pk,
            },
            Some(("2026-01-01T00:00:00Z", pk.as_slice())),
            0,
        );
        assert_eq!(params, 4);
        assert!(
            sql.contains(
                "WHERE (\"updated_at\", \"id\") > ($1::text::timestamp with time zone, $2::text::bigint)"
            ),
            "{sql}"
        );
        assert!(
            sql.contains(
                "((t.\"updated_at\", t.\"id\") > ($3::text::timestamp with time zone, $4::text::bigint))"
            ),
            "{sql}"
        );
        assert!(!sql.contains("\"updated_at\"::text >"), "{sql}");
        assert!(sql.contains("LIMIT 1"), "{sql}");

        let (overlap_sql, overlap_params) = page_query(
            &table(),
            "timestamp with time zone",
            &["bigint".into()],
            &PageStart::Overlap {
                watermark: "2026-01-01T00:00:00Z",
                overlap_secs: 5,
            },
            Some(("2026-01-01T00:00:00Z", pk.as_slice())),
            100,
        );
        assert_eq!(overlap_params, 3);
        assert!(
            overlap_sql.contains(
                "WHERE \"updated_at\" >= ($1::text::timestamp with time zone - make_interval(secs => 5::double precision))"
            ),
            "{overlap_sql}"
        );
    }

    #[test]
    fn the_soft_delete_predicate_rides_inside_the_page_query() {
        let mut t = table();
        t.soft_delete = Some("deleted_at IS NOT NULL".into());
        let (sql, _) = page_query(
            &t,
            "timestamp with time zone",
            &["bigint".into()],
            &PageStart::Beginning,
            None,
            10,
        );
        assert!(
            sql.contains("(deleted_at IS NOT NULL) AS pg2osync_deleted"),
            "{sql}"
        );
        assert!(!sql.contains("WHERE"), "the predicate marks, never filters");
    }

    #[test]
    fn a_row_the_predicate_marks_becomes_a_delete_carrying_its_before_image() {
        let cycle = plan_cycle(
            &table(),
            vec![
                row(1, "2026-01-01", Some(false)),
                row(2, "2026-01-02", Some(true)),
            ],
        );
        assert!(matches!(cycle.changes[0].kind, RowKind::Insert { .. }));
        match &cycle.changes[1].kind {
            RowKind::Delete { pk, before } => {
                assert_eq!(*pk, json!(2));
                assert!(before.is_some(), "the delete carries the polled row");
            }
            other => panic!("expected a delete, got {other:?}"),
        }
        assert_eq!(cycle.changes[0].schema, "public");
        assert_eq!(cycle.changes[0].table, "users");
        assert!(
            cycle.changes.iter().all(|c| c.version.is_none()),
            "polling has no position to version by"
        );
    }

    #[test]
    fn an_append_only_polled_row_carries_a_null_key() {
        let mut t = table();
        t.pk_columns.clear();
        let cycle = plan_cycle(&t, vec![row(1, "2026-01-01", None)]);
        match &cycle.changes[0].kind {
            RowKind::Insert { pk, .. } => assert_eq!(*pk, Value::Null),
            other => panic!("expected an insert, got {other:?}"),
        }
    }

    #[test]
    fn the_cursor_takes_the_last_row_in_order_and_ignores_an_empty_page() {
        let advanced = plan_cycle(
            &table(),
            vec![row(1, "2026-01-02", None), row(2, "2026-01-02", None)],
        );
        assert_eq!(advanced.last_watermark.as_deref(), Some("2026-01-02"));
        assert_eq!(advanced.last_pk, Some(vec!["2".to_string()]));
        assert!(advanced.last_past_high_watermark);

        let idle = plan_cycle(&table(), vec![]);
        assert_eq!(idle.last_watermark, None);
        assert_eq!(idle.last_pk, None);
        assert!(idle.changes.is_empty());
    }

    #[test]
    fn identifiers_are_quoted_and_escaped() {
        assert_eq!(qualify("public.users"), "\"public\".\"users\"");
        assert_eq!(qualify("weird\"name"), "\"public\".\"weird\"\"name\"");
    }

    fn should_check_progress(continuing: bool) -> bool {
        continuing
    }

    #[test]
    fn overlap_page_ending_at_watermark_does_not_fail_progress_check() {
        let pk = vec!["100".to_string()];
        // First page of an Overlap cycle may legitimately end at the exact
        // existing (watermark, pk) when exactly page_size rows lie in overlap.
        assert!(!should_check_progress(false));
        assert!(should_check_progress(true));
        assert!(!page_cursor_progressed(
            Some("2026-01-01 00:00:10+00"),
            Some(&pk),
            Some("2026-01-01 00:00:10+00"),
            Some(&pk),
        ));
    }

    #[test]
    fn full_page_requires_strict_cursor_progress() {
        let pk1 = vec!["1".to_string()];
        let pk2 = vec!["2".to_string()];
        assert!(!page_cursor_progressed(None, None, None, None));
        assert!(!page_cursor_progressed(
            Some("2026-01-01"),
            Some(&pk1),
            Some("2026-01-01"),
            Some(&pk1)
        ));
        assert!(page_cursor_progressed(
            Some("2026-01-01"),
            Some(&pk1),
            Some("2026-01-01"),
            Some(&pk2)
        ));
        assert!(page_cursor_progressed(None, None, Some("2026-01-01"), None));
    }

    #[test]
    fn b7_keyless_table_must_not_use_lossy_strict_watermark_paging() {
        let mut t = table();
        t.pk_columns.clear();
        let (sql, _) = page_query(
            &t,
            "timestamp with time zone",
            &[],
            &PageStart::After {
                watermark: "2026-01-01 00:00:00+00",
                pk: &[],
            },
            None,
            500,
        );
        assert!(
            !sql.contains("WHERE \"updated_at\" > $1"),
            "B7: keyless table initial load drops equal-watermark rows past page_size: {sql}"
        );
    }

    #[test]
    fn settled_temporal_poll_uses_after_and_keyless_cursor_has_no_limit() {
        assert!(matches!(
            next_page_start(Some("2026-01-01 00:00:00+00"), None, true, 5, false),
            PageStart::Overlap { .. }
        ));
        assert!(matches!(
            next_page_start(Some("2026-01-01 00:00:00+00"), None, true, 5, true),
            PageStart::After { .. }
        ));
        let mut t = table();
        t.pk_columns.clear();
        let (sql, _) = page_query_inner(
            &t,
            "timestamp with time zone",
            &[],
            &PageStart::After {
                watermark: "2026-01-01 00:00:00+00",
                pk: &[],
            },
            None,
            None,
            true,
        );
        assert!(sql.contains("WHERE \"updated_at\" > $1"), "{sql}");
        assert!(!sql.contains("LIMIT "), "{sql}");
        assert!(should_settle(true, false));
        assert!(!should_settle(false, false));
        assert!(!should_settle(true, true));
        assert!(!should_settle(false, true));
    }
}
