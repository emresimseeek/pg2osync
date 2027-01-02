//! A table read a key range at a time, each row turned into what the pipeline
//! would write for it by the load's own reader and the engine's own rules.

use crate::backfill::{self, ColMeta, KeyRange, RangePlan};
use crate::config::{AppConfig, TableSync};
use crate::keys::{self, KeyLookup};
use crate::reconcile::{qualify, quote_ident};
use crate::run;
use anyhow::{Context as _, Result, bail};
use pg2osync_core::aggregate::AggregateSpec;
use pg2osync_core::event::ChangeEvent;
use pg2osync_core::sink::{DocumentOp, LsnOp};
use pg2osync_core::stream_state::VersionBase;
use pg2osync_engine::RuleSet;
use pg2osync_source::Lsn;
use pg2osync_source::children::{ChildSpec, ColumnTypeCache};
use serde_json::Value;
use std::sync::Arc;
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

/// How much of the rows of one range is held at a time, as documents weigh it.
/// The chart limits the pod to 512 MiB, and settling holds a range up to four
/// times: the rows and the documents, before and after.
pub(crate) const BUDGET: usize = 8 * 1024 * 1024;

/// What a read keeps of the rows it renders.
#[derive(Clone, Copy)]
enum Keep {
    /// The documents, until more than one row weighs more than this.
    Within(usize),
    /// Everything about them but their content.
    Places,
}

/// Roughly what a value takes in memory: its text and a word or two for each
/// of its parts.
pub(crate) fn weight(value: &Value) -> usize {
    const PART: usize = 24;
    match value {
        Value::String(text) => PART + text.len(),
        Value::Array(items) => PART + items.iter().map(weight).sum::<usize>(),
        Value::Object(fields) => {
            PART + fields
                .iter()
                .map(|(name, value)| name.len() + weight(value))
                .sum::<usize>()
        }
        _ => PART,
    }
}

impl Rendered {
    pub(crate) fn weight(&self) -> usize {
        self.upserts
            .iter()
            .map(|op| match &op.op {
                DocumentOp::Upsert { doc, .. } => weight(doc),
                _ => 0,
            })
            .sum()
    }
}

/// One row as the pipeline would write it.
pub(crate) struct Rendered {
    /// The row's key as text, empty for a composite one.
    pub(crate) key: String,
    pub(crate) upserts: Vec<LsnOp>,
}

/// The reader of one table. Its connections hold no snapshot between two reads.
pub(crate) struct TableReader {
    client: Client,
    second_level: Option<tokio::sync::Mutex<Client>>,
    table: TableSync,
    cols: Vec<ColMeta>,
    child_specs: Vec<ChildSpec>,
    agg_specs: Vec<AggregateSpec>,
    filter: Option<pg2osync_core::filter::Filter>,
    rules: Arc<RuleSet>,
    keys: Vec<String>,
    key_types: ColumnTypeCache,
    policies_filter_rows: bool,
    /// Of the single key column; meaningless for a composite key.
    lookup: KeyLookup,
    /// Rows read whose key is not text that could find them again.
    unreadable: std::sync::atomic::AtomicU64,
}

impl TableReader {
    pub(crate) async fn open(cfg: &AppConfig, source_url: &str, table: &TableSync) -> Result<Self> {
        if table.append_only {
            bail!("{} is append-only: its documents have no key", table.table);
        }
        let tls = cfg.tls_settings(source_url)?;
        let session = cfg.source.sql_session_options().for_copy();
        let client = pg2osync_source::tls::connect_with_options(&tls, source_url, &session)
            .await
            .context("cannot open the connection that reads the rows")?;
        let (schema, name) = backfill::split_qualified(&table.table);
        let owner = (schema.to_string(), name.to_string());
        let mut children = run::child_specs_for(cfg)?;
        run::resolve_child_order(&mut children, &client, cfg.source.carried_by()).await?;
        let mut aggregates = run::aggregate_specs_for(cfg)?;
        let pk_columns = pg2osync_source::catalog::table_info(&client, schema, name)
            .await
            .with_context(|| format!("cannot inspect primary key of {}", table.table))?
            .pk_columns;
        let mut key_columns = std::collections::HashMap::new();
        key_columns.insert(owner.clone(), pk_columns);
        run::apply_catalog_parent_keys(cfg, &key_columns, &mut children, &mut aggregates, None)?;
        let child_specs = children.remove(&owner).unwrap_or_default();
        let agg_specs = aggregates.remove(&owner).unwrap_or_default();
        let second_level = if child_specs.iter().any(|spec| !spec.children.is_empty()) {
            Some(tokio::sync::Mutex::new(
                pg2osync_source::tls::connect_with_options(&tls, source_url, &session)
                    .await
                    .context("cannot open the connection for the second level")?,
            ))
        } else {
            None
        };
        let cols = backfill::load_columns(
            &client,
            &table.table,
            &child_specs,
            &agg_specs,
            cfg.source.carried_by(),
        )
        .await?;
        let keys: Vec<String> = cols
            .iter()
            .filter(|c| c.is_pk)
            .map(|c| c.name.clone())
            .collect();
        if keys.is_empty() {
            bail!("{} has no primary key to cut it by", table.table);
        }
        let mut lookup = KeyLookup::AsIs;
        if let [key] = keys.as_slice()
            && let Some(column) = cols.iter().find(|c| c.name == *key)
        {
            lookup = keys::lookup_of(&client, column.type_oid, false).await?;
        }
        Ok(Self {
            client,
            second_level,
            table: table.clone(),
            cols,
            child_specs,
            agg_specs,
            filter: run::table_filters(cfg)?.remove(&table.table),
            rules: Arc::new(run::rule_set(cfg)?),
            keys,
            key_types: ColumnTypeCache::new(),
            policies_filter_rows: session.policies_filter_rows,
            lookup,
            unreadable: Default::default(),
        })
    }

    pub(crate) fn lookup(&self) -> &KeyLookup {
        &self.lookup
    }

    /// The columns of the key.
    pub(crate) fn key_columns(&self) -> &[String] {
        &self.keys
    }

    /// How many rows were left aside since this was last asked, their key not
    /// being text that finds them.
    pub(crate) fn take_unreadable(&self) -> u64 {
        self.unreadable
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    /// Where the range that starts at `from` ends: the key `rows` rows further,
    /// as SQL literals, or `None` when the range reaches the end of the table.
    pub(crate) async fn end_of_range(
        &self,
        from: Option<&str>,
        rows: u64,
    ) -> Result<Option<String>> {
        let sql = bound_statement(&self.table.table, &self.keys, from, rows);
        let row = self
            .client
            .query_opt(&sql, &[])
            .await
            .with_context(|| format!("cannot cut a key range of {}", self.table.table))?;
        Ok(row.map(|row| {
            let literals: Vec<String> = (0..self.keys.len()).map(|i| row.get(i)).collect();
            tuple(&literals)
        }))
    }

    /// The rows from `from` up to `to`, or `None` when there are several and
    /// their documents weigh more than `budget`: the caller takes fewer.
    pub(crate) async fn range(
        &self,
        from: Option<&str>,
        to: Option<&str>,
        budget: usize,
    ) -> Result<Option<Vec<Rendered>>> {
        let key = tuple(
            &self
                .keys
                .iter()
                .map(|k| format!("p.{}", quote_ident(k)))
                .collect::<Vec<_>>(),
        );
        let bounds: Vec<String> = [(">=", from), ("<", to)]
            .into_iter()
            .filter_map(|(op, bound)| bound.map(|bound| format!("{key} {op} {bound}")))
            .collect();
        let predicate = (!bounds.is_empty()).then(|| bounds.join(" AND "));
        self.read(predicate.as_deref(), Keep::Within(budget)).await
    }

    /// The column the rows are keyed by, `None` for a composite key.
    pub(crate) fn key_column(&self) -> Option<&str> {
        match self.keys.as_slice() {
            [key] => Some(key),
            _ => None,
        }
    }

    /// All catalog primary-key columns for this table.
    pub(crate) fn pk_columns(&self) -> &[String] {
        &self.keys
    }

    /// The end of the source's log: everything visible by now committed below
    /// it.
    pub(crate) async fn position(&self) -> Result<Lsn> {
        let row = self
            .client
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .context("cannot read pg_current_wal_lsn()")?;
        let text: String = row.get(0);
        text.parse()
            .map_err(|e| anyhow::anyhow!("cannot parse the position {text:?}: {e}"))
    }

    /// The rows that hold these values in `column`.
    pub(crate) async fn rows_of(&mut self, column: &str, keys: &[String]) -> Result<Vec<Rendered>> {
        let predicate = self.keys_of(column, keys).await?;
        let rows = self
            .read(Some(&predicate), Keep::Within(usize::MAX))
            .await?;
        rows.context("a read without a budget ran over it")
    }

    /// Where the rows holding these values put their documents, without the
    /// documents: enough to tell which have no row, and however many rows there
    /// are, only one is held at a time.
    pub(crate) async fn places_of(
        &mut self,
        column: &str,
        keys: &[String],
    ) -> Result<Vec<Rendered>> {
        let predicate = self.keys_of(column, keys).await?;
        let rows = self.read(Some(&predicate), Keep::Places).await?;
        rows.context("a read without a budget ran over it")
    }

    /// Whether the table holds a row the index should have at all, `None` when
    /// that could not be told in time: a condition no index serves reads the
    /// whole table.
    pub(crate) async fn has_rows(&self) -> Result<Option<bool>> {
        let mut conditions = Vec::new();
        if let Some(predicate) = &self.table.soft_delete {
            conditions.push(format!("NOT ({predicate})"));
        }
        if let Some(filter) = &self.filter {
            conditions.push(format!(
                "({})",
                filter.to_sql(&crate::backfill::pg_dialect_bare())
            ));
        }
        let filtered = if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        };
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM {}{filtered})",
            qualify(&self.table.table)
        );
        let read = async {
            pg2osync_source::tls::begin_row_read(&self.client, self.policies_filter_rows).await?;
            self.client
                .batch_execute("SET LOCAL statement_timeout = '30s'")
                .await?;
            let row = self.client.query_one(&sql, &[]).await?;
            pg2osync_source::tls::end_row_read(&self.client).await?;
            Ok::<bool, tokio_postgres::Error>(row.get(0))
        };
        match read.await {
            Ok(found) => Ok(Some(found)),
            Err(e) if e.code() == Some(&SqlState::QUERY_CANCELED) => {
                self.client.batch_execute("ROLLBACK").await?;
                Ok(None)
            }
            Err(e) => {
                Err(e).with_context(|| format!("cannot tell whether {} has rows", self.table.table))
            }
        }
    }

    async fn keys_of(&mut self, column: &str, keys: &[String]) -> Result<String> {
        let (schema, name) = backfill::split_qualified(&self.table.table);
        let array_type = pg2osync_source::children::array_type_of(
            &self.client,
            &mut self.key_types,
            schema,
            name,
            column,
        )
        .await
        .with_context(|| format!("cannot inspect the key type of {}", self.table.table))?;
        Ok(keys_predicate(column, keys, &array_type))
    }

    async fn read(&self, predicate: Option<&str>, keep: Keep) -> Result<Option<Vec<Rendered>>> {
        let (schema, name) = backfill::split_qualified(&self.table.table);
        let keys = std::sync::Mutex::new(std::collections::VecDeque::new());
        let plan = RangePlan {
            schema,
            table: name,
            qualified: &self.table.table,
            cols: &self.cols,
            data_cols: &self.cols
                [..self.cols.len() - self.child_specs.len() - self.agg_specs.len()],
            child_specs: &self.child_specs,
            agg_specs: &self.agg_specs,
            soft_delete: self.table.soft_delete.as_deref(),
            pk_column: None,
            append_only: false,
            filter: predicate,
            table_filter: self.filter.as_ref(),
            second_level: self.second_level.as_ref(),
            policies_filter_rows: self.policies_filter_rows,
            // the versions of what is read here are never written: a repair
            // takes the one of the document it replaces
            version_base: VersionBase::ZERO,
            position: Some(0),
            narrow: predicate,
            keys: Some(&keys),
        };
        let whole = KeyRange {
            from: None,
            to: None,
        };
        let (tx, mut rx) = pg2osync_core::event_channel(1, run::COPY_QUEUE_BYTES);
        let read = async move { backfill::read_range(&plan, &self.client, &whole, &tx).await };
        // A row that cannot be rendered does not stop the reader: the `COPY` is
        // drained to its end, or the connection is left inside its transaction.
        let render = async {
            let mut rendered = Vec::new();
            let mut failed = None;
            let (mut held, mut over) = (0usize, false);
            while let Some(event) = rx.recv().await {
                let ChangeEvent::Row(row) = event else {
                    continue;
                };
                let key = keys
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pop_front()
                    .unwrap_or_default();
                if over {
                    continue;
                }
                // a key that is not the one in the table finds no row, and a
                // row not found is a document deleted
                if key.contains('\u{FFFD}') {
                    self.unreadable
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    continue;
                }
                match pg2osync_engine::row_operations(&self.rules, &row) {
                    Ok(mut upserts) => {
                        upserts.retain(|op| matches!(op.op, DocumentOp::Upsert { .. }));
                        let mut row = Rendered { key, upserts };
                        match keep {
                            Keep::Places => {
                                for op in &mut row.upserts {
                                    if let DocumentOp::Upsert { doc, .. } = &mut op.op {
                                        *doc = Value::Null;
                                    }
                                }
                            }
                            Keep::Within(budget) => {
                                held = held.saturating_add(row.weight());
                                over = held > budget && !rendered.is_empty();
                            }
                        }
                        if over {
                            rendered = Vec::new();
                        } else {
                            rendered.push(row);
                        }
                    }
                    Err(e) => failed = failed.or(Some(e)),
                }
            }
            failed.map_or(Ok((!over).then_some(rendered)), Err)
        };
        let (read, rendered) = tokio::join!(read, render);
        if read.is_err() {
            // a key that is no value of its type fails the statement, and the
            // connection is used again
            self.client.batch_execute("ROLLBACK").await.ok();
        }
        read.with_context(|| format!("cannot read rows of {}", self.table.table))?;
        Ok(rendered?)
    }
}

fn tuple(parts: &[String]) -> String {
    match parts {
        [one] => one.clone(),
        many => format!("({})", many.join(", ")),
    }
}

fn bound_statement(table: &str, keys: &[String], from: Option<&str>, rows: u64) -> String {
    let columns: Vec<String> = keys
        .iter()
        .map(|k| format!("p.{}", quote_ident(k)))
        .collect();
    let selected: Vec<String> = columns
        .iter()
        .map(|c| format!("quote_literal({c}::text)"))
        .collect();
    let after = from.map_or_else(String::new, |from| {
        format!(" WHERE {} >= {from}", tuple(&columns))
    });
    format!(
        "SELECT {} FROM {} p{after} ORDER BY {} OFFSET {rows} LIMIT 1",
        selected.join(", "),
        qualify(table),
        columns.join(", ")
    )
}

/// `text` as a literal that `standard_conforming_strings` does not change.
fn literal(text: &str) -> String {
    let quoted = text.replace('\'', "''");
    if text.contains('\\') {
        format!("E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}

/// The key column stays uncast, so that its index is used.
fn keys_predicate(column: &str, keys: &[String], array_type: &str) -> String {
    let literals: Vec<String> = keys.iter().map(|k| literal(k)).collect();
    format!(
        "p.{} = ANY(ARRAY[{}]::text[]::{array_type})",
        quote_ident(column),
        literals.join(", ")
    )
}
