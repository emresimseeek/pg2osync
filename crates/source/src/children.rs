//! Reading nested child collections from PostgreSQL.
//!
//! Children are resolved on the source side so the engine stays
//! source-agnostic: a parent document simply arrives with extra array fields.
//! Child values are typed natively by PostgreSQL (`to_jsonb`), so no client-side
//! mapping is needed here — which is the one thing that does not carry over to
//! MySQL, whose JSON functions render binary, `bit`, `set` and `decimal`
//! differently from the rest of the pipeline.
//!
//! What a collection *is* — its field names, when a document may claim to hold
//! all of one, how a group of changed rows collapses to the parents it affects —
//! lives in `pg2osync_core::children`, so this reader and the MySQL one cannot
//! answer it differently.

pub use pg2osync_core::children::{
    ChildSpec, Duplicates, ELEMENT_KEY, NestedTally, Pending, Route, Through,
    UNBOUNDED_ARRAY_WARNING, apply_collection, attach_nested, distinct_element_keys, element_keys,
    key_lookup, keys_needing_refetch, route,
};

use crate::error::{Context as _, Result, SourceError};
use serde_json::Value;
use std::collections::HashMap;
use tokio_postgres::Client;

/// Fill in what the catalogue knows: the child's key, to order by.
pub async fn resolve_order(spec: &mut ChildSpec, client: &Client) -> Result<()> {
    let info = crate::catalog::table_info(client, &spec.schema, &spec.table).await?;
    if info.pk_columns.is_empty() && spec.single {
        return Err(SourceError::Config(format!(
            "[[sync.*.children]] single is set on {}, which has no primary key to order \
             by — with no order there is no first row, so two runs could embed different \
             ones. Add a primary key or drop single",
            spec.qualified()
        )));
    }
    if info.pk_columns.is_empty() && spec.max_rows.is_some() {
        return Err(SourceError::Config(format!(
            "[[sync.*.children]] max_rows is set on {}, which has no primary key to \
             order by — the same rows would not be kept twice running. Add a primary \
             key or drop max_rows",
            spec.qualified()
        )));
    }
    if info.pk_columns.is_empty() {
        tracing::warn!(target: "pg2osync::source",
            "{} has no primary key, so the order of its embedded array is whatever the \
             read returns and may differ between the initial load and a later re-fetch",
            spec.qualified());
    }
    let qualified = spec.qualified();
    if let Some(through) = &mut spec.through {
        let [child_key] = info.pk_columns.as_slice() else {
            return Err(SourceError::Config(format!(
                "[[sync.*.children]] {qualified} is reached through {}, so it needs a \
                 single-column primary key for the junction to point at; it has {}",
                through.qualified(),
                info.pk_columns.len()
            )));
        };
        through.child_key = child_key.clone();
    }
    spec.order_by = info.pk_columns;
    if spec.children.is_empty() {
        return Ok(());
    }
    // Every element is matched to its own collections by this one key, and it
    // is what the second level's foreign_key points at.
    let Some(key) = spec.element_key_column().map(str::to_string) else {
        return Err(SourceError::Config(format!(
            "[[sync.*.children]] {qualified} holds a second level, so it needs a \
             single-column primary key for that level's foreign_key to point at; it has {}",
            spec.order_by.len()
        )));
    };
    for grand in &mut spec.children {
        grand.parent_column = key.clone();
        Box::pin(resolve_order(grand, client)).await?;
    }
    Ok(())
}

/// The subquery that turns one child table into one aggregated array per
/// parent key, with the total before any cap.
///
/// Shared by the initial load's `COPY` and the streaming re-fetch so the two
/// cannot disagree about what a child array contains — a disagreement is
/// invisible until someone re-snapshots.
pub fn agg_subquery(spec: &ChildSpec, filter: Option<&str>) -> String {
    let fk = fk_ref(spec);
    let ordered = if spec.order_by.is_empty() {
        String::new()
    } else {
        let cols: Vec<String> = spec
            .order_by
            .iter()
            .map(|c| format!("t.{}", pg_quote_ident(c)))
            .collect();
        format!(" ORDER BY {}", cols.join(", "))
    };
    // A many-to-many collection is this same aggregation with one more join:
    // the junction holds the parent's key, and nothing else about the read —
    // cap, count, order, projection — changes.
    let join = match &spec.through {
        Some(through) => format!(
            " JOIN {}.{} j ON j.{} = t.{}",
            pg_quote_ident(&through.schema),
            pg_quote_ident(&through.table),
            pg_quote_ident(&through.through_key),
            pg_quote_ident(&through.child_key),
        ),
        None => String::new(),
    };
    // The total is counted before the cap applies, so a truncated document
    // can say how many there really are rather than only that it was cut.
    // The filter belongs to the innermost read: applied outside the
    // aggregate it would first aggregate the whole child table and only then
    // discard it, which is a sequential scan per batch.
    let where_clause = match filter {
        Some(predicate) => format!(" WHERE {predicate}"),
        None => String::new(),
    };
    let ranked = format!(
        "SELECT {fk} AS k, {element} AS doc, \
         row_number() OVER (PARTITION BY {fk}{ordered}) AS rn, \
         count(*) OVER (PARTITION BY {fk}) AS total \
         FROM {}.{} t{join}{where_clause}",
        pg_quote_ident(&spec.schema),
        pg_quote_ident(&spec.table),
        element = element_expr(spec),
    );
    let capped = match spec.max_rows {
        Some(n) => format!("SELECT * FROM ({ranked}) r WHERE r.rn <= {n}"),
        None => format!("SELECT * FROM ({ranked}) r"),
    };
    format!(
        "SELECT k, COALESCE(jsonb_agg(doc ORDER BY rn), '[]'::jsonb) AS agg, \
         max(total) AS total FROM ({capped}) c GROUP BY k"
    )
}

/// One child row as the JSON object that lands in the array.
///
/// The projection lives in the element expression rather than after the read, so
/// the `COPY` of the initial load and the per-transaction re-fetch share it by
/// construction; PostgreSQL also never reads a column the expression does not
/// name, which for a TOASTed one is the whole point.
fn element_expr(spec: &ChildSpec) -> String {
    let element = projected_element(spec);
    // An intermediate's key rides beside the projection, which may leave it
    // out, until the second level is attached and core drops it again.
    match spec.element_key_column() {
        Some(key) => format!(
            "(jsonb_build_object({}, t.{}) || {element})",
            pg_quote_literal(ELEMENT_KEY),
            pg_quote_ident(key)
        ),
        None => element,
    }
}

fn projected_element(spec: &ChildSpec) -> String {
    if let Some(columns) = &spec.columns {
        let pairs: Vec<String> = columns
            .iter()
            .map(|c| format!("{}, t.{}", pg_quote_literal(c), pg_quote_ident(c)))
            .collect();
        return format!("jsonb_build_object({})", pairs.join(", "));
    }
    if spec.exclude_columns.is_empty() {
        return "to_jsonb(t)".to_string();
    }
    let names: Vec<String> = spec
        .exclude_columns
        .iter()
        .map(|c| pg_quote_literal(c))
        .collect();
    format!("(to_jsonb(t) - ARRAY[{}]::text[])", names.join(", "))
}

/// Cached column types keyed by `(schema, table, column)`. Keeps key lookups
/// typed across calls without paying a catalog round trip per batch.
pub type ColumnTypeCache = HashMap<(String, String, String), crate::catalog::ColumnType>;

/// Look up (and cache) the PostgreSQL array type matching `schema.table.column`.
pub async fn array_type_of(
    client: &Client,
    cache: &mut ColumnTypeCache,
    schema: &str,
    table: &str,
    column: &str,
) -> Result<String> {
    Ok(column_type_of(client, cache, schema, table, column)
        .await?
        .array)
}

async fn column_type_of(
    client: &Client,
    cache: &mut ColumnTypeCache,
    schema: &str,
    table: &str,
    column: &str,
) -> Result<crate::catalog::ColumnType> {
    let key = (schema.to_string(), table.to_string(), column.to_string());
    if let Some(cached) = cache.get(&key) {
        return Ok(cached.clone());
    }
    let types = crate::catalog::column_types(client, schema, table, &[column.to_string()]).await?;
    let ty = types
        .get(column)
        .ok_or_else(|| SourceError::Config(format!("column {schema}.{table}.{column} not found")))?
        .clone();
    cache.insert(key, ty.clone());
    Ok(ty)
}

/// Joins rows back to the asked keys, so that a result is filed under a key as
/// the caller wrote it: the text PostgreSQL gives back for it may differ.
pub(crate) fn asked(column: &str, array_type: &str) -> String {
    let scalar = array_type.strip_suffix("[]").unwrap_or(array_type);
    format!(
        "JOIN unnest($1::text[]) WITH ORDINALITY AS pg2osync_asked(pg2osync_key, pg2osync_ord) \
         ON {column} = pg2osync_asked.pg2osync_key::{scalar}"
    )
}

/// The key asked for at the ordinal a row of [`asked`] carries.
pub(crate) fn asked_key(keys: &[Value], ord: i64) -> Result<String> {
    usize::try_from(ord - 1)
        .ok()
        .and_then(|i| keys.get(i))
        .map(key_lookup)
        .ok_or_else(|| SourceError::protocol(format!("a key lookup returned ordinal {ord}")))
}

/// A column's text as the value the stream would have carried.
fn streamed_value(column: &str, type_oid: u32, raw: Option<&str>) -> Result<Value> {
    crate::typemap::convert(type_oid, raw.map(str::as_bytes))
        .map_err(|e| SourceError::Config(format!("{column}: value conversion failed: {e}")))
}

/// Every column of a table with its type, in the order a row is read in.
pub(crate) async fn table_columns(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<Vec<(String, u32)>> {
    let rows = client
        .query(
            "SELECT a.attname::text, a.atttypid::int4 \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 \
               AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&schema, &table],
        )
        .await
        .catalog_ctx(|| format!("cannot read the columns of {schema}.{table}"))?;
    Ok(rows
        .iter()
        .map(|r| (r.get(0), r.get::<_, i32>(1) as u32))
        .collect())
}

/// The select list that reads a row of the table aliased `t` for [`row_document`].
pub(crate) fn row_select(columns: &[(String, u32)]) -> String {
    columns
        .iter()
        .map(|(name, _)| crate::typemap::streamed_text(&format!("t.{}", pg_quote_ident(name))))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A row read with [`row_select`], whose first column is at `from`, as the
/// document the stream or the load would have made of it.
pub(crate) fn row_document(
    row: &tokio_postgres::Row,
    from: usize,
    columns: &[(String, u32)],
) -> Result<Value> {
    let mut doc = serde_json::Map::new();
    for (i, (name, oid)) in columns.iter().enumerate() {
        let raw: Option<&str> = row.get(from + i);
        doc.insert(name.clone(), streamed_value(name, *oid, raw)?);
    }
    Ok(Value::Object(doc))
}

/// Every listed parent's child array, in one query.
///
/// One query per collection per batch rather than per changed row: a
/// transaction touching a thousand children of one parent asks once. Returns
/// the array and the total the source holds, keyed by the parent key so the
/// caller can match without another comparison.
pub async fn fetch_many(
    spec: &ChildSpec,
    client: &Client,
    keys: &[Value],
    key_types: &mut ColumnTypeCache,
) -> Result<HashMap<String, (Value, i64)>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let (fk_schema, fk_table) = match &spec.through {
        Some(through) => (through.schema.as_str(), through.table.as_str()),
        None => (spec.schema.as_str(), spec.table.as_str()),
    };
    let array_type =
        array_type_of(client, key_types, fk_schema, fk_table, &spec.foreign_key).await?;
    let (predicate, param) = any_predicate(&fk_ref(spec), keys, Some(&array_type));
    let sql = format!(
        "SELECT pg2osync_asked.pg2osync_ord, c.agg, c.total FROM ({}) c {}",
        agg_subquery(spec, Some(&predicate)),
        asked("c.k", &array_type),
    );
    let rows = client
        .query(&sql, &[param.as_ref()])
        .await
        .catalog_ctx(|| format!("child fetch failed for {}", spec.qualified()))?;
    let mut out = HashMap::new();
    for row in rows {
        let key = asked_key(keys, row.get(0))?;
        let agg: Value = row.get(1);
        let total: i64 = row.get(2);
        out.insert(key, (agg, total));
    }
    Ok(out)
}

/// The parent key as the aggregation refers to it, qualified by the table that
/// holds it.
///
/// Qualified even without a junction: a child table with a column named like the
/// parent's key would otherwise make the predicate ambiguous the moment a join
/// stands beside it.
fn fk_ref(spec: &ChildSpec) -> String {
    let alias = if spec.through.is_some() { "j" } else { "t" };
    format!("{alias}.{}", pg_quote_ident(&spec.foreign_key))
}

/// A `bytea` key as SQL reads it: the stream's documents hold base64.
fn bytea_text(key: &str) -> String {
    use base64::Engine as _;
    match base64::engine::general_purpose::STANDARD.decode(key) {
        Ok(bytes) if !key.starts_with("\\x") => {
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("\\x{hex}")
        }
        _ => key.to_string(),
    }
}

/// The [`agg_subquery`] filter that narrows a collection to the parents whose
/// keys `keys` selects, so reading a few parents does not aggregate the whole
/// child table.
pub fn of_parents(spec: &ChildSpec, keys: &str) -> String {
    format!("{} IN ({keys})", fk_ref(spec))
}

/// Build an index-friendly `col = ANY(...)` predicate.
///
/// When `array_type` (from `format_type(typarray, -1)`, e.g. `"uuid[]"`,
/// `"bigint[]"`, `"text[]"`) is provided, the parameter array is cast to that
/// type and the column stays uncast so PostgreSQL can use its B-tree index.
pub(crate) fn any_predicate(
    quoted_column: &str,
    keys: &[Value],
    array_type: Option<&str>,
) -> (String, Box<dyn tokio_postgres::types::ToSql + Sync + Send>) {
    if let Some(arr_ty) = array_type {
        return (
            format!("{quoted_column} = ANY($1::text[]::{arr_ty})"),
            Box::new(
                keys.iter()
                    .map(|k| match k {
                        Value::String(s) if arr_ty == "bytea[]" => bytea_text(s),
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect::<Vec<String>>(),
            ),
        );
    }
    let all_ints: Option<Vec<i64>> = keys
        .iter()
        .map(|k| match k {
            Value::Number(n) => n.as_i64(),
            _ => None,
        })
        .collect();
    match all_ints {
        Some(ints) => (
            format!("{quoted_column} = ANY($1::bigint[])"),
            Box::new(ints),
        ),
        None => (
            format!("{quoted_column}::text = ANY($1::text[])"),
            Box::new(
                keys.iter()
                    .map(|k| match k {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect::<Vec<String>>(),
            ),
        ),
    }
}

pub(crate) fn pg_quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn pg_quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Attach every configured child collection to a group of parent documents.
///
/// One query per collection for the whole group, which is the difference between
/// this and asking per row: a transaction touching a thousand children of one
/// parent asks once.
///
/// A collection cut short by `max_rows` says so in the document — the array plus
/// `<field>_truncated` and `<field>_total` — because a consumer cannot otherwise
/// tell a short array from a complete one, and silently handing over part of a
/// collection as if it were all of it is the failure this avoids.
pub async fn attach_children_batch(
    docs: &mut [(Value, &mut Value)],
    children: &[ChildSpec],
    client: &Client,
    key_types: &mut ColumnTypeCache,
) -> Result<()> {
    if docs.is_empty() {
        return Ok(());
    }
    let keys: Vec<Value> = docs.iter().map(|(key, _)| key.clone()).collect();
    for spec in children {
        let by_key = fetch_many(spec, client, &keys, key_types).await?;
        // Summarised per collection rather than logged per document: a batch
        // where every parent is truncated would otherwise be one line each.
        let mut cut = 0usize;
        let mut largest: Option<(Value, i64)> = None;
        let mut duplicates = Duplicates::default();
        for (key, doc) in docs.iter_mut() {
            let (arr, total) = match by_key.get(&key_lookup(key)) {
                Some((arr, total)) => (arr.clone(), *total),
                None => (Value::Array(vec![]), 0),
            };
            // shaped by core rather than here, so the streamed document and the
            // loaded one cannot differ about what a collection looks like
            let applied = apply_collection(doc, spec, arr, total);
            if applied.truncated {
                cut += 1;
            }
            duplicates.record(spec, key, applied.matched);
            if largest.as_ref().is_none_or(|(_, most)| total > *most) {
                largest = Some((key.clone(), total));
            }
        }
        if let Some(message) = duplicates.message(spec) {
            tracing::warn!(target: "pg2osync::source", "{message}");
        }
        let mut collections: Vec<&mut Value> = docs
            .iter_mut()
            .filter_map(|(_, doc)| doc.get_mut(&spec.field))
            .collect();
        attach_second_level(spec, client, &mut collections, key_types).await?;
        match largest {
            Some((key, total)) if cut > 0 => tracing::warn!(target: "pg2osync::source",
                "{cut} document(s) embed only max_rows of {}, and say so in {} and {}; \
                 the largest is parent {key} with {total} rows",
                spec.qualified(), spec.truncated_field(), spec.total_field()),
            // The number where this stops being a throughput question: past it
            // OpenSearch refuses a document whose field is mapped `nested`,
            // because every element becomes a hidden Lucene sub-document.
            Some((key, total)) if total >= UNBOUNDED_ARRAY_WARNING => {
                tracing::warn!(target: "pg2osync::source",
                    "parent {key} embeds {total} rows from {}; a target that maps the field \
                     as `nested` refuses more than {UNBOUNDED_ARRAY_WARNING}. Set max_rows \
                     on the collection to bound it",
                    spec.qualified())
            }
            _ => {}
        }
    }
    Ok(())
}

/// Attach `spec`'s second level to every element of a group of its
/// collections, in one query per second-level collection.
///
/// Shared by the initial load and the streamed re-fetch, so a second-level
/// array is the same whichever of the two wrote the document. A collection
/// with no second level is left alone, and so pays nothing.
pub async fn attach_second_level(
    spec: &ChildSpec,
    client: &Client,
    collections: &mut [&mut Value],
    key_types: &mut ColumnTypeCache,
) -> Result<()> {
    if spec.children.is_empty() {
        return Ok(());
    }
    let keys = distinct_element_keys(collections.iter().map(|c| &**c));
    let mut fetched = Vec::with_capacity(spec.children.len());
    for grand in &spec.children {
        fetched.push(fetch_many(grand, client, &keys, key_types).await?);
    }
    let mut tallies = vec![NestedTally::default(); spec.children.len()];
    for collection in collections.iter_mut() {
        attach_nested(collection, spec, &fetched, &mut tallies);
    }
    for (grand, tally) in spec.children.iter().zip(&tallies) {
        if let Some(message) = tally.duplicates.message(grand) {
            tracing::warn!(target: "pg2osync::source", "{message}");
        }
        if let Some(message) = tally.cut_message(spec, grand) {
            tracing::warn!(target: "pg2osync::source", "{message}");
        }
    }
    Ok(())
}

/// The roots a group of changed intermediate rows belongs to, in one query.
///
/// A second-level row names the intermediate row it is nested in, not a
/// document, so the transaction's distinct intermediate keys are turned into
/// root keys at commit, the way a many-to-many child's keys are. The current
/// state is the right one to ask: an intermediate row that moved in the same
/// transaction names its old and new root through its own change. An
/// intermediate whose foreign key is NULL belongs to no document and names
/// nobody.
pub async fn parents_of_children(
    client: &Client,
    spec: &ChildSpec,
    child_keys: &[Value],
    key_types: &mut ColumnTypeCache,
) -> Result<Vec<Value>> {
    if spec.through.is_some() {
        return parents_through(client, spec, child_keys, key_types).await;
    }
    if child_keys.is_empty() {
        return Ok(Vec::new());
    }
    let Some(key) = spec.element_key_column() else {
        return Ok(Vec::new());
    };
    let fk = pg_quote_ident(&spec.foreign_key);
    let array_type = array_type_of(client, key_types, &spec.schema, &spec.table, key).await?;
    let (predicate, param) = any_predicate(
        &format!("c.{}", pg_quote_ident(key)),
        child_keys,
        Some(&array_type),
    );
    let fk_type = column_type_of(
        client,
        key_types,
        &spec.schema,
        &spec.table,
        &spec.foreign_key,
    )
    .await?;
    let sql = format!(
        "SELECT DISTINCT {} FROM {}.{} c WHERE {predicate} AND c.{fk} IS NOT NULL",
        crate::typemap::streamed_text(&format!("c.{fk}")),
        pg_quote_ident(&spec.schema),
        pg_quote_ident(&spec.table),
    );
    let rows = client
        .query(&sql, &[param.as_ref()])
        .await
        .catalog_ctx(|| format!("walk-up to the parent failed for {}", spec.qualified()))?;
    rows.iter()
        .map(|r| streamed_value(&spec.foreign_key, fk_type.oid, r.get(0)))
        .collect()
}

/// Re-read a group of parent rows as the documents the stream makes of them.
///
/// One query for the whole group rather than one per changed child row, keyed by
/// the parent key so the caller can match without comparing again. A key with no
/// row in the result no longer exists, which the caller reports as nothing rather
/// than as an empty document.
pub async fn refetch_parents(
    client: &Client,
    schema: &str,
    table: &str,
    pk_column: &str,
    keys: &[Value],
    key_types: &mut ColumnTypeCache,
    publication: &str,
) -> Result<HashMap<String, Value>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let quoted_pk = format!("t.{}", pg_quote_ident(pk_column));
    let array_type = array_type_of(client, key_types, schema, table, pk_column).await?;
    let (_, param) = any_predicate(&quoted_pk, keys, Some(&array_type));
    let mut columns = table_columns(client, schema, table).await?;
    let left_out =
        crate::catalog::left_out_columns(client, schema, table, Some(publication)).await?;
    columns.retain(|(name, _)| !left_out.contains(name));
    let sql = format!(
        "SELECT pg2osync_asked.pg2osync_ord, {} FROM {}.{} t {}",
        row_select(&columns),
        pg_quote_ident(schema),
        pg_quote_ident(table),
        asked(&quoted_pk, &array_type),
    );
    let rows = client
        .query(&sql, &[param.as_ref()])
        .await
        .catalog_ctx(|| format!("parent refetch failed for {schema}.{table}"))?;
    rows.iter()
        .map(|r| Ok((asked_key(keys, r.get(0))?, row_document(r, 1, &columns)?)))
        .collect()
}

/// The parents a group of changed child rows belongs to, in one query.
///
/// A row of a through collection's child table names no parent — the junction
/// is what does — so the transaction's distinct child keys are resolved once, at
/// commit, and merged into the parents the group already names. One query per
/// collection, whatever the transaction touched.
pub async fn parents_through(
    client: &Client,
    spec: &ChildSpec,
    child_keys: &[Value],
    key_types: &mut ColumnTypeCache,
) -> Result<Vec<Value>> {
    let Some(through) = &spec.through else {
        return Ok(Vec::new());
    };
    if child_keys.is_empty() {
        return Ok(Vec::new());
    }
    let array_type = array_type_of(
        client,
        key_types,
        &through.schema,
        &through.table,
        &through.through_key,
    )
    .await?;
    let (predicate, param) = any_predicate(
        &format!("j.{}", pg_quote_ident(&through.through_key)),
        child_keys,
        Some(&array_type),
    );
    let fk_type = column_type_of(
        client,
        key_types,
        &through.schema,
        &through.table,
        &spec.foreign_key,
    )
    .await?;
    let sql = format!(
        "SELECT DISTINCT {} FROM {}.{} j WHERE {predicate}",
        crate::typemap::streamed_text(&format!("j.{}", pg_quote_ident(&spec.foreign_key))),
        pg_quote_ident(&through.schema),
        pg_quote_ident(&through.table),
    );
    let rows = client
        .query(&sql, &[param.as_ref()])
        .await
        .catalog_ctx(|| format!("junction lookup failed for {}", through.qualified()))?;
    rows.iter()
        .map(|r| streamed_value(&spec.foreign_key, fk_type.oid, r.get(0)))
        .collect()
}

/// Cached metadata for TOAST read-backs, keyed by PostgreSQL relation OID so
/// table renames never collide.
#[derive(Debug, Default)]
pub struct ToastTableCache {
    pk_array_types: HashMap<(u32, String), String>,
    pg13_plus: Option<bool>,
    can_read_control_fns: Option<bool>,
    warned_dropped_cols: std::collections::HashSet<(u32, String)>,
    warned_dropped_tables: std::collections::HashSet<u32>,
}

impl ToastTableCache {
    pub fn new() -> Self {
        Self::default()
    }

    async fn is_pg13_plus(&mut self, client: &Client) -> Result<bool> {
        if let Some(cached) = self.pg13_plus {
            return Ok(cached);
        }
        let val: String = client
            .query_one("SHOW server_version_num", &[])
            .await
            .map_err(|e| SourceError::connect("cannot read PostgreSQL server_version_num", e))?
            .get(0);
        let num = val.trim().parse::<i32>().unwrap_or(130000);
        let pg13 = num >= 130000;
        self.pg13_plus = Some(pg13);
        Ok(pg13)
    }

    async fn pk_array_type(
        &mut self,
        client: &Client,
        rel_oid: u32,
        schema: &str,
        table: &str,
        column: &str,
    ) -> Result<String> {
        let key = (rel_oid, column.to_string());
        if let Some(cached) = self.pk_array_types.get(&key) {
            return Ok(cached.clone());
        }
        let oid_i64 = i64::from(rel_oid);
        let row = client
            .query_opt(
                "SELECT quote_ident(ans.nspname) || '.' || quote_ident(at.typname) \
                 FROM pg_attribute a \
                 JOIN pg_type t ON t.oid = a.atttypid \
                 JOIN pg_type at ON at.oid = t.typarray \
                 JOIN pg_namespace ans ON ans.oid = at.typnamespace \
                 WHERE a.attrelid = $1::bigint::oid \
                   AND a.attname = $2 \
                   AND a.attnum > 0 AND NOT a.attisdropped",
                &[&oid_i64, &column],
            )
            .await
            .map_err(|e| classify_toast_query_error(schema, table, e))?;
        let Some(row) = row else {
            return Err(SourceError::Config(format!(
                "{schema}.{table}.{column}: key column not found during TOAST read-back"
            )));
        };
        let arr: String = row.get(0);
        self.pk_array_types.insert(key, arr.clone());
        Ok(arr)
    }

    fn warn_dropped_col(&mut self, rel_oid: u32, schema: &str, table: &str, col: &str) {
        if self.warned_dropped_cols.insert((rel_oid, col.to_string())) {
            tracing::warn!(
                target: "pg2osync::source",
                "{schema}.{table}.{col}: column disappeared before TOAST read-back; omitting it \
                 until the table is resnapshotted"
            );
        }
    }

    fn warn_dropped_table(&mut self, rel_oid: u32, schema: &str, table: &str) {
        if self.warned_dropped_tables.insert(rel_oid) {
            tracing::warn!(
                target: "pg2osync::source",
                "{schema}.{table} (oid {rel_oid}): table disappeared before TOAST read-back; \
                 skipping pending updates"
            );
        }
    }
}

/// One row whose unchanged TOASTed columns must be read back from PostgreSQL.
///
/// `raw_pk` carries `(col_name, pgoutput_text_literal, type_oid)` directly from
/// the replication tuple so `bytea`, `numeric`, `uuid`, `char(n)`,
/// `timestamptz`, and composite keys are passed as exact typed parameters.
#[derive(Debug, Clone)]
pub struct ToastRequest {
    pub raw_pk: Vec<(String, String, u32)>,
    /// `(column_name, type_oid)` pairs from the relation message, avoiding an
    /// extra catalog query per batch.
    pub columns: Vec<(String, u32)>,
}

/// Outcome of resolving one byte-bounded group of TOAST read-back requests.
#[derive(Debug, Clone)]
pub struct ToastGroupOutcome {
    /// Number of leading requests resolved (and safe for the caller to emit
    /// and drop before requesting the next group).
    pub processed_len: usize,
    /// Columns that disappeared (`42703`) before the read-back and were omitted.
    pub dropped_cols: Vec<String>,
    /// Rows actually answered by PostgreSQL in this group.
    pub answered_rows: u64,
}

/// Upper bounds for one TOAST read-back group.
pub const MAX_TOAST_CHUNK_ROWS: usize = 1000;
pub const MAX_TOAST_CHUNK_BYTES: usize = 32 * 1024 * 1024;
/// Growing pauses while waiting for a decoded commit to become visible in a
/// primary snapshot (capped at 5s). Waiting here does not count as a reconnect.
const VISIBILITY_BACKOFF_MS: &[u64] =
    &[5, 10, 20, 40, 80, 150, 300, 600, 1_000, 2_000, 3_000, 5_000];
const VISIBILITY_WARN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const MAX_RENAME_RETRIES: usize = 16;

/// Result of opening a visibility-verified read-back transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadTxStart {
    /// The `BEGIN READ ONLY` transaction is open, verified, and ready.
    Open,
    /// Shutdown fired while waiting for the commit to become visible; no
    /// transaction is left open.
    Shutdown,
}

struct WaitingGaugeGuard<'a>(Option<&'a std::sync::atomic::AtomicU64>);

impl<'a> WaitingGaugeGuard<'a> {
    fn set(&self) {
        if let Some(g) = self.0 {
            g.store(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl Drop for WaitingGaugeGuard<'_> {
    fn drop(&mut self) {
        if let Some(g) = self.0 {
            g.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

async fn wait_shutdown_signal(shutdown: &tokio::sync::watch::Receiver<bool>) {
    let mut rx = shutdown.clone();
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

struct VisibilityWaiter<'a> {
    fallback_schema: &'a str,
    fallback_table: &'a str,
    txn_xid: Option<u32>,
    shutdown: &'a tokio::sync::watch::Receiver<bool>,
    gauge: WaitingGaugeGuard<'a>,
    attempt: usize,
    wait_started: Option<tokio::time::Instant>,
    next_warn: Option<tokio::time::Instant>,
}

impl<'a> VisibilityWaiter<'a> {
    fn new(
        fallback_schema: &'a str,
        fallback_table: &'a str,
        txn_xid: Option<u32>,
        shutdown: &'a tokio::sync::watch::Receiver<bool>,
        waiting_gauge: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            fallback_schema,
            fallback_table,
            txn_xid,
            shutdown,
            gauge: WaitingGaugeGuard(waiting_gauge),
            attempt: 0,
            wait_started: None,
            next_warn: None,
        }
    }

    async fn sleep_or_shutdown(&mut self) -> ReadTxStart {
        if *self.shutdown.borrow() {
            return ReadTxStart::Shutdown;
        }
        let now = tokio::time::Instant::now();
        let started = *self.wait_started.get_or_insert(now);
        let warn_at = *self
            .next_warn
            .get_or_insert(started + VISIBILITY_WARN_INTERVAL);
        self.gauge.set();
        if now >= warn_at {
            tracing::warn!(
                target: "pg2osync::source",
                "{}.{}: still waiting for transaction xid {:?} to become visible in snapshot \
                 after {}s (check synchronous_standby_names or a long-running commit on the \
                 primary); retrying without reconnecting or confirming position",
                self.fallback_schema,
                self.fallback_table,
                self.txn_xid,
                now.saturating_duration_since(started).as_secs()
            );
            self.next_warn = Some(now + VISIBILITY_WARN_INTERVAL);
        }
        let delay_ms = VISIBILITY_BACKOFF_MS[self.attempt.min(VISIBILITY_BACKOFF_MS.len() - 1)];
        self.attempt = self.attempt.saturating_add(1);
        tokio::select! {
            biased;
            _ = wait_shutdown_signal(self.shutdown) => ReadTxStart::Shutdown,
            _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => ReadTxStart::Open,
        }
    }
}

#[cfg(test)]
async fn wait_for_xid_visibility<F, Fut>(
    fallback_schema: &str,
    fallback_table: &str,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&std::sync::atomic::AtomicU64>,
    mut attempt_open: F,
) -> Result<ReadTxStart>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let mut waiter = VisibilityWaiter::new(
        fallback_schema,
        fallback_table,
        txn_xid,
        shutdown,
        waiting_gauge,
    );
    loop {
        if *shutdown.borrow() {
            return Ok(ReadTxStart::Shutdown);
        }
        if attempt_open().await? {
            return Ok(ReadTxStart::Open);
        }
        if waiter.sleep_or_shutdown().await == ReadTxStart::Shutdown {
            return Ok(ReadTxStart::Shutdown);
        }
    }
}

/// Partition row byte estimates into contiguous groups bounded by `max_bytes`
/// and `max_rows`. A single row larger than `max_bytes` gets a group of its own.
pub fn partition_toast_groups(
    sizes: &[usize],
    max_bytes: usize,
    max_rows: usize,
) -> Vec<std::ops::Range<usize>> {
    let mut groups = Vec::new();
    let max_rows = max_rows.max(1);
    let mut start = 0;
    while start < sizes.len() {
        let mut end = start;
        let mut bytes: usize = 0;
        while end < sizes.len() && (end - start) < max_rows {
            let row_bytes = sizes[end];
            if end > start && bytes.saturating_add(row_bytes) > max_bytes {
                break;
            }
            bytes = bytes.saturating_add(row_bytes);
            end += 1;
        }
        groups.push(start..end);
        start = end;
    }
    groups
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToastErrorClass {
    PermanentAuth,
    Permanent,
    Transient,
}

fn classify_toast_sqlstate(code: &str) -> ToastErrorClass {
    if code.starts_with("28") || code == "42501" {
        return ToastErrorClass::PermanentAuth;
    }
    if code.starts_with("42") || code.starts_with("22") || code == "0A000" {
        return ToastErrorClass::Permanent;
    }
    if code.starts_with("08")
        || code.starts_with("53")
        || code == "55P03"
        || code == "57014"
        || code.starts_with("57P0")
        || code.starts_with("40")
    {
        return ToastErrorClass::Transient;
    }
    ToastErrorClass::Transient
}

/// Classify a TOAST read-back SQL error as permanent schema/auth/permission
/// drift (halt clearly) vs transient connection/timeout/contention (retry).
fn classify_toast_query_error(
    schema: &str,
    table: &str,
    err: tokio_postgres::Error,
) -> SourceError {
    if let Some(db) = err.as_db_error() {
        let code = db.code().code();
        match classify_toast_sqlstate(code) {
            ToastErrorClass::PermanentAuth => {
                return SourceError::Config(format!(
                    "{schema}.{table}: TOAST source read-back authentication/permission error \
                     ({code}): {}. Check role credentials, SELECT privileges and, where the \
                     table has row level security, BYPASSRLS",
                    db.message()
                ));
            }
            ToastErrorClass::Permanent => {
                return SourceError::Config(format!(
                    "{schema}.{table}: TOAST source read-back failed permanently ({code}): {}",
                    db.message()
                ));
            }
            ToastErrorClass::Transient => {}
        }
    }
    SourceError::connect(
        format!("{schema}.{table}: TOAST source read-back failed"),
        err,
    )
}

fn is_undefined_column(err: &tokio_postgres::Error) -> bool {
    err.as_db_error()
        .is_some_and(|db| db.code().code() == "42703")
}

type ResolvedRelation = (String, String, bool);

async fn resolve_relation_by_oid(
    client: &Client,
    rel_oid: u32,
    fallback_schema: &str,
    fallback_table: &str,
) -> Result<Option<ResolvedRelation>> {
    let oid_i64 = i64::from(rel_oid);
    let row = client
        .query_opt(
            "SELECT n.nspname, c.relname, c.relkind::text \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.oid = $1::bigint::oid",
            &[&oid_i64],
        )
        .await
        .map_err(|e| classify_toast_query_error(fallback_schema, fallback_table, e))?;
    Ok(row.map(|r| {
        let schema: String = r.get(0);
        let table: String = r.get(1);
        let relkind: String = r.get(2);
        (schema, table, relkind == "p")
    }))
}

async fn live_columns_by_oid(
    client: &Client,
    rel_oid: u32,
    schema: &str,
    table: &str,
) -> Result<std::collections::HashSet<String>> {
    let oid_i64 = i64::from(rel_oid);
    let rows = client
        .query(
            "SELECT a.attname::text \
             FROM pg_attribute a \
             WHERE a.attrelid = $1::bigint::oid \
               AND a.attnum > 0 AND NOT a.attisdropped",
            &[&oid_i64],
        )
        .await
        .map_err(|e| classify_toast_query_error(schema, table, e))?;
    Ok(rows.into_iter().map(|r| r.get(0)).collect())
}

async fn relation_oid_by_name(
    client: &Client,
    schema: &str,
    table: &str,
    fallback_schema: &str,
    fallback_table: &str,
) -> Result<Option<u32>> {
    let row = client
        .query_opt(
            "SELECT c.oid::bigint \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &table],
        )
        .await
        .map_err(|e| classify_toast_query_error(fallback_schema, fallback_table, e))?;
    Ok(row.and_then(|r| u32::try_from(r.get::<_, i64>(0)).ok()))
}

enum LockRelationOutcome {
    Locked,
    NameChanged,
    PermissionDenied(tokio_postgres::Error),
}

/// Acquire `ACCESS SHARE` on `schema.table` (the same lock a `SELECT` takes,
/// allowed inside `BEGIN READ ONLY` with `SELECT` privilege) and re-check
/// that the locked name still resolves to `rel_oid`. Holding the lock before
/// reading guarantees a concurrent rename/swap cannot cause `SELECT` to return
/// rows from a different table.
async fn lock_and_verify_relation_oid(
    client: &Client,
    rel_oid: u32,
    schema: &str,
    table: &str,
) -> Result<LockRelationOutcome> {
    let lock_sql = format!(
        "LOCK TABLE {}.{} IN ACCESS SHARE MODE",
        pg_quote_ident(schema),
        pg_quote_ident(table),
    );
    match client.batch_execute(&lock_sql).await {
        Ok(()) => {}
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == "42P01") =>
        {
            return Ok(LockRelationOutcome::NameChanged);
        }
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == "42501") =>
        {
            return Ok(LockRelationOutcome::PermissionDenied(e));
        }
        Err(e) => return Err(classify_toast_query_error(schema, table, e)),
    }
    let current = relation_oid_by_name(client, schema, table, schema, table).await?;
    if current == Some(rel_oid) {
        Ok(LockRelationOutcome::Locked)
    } else {
        Ok(LockRelationOutcome::NameChanged)
    }
}

/// Begin a `BEGIN READ ONLY` transaction verified against `expected_server` and
/// transaction visibility of `txn_xid`, with `LOCAL row_security = off` so
/// hidden rows error (`42501`) instead of looking absent. Leaves the transaction open; caller must close it via
/// [`finish_read_tx`]. Waiting for `txn_xid` visibility never burns reconnect
/// attempts and exits cleanly on `shutdown`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn begin_verified_read_tx(
    client: &Client,
    fallback_schema: &str,
    fallback_table: &str,
    cache: &mut ToastTableCache,
    expected_server: Option<&crate::catalog::ExpectedReadServer>,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&std::sync::atomic::AtomicU64>,
) -> Result<ReadTxStart> {
    let pg13_plus = match txn_xid {
        Some(xid) if xid >= 3 => cache.is_pg13_plus(client).await?,
        _ => true,
    };
    let begin_sql = "BEGIN READ ONLY; SET LOCAL row_security = off;";
    let mut waiter = VisibilityWaiter::new(
        fallback_schema,
        fallback_table,
        txn_xid,
        shutdown,
        waiting_gauge,
    );
    loop {
        if *shutdown.borrow() {
            return Ok(ReadTxStart::Shutdown);
        }
        let include_control = cache.can_read_control_fns.unwrap_or(true);
        client
            .batch_execute(begin_sql)
            .await
            .map_err(|e| classify_toast_query_error(fallback_schema, fallback_table, e))?;
        let step: Result<bool> = async {
            if let Some(expected) = expected_server {
                let actual = crate::catalog::query_read_guard(client, include_control).await?;
                crate::catalog::verify_read_guard(&actual, expected)?;
            }
            match txn_xid {
                Some(xid) if xid >= 3 => {
                    crate::catalog::is_xid_visible(client, xid, pg13_plus).await
                }
                _ => Ok(true),
            }
        }
        .await;
        match step {
            Ok(true) => {
                if expected_server.is_some() && cache.can_read_control_fns.is_none() {
                    cache.can_read_control_fns = Some(include_control);
                }
                return Ok(ReadTxStart::Open);
            }
            Ok(false) => {
                let _ = client.batch_execute("ROLLBACK").await;
                if waiter.sleep_or_shutdown().await == ReadTxStart::Shutdown {
                    return Ok(ReadTxStart::Shutdown);
                }
            }
            Err(SourceError::Refused { .. }) if include_control => {
                let _ = client.batch_execute("ROLLBACK").await;
                cache.can_read_control_fns = Some(false);
                continue;
            }
            Err(e) => {
                let _ = client.batch_execute("ROLLBACK").await;
                return Err(e);
            }
        }
    }
}

pub(crate) async fn finish_read_tx<T>(
    client: &Client,
    fallback_schema: &str,
    fallback_table: &str,
    res: Result<T>,
) -> Result<T> {
    match res {
        Ok(val) => {
            client
                .batch_execute("COMMIT")
                .await
                .map_err(|e| classify_toast_query_error(fallback_schema, fallback_table, e))?;
            Ok(val)
        }
        Err(e) => {
            let _ = client.batch_execute("ROLLBACK").await;
            Err(e)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn begin_verified_toast_tx(
    client: &Client,
    rel_oid: u32,
    fallback_schema: &str,
    fallback_table: &str,
    cache: &mut ToastTableCache,
    expected_server: Option<&crate::catalog::ExpectedReadServer>,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&std::sync::atomic::AtomicU64>,
) -> Result<Option<Option<ResolvedRelation>>> {
    if begin_verified_read_tx(
        client,
        fallback_schema,
        fallback_table,
        cache,
        expected_server,
        txn_xid,
        shutdown,
        waiting_gauge,
    )
    .await?
        == ReadTxStart::Shutdown
    {
        return Ok(None);
    }
    match resolve_relation_by_oid(client, rel_oid, fallback_schema, fallback_table).await {
        Ok(rel) => Ok(Some(rel)),
        Err(e) => {
            let _ = client.batch_execute("ROLLBACK").await;
            Err(e)
        }
    }
}

fn build_toast_unnest_sql(
    schema: &str,
    table: &str,
    is_partitioned: bool,
    pk_cols: &[(String, u32)],
    pk_array_types: &[String],
    select_exprs: &[String],
) -> String {
    let unnest_args = pk_array_types
        .iter()
        .enumerate()
        .map(|(i, arr_ty)| format!("${}::text[]::{arr_ty}", i + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let ord_cols = (0..pk_cols.len())
        .map(|i| format!("k{i}"))
        .chain(std::iter::once("ord".to_string()))
        .collect::<Vec<_>>()
        .join(", ");
    let join_cond = pk_cols
        .iter()
        .enumerate()
        .map(|(i, (c, _))| format!("t.{} = u.k{i}", pg_quote_ident(c)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let select_list = std::iter::once("u.ord".to_string())
        .chain(select_exprs.iter().cloned())
        .collect::<Vec<_>>()
        .join(", ");
    let only_kw = if is_partitioned { "" } else { "ONLY " };
    format!(
        "SELECT {select_list} \
         FROM unnest({unnest_args}) WITH ORDINALITY AS u({ord_cols}) \
         JOIN {only_kw}{}.{} t ON {join_cond} \
         ORDER BY u.ord",
        pg_quote_ident(schema),
        pg_quote_ident(table),
    )
}

/// Stream unchanged TOASTed columns from PostgreSQL for a contiguous run of
/// requests on one relation OID.
///
/// Inside `BEGIN READ ONLY; SET LOCAL row_security = off;`, verifies server
/// identity and `xid` snapshot visibility, resolves the table's current name
/// from `rel_oid` (never from the configured name), handles dropped/renamed
/// columns (`42703`) by re-reading `pg_attribute` once and omitting them with a
/// single warning, pre-sizes rows with `pg_column_size` so groups stay within
/// `MAX_TOAST_CHUNK_BYTES` (32 MiB; a single larger row goes alone), and
/// streams rows strictly by `unnest(...) WITH ORDINALITY` with `ORDER BY u.ord`.
/// Returns the count of rows actually answered by PostgreSQL.
/// Returns `Ok(None)` if `shutdown` fired while waiting for commit visibility.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_toast_group<F>(
    client: &Client,
    rel_oid: u32,
    fallback_schema: &str,
    fallback_table: &str,
    requests: &[ToastRequest],
    cache: &mut ToastTableCache,
    expected_server: Option<&crate::catalog::ExpectedReadServer>,
    txn_xid: Option<u32>,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    waiting_gauge: Option<&std::sync::atomic::AtomicU64>,
    mut on_row: F,
) -> Result<Option<ToastGroupOutcome>>
where
    F: FnMut(usize, Option<serde_json::Map<String, Value>>),
{
    use futures::TryStreamExt;

    if requests.is_empty() {
        return Ok(Some(ToastGroupOutcome {
            processed_len: 0,
            dropped_cols: Vec::new(),
            answered_rows: 0,
        }));
    }
    let pk_cols: Vec<(String, u32)> = requests[0]
        .raw_pk
        .iter()
        .map(|(name, _, oid)| (name.clone(), *oid))
        .collect();
    if pk_cols.is_empty() {
        return Err(SourceError::Config(format!(
            "{fallback_schema}.{fallback_table}: cannot read TOAST columns without a primary key"
        )));
    }
    for req in requests {
        if req.raw_pk.len() != pk_cols.len()
            || req
                .raw_pk
                .iter()
                .zip(&pk_cols)
                .any(|((name, _, _), (expected, _))| name != expected)
        {
            return Err(SourceError::protocol(format!(
                "{fallback_schema}.{fallback_table}: inconsistent key shape across TOAST batch"
            )));
        }
    }

    let mut wanted_cols: Vec<(String, u32)> = Vec::new();
    for req in requests {
        for (col, oid) in &req.columns {
            if !wanted_cols.iter().any(|(existing, _)| existing == col) {
                wanted_cols.push((col.clone(), *oid));
            }
        }
    }
    let mut dropped_cols: Vec<String> = Vec::new();
    let mut retried_42703 = false;
    let mut rename_retries = 0usize;

    loop {
        if wanted_cols.is_empty() {
            for i in 0..requests.len() {
                on_row(i, Some(serde_json::Map::new()));
            }
            return Ok(Some(ToastGroupOutcome {
                processed_len: requests.len(),
                dropped_cols,
                answered_rows: 0,
            }));
        }

        let Some(resolved) = begin_verified_toast_tx(
            client,
            rel_oid,
            fallback_schema,
            fallback_table,
            cache,
            expected_server,
            txn_xid,
            shutdown,
            waiting_gauge,
        )
        .await?
        else {
            return Ok(None);
        };
        let Some((schema, table, is_partitioned)) = resolved else {
            client
                .batch_execute("COMMIT")
                .await
                .map_err(|e| classify_toast_query_error(fallback_schema, fallback_table, e))?;
            cache.warn_dropped_table(rel_oid, fallback_schema, fallback_table);
            for i in 0..requests.len() {
                on_row(i, None);
            }
            return Ok(Some(ToastGroupOutcome {
                processed_len: requests.len(),
                dropped_cols,
                answered_rows: 0,
            }));
        };
        // Lock the resolved name in ACCESS SHARE mode and verify it still
        // maps to `rel_oid` before issuing any table read, so a rename/swap
        // between catalog lookup and SELECT cannot return another table's rows.
        match lock_and_verify_relation_oid(client, rel_oid, &schema, &table).await {
            Ok(LockRelationOutcome::Locked) => {}
            Ok(LockRelationOutcome::NameChanged) => {
                let _ = client.batch_execute("ROLLBACK").await;
                rename_retries += 1;
                if rename_retries > MAX_RENAME_RETRIES {
                    return Err(SourceError::connect(
                        format!(
                            "{fallback_schema}.{fallback_table} (oid {rel_oid}): table kept \
                             changing name during TOAST read-back; retrying later"
                        ),
                        std::io::Error::other("relation name changed repeatedly"),
                    ));
                }
                continue;
            }
            Ok(LockRelationOutcome::PermissionDenied(e)) => {
                let _ = client.batch_execute("ROLLBACK").await;
                // A swap can temporarily put an unreadable table under the old
                // name; check `pg_class` outside the aborted transaction before
                // declaring a real permission error.
                if relation_oid_by_name(client, &schema, &table, fallback_schema, fallback_table)
                    .await?
                    != Some(rel_oid)
                {
                    rename_retries += 1;
                    if rename_retries > MAX_RENAME_RETRIES {
                        return Err(SourceError::connect(
                            format!(
                                "{fallback_schema}.{fallback_table} (oid {rel_oid}): table kept \
                                 changing name during TOAST read-back; retrying later"
                            ),
                            std::io::Error::other("relation name changed repeatedly"),
                        ));
                    }
                    continue;
                }
                return Err(classify_toast_query_error(&schema, &table, e));
            }
            Err(e) => {
                let _ = client.batch_execute("ROLLBACK").await;
                return Err(e);
            }
        }

        let mut pk_array_types = Vec::with_capacity(pk_cols.len());
        for (pk_name, _) in &pk_cols {
            pk_array_types.push(
                match cache
                    .pk_array_type(client, rel_oid, &schema, &table, pk_name)
                    .await
                {
                    Ok(ty) => ty,
                    Err(e) => {
                        let _ = client.batch_execute("ROLLBACK").await;
                        return Err(e);
                    }
                },
            );
        }

        // Pre-size rows inside this verified transaction with `pg_column_size`
        // (reads datum header metadata without detoasting) so groups stay
        // within MAX_TOAST_CHUNK_BYTES.
        let probe_len = requests.len().min(MAX_TOAST_CHUNK_ROWS);
        let group_len = if probe_len == 1 {
            1
        } else {
            let probe = &requests[..probe_len];
            let mut probe_params: Vec<Vec<String>> =
                vec![Vec::with_capacity(probe.len()); pk_cols.len()];
            for req in probe {
                for (i, (_, raw, _)) in req.raw_pk.iter().enumerate() {
                    probe_params[i].push(raw.clone());
                }
            }
            let size_sum = wanted_cols
                .iter()
                .map(|(c, _)| format!("coalesce(pg_column_size(t.{}), 0)", pg_quote_ident(c)))
                .collect::<Vec<_>>()
                .join(" + ");
            let size_sql = build_toast_unnest_sql(
                &schema,
                &table,
                is_partitioned,
                &pk_cols,
                &pk_array_types,
                &[format!("({size_sum})::bigint")],
            );
            let params_ref = probe_params
                .iter()
                .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync));
            let size_rows = match client.query_raw(&size_sql, params_ref).await {
                Ok(stream) => {
                    futures::pin_mut!(stream);
                    let mut sizes = vec![0usize; probe.len()];
                    let mut err = None;
                    loop {
                        match stream.try_next().await {
                            Ok(Some(row)) => {
                                let ord: i64 = row.get(0);
                                if let Ok(idx) = usize::try_from(ord - 1)
                                    && idx < sizes.len()
                                {
                                    let b: i64 = row.get(1);
                                    sizes[idx] = b.max(0) as usize;
                                }
                            }
                            Ok(None) => break,
                            Err(e) => {
                                err = Some(e);
                                break;
                            }
                        }
                    }
                    match err {
                        None => Ok(sizes),
                        Some(e) => Err(e),
                    }
                }
                Err(e) => Err(e),
            };
            match size_rows {
                Ok(sizes) => {
                    partition_toast_groups(&sizes, MAX_TOAST_CHUNK_BYTES, MAX_TOAST_CHUNK_ROWS)
                        .first()
                        .map_or(1, |r| r.len().max(1))
                }
                Err(e) if is_undefined_column(&e) && !retried_42703 => {
                    retried_42703 = true;
                    let _ = client.batch_execute("ROLLBACK").await;
                    let live = live_columns_by_oid(client, rel_oid, &schema, &table).await?;
                    if let Some((missing_pk, _)) = pk_cols.iter().find(|(c, _)| !live.contains(c)) {
                        return Err(SourceError::Config(format!(
                            "{schema}.{table}.{missing_pk}: key column dropped during TOAST \
                             read-back"
                        )));
                    }
                    wanted_cols.retain(|(c, _)| {
                        if live.contains(c) {
                            true
                        } else {
                            cache.warn_dropped_col(rel_oid, &schema, &table, c);
                            if !dropped_cols.contains(c) {
                                dropped_cols.push(c.clone());
                            }
                            false
                        }
                    });
                    continue;
                }
                Err(e) => {
                    let _ = client.batch_execute("ROLLBACK").await;
                    return Err(classify_toast_query_error(&schema, &table, e));
                }
            }
        };

        let chunk = &requests[..group_len];
        let mut col_params: Vec<Vec<String>> = vec![Vec::with_capacity(chunk.len()); pk_cols.len()];
        for req in chunk {
            for (i, (_, raw, _)) in req.raw_pk.iter().enumerate() {
                col_params[i].push(raw.clone());
            }
        }
        let select_exprs: Vec<String> = wanted_cols
            .iter()
            .map(|(c, _)| crate::typemap::streamed_text(&format!("t.{}", pg_quote_ident(c))))
            .collect();
        let sql = build_toast_unnest_sql(
            &schema,
            &table,
            is_partitioned,
            &pk_cols,
            &pk_array_types,
            &select_exprs,
        );

        let mut seen = vec![false; chunk.len()];
        let mut chunk_bytes: usize = 0;
        let mut chunk_answered: u64 = 0;
        let mut processed_len = chunk.len();
        let mut hit_42703 = false;

        let tx_res: Result<()> = async {
            let params = col_params
                .iter()
                .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync));
            let stream = match client.query_raw(&sql, params).await {
                Ok(s) => s,
                Err(e) => {
                    if is_undefined_column(&e) && !retried_42703 {
                        hit_42703 = true;
                        return Ok(());
                    }
                    return Err(classify_toast_query_error(&schema, &table, e));
                }
            };
            futures::pin_mut!(stream);
            loop {
                let next = match stream.try_next().await {
                    Ok(n) => n,
                    Err(e) => {
                        if is_undefined_column(&e) && !retried_42703 {
                            hit_42703 = true;
                            return Ok(());
                        }
                        return Err(classify_toast_query_error(&schema, &table, e));
                    }
                };
                let Some(row) = next else {
                    break;
                };
                let ord: i64 = row.get(0);
                let local_idx = usize::try_from(ord - 1).map_err(|_| {
                    SourceError::protocol(format!(
                        "{schema}.{table}: invalid ordinal {ord} from TOAST read-back"
                    ))
                })?;
                if local_idx >= chunk.len() {
                    return Err(SourceError::protocol(format!(
                        "{schema}.{table}: out-of-range ordinal {ord} (chunk len {})",
                        chunk.len()
                    )));
                }
                if seen[local_idx] {
                    return Err(SourceError::Config(format!(
                        "{schema}.{table}: TOAST source read-back matched more than one row for \
                         ordinal {ord}; refusing ambiguous primary-key read"
                    )));
                }
                let req = &chunk[local_idx];
                let mut row_bytes: usize = 0;
                let mut values = serde_json::Map::with_capacity(req.columns.len());
                for (i, (col, col_oid)) in wanted_cols.iter().enumerate() {
                    let raw: Option<String> = row.get(1 + i);
                    if let Some(s) = &raw {
                        row_bytes = row_bytes.saturating_add(s.len());
                    }
                    if req.columns.iter().any(|(c, _)| c == col) {
                        let val =
                            crate::typemap::convert(*col_oid, raw.as_deref().map(str::as_bytes))
                                .map_err(|e| {
                                    SourceError::Config(format!(
                                        "{schema}.{table}.{col}: value conversion failed during \
                                         TOAST read-back: {e}"
                                    ))
                                })?;
                        values.insert(col.clone(), val);
                    }
                }
                // Guard against compressed columns expanding past the budget:
                // stop before accepting this row and resume from `local_idx`
                // on the next call (`ORDER BY u.ord` keeps the prefix intact).
                // This check runs client-side to bound pg2osync memory; a
                // compressed row at the split boundary may be read again,
                // which is intentional.
                if chunk_answered > 0
                    && chunk_bytes.saturating_add(row_bytes) > MAX_TOAST_CHUNK_BYTES
                {
                    processed_len = local_idx;
                    break;
                }
                seen[local_idx] = true;
                chunk_bytes = chunk_bytes.saturating_add(row_bytes);
                chunk_answered += 1;
                on_row(local_idx, Some(values));
            }
            Ok(())
        }
        .await;

        if hit_42703 {
            retried_42703 = true;
            let _ = client.batch_execute("ROLLBACK").await;
            let live = live_columns_by_oid(client, rel_oid, &schema, &table).await?;
            if let Some((missing_pk, _)) = pk_cols.iter().find(|(c, _)| !live.contains(c)) {
                return Err(SourceError::Config(format!(
                    "{schema}.{table}.{missing_pk}: key column dropped during TOAST read-back"
                )));
            }
            wanted_cols.retain(|(c, _)| {
                if live.contains(c) {
                    true
                } else {
                    cache.warn_dropped_col(rel_oid, &schema, &table, c);
                    if !dropped_cols.contains(c) {
                        dropped_cols.push(c.clone());
                    }
                    false
                }
            });
            continue;
        }
        if let Err(e) = tx_res {
            let _ = client.batch_execute("ROLLBACK").await;
            return Err(e);
        }
        client
            .batch_execute("COMMIT")
            .await
            .map_err(|e| classify_toast_query_error(&schema, &table, e))?;

        for (local_idx, was_seen) in seen.into_iter().take(processed_len).enumerate() {
            if !was_seen {
                on_row(local_idx, None);
            }
        }
        return Ok(Some(ToastGroupOutcome {
            processed_len,
            dropped_cols,
            answered_rows: chunk_answered,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typed_keys_cast_the_parameter_array_not_the_column() {
        let (uuid_pred, _) = any_predicate(
            "\"customer_id\"",
            &[json!("c9077732-a294-f90a-75ac-ea3ce5f2a4e8")],
            Some("uuid[]"),
        );
        assert_eq!(uuid_pred, "\"customer_id\" = ANY($1::text[]::uuid[])");
        let (varchar_pred, _) =
            any_predicate("\"tenant\"", &[json!("acme")], Some("character varying[]"));
        assert_eq!(
            varchar_pred,
            "\"tenant\" = ANY($1::text[]::character varying[])"
        );
        let (bigint_pred, _) = any_predicate("\"id\"", &[json!(42)], Some("bigint[]"));
        assert_eq!(bigint_pred, "\"id\" = ANY($1::text[]::bigint[])");
    }

    #[test]
    fn integer_keys_do_not_pin_a_width() {
        // fallback when no catalog type was provided
        let (predicate, _) = any_predicate("\"customer_id\"", &[json!(42), json!(43)], None);
        assert_eq!(predicate, "\"customer_id\" = ANY($1::bigint[])");
    }

    #[test]
    fn text_keys_stay_on_the_portable_comparison() {
        let (predicate, _) = any_predicate("\"tenant\"", &[json!("acme")], None);
        assert_eq!(predicate, "\"tenant\"::text = ANY($1::text[])");
    }

    #[test]
    fn one_non_integer_key_takes_the_whole_group_to_text() {
        let (predicate, _) = any_predicate("\"k\"", &[json!(1), json!("two")], None);
        assert_eq!(predicate, "\"k\"::text = ANY($1::text[])");
    }

    #[test]
    fn a_one_to_one_child_is_read_by_the_same_aggregation() {
        // The unwrapping belongs to core, so PostgreSQL keeps exactly one
        // builder: a second `LIMIT 1` query is what would let the initial load
        // and a streamed re-fetch drift apart.
        let mut spec = ChildSpec::new("public.profiles", "profile", "customer_id", "id").unwrap();
        spec.single = true;
        spec.order_by = vec!["customer_id".into()];
        let sql = agg_subquery(&spec, None);
        assert!(sql.contains("jsonb_agg(doc ORDER BY rn)"), "{sql}");
        assert!(!sql.contains("LIMIT"), "{sql}");

        // and what the document ends up with is the element, with neither of
        // the two fields a cut array writes
        let mut doc = json!({"id": 1});
        apply_collection(&mut doc, &spec, json!([{"bio": "hi"}]), 1);
        assert_eq!(doc["profile"], json!({"bio": "hi"}));
        assert!(doc.get("profile_truncated").is_none());
        assert!(doc.get("profile_total").is_none());
    }

    #[test]
    fn the_aggregation_orders_and_caps_in_one_place() {
        let mut spec = ChildSpec::new("public.orders", "orders", "customer_id", "id").unwrap();
        let plain = agg_subquery(&spec, None);
        assert!(
            !plain.contains("PARTITION BY t.\"customer_id\" ORDER BY") && !plain.contains("rn <="),
            "nothing to order by and no cap set: {plain}"
        );

        spec.order_by = vec!["id".into()];
        spec.max_rows = Some(10);
        let capped = agg_subquery(&spec, None);
        assert!(
            capped.contains("PARTITION BY t.\"customer_id\" ORDER BY t.\"id\""),
            "the kept rows must be the same ones twice running: {capped}"
        );
        assert!(capped.contains("r.rn <= 10"), "{capped}");
        assert!(
            capped.contains("count(*) OVER (PARTITION BY t.\"customer_id\")"),
            "the total is counted before the cap, so a cut document can say how \
             many there really are: {capped}"
        );
        // the filter belongs inside, or the aggregate reads the whole table
        let filtered = agg_subquery(&spec, Some("\"customer_id\" = ANY($1::bigint[])"));
        let inner = filtered.find("FROM \"public\".\"orders\"").unwrap();
        assert!(
            filtered[inner..].contains("WHERE \"customer_id\" = ANY"),
            "the key filter reaches the innermost read: {filtered}"
        );
    }

    #[test]
    fn the_projection_is_the_element_the_load_and_the_stream_share() {
        let mut spec = ChildSpec::new("public.orders", "orders", "customer_id", "id").unwrap();
        spec.order_by = vec!["id".into()];
        assert!(
            agg_subquery(&spec, None).contains("to_jsonb(t) AS doc"),
            "no projection leaves the whole row"
        );

        spec.columns = Some(vec!["id".into(), "o'dd".into()]);
        let listed = agg_subquery(&spec, None);
        assert!(
            listed.contains("jsonb_build_object('id', t.\"id\", 'o''dd', t.\"o'dd\") AS doc"),
            "names are literals, columns are identifiers: {listed}"
        );
        assert!(
            listed.contains("PARTITION BY t.\"customer_id\" ORDER BY t.\"id\""),
            "the key is read beside the element, so it need not be in it: {listed}"
        );

        spec.columns = None;
        spec.exclude_columns = vec!["internal_notes".into()];
        let excluded = agg_subquery(&spec, None);
        assert!(
            excluded.contains("(to_jsonb(t) - ARRAY['internal_notes']::text[]) AS doc"),
            "{excluded}"
        );
        assert!(excluded.contains("count(*) OVER (PARTITION BY t.\"customer_id\")"));
    }

    #[test]
    fn an_intermediate_carries_its_key_beside_its_projection() {
        let mut spec = ChildSpec::new("public.orders", "orders", "customer_id", "id").unwrap();
        spec.order_by = vec!["order_id".into()];
        spec.columns = Some(vec!["total".into()]);
        assert!(
            !agg_subquery(&spec, None).contains(ELEMENT_KEY),
            "no second level, no key"
        );
        spec.children
            .push(ChildSpec::new("public.lines", "lines", "order_id", "order_id").unwrap());
        let sql = agg_subquery(&spec, None);
        assert!(
            sql.contains(&format!(
                "(jsonb_build_object('{ELEMENT_KEY}', t.\"order_id\") || \
                 jsonb_build_object('total', t.\"total\")) AS doc"
            )),
            "the projection leaves the key out, so it rides beside it: {sql}"
        );
        spec.columns = None;
        spec.exclude_columns = vec!["order_id".into()];
        assert!(
            agg_subquery(&spec, None).contains(&format!(
                "(jsonb_build_object('{ELEMENT_KEY}', t.\"order_id\") || \
                 (to_jsonb(t) - ARRAY['order_id']::text[])) AS doc"
            )),
            "an exclusion is grouped before the key joins it"
        );
    }

    fn through_spec() -> ChildSpec {
        let mut spec = ChildSpec::new("public.authors", "authors", "book_id", "id").unwrap();
        let mut through = Through::new("public.book_author", "author_id").unwrap();
        through.child_key = "id".into();
        spec.through = Some(through);
        spec.order_by = vec!["id".into()];
        spec
    }

    #[test]
    fn a_many_to_many_collection_is_the_same_aggregation_with_one_join() {
        let sql = agg_subquery(&through_spec(), None);
        assert!(
            sql.contains(
                "FROM \"public\".\"authors\" t JOIN \"public\".\"book_author\" j \
                 ON j.\"author_id\" = t.\"id\""
            ),
            "the junction joins the child on the child's own key: {sql}"
        );
        assert!(
            sql.contains("SELECT j.\"book_id\" AS k")
                && sql.contains("PARTITION BY j.\"book_id\" ORDER BY t.\"id\"")
                && sql.contains("count(*) OVER (PARTITION BY j.\"book_id\")"),
            "the parent key comes off the junction, everywhere: {sql}"
        );
        assert!(
            sql.contains("to_jsonb(t) AS doc")
                && sql.contains("jsonb_agg(doc ORDER BY rn)")
                && sql.contains("GROUP BY k"),
            "the element and the aggregation are what they already were: {sql}"
        );
    }

    #[test]
    fn a_junction_keeps_the_cap_the_count_and_the_key_filter_inside() {
        let mut spec = through_spec();
        spec.max_rows = Some(3);
        let sql = agg_subquery(&spec, Some("j.\"book_id\" = ANY($1::bigint[])"));
        assert!(sql.contains("r.rn <= 3"), "{sql}");
        let inner = sql
            .find("FROM \"public\".\"authors\" t")
            .expect("inner read");
        assert!(
            sql[inner..].contains("WHERE j.\"book_id\" = ANY"),
            "the key filter reaches the innermost read, past the join: {sql}"
        );
        assert!(
            sql.find("JOIN").expect("join") < sql.find("WHERE").expect("where"),
            "the join comes before the predicate that uses it: {sql}"
        );
    }

    #[test]
    fn the_parent_key_is_qualified_by_the_table_that_holds_it() {
        // Unqualified, a child column named like the parent's key makes the
        // predicate ambiguous the moment a junction joins beside it — and the
        // error is a failed query on every batch.
        let mut spec = ChildSpec::new("public.orders", "orders", "customer_id", "id").unwrap();
        assert_eq!(fk_ref(&spec), "t.\"customer_id\"");
        let mut through = Through::new("public.book_author", "author_id").unwrap();
        through.child_key = "id".into();
        spec.through = Some(through);
        assert_eq!(fk_ref(&spec), "j.\"customer_id\"");
    }

    #[test]
    fn child_tables_are_schema_qualified_and_quoted() {
        let spec = ChildSpec::new("we\"ird.ch\"ild", "kids", "fk", "id").expect("qualified");
        assert_eq!(spec.schema, "we\"ird");
        assert_eq!(spec.table, "ch\"ild");
    }

    #[test]
    fn toast_sqlstate_classes_match_policy() {
        for code in ["28000", "28P01", "42501"] {
            assert_eq!(
                classify_toast_sqlstate(code),
                ToastErrorClass::PermanentAuth
            );
        }
        for code in [
            "42703", "42P01", "42883", "42846", "22P02", "22003", "0A000",
        ] {
            assert_eq!(classify_toast_sqlstate(code), ToastErrorClass::Permanent);
        }
        for code in [
            "08006", "08003", "53100", "53300", "55P03", "57014", "57P01", "57P02", "57P03",
            "40001", "40P01", "99999",
        ] {
            assert_eq!(classify_toast_sqlstate(code), ToastErrorClass::Transient);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn visibility_wait_keeps_polling_past_reconnect_window_and_stops_on_shutdown() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let gauge = std::sync::atomic::AtomicU64::new(0);
        let mut calls = 0usize;
        let result =
            wait_for_xid_visibility("public", "articles", Some(42), &rx, Some(&gauge), || {
                calls += 1;
                let tx = tx.clone();
                let current = calls;
                async move {
                    if current == 15 {
                        // Signal shutdown well past the old ~500ms limit.
                        let _ = tx.send(true);
                    }
                    Ok(false)
                }
            })
            .await
            .expect("waiting must not return a reconnect error");
        assert_eq!(result, ReadTxStart::Shutdown);
        assert_eq!(calls, 15);
        assert_eq!(
            gauge.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "gauge must reset when wait ends"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn visibility_wait_succeeds_after_long_sync_standby_pause() {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let gauge = std::sync::atomic::AtomicU64::new(0);
        let start = tokio::time::Instant::now();
        let mut calls = 0usize;
        let result =
            wait_for_xid_visibility("public", "articles", Some(99), &rx, Some(&gauge), || {
                calls += 1;
                let elapsed = start.elapsed();
                let ready = elapsed >= std::time::Duration::from_secs(125);
                if calls == 2 {
                    assert_eq!(
                        gauge.load(std::sync::atomic::Ordering::Relaxed),
                        1,
                        "gauge must be set while waiting"
                    );
                }
                async move { Ok(ready) }
            })
            .await
            .expect("long visibility wait must succeed without exhausting reconnects");
        assert_eq!(result, ReadTxStart::Open);
        assert!(start.elapsed() >= std::time::Duration::from_secs(125));
        assert_eq!(gauge.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn partition_toast_groups_keeps_every_group_under_byte_limit() {
        // 32 rows of 10 MiB each: groups must never exceed 32 MiB (3 rows max).
        let ten_mib = 10 * 1024 * 1024;
        let sizes = vec![ten_mib; 32];
        let groups = partition_toast_groups(&sizes, MAX_TOAST_CHUNK_BYTES, MAX_TOAST_CHUNK_ROWS);
        assert_eq!(groups.len(), 11);
        for g in &groups {
            let total: usize = sizes[g.clone()].iter().sum();
            assert!(
                total <= MAX_TOAST_CHUNK_BYTES,
                "group exceeded limit: {total}"
            );
        }
        // Single row larger than the limit gets its own group.
        let single_big = vec![1024, 50 * 1024 * 1024, 1024];
        assert_eq!(
            partition_toast_groups(&single_big, MAX_TOAST_CHUNK_BYTES, MAX_TOAST_CHUNK_ROWS),
            vec![0..1, 1..2, 2..3]
        );
        // Many small rows are capped by max_rows.
        let small = vec![10 * 1024; 1500];
        assert_eq!(
            partition_toast_groups(&small, MAX_TOAST_CHUNK_BYTES, MAX_TOAST_CHUNK_ROWS),
            vec![0..1000, 1000..1500]
        );
    }
}
