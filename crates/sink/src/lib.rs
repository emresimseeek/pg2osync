//! Sink implementations: OpenSearch (reference, also used for Quorix) and
//! Elasticsearch.

pub mod elasticsearch;
pub mod mapping;

use async_trait::async_trait;
use opensearch::auth::Credentials;
use opensearch::http::request::Body as _;
use opensearch::http::response::Response;
use opensearch::http::transport::{SingleNodeConnectionPool, TransportBuilder};
use opensearch::ingest::IngestGetPipelineParts;
use opensearch::params::{ExpandWildcards, OpType, VersionType};
use opensearch::{BulkOperation, BulkParts, GetParts, IndexParts, OpenSearch};
use pg2osync_core::checkpoint::{Checkpoint, Lease};
use pg2osync_core::error::CoreError;
use pg2osync_core::position::Position;
use pg2osync_core::sink::{
    ConditionalDelete, ConditionalDeleteOutcome, DocumentOp, Health, IndexSpec, LeaseToken, LsnOp,
    Rejection, ScannedKey, Sink, SinkAck, StoredDocument, StoredReject, WriteGuard,
    index_matches_pattern,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

pub const META_INDEX: &str = ".pg2osync_meta";
/// Where documents the target refused are kept.
///
/// Separate from the meta index on purpose: an operator can read, count or drop
/// this without going anywhere near a checkpoint, and its contents are bounded
/// by `max_rejects` rather than by one small document per stream.
pub const REJECTS_INDEX: &str = ".pg2osync_rejects";
/// Where one stream's checkpoint lives: one document, whose per-document
/// atomicity is what makes the write crash-safe without any compare-and-swap.
///
/// Two pipelines writing to the same target used to share a single document,
/// so each overwrote the other's position — which is exactly what the
/// documented reindex recipe asks you to run, and what "split tables across
/// instances" means as well. Either instance restarting then found a
/// checkpoint belonging to the other, rejected it, and re-ran a full load.
pub fn checkpoint_doc_id(stream: &pg2osync_core::checkpoint::StreamId) -> String {
    let tame: String = format!("{}-{}", stream.source, stream.stream)
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    tame
}
/// Bumped when the document layout changes. Only this layout is read: v3 is
/// the first whose ordering is bytes rather than one source's integer.
pub const CHECKPOINT_SCHEMA_VERSION: u32 = 3;

/// Serialize a checkpoint into its stored document form.
pub fn checkpoint_doc(ckpt: &Checkpoint) -> Value {
    let mut doc = json!({
        "source": ckpt.stream.source,
        "stream": ckpt.stream.stream,
        "slot_name": ckpt.stream.stream,
        "publication": ckpt.stream.publication,
        "position": ckpt.position,
        "ordering": ckpt.ordering.to_hex(),
        "instance_id": std::env::var("PG2OSYNC_INSTANCE_ID").unwrap_or_default(),
        "updated_at_epoch": chrono_now(),
        "schema_version": CHECKPOINT_SCHEMA_VERSION,
    });
    if let Some(generation) = ckpt.generation
        && generation > 0
    {
        doc["generation"] = json!(generation);
    }
    doc
}

/// Parse a stored checkpoint document, or `None` for anything that is not a
/// complete one in the current layout.
pub fn checkpoint_from_doc(src: &Value) -> Option<Checkpoint> {
    use pg2osync_core::checkpoint::StreamId;

    if src["schema_version"].as_u64() != Some(u64::from(CHECKPOINT_SCHEMA_VERSION)) {
        return None;
    }
    let stream = StreamId {
        source: src["source"].as_str()?.to_string(),
        stream: src["slot_name"]
            .as_str()
            .or(src["stream"].as_str())
            .unwrap_or_default()
            .to_string(),
        publication: src["publication"].as_str().unwrap_or_default().to_string(),
    };
    let position = src["position"].as_str()?.to_string();
    let ordering = Position::from_hex(src["ordering"].as_str()?).ok()?;
    let generation = src.get("generation").and_then(Value::as_u64);
    Some(Checkpoint {
        stream,
        ordering,
        position,
        generation,
    })
}

/// Where one stream's lease lives, beside its checkpoint. The prefix keeps it
/// from ever being a checkpoint's id, which always starts with the source.
pub fn lease_doc_id(stream: &pg2osync_core::checkpoint::StreamId) -> String {
    format!("lease-{}", checkpoint_doc_id(stream))
}

/// Serialize a lease into its stored document form.
///
/// The shared fields carry the checkpoint document's names and types, because
/// a search target maps one meta index for both, and a field mapped as text by
/// one and as a number by the other would refuse whichever came second.
pub fn lease_doc(lease: &Lease) -> Value {
    json!({
        "source": lease.stream.source,
        "stream": lease.stream.stream,
        "publication": lease.stream.publication,
        "lease_run": lease.run,
        "lease_counter": lease.counter,
        "lease_interval_ms": lease.interval_ms,
        "instance_id": lease.holder,
        "updated_at_epoch": lease.refreshed_at_epoch,
        "lease_released": lease.released,
    })
}

/// Parse a stored lease document, or `None` for anything that is not one.
pub fn lease_from_doc(src: &Value) -> Option<Lease> {
    Some(Lease {
        stream: pg2osync_core::checkpoint::StreamId {
            source: src["source"].as_str()?.to_string(),
            stream: src["stream"].as_str()?.to_string(),
            publication: src["publication"].as_str().unwrap_or_default().to_string(),
        },
        run: src["lease_run"].as_str()?.to_string(),
        counter: src["lease_counter"].as_u64()?,
        interval_ms: src["lease_interval_ms"].as_u64()?,
        holder: src["instance_id"].as_str().unwrap_or_default().to_string(),
        refreshed_at_epoch: src["updated_at_epoch"].as_u64().unwrap_or_default(),
        released: src["lease_released"].as_bool().unwrap_or(false),
    })
}

/// The document id every 1.x pipeline once kept its checkpoint under, whatever
/// stream it belonged to, before checkpoints were kept per stream.
pub const LEGACY_CHECKPOINT_DOC_ID: &str = "default";

/// The position text of a checkpoint 1.x wrote for `stream`, or `None` for a
/// document in the current layout, one written for another stream, or none.
///
/// Only the text: 1.x ordered by one source's integer, which is never resumed
/// from, but the text still says what a source must not go below.
pub fn legacy_position_text(
    src: &Value,
    stream: &pg2osync_core::checkpoint::StreamId,
) -> Option<String> {
    if !src.is_object()
        || src["schema_version"].as_u64() == Some(u64::from(CHECKPOINT_SCHEMA_VERSION))
    {
        return None;
    }
    // v1 carried no `source`, because PostgreSQL was the only one there was
    let source = src["source"]
        .as_str()
        .unwrap_or(pg2osync_core::checkpoint::SOURCE_POSTGRES);
    let name = src["slot_name"].as_str().or(src["stream"].as_str())?;
    if source != stream.source || name != stream.stream {
        return None;
    }
    src["position"]
        .as_str()
        .or(src["confirmed_lsn"].as_str())
        .map(str::to_string)
}

/// The longest any request waits for its answer. The client has no limit of
/// its own, and a target that takes a connection and never answers would hold
/// a read, and the attempt that waits for it, for ever.
const REQUEST_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(if cfg!(test) { 2 } else { 60 });

/// The limit of a `_delete_by_query`. It is one request that is answered when
/// the deletion is done, so it lasts as long as the index is large; cut short,
/// the target goes on deleting while every retry starts the whole of it again.
pub(crate) const DELETE_BY_QUERY_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30 * 60);

/// The call a bulk request travels over. The pipeline simulator stands in for
/// the target here; a running pipeline sends through the client.
#[async_trait::async_trait]
pub trait BulkWire: Send + Sync {
    /// Send the NDJSON lines. The status and body of the answer, or why none came.
    async fn bulk(&self, lines: &[u8]) -> Result<(u16, Value), String>;
}

pub struct OpenSearchSink {
    client: OpenSearch,
    bulk_wire: Option<std::sync::Arc<dyn BulkWire>>,
    retry: RetryPolicy,
    /// Globs recorded by `ensure_ready` for templated tables, with the mapping
    /// an index they claim should be created with. Written once there and
    /// only read afterwards; a mutex because `ensure_ready` takes `&self`.
    templates: Mutex<Vec<(String, Option<Value>)>>,
    /// Index names known to exist, so the ordinary batch costs no request.
    known_indexes: Mutex<HashSet<String>>,
    /// Whether every bulk action has to land on an alias.
    require_alias: bool,
    /// Notified immediately on 401/403 responses and recovery during retries.
    auth_observer: Mutex<Option<AuthObserver>>,
    /// Whether the configured policy halts on permanent document rejections.
    halt_on_rejection: std::sync::atomic::AtomicBool,
    /// Highest source WAL LSN observed on this source (0 when unknown).
    source_lsn_ceiling: std::sync::atomic::AtomicU64,
    /// Checked before every mutating attempt to fence retries and split halves
    /// and cap request timeouts to the remaining lease window.
    write_guard: Mutex<Option<WriteGuard>>,
    /// Invoked before the first write into an index to claim ownership and
    /// mirror `_meta.pg2osync.version_base`.
    index_claimer: Mutex<Option<pg2osync_core::sink::IndexClaimer>>,
}

pub(crate) async fn run_guarded<T, Fut>(
    guard: &Mutex<Option<WriteGuard>>,
    fut: Fut,
) -> Result<T, CoreError>
where
    Fut: std::future::Future<Output = Result<T, CoreError>>,
{
    let Some(g) = lock(guard).clone() else {
        return fut.await;
    };
    g.check()?;
    let lost = g.wait_lost();
    tokio::select! {
        biased;
        err = lost => Err(err),
        res = fut => res,
    }
}

pub(crate) fn check_write_guard(guard: &Mutex<Option<WriteGuard>>) -> Result<(), CoreError> {
    if let Some(g) = lock(guard).clone() {
        g.check()?;
    }
    Ok(())
}

/// Validate a single-document index write response (`_id`, `result`, `_shards.failed`).
pub(crate) fn check_index_write_body(
    body: &Value,
    expected_id: &str,
    what: &str,
) -> Result<(), CoreError> {
    if body.get("_id").and_then(Value::as_str) != Some(expected_id) {
        return Err(CoreError::Sink(format!(
            "{what}: response _id mismatch (expected {expected_id:?}): {body}"
        )));
    }
    if !matches!(
        body.get("result").and_then(Value::as_str),
        Some("created" | "updated" | "noop")
    ) {
        return Err(CoreError::Sink(format!(
            "{what}: unexpected index result: {body}"
        )));
    }
    match body
        .get("_shards")
        .and_then(|s| s.get("failed"))
        .and_then(Value::as_u64)
    {
        Some(0) => Ok(()),
        Some(failed) => Err(CoreError::SinkTransient(format!(
            "{what}: {failed} shard(s) failed during index write"
        ))),
        None => Err(CoreError::Sink(format!(
            "{what}: index write response missing _shards.failed: {body}"
        ))),
    }
}

pub(crate) type AuthObserver = std::sync::Arc<dyn Fn(Option<&str>) + Send + Sync>;

#[derive(Debug)]
pub(crate) enum BulkAttempt {
    Ok {
        permanent: Vec<(usize, String)>,
        /// Concrete `_index` names echoed by each bulk item response so an
        /// alias switched mid-request is claimed before the checkpoint moves.
        concrete_indices: Vec<String>,
        /// True when the response also held a retryable item error and the
        /// caller chose `halt`, so the permanent rejection wins immediately
        /// without acknowledging any position or sending remaining slices.
        incomplete: bool,
    },
    Split {
        reason: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BulkItemError {
    Auth,
    Transient,
    PermanentDocument,
}

/// Classify a non-success bulk item error into auth, transient cluster/index
/// state, or a fault of the document itself. Only `PermanentDocument` halts
/// immediately (or enters quarantine).
fn classify_bulk_item_error(item_status: u64, error_type: &str) -> BulkItemError {
    match error_type {
        "security_exception" | "authorization_exception" | "authentication_exception" => {
            return BulkItemError::Auth;
        }
        "index_closed_exception"
        | "cluster_block_exception"
        | "index_not_found_exception"
        | "unavailable_shards_exception"
        | "es_rejected_execution_exception"
        | "circuit_breaking_exception"
        | "timeout_exception"
        | "process_cluster_event_timeout_exception"
        | "master_not_discovered_exception"
        | "node_not_connected_exception"
        | "no_shard_available_action_exception"
        | "shard_lock_obtain_failed_exception"
        | "snapshot_in_progress_exception"
        | "primary_shard_not_active_exception" => {
            return BulkItemError::Transient;
        }
        "mapper_parsing_exception"
        | "strict_dynamic_mapping_exception"
        | "document_parsing_exception"
        | "illegal_argument_exception"
        | "mapper_illegal_argument_exception"
        | "mapper_exception"
        | "parsing_exception"
        | "json_parse_exception"
        | "x_content_parse_exception"
        | "number_format_exception"
        | "date_time_parse_exception"
        | "max_bytes_length_exceeded_exception"
        | "document_source_missing_exception" => {
            return BulkItemError::PermanentDocument;
        }
        _ => {}
    }
    match item_status {
        401 | 403 => BulkItemError::Auth,
        408 | 429 | 500..=599 => BulkItemError::Transient,
        413 => BulkItemError::PermanentDocument,
        // Unrecognised 4xx on a bulk item defaults to transient so an
        // unexpected cluster/index state never halts or quarantines a good doc.
        _ => BulkItemError::Transient,
    }
}

fn bulk_split_reason(status: u16, body: &Value) -> String {
    if let Some(error_type) = body["error"]["type"].as_str() {
        return match body["error"]["reason"].as_str() {
            Some(reason) => format!("{error_type}: {reason}"),
            None => format!("http {status}: {error_type}"),
        };
    }
    if !body.is_null() {
        return format!("http {status}: {body}");
    }
    if status == 413 {
        "http 413: payload too large (single document exceeds target limit)".to_string()
    } else {
        format!("http {status}")
    }
}

/// Classify a non-2xx HTTP status into the sink error taxonomy.
pub(crate) fn status_error(status: u16, what: &str, body: &Value) -> CoreError {
    let reason = if body.is_null() {
        format!("{what}: http {status}")
    } else {
        format!("{what}: http {status} {body}")
    };
    match status {
        401 | 403 => CoreError::SinkAuth(reason),
        408 | 429 | 500..=599 => CoreError::SinkTransient(reason),
        _ => CoreError::Sink(reason),
    }
}

/// Validate a `_search` HTTP status and response envelope before reading hits.
pub(crate) fn check_search_body<'a>(
    status: u16,
    what: &str,
    body: &'a Value,
) -> Result<&'a [Value], CoreError> {
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, body));
    }
    if let Some(error) = body.get("error") {
        return Err(CoreError::Sink(format!("{what}: {error}")));
    }
    match body.get("timed_out").and_then(Value::as_bool) {
        Some(false) => {}
        Some(true) => {
            return Err(CoreError::SinkTransient(format!(
                "{what}: search timed out"
            )));
        }
        None => {
            return Err(CoreError::Sink(format!(
                "{what}: search response missing boolean timed_out: {body}"
            )));
        }
    }
    match body
        .get("_shards")
        .and_then(|s| s.get("failed"))
        .and_then(Value::as_u64)
    {
        Some(0) => {}
        Some(failed) => {
            return Err(CoreError::SinkTransient(format!(
                "{what}: {failed} shard(s) failed during search"
            )));
        }
        None => {
            return Err(CoreError::Sink(format!(
                "{what}: search response missing _shards.failed: {body}"
            )));
        }
    }
    body.get("hits")
        .and_then(|h| h.get("hits"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| CoreError::Sink(format!("{what}: missing hits.hits array: {body}")))
}

/// Parse a `/_search_shards` response and return the primary shard id, or
/// `None` when the index does not exist yet (404). Halts on uncertain answers
/// (`403`, multiple indices behind an alias, `routing_partition_size > 1`, or
/// empty/unexpected bodies) so a delete is never guessed on the wrong shard.
pub(crate) fn parse_search_shards(
    status: u16,
    index: &str,
    id: &str,
    body: &Value,
) -> Result<Option<String>, CoreError> {
    if status == 404 {
        return Ok(None);
    }
    let fail = |reason: String| {
        CoreError::halted(pg2osync_core::error::HaltReason::ShardLookupFailed {
            index: index.to_string(),
            id: id.to_string(),
            reason,
        })
    };
    if !(200..300).contains(&status) {
        let snippet: String = body.to_string().chars().take(256).collect();
        return Err(fail(format!("HTTP {status}: {snippet}")));
    }
    if let Some(indices) = body.get("indices").and_then(Value::as_object)
        && indices.len() > 1
    {
        return Err(fail(format!(
            "target name resolves to {} indices",
            indices.len()
        )));
    }
    let Some(shards) = body.get("shards").and_then(Value::as_array) else {
        return Err(fail("missing shards array in response".into()));
    };
    if shards.is_empty() {
        return Err(fail("empty shards array in response".into()));
    }
    if shards.len() > 1 {
        return Err(fail(format!(
            "routing resolved to {} shard groups (routing_partition_size > 1?)",
            shards.len()
        )));
    }
    let Some(group) = shards[0].as_array() else {
        return Err(fail("invalid shard group in response".into()));
    };
    let Some(shard) = group
        .first()
        .and_then(|s| s.get("shard"))
        .and_then(Value::as_i64)
    else {
        return Err(fail("missing primary shard number in response".into()));
    };
    Ok(Some(shard.to_string()))
}

/// Inspect a batched `/_settings` response and return read-only warnings
/// with the exact `PUT` command to restore indices left degraded by an older
/// version (`refresh_interval = -1`, or `number_of_replicas = 0` on a
/// multi-node cluster without `auto_expand_replicas`).
pub(crate) fn degraded_settings_warnings(body: &Value, data_nodes: u64) -> Vec<String> {
    let Some(map) = body.as_object() else {
        return Vec::new();
    };
    let mut warnings = Vec::new();
    for (name, entry) in map {
        let settings = &entry["settings"]["index"];
        if settings["refresh_interval"] == json!("-1") || settings["refresh_interval"] == json!(-1)
        {
            warnings.push(format!(
                "index {name} has refresh_interval = -1, so writes are not searchable until \
                 refreshed. An interrupted load from an older version leaves it this way; \
                 restore it with PUT /{name}/_settings {{\"index\":{{\"refresh_interval\":null}}}}"
            ));
        }
        let replicas_zero = settings["number_of_replicas"] == json!("0")
            || settings["number_of_replicas"] == json!(0);
        let auto_expand = settings
            .get("auto_expand_replicas")
            .and_then(Value::as_str)
            .is_some_and(|v| v != "false");
        if replicas_zero && data_nodes > 1 && !auto_expand {
            warnings.push(format!(
                "index {name} has number_of_replicas = 0 on a {data_nodes}-node cluster, so no \
                 copy sits on another node. An interrupted load from an older version leaves it \
                 this way; restore it with PUT /{name}/_settings {{\"index\":{{\"number_of_replicas\":1}}}}"
            ));
        }
    }
    warnings
}

/// Validate an `_mget` response and return its items in request order. An
/// item of a missing index is `None`, as is a missing document.
fn mget_docs<'a>(
    status: u16,
    what: &str,
    body: &'a Value,
    expected: usize,
) -> Result<Vec<Option<&'a Value>>, CoreError> {
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, body));
    }
    let Some(docs) = body.get("docs").and_then(Value::as_array) else {
        return Err(CoreError::Sink(format!(
            "{what}: missing docs array: {body}"
        )));
    };
    if docs.len() != expected {
        return Err(CoreError::Sink(format!(
            "{what}: expected {expected} docs, got {}",
            docs.len()
        )));
    }
    let mut out = Vec::with_capacity(docs.len());
    for doc in docs {
        if let Some(error) = doc.get("error") {
            if error["type"] == "index_not_found_exception" {
                out.push(None);
                continue;
            }
            return Err(CoreError::Sink(format!("{what}: item error {error}")));
        }
        out.push(doc.get("_source").is_some().then_some(doc));
    }
    Ok(out)
}

/// The `_source` documents of an `_mget` response.
fn check_mget_docs(
    status: u16,
    what: &str,
    body: &Value,
    expected: usize,
) -> Result<Vec<Option<Value>>, CoreError> {
    Ok(mget_docs(status, what, body, expected)?
        .into_iter()
        .map(|doc| doc.map(|doc| doc["_source"].clone()))
        .collect())
}

/// The documents of an `_mget` response with their versions and routing. One
/// that lacks a version is an error: a repair built on a guess could overwrite
/// a newer document.
fn check_mget_stored(
    status: u16,
    what: &str,
    body: &Value,
    expected: usize,
) -> Result<Vec<Option<StoredDocument>>, CoreError> {
    mget_docs(status, what, body, expected)?
        .into_iter()
        .map(|doc| {
            doc.map(|doc| {
                let number = |field: &str| {
                    doc[field].as_u64().ok_or_else(|| {
                        CoreError::Sink(format!("{what}: a document without {field}"))
                    })
                };
                Ok(StoredDocument {
                    source: doc["_source"].clone(),
                    version: number("_version")?,
                    routing: doc["_routing"].as_str().map(str::to_string),
                    seq_no: number("_seq_no")?,
                    primary_term: number("_primary_term")?,
                })
            })
            .transpose()
        })
        .collect()
}

/// Validate a single-document GET response and return its `_source`.
pub(crate) fn require_source_doc<'a>(
    status: u16,
    what: &str,
    body: &'a Value,
) -> Result<&'a Value, CoreError> {
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, body));
    }
    if body.get("found").and_then(Value::as_bool) == Some(false) {
        return Err(CoreError::Sink(format!(
            "{what}: 2xx response reported found=false: {body}"
        )));
    }
    body.get("_source")
        .filter(|v| !v.is_null())
        .ok_or_else(|| CoreError::Sink(format!("{what}: missing _source: {body}")))
}

/// Validate a `_delete_by_query` HTTP response.
pub(crate) fn check_delete_by_query(
    status: u16,
    what: &str,
    body: &Value,
) -> Result<(), CoreError> {
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, body));
    }
    match body.get("timed_out").and_then(Value::as_bool) {
        Some(false) => {}
        Some(true) => {
            return Err(CoreError::SinkTransient(format!(
                "{what}: delete_by_query timed out"
            )));
        }
        None => {
            return Err(CoreError::Sink(format!(
                "{what}: delete_by_query missing boolean timed_out: {body}"
            )));
        }
    }
    if let Some(failed) = body["_shards"]["failed"].as_u64()
        && failed > 0
    {
        return Err(CoreError::SinkTransient(format!(
            "{what}: {failed} shard(s) failed during delete_by_query"
        )));
    }
    match body.get("failures").and_then(Value::as_array) {
        Some(failures) if failures.is_empty() => Ok(()),
        Some(failures) => Err(CoreError::Sink(format!(
            "{what}: delete_by_query reported {} failure(s): {failures:?}",
            failures.len()
        ))),
        None => Err(CoreError::Sink(format!(
            "{what}: delete_by_query missing failures array: {body}"
        ))),
    }
}

pub(crate) enum ConditionalBulkAttempt {
    Done(ConditionalDeleteOutcome),
    Split,
}

/// Validate a guarded bulk-delete response (`if_seq_no` / `if_primary_term`).
///
/// A version conflict means the document changed since the scan and is spared;
/// an absent document is already gone; auth and transient failures propagate so
/// the caller retries or stops without claiming success.
pub(crate) fn parse_conditional_bulk_deletes(
    status: u16,
    body: &Value,
    deletes: &[ConditionalDelete],
) -> Result<ConditionalBulkAttempt, CoreError> {
    if status == 413 {
        return Ok(ConditionalBulkAttempt::Split);
    }
    if !(200..300).contains(&status) {
        return Err(status_error(status, "conditional delete", body));
    }
    if body.get("errors").and_then(Value::as_bool).is_none() {
        return Err(CoreError::Sink(format!(
            "conditional delete response missing boolean errors: {body}"
        )));
    }
    let Some(items) = body.get("items").and_then(Value::as_array) else {
        return Err(CoreError::Sink(format!(
            "conditional delete response missing items array: {body}"
        )));
    };
    if items.len() != deletes.len() {
        return Err(CoreError::Sink(format!(
            "conditional delete returned {} items for {} operations",
            items.len(),
            deletes.len()
        )));
    }
    let mut outcome = ConditionalDeleteOutcome::default();
    let mut retryable = false;
    for (nth, (item, req)) in items.iter().zip(deletes.iter()).enumerate() {
        let Some(entry) = item.get("delete").filter(|e| e.is_object()) else {
            return Err(CoreError::Sink(format!(
                "conditional delete item {nth} missing delete object: {item}"
            )));
        };
        let Some(item_status) = entry.get("status").and_then(Value::as_u64) else {
            return Err(CoreError::Sink(format!(
                "conditional delete item {nth} missing integer status: {item}"
            )));
        };
        let error_type = entry["error"]["type"].as_str().unwrap_or("unknown");
        if (200..300).contains(&item_status) {
            outcome.deleted += 1;
        } else if item_status == 401 || item_status == 403 {
            return Err(CoreError::SinkAuth(format!(
                "conditional delete item {nth} failed with http {item_status}: {entry}"
            )));
        } else if item_status == 408 || item_status == 429 || (500..600).contains(&item_status) {
            retryable = true;
        } else if error_type == "version_conflict_engine_exception" {
            outcome.conflicts += 1;
        } else if is_absent(item) {
            // Already deleted elsewhere.
        } else if (400..500).contains(&item_status) {
            let reason = match entry["error"]["reason"].as_str() {
                Some(reason) => format!("{error_type}: {reason}"),
                None => format!("http {item_status}"),
            };
            outcome
                .rejected
                .push((req.index.clone(), req.id.clone(), reason));
        } else {
            return Err(CoreError::Sink(format!(
                "conditional delete item {nth} returned unexpected status {item_status}: {entry}"
            )));
        }
    }
    if retryable {
        return Err(CoreError::SinkTransient(
            "item-level 408/429/5xx in conditional delete response".into(),
        ));
    }
    Ok(ConditionalBulkAttempt::Done(outcome))
}

/// Expected delete operation checked against each bulk-delete response item.
pub(crate) struct ExpectedDelete<'a> {
    pub(crate) id: &'a str,
    pub(crate) versioned: bool,
}

/// Validate a bulk-delete response for truncate and cascade loops.
///
/// Only a 2xx delete, a proven `version_conflict_engine_exception` for a
/// matching versioned delete, or a matching absent document counts as done.
pub(crate) fn count_bulk_deletes(
    status: u16,
    what: &str,
    body: &Value,
    expected: &[ExpectedDelete<'_>],
) -> Result<usize, CoreError> {
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, body));
    }
    if body.get("errors").and_then(Value::as_bool).is_none() {
        return Err(CoreError::Sink(format!(
            "{what}: bulk delete response missing boolean errors: {body}"
        )));
    }
    let Some(items) = body.get("items").and_then(Value::as_array) else {
        return Err(CoreError::Sink(format!(
            "{what}: bulk delete response missing items array: {body}"
        )));
    };
    if items.len() != expected.len() {
        return Err(CoreError::Sink(format!(
            "{what}: bulk delete returned {} items for {} operations",
            items.len(),
            expected.len()
        )));
    }
    let mut deleted = 0usize;
    let mut retryable = false;
    for (nth, (item, exp)) in items.iter().zip(expected.iter()).enumerate() {
        let Some(entry) = item
            .as_object()
            .filter(|fields| fields.len() == 1)
            .and_then(|fields| fields.get("delete"))
            .filter(|e| e.is_object())
        else {
            return Err(CoreError::Sink(format!(
                "{what}: bulk delete item {nth} missing delete object: {item}"
            )));
        };
        if let Some(got_id) = entry.get("_id").and_then(Value::as_str)
            && got_id != exp.id
        {
            return Err(CoreError::Sink(format!(
                "{what}: bulk delete item {nth} _id mismatch (expected {:?}, got {got_id:?}): {item}",
                exp.id
            )));
        }
        let Some(item_status) = entry.get("status").and_then(Value::as_u64) else {
            return Err(CoreError::Sink(format!(
                "{what}: bulk delete item {nth} missing integer status: {item}"
            )));
        };
        let error_type = entry["error"]["type"].as_str().unwrap_or("unknown");
        if (200..300).contains(&item_status) {
            if entry.get("_id").and_then(Value::as_str) != Some(exp.id) {
                return Err(CoreError::Sink(format!(
                    "{what}: bulk delete item {nth} missing matching _id {:?}: {item}",
                    exp.id
                )));
            }
            deleted += 1;
        } else if item_status == 401 || item_status == 403 {
            return Err(CoreError::SinkAuth(format!(
                "{what}: bulk delete item {nth} failed with http {item_status}: {entry}"
            )));
        } else if item_status == 408 || item_status == 429 || (500..600).contains(&item_status) {
            retryable = true;
        } else if item_status == 409 && error_type == "version_conflict_engine_exception" {
            if !exp.versioned || entry.get("_id").and_then(Value::as_str) != Some(exp.id) {
                return Err(CoreError::Sink(format!(
                    "{what}: bulk delete item {nth} returned unexpected 409 conflict: {item}"
                )));
            }
        } else if is_absent(item) {
            if entry["error"]["type"] != "index_not_found_exception"
                && entry.get("_id").and_then(Value::as_str) != Some(exp.id)
            {
                return Err(CoreError::Sink(format!(
                    "{what}: bulk delete item {nth} absent _id mismatch: {item}"
                )));
            }
        } else {
            return Err(CoreError::Sink(format!(
                "{what}: bulk delete item {nth} failed with http {item_status}: {entry}"
            )));
        }
    }
    if retryable {
        return Err(CoreError::SinkTransient(format!(
            "{what}: item-level 408/429/5xx in bulk delete response"
        )));
    }
    Ok(deleted)
}

pub(crate) enum BulkDeleteAttempt {
    Done,
    Split(CoreError),
}

/// Like [`count_bulk_deletes`], except HTTP `413` signals the caller to halve
/// the batch and retry instead of failing immediately.
pub(crate) fn count_bulk_deletes_or_split(
    status: u16,
    what: &str,
    body: &Value,
    expected: &[ExpectedDelete<'_>],
) -> Result<BulkDeleteAttempt, CoreError> {
    if status == 413 {
        return Ok(BulkDeleteAttempt::Split(status_error(status, what, body)));
    }
    count_bulk_deletes(status, what, body, expected).map(|_| BulkDeleteAttempt::Done)
}

/// Extract the existing document version from an OpenSearch/Elasticsearch
/// `version_conflict_engine_exception` reason string, when reported.
pub(crate) fn parse_conflict_version(reason: &str) -> Option<u64> {
    for marker in ["current version [", "higher version ["] {
        if let Some(rest) = reason.split_once(marker).map(|(_, r)| r)
            && let Some(num) = rest.split_once(']').map(|(n, _)| n)
            && let Ok(v) = num.trim().parse::<u64>()
        {
            return Some(v);
        }
    }
    None
}

/// Return `(concrete_index_name, current_version_base)` for every index in a
/// `GET /{index}/_mapping` response body.
pub(crate) fn indices_with_meta_version_base(body: &Value) -> Vec<(String, Option<u64>)> {
    body.as_object()
        .map(|map| {
            map.iter()
                .map(|(name, entry)| {
                    let base = entry
                        .get("mappings")
                        .and_then(|m| m.get("_meta"))
                        .and_then(|meta| meta.get("pg2osync"))
                        .and_then(|p| p.get("version_base"))
                        .and_then(Value::as_u64);
                    (name.clone(), base)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Build a `_meta` mapping update that raises `pg2osync.version_base` to at
/// least `version_base` while keeping all other `_meta` keys. Returns `None`
/// when the mapping already holds `>= version_base`.
pub(crate) fn merge_meta_version_base(entry: &Value, version_base: u64) -> Option<Value> {
    let mut meta = entry
        .get("mappings")
        .and_then(|m| m.get("_meta"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut pg2 = meta
        .get("pg2osync")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if pg2
        .get("version_base")
        .and_then(Value::as_u64)
        .is_some_and(|cur| cur >= version_base)
    {
        return None;
    }
    pg2.insert("version_base".into(), json!(version_base));
    meta.insert("pg2osync".into(), Value::Object(pg2));
    Some(json!({ "_meta": Value::Object(meta) }))
}

/// Collect unique target index names referenced by a batch.
pub(crate) fn collect_batch_indices(batch: &[LsnOp]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for op in batch {
        let index = match &op.op {
            DocumentOp::Upsert { index, .. }
            | DocumentOp::Delete { index, .. }
            | DocumentOp::DeleteChildren { index, .. } => index,
        };
        if !out.iter().any(|existing| existing == index) {
            out.push(index.clone());
        }
    }
    out
}

pub(crate) const META_VERSION_BASE_MAX_TRIES: usize = 3;

/// Ensure `_meta.pg2osync.version_base >= version_base` on every concrete index
/// returned by `get_mapping`, preserving other `_meta` keys. Skips indices
/// already `>= version_base`, re-reads after each write, and retries up to
/// [`META_VERSION_BASE_MAX_TRIES`] times before returning an error.
pub(crate) async fn ensure_meta_version_base<Get, GetFut, Put, PutFut>(
    index: &str,
    version_base: u64,
    get_mapping: Get,
    put_mapping: Put,
) -> Result<(), CoreError>
where
    Get: Fn(String) -> GetFut,
    GetFut: std::future::Future<Output = Result<Option<Value>, CoreError>>,
    Put: Fn(String, Value) -> PutFut,
    PutFut: std::future::Future<Output = Result<(), CoreError>>,
{
    let Some(body) = get_mapping(index.to_string()).await? else {
        return Ok(());
    };
    let Some(indices) = body.as_object() else {
        return Ok(());
    };
    for (real_index, initial_entry) in indices {
        let mut next_payload = merge_meta_version_base(initial_entry, version_base);
        if next_payload.is_none() {
            continue;
        }
        let mut verified = false;
        for attempt in 0..META_VERSION_BASE_MAX_TRIES {
            if attempt > 0 {
                let Some(gb) = get_mapping(real_index.clone()).await? else {
                    verified = true;
                    break;
                };
                let Some(entry) = gb.get(real_index) else {
                    verified = true;
                    break;
                };
                next_payload = merge_meta_version_base(entry, version_base);
                if next_payload.is_none() {
                    verified = true;
                    break;
                }
            }
            let payload = next_payload.take().expect("checked Some");
            put_mapping(real_index.clone(), payload).await?;
            let Some(cb) = get_mapping(real_index.clone()).await? else {
                verified = true;
                break;
            };
            if indices_with_meta_version_base(&cb)
                .into_iter()
                .find(|(n, _)| n == real_index)
                .and_then(|(_, b)| b)
                .is_some_and(|b| b >= version_base)
            {
                verified = true;
                break;
            }
        }
        if !verified {
            return Err(CoreError::Sink(format!(
                "failed to verify _meta.pg2osync.version_base >= {version_base} on \
                 {real_index} after {META_VERSION_BASE_MAX_TRIES} attempts"
            )));
        }
    }
    Ok(())
}

pub(crate) fn check_refresh_body(status: u16, what: &str, body: &Value) -> Result<(), CoreError> {
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, body));
    }
    match body
        .get("_shards")
        .and_then(|s| s.get("failed"))
        .and_then(Value::as_u64)
    {
        Some(0) => Ok(()),
        Some(failed) => Err(CoreError::SinkTransient(format!(
            "{what}: {failed} shard(s) failed during refresh"
        ))),
        None => Err(CoreError::Sink(format!(
            "{what}: refresh response missing _shards.failed: {body}"
        ))),
    }
}

/// Validate a `_bulk` HTTP response and triage every item in order.
pub(crate) fn parse_bulk_response(
    status: u16,
    body: &Value,
    ops: &[LsnOp],
    source_lsn_ceiling: u64,
    halt_on_rejection: bool,
) -> Result<BulkAttempt, CoreError> {
    let expected = ops.len();
    if status == 400 || status == 413 {
        return Ok(BulkAttempt::Split {
            reason: bulk_split_reason(status, body),
        });
    }
    if !(200..300).contains(&status) {
        return Err(status_error(status, "bulk", body));
    }
    if body.get("errors").and_then(Value::as_bool).is_none() {
        return Err(CoreError::Sink(format!(
            "bulk response missing boolean errors field: {body}"
        )));
    }
    let Some(items) = body.get("items").and_then(Value::as_array) else {
        return Err(CoreError::Sink(format!(
            "bulk response missing items array: {body}"
        )));
    };
    if items.len() != expected {
        return Err(CoreError::Sink(format!(
            "bulk response returned {} items for {expected} operations",
            items.len()
        )));
    }

    let mut retryable_reason: Option<String> = None;
    let mut permanent = Vec::new();
    let mut concrete_indices: Vec<String> = Vec::new();
    for (nth, item) in items.iter().enumerate() {
        // The action name keys the result ("index"/"create"/"update"/"delete").
        let Some((action_key, entry)) = item
            .as_object()
            .filter(|fields| fields.len() == 1)
            .and_then(|fields| fields.iter().next())
            .filter(|(_, entry)| entry.is_object())
        else {
            return Err(CoreError::Sink(format!(
                "bulk item {nth} is malformed: {item}"
            )));
        };
        let Some(item_status) = entry.get("status").and_then(Value::as_u64) else {
            return Err(CoreError::Sink(format!(
                "bulk item {nth} missing integer status: {item}"
            )));
        };
        let (expected_action, expected_id, is_versioned) = match ops.get(nth).map(|o| &o.op) {
            Some(DocumentOp::Upsert { id, version, .. }) => {
                ("index", id.as_str(), external_version(*version)?.is_some())
            }
            Some(DocumentOp::Delete { id, version, .. }) => {
                ("delete", id.as_str(), external_version(*version)?.is_some())
            }
            other => {
                return Err(CoreError::Sink(format!(
                    "bulk item {nth} received for non-bulk operation {other:?}: {item}"
                )));
            }
        };
        if action_key != expected_action || entry["_id"].as_str() != Some(expected_id) {
            return Err(CoreError::Sink(format!(
                "bulk item {nth} mismatch (expected {expected_action}/{expected_id}): {item}"
            )));
        }
        if let Some(real_idx) = entry.get("_index").and_then(Value::as_str)
            && !real_idx.is_empty()
            && !concrete_indices.iter().any(|existing| existing == real_idx)
        {
            concrete_indices.push(real_idx.to_string());
        }
        let error_type = entry["error"]["type"].as_str().unwrap_or("unknown");
        if item_status == 409 && error_type == "version_conflict_engine_exception" {
            let doc_id = entry["_id"].as_str().unwrap_or("?");
            let reason = entry["error"]["reason"].as_str().unwrap_or("?");
            if !is_versioned {
                return Err(CoreError::Sink(format!(
                    "bulk item {nth} returned unexpected 409 version conflict for operation {:?}: {item}",
                    ops.get(nth).map(|o| &o.op)
                )));
            }
            if source_lsn_ceiling > 0
                && let Some(existing) = parse_conflict_version(reason)
                && existing > source_lsn_ceiling
            {
                let msg = format!(
                    "version conflict on {doc_id}: existing target version {existing} is above \
                     source ceiling {source_lsn_ceiling} (source may have been restored from an \
                     older backup, diverged, or stream-state metadata was deleted); restore \
                     metadata or run `pg2osync reindex` into a new index: {reason}"
                );
                tracing::error!(target: "pg2osync::sink", "{msg}");
                return Err(CoreError::Sink(msg));
            }
            // A later position already holds this document, so declining this
            // write is the ordering rule working rather than a failure.
            tracing::debug!(
                target: "pg2osync::sink",
                "version conflict on {doc_id} left the newer document in place: {reason}"
            );
        } else if is_absent(item) {
            // A delete with nothing to delete (or missing templated index) is
            // the desired end state on at-least-once replay.
            tracing::debug!(
                target: "pg2osync::sink",
                "{} was already absent",
                entry["_id"].as_str().unwrap_or("?")
            );
        } else if let Some(reason) = require_alias_refusal(entry) {
            permanent.push((nth, reason));
        } else if (400..600).contains(&item_status) {
            match classify_bulk_item_error(item_status, error_type) {
                BulkItemError::Auth => {
                    return Err(CoreError::SinkAuth(format!(
                        "bulk item {nth} failed with http {item_status}: {entry}"
                    )));
                }
                BulkItemError::Transient => {
                    if retryable_reason.is_none() {
                        retryable_reason = Some(match entry["error"]["reason"].as_str() {
                            Some(reason) => {
                                format!("bulk item http {item_status} {error_type}: {reason}")
                            }
                            None => format!("bulk item http {item_status} {error_type}"),
                        });
                    }
                }
                BulkItemError::PermanentDocument => {
                    let reason = match entry["error"]["reason"].as_str() {
                        Some(reason) => format!("{error_type}: {reason}"),
                        None if item_status == 413 => "http 413: payload too large".to_string(),
                        None => format!("http {item_status} {error_type}"),
                    };
                    permanent.push((nth, reason));
                }
            }
        } else if !(200..300).contains(&item_status) {
            return Err(CoreError::Sink(format!(
                "bulk item {nth} returned unexpected status {item_status}: {entry}"
            )));
        }
    }
    if let Some(why) = retryable_reason {
        if halt_on_rejection && !permanent.is_empty() {
            return Ok(BulkAttempt::Ok {
                permanent,
                concrete_indices,
                incomplete: true,
            });
        }
        let msg = if permanent.is_empty() {
            why
        } else {
            format!(
                "{why} (batch also had {} permanent rejection(s), first: {})",
                permanent.len(),
                permanent[0].1
            )
        };
        return Err(CoreError::SinkTransient(msg));
    }
    Ok(BulkAttempt::Ok {
        permanent,
        concrete_indices,
        incomplete: false,
    })
}

/// Read an HTTP response's status and body as JSON without masking non-2xx
/// status codes behind a JSON parse error from a proxy HTML page.
async fn read_opensearch_response(resp: Response, what: &str) -> Result<(u16, Value), CoreError> {
    let status = resp.status_code().as_u16();
    let text = resp.text().await.map_err(|e| {
        CoreError::SinkTransient(format!(
            "{what}: reading response body: {}",
            format_error_chain(&e)
        ))
    })?;
    if !(200..300).contains(&status) {
        let body = serde_json::from_str(&text).unwrap_or_else(|_| {
            if text.trim().is_empty() {
                Value::Null
            } else {
                json!(text)
            }
        });
        return Ok((status, body));
    }
    let body = serde_json::from_str(&text)
        .map_err(|e| CoreError::Sink(format!("{what}: invalid JSON response: {e}")))?;
    Ok((status, body))
}

#[derive(Debug, Clone)]
pub struct OpenSearchSinkConfig {
    pub url: String,
    /// service does not support; index policies must exist beforehand.
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls_verify: bool,
    /// `[target] sslrootcert`: PEM bundle of private CA certificates trusted in
    /// addition to the platform roots. Hostname verification stays enabled.
    pub sslrootcert: Option<String>,
    pub retry: RetryPolicy,
    /// `[target] require_alias`: refuse a write whose target is an index
    /// rather than an alias.
    pub require_alias: bool,
}

/// Walk `err` and its `.source()` chain into one line so TLS causes such as
/// `UnknownIssuer`, `Expired` or `NotValidForName` survive past reqwest's
/// generic `"error sending request for url (...)"` message.
///
/// Any `user:pass@` authority component in URLs inside the text is redacted so
/// credentials never reach logs or error messages.
pub(crate) fn format_error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    const MAX_DEPTH: usize = 16;
    let mut out = String::new();
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    let mut depth = 0usize;
    while let Some(e) = cur {
        if depth >= MAX_DEPTH {
            out.push_str(": ...");
            break;
        }
        let part = e.to_string();
        if !part.is_empty() && !out.contains(&part) {
            if !out.is_empty() {
                out.push_str(": ");
            }
            out.push_str(&part);
        }
        cur = e.source();
        depth += 1;
    }
    redact_urls_in_text(&out)
}

/// Format a `reqwest::Error` without its URL so userinfo can never leak even
/// when a password contains characters like `)` or `'`.
pub(crate) fn format_reqwest_error(err: reqwest::Error) -> String {
    format_error_chain(&err.without_url())
}

/// Remove `user:pass@` from a URL before passing it to an HTTP client,
/// percent-decoding both halves so callers can send Basic auth identically to
/// how reqwest previously handled URL userinfo.
pub(crate) fn split_url_userinfo(raw: &str) -> (String, Option<(String, String)>) {
    let Ok(mut parsed) = url::Url::parse(raw) else {
        return (raw.to_string(), None);
    };
    if parsed.username().is_empty() && parsed.password().is_none() {
        return (raw.to_string(), None);
    }
    let user = percent_encoding::percent_decode_str(parsed.username())
        .decode_utf8_lossy()
        .into_owned();
    let pass = parsed
        .password()
        .map(|p| {
            percent_encoding::percent_decode_str(p)
                .decode_utf8_lossy()
                .into_owned()
        })
        .unwrap_or_default();
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    (parsed.to_string(), Some((user, pass)))
}

fn redact_urls_in_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(idx) = rest.find("://") {
        let after = idx + 3;
        out.push_str(&rest[..after]);
        let tail = &rest[after..];
        let auth_end = tail
            .find(['/', '?', '#', ' ', '\t', '\n', '"'])
            .unwrap_or(tail.len());
        let authority = &tail[..auth_end];
        if let Some(at) = authority.rfind('@') {
            out.push_str("***@");
            out.push_str(&authority[at + 1..]);
        } else {
            out.push_str(authority);
        }
        rest = &tail[auth_end..];
    }
    out.push_str(rest);
    out
}

/// Validate a `[target] sslrootcert` PEM file at config load or startup.
pub fn validate_target_ca_file(path: &std::path::Path) -> Result<(), CoreError> {
    pg2osync_tls::load_root_certificates("[target] sslrootcert", path)
        .map(|_| ())
        .map_err(|e| CoreError::Sink(format_error_chain(&e)))
}

/// Validate `[target] sslrootcert` (when set), warn on combinations that make
/// it inert, and return the parsed DER certificates when verification is on.
pub(crate) fn load_target_ca(
    url: &str,
    tls_verify: bool,
    sslrootcert: Option<&str>,
) -> Result<Option<Vec<pg2osync_tls::CertificateDer<'static>>>, CoreError> {
    let certs = match sslrootcert {
        Some(path) => Some(
            pg2osync_tls::load_root_certificates(
                "[target] sslrootcert",
                std::path::Path::new(path),
            )
            .map_err(|e| CoreError::Sink(format_error_chain(&e)))?,
        ),
        None => None,
    };
    if !tls_verify {
        tracing::warn!(
            target: "pg2osync::sink",
            "tls_verify is false: TLS certificate verification is disabled; \
             use only for local development, never in production"
        );
        if sslrootcert.is_some() {
            tracing::warn!(
                target: "pg2osync::sink",
                "[target] sslrootcert is configured but tls_verify is false, \
                 so the certificate will not be verified"
            );
        }
        return Ok(None);
    }
    if sslrootcert.is_some()
        && url
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
    {
        tracing::warn!(
            target: "pg2osync::sink",
            "[target] sslrootcert is configured for an http:// target URL; \
             TLS is not used, so the certificate has no effect"
        );
    }
    Ok(certs)
}

/// Return a non-retrying error when a target answers with a 3xx redirect.
///
/// Only the destination host is included (no path, query, or userinfo) so the
/// operator can fix `[target] url` without leaking credentials.
pub(crate) fn check_redirect(status: u16, location: Option<&str>) -> Result<(), CoreError> {
    if !(300..400).contains(&status) {
        return Ok(());
    }
    let host = location.and_then(location_host);
    match host {
        Some(host) => Err(CoreError::Sink(format!(
            "target returned redirect HTTP {status} to {host}; redirects are disabled — \
             correct [target] url"
        ))),
        None => Err(CoreError::Sink(format!(
            "target returned redirect HTTP {status}; redirects are disabled — \
             correct [target] url"
        ))),
    }
}

fn location_host(location: &str) -> Option<&str> {
    let (_, rest) = location.split_once("://")?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    (!host_port.is_empty()).then_some(host_port)
}

/// Apply `[target] tls_verify`, `[target] sslrootcert`, and a no-redirect
/// policy to a reqwest client.
///
/// Uses `tls_certs_merge` so the CA bundle is trusted in addition to platform
/// roots, matching `opensearch::cert::CertificateValidation::Full` while
/// keeping hostname verification enabled. Disabling redirects prevents
/// downgrading `https://` to `http://` or forwarding requests to another host.
pub(crate) fn apply_reqwest_tls(
    mut builder: reqwest::ClientBuilder,
    url: &str,
    tls_verify: bool,
    sslrootcert: Option<&str>,
) -> Result<reqwest::ClientBuilder, CoreError> {
    let certs = load_target_ca(url, tls_verify, sslrootcert)?;
    builder = builder.redirect(reqwest::redirect::Policy::none());
    if !tls_verify {
        return Ok(builder.danger_accept_invalid_certs(true));
    }
    if let Some(ders) = certs {
        let mut reqwest_certs = Vec::with_capacity(ders.len());
        for der in ders {
            let cert = reqwest::Certificate::from_der(der.as_ref()).map_err(|e| {
                CoreError::Sink(format!(
                    "[target] sslrootcert contains an unusable certificate: {}",
                    format_error_chain(&e)
                ))
            })?;
            reqwest_certs.push(cert);
        }
        builder = builder.tls_certs_merge(reqwest_certs);
    }
    Ok(builder)
}

/// Backoff is capped so a long outage settles into a steady retry rhythm
/// instead of drifting into hours.
const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);

/// Retry policy for transient failures; tunable via `[engine]` config.
///
/// Atomics rather than plain fields because the sink is behind an `Arc<dyn
/// Sink>` shared by every task by the time an operator changes their mind:
/// there is no `&mut` to reach it through, and rebuilding the sink to widen a
/// backoff would drop the connection pool and the index cache with it. Each
/// value is read at the top of an attempt, so a change reaches the next one.
#[derive(Debug)]
pub struct RetryPolicy {
    max_attempts: std::sync::atomic::AtomicU32,
    base_backoff_ms: AtomicU64,
    /// Ceiling on the time spent retrying one request, measured from its first
    /// failure. Zero is `None`: no ceiling, leaving the attempt count as the
    /// only limit. A ceiling of zero would mean "never retry", which is what
    /// `retry_max = 1` says, so the sentinel costs nothing expressible.
    max_elapsed_ms: AtomicU64,
}

impl RetryPolicy {
    pub fn new(max_attempts: u32, base_backoff_ms: u64, max_elapsed_ms: Option<u64>) -> Self {
        Self {
            max_attempts: std::sync::atomic::AtomicU32::new(max_attempts),
            base_backoff_ms: AtomicU64::new(base_backoff_ms),
            max_elapsed_ms: AtomicU64::new(max_elapsed_ms.unwrap_or(0)),
        }
    }

    pub fn max_attempts(&self) -> u32 {
        self.max_attempts.load(Ordering::Relaxed)
    }

    pub fn base_backoff_ms(&self) -> u64 {
        self.base_backoff_ms.load(Ordering::Relaxed)
    }

    pub fn max_elapsed_ms(&self) -> Option<u64> {
        match self.max_elapsed_ms.load(Ordering::Relaxed) {
            0 => None,
            ms => Some(ms),
        }
    }

    /// Every value at once, so a retry loop in flight cannot pair the old
    /// ceiling with the new backoff.
    pub fn set(&self, max_attempts: u32, base_backoff_ms: u64, max_elapsed_ms: Option<u64>) {
        self.max_attempts
            .store(max_attempts.max(1), Ordering::Relaxed);
        self.base_backoff_ms
            .store(base_backoff_ms.max(1), Ordering::Relaxed);
        self.max_elapsed_ms
            .store(max_elapsed_ms.unwrap_or(0), Ordering::Relaxed);
    }
}

impl Clone for RetryPolicy {
    fn clone(&self) -> Self {
        Self::new(
            self.max_attempts(),
            self.base_backoff_ms(),
            self.max_elapsed_ms(),
        )
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new(10, 500, None)
    }
}

/// Which of the two limits ended a retry loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryLimit {
    Attempts,
    Elapsed,
}

impl RetryPolicy {
    /// How long to wait before the try that follows `failures` consecutive
    /// failures, or which limit ends the retrying instead.
    ///
    /// The wait is clipped to what is left of the ceiling, so the worst case a
    /// runbook has to reason about really is `min(attempts × backoff schedule,
    /// elapsed ceiling)` rather than that plus one last backoff.
    pub fn backoff_after(
        &self,
        failures: u32,
        elapsed: std::time::Duration,
    ) -> Result<std::time::Duration, RetryLimit> {
        if failures >= self.max_attempts() {
            return Err(RetryLimit::Attempts);
        }
        let doubled = self
            .base_backoff_ms()
            .saturating_mul(2u64.saturating_pow(failures.saturating_sub(1).min(16)));
        let backoff = std::time::Duration::from_millis(doubled).min(MAX_BACKOFF);
        let Some(ceiling) = self.max_elapsed_ms() else {
            return Ok(backoff);
        };
        let remaining = std::time::Duration::from_millis(ceiling)
            .checked_sub(elapsed)
            .filter(|left| !left.is_zero())
            .ok_or(RetryLimit::Elapsed)?;
        Ok(backoff.min(remaining))
    }
}

/// Run one request until it succeeds, fails permanently, or hits a limit.
///
/// Shared by the sinks so they answer to the same policy. The clock is
/// tokio's, which a paused-time test can drive without waiting for it.
#[cfg(test)]
pub(crate) async fn retry_transient<T, F, Fut>(
    retry: &RetryPolicy,
    attempt: F,
) -> Result<T, CoreError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, CoreError>>,
{
    retry_transient_guarded(retry, None, None, attempt).await
}

pub(crate) async fn retry_transient_guarded<T, F, Fut>(
    retry: &RetryPolicy,
    observer: Option<&AuthObserver>,
    guard: Option<&Mutex<Option<WriteGuard>>>,
    mut attempt: F,
) -> Result<T, CoreError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, CoreError>>,
{
    let mut failures = 0u32;
    let mut first_failure = None;
    loop {
        if let Some(g) = guard {
            check_write_guard(g)?;
        }
        let error = match attempt().await {
            Ok(done) => {
                if let Some(obs) = observer {
                    obs(None);
                }
                return Ok(done);
            }
            Err(e) if is_retryable(&e) => {
                if let Some(g) = guard {
                    check_write_guard(g)?;
                }
                if let (CoreError::SinkAuth(reason), Some(obs)) = (&e, observer) {
                    obs(Some(reason));
                }
                e
            }
            Err(e) => return Err(e),
        };
        failures += 1;
        let since = *first_failure.get_or_insert_with(tokio::time::Instant::now);
        let elapsed = since.elapsed();
        match retry.backoff_after(failures, elapsed) {
            Ok(backoff) => {
                tracing::warn!(target: "pg2osync::sink",
                    "bulk attempt {failures} failed ({error}); backing off {}ms",
                    backoff.as_millis());
                tokio::time::sleep(backoff).await;
            }
            Err(limit) => return Err(gave_up(&error, limit, failures, elapsed)),
        }
    }
}

/// The error that ends the pipeline, saying which limit ended the retrying and
/// how long it went on — the two things a runbook asks first.
fn gave_up(
    error: &CoreError,
    limit: RetryLimit,
    attempts: u32,
    elapsed: std::time::Duration,
) -> CoreError {
    let reason = match limit {
        RetryLimit::Attempts => "the attempt limit [engine] retry_max",
        RetryLimit::Elapsed => "the elapsed ceiling [engine] retry_max_elapsed_ms",
    };
    let message = format!(
        "bulk gave up after {attempts} attempts over {:.1}s, ended by {reason} ({error})",
        elapsed.as_secs_f64()
    );
    // the classification survives the wrapping: whoever reads this error still
    // has to tell a target that was merely unreachable from one that refused
    match error {
        CoreError::SinkTransient(_) => CoreError::SinkTransient(message),
        CoreError::SinkAuth(_) => CoreError::SinkAuth(message),
        _ => CoreError::Sink(message),
    }
}

/// Whether a URL points straight at an OpenSearch Serverless collection.
///
/// Serverless is not a supported target: every request to a collection has to be
/// signed with SigV4, which this client does not do, and the service rejects the
/// refresh and settings calls the pipeline relies on. Saying so at startup is
/// better than an afternoon of 403s.
fn is_serverless_endpoint(url: &str) -> bool {
    let after_scheme = url.split_once("://").map_or(url, |(_, rest)| rest);
    let host = after_scheme.split(['/', ':']).next().unwrap_or("");
    host.to_ascii_lowercase().ends_with(".aoss.amazonaws.com")
}

/// Refuse to build a client for a named target while the system's DNS
/// configuration is unusable.
///
/// The `opensearch` crate does not let its HTTP client be given a resolver, so
/// that client takes reqwest's default, which falls back to a public DNS server
/// when `/etc/resolv.conf` cannot be read. The names of a private network must
/// never go there, hence this check before the client exists. Once `opensearch`
/// accepts a resolver, it gets [`SystemResolver`] and this check goes.
pub fn check_name_lookup(url: &str) -> Result<(), CoreError> {
    let (url, _) = split_url_userinfo(url);
    let named =
        url::Url::parse(&url).is_ok_and(|url| matches!(url.host(), Some(url::Host::Domain(_))));
    if named {
        pg2osync_tls::resolve::system_configured()
            .map_err(|e| CoreError::Sink(format!("cannot look up the target's name: {e}")))?;
    }
    Ok(())
}

/// The lookup every other connection uses, for a reqwest client.
#[derive(Debug)]
pub(crate) struct SystemResolver;

impl reqwest::dns::Resolve for SystemResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let addresses = pg2osync_tls::resolve::resolve(name.as_str()).await?;
            let addresses = addresses
                .into_iter()
                .map(|ip| std::net::SocketAddr::new(ip, 0));
            Ok(Box::new(addresses) as reqwest::dns::Addrs)
        })
    }
}

/// Pick a split point strictly in `1..slice.len()` that avoids separating
/// operations targeting the same `(index, id)`.
///
/// Every operation for a document spans `[first..=last]`; merging overlapping
/// spans yields boundaries that keep `same_doc_move` deletes, `fan_out`
/// pre-deletes, and repeated writes for one document in the same HTTP request.
/// Falls back to `slice.len() / 2` only when the whole slice forms one
/// indivisible group (for example, a single move exceeding the proxy limit).
pub(crate) fn split_point(slice: &[LsnOp]) -> usize {
    debug_assert!(slice.len() > 1);
    let mut spans: HashMap<(&str, &str), (usize, usize)> = HashMap::new();
    for (idx, op) in slice.iter().enumerate() {
        let key = match &op.op {
            DocumentOp::Upsert { index, id, .. } | DocumentOp::Delete { index, id, .. } => {
                (index.as_str(), id.as_str())
            }
            DocumentOp::DeleteChildren { .. } => continue,
        };
        spans
            .entry(key)
            .and_modify(|span| span.1 = idx)
            .or_insert((idx, idx));
    }
    let mut intervals: Vec<(usize, usize)> = spans.into_values().collect();
    intervals.sort_unstable_by_key(|&(start, _)| start);
    let target = slice.len() / 2;
    let mut best: Option<usize> = None;
    let mut cur_end = match intervals.first() {
        Some(&(_, end)) => end,
        None => return target,
    };
    for (start, end) in intervals.into_iter().skip(1) {
        if start > cur_end {
            let cut = cur_end + 1;
            if best.is_none_or(|b| cut.abs_diff(target) < b.abs_diff(target)) {
                best = Some(cut);
            }
            cur_end = end;
        } else {
            cur_end = cur_end.max(end);
        }
    }
    best.unwrap_or(target)
}

impl OpenSearchSink {
    pub fn new(cfg: OpenSearchSinkConfig) -> Result<Self, CoreError> {
        let (clean_url, url_auth) = split_url_userinfo(&cfg.url);
        if is_serverless_endpoint(&clean_url) {
            return Err(CoreError::Sink(format!(
                "{} is an Amazon OpenSearch Serverless endpoint, which pg2osync does not \
                 support: every request to a collection must be signed with SigV4, and the \
                 service rejects the refresh and index-settings calls the pipeline needs. \
                 Use a provisioned OpenSearch, Quorix or Elasticsearch cluster",
                clean_url
            )));
        }
        check_name_lookup(&clean_url)?;
        let pool_url = clean_url
            .parse()
            .map_err(|e| CoreError::Sink(format!("invalid target url: {e}")))?;
        let mut builder =
            TransportBuilder::new(SingleNodeConnectionPool::new(pool_url)).timeout(REQUEST_TIMEOUT);
        let ca_certs = load_target_ca(&clean_url, cfg.tls_verify, cfg.sslrootcert.as_deref())?;
        if !cfg.tls_verify {
            builder = builder.cert_validation(opensearch::cert::CertificateValidation::None);
        } else if let Some(ders) = ca_certs {
            // Convert validated DER certs individually rather than handing the
            // raw PEM to opensearch::cert::Certificate::from_pem, whose line
            // scanner silently skips junk and unclosed blocks.
            let mut chain: Option<opensearch::cert::Certificate> = None;
            for der in ders {
                let cert = opensearch::cert::Certificate::from_der(der.as_ref()).map_err(|e| {
                    CoreError::Sink(format!(
                        "[target] sslrootcert contains an unusable certificate: {}",
                        format_error_chain(&e)
                    ))
                })?;
                match &mut chain {
                    Some(existing) => existing.append(cert),
                    None => chain = Some(cert),
                }
            }
            if let Some(chain) = chain {
                // `Full` calls `add_root_certificate` without setting
                // `tls_certs_only`, so these roots are added to the platform
                // trust store and hostname verification stays enabled.
                builder =
                    builder.cert_validation(opensearch::cert::CertificateValidation::Full(chain));
            }
        }
        match (&cfg.username, &cfg.password, url_auth) {
            (Some(u), Some(p), _) => {
                builder = builder.auth(Credentials::Basic(u.clone(), p.clone()));
            }
            (_, _, Some((u, p))) => {
                builder = builder.auth(Credentials::Basic(u, p));
            }
            _ => {}
        }
        let transport = builder.build().map_err(|e| {
            CoreError::Sink(format!(
                "transport build failed: {}",
                format_error_chain(&e)
            ))
        })?;
        Ok(Self {
            client: OpenSearch::new(transport),
            bulk_wire: None,
            retry: cfg.retry,
            templates: Mutex::new(Vec::new()),
            known_indexes: Mutex::new(HashSet::new()),
            require_alias: cfg.require_alias,
            auth_observer: Mutex::new(None),
            halt_on_rejection: std::sync::atomic::AtomicBool::new(true),
            source_lsn_ceiling: std::sync::atomic::AtomicU64::new(0),
            write_guard: Mutex::new(None),
            index_claimer: Mutex::new(None),
        })
    }

    /// Send bulk requests over `wire` instead of the client.
    #[doc(hidden)]
    pub fn with_bulk_wire(mut self, wire: std::sync::Arc<dyn BulkWire>) -> Self {
        self.bulk_wire = Some(wire);
        self
    }

    /// Create the hidden checkpoint index if missing.
    /// Say so when an index is still not refreshing.
    ///
    /// An initial load suspends refresh and puts it back afterwards. A load
    /// killed in between leaves it suspended, and the symptom is the worst
    /// kind: writes are accepted, the pipeline looks healthy, and searches
    /// return nothing.
    /// Clear an index by deleting each document at the truncate's own position.
    ///
    /// Reads a page of ids and deletes them, repeating until a round deletes
    /// nothing. That termination rule is what makes it correct rather than
    /// merely bounded: a document written *after* the truncate has a higher
    /// version, so its delete is refused and it stays — and once every
    /// remaining document is one of those, the round deletes nothing and the
    /// loop is done.
    ///
    /// `index` may be the glob of a templated table. The search expands it,
    /// and each hit is deleted from the index it was found in.
    async fn clear_scroll(&self, scroll_id: Option<&str>) {
        let Some(sid) = scroll_id else {
            return;
        };
        match self
            .client
            .clear_scroll(opensearch::ClearScrollParts::None)
            .body(json!({"scroll_id": [sid]}))
            .send()
            .await
        {
            Ok(resp) if resp.status_code().is_success() => {}
            Ok(resp) => tracing::warn!(
                target: "pg2osync::sink",
                "failed to clear scroll {sid}: http {}",
                resp.status_code()
            ),
            Err(e) => tracing::warn!(
                target: "pg2osync::sink",
                "failed to clear scroll {sid}: {}",
                format_error_chain(&e)
            ),
        }
    }

    async fn truncate_at_version(
        &self,
        index: &str,
        version: i64,
        query: &Value,
    ) -> Result<(), CoreError> {
        const PAGE: usize = 1000;
        let what = format!("truncate {index}");
        let mut scroll_id: Option<String> = None;
        let mut prev_page: Option<Vec<(String, String)>> = None;
        let mut result = Ok(());
        loop {
            if let Err(e) = check_write_guard(&self.write_guard) {
                result = Err(e);
                break;
            }
            let search_res = match &scroll_id {
                None => {
                    // a glob whose rows have not rendered a single index yet matches
                    // nothing, which is an empty table rather than a missing one
                    self.client
                        .search(opensearch::SearchParts::Index(&[index]))
                        .scroll("1m")
                        .allow_no_indices(true)
                        .expand_wildcards(&[ExpandWildcards::Open])
                        .body(json!({
                            "size": PAGE,
                            "sort": ["_doc"],
                            "_source": false,
                            "query": query
                        }))
                        .send()
                        .await
                        .map_err(http_err)
                }
                Some(sid) => self
                    .client
                    .scroll(opensearch::ScrollParts::None)
                    .body(json!({"scroll": "1m", "scroll_id": sid}))
                    .send()
                    .await
                    .map_err(http_err),
            };
            let resp = match search_res {
                Ok(r) => r,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            let (status, body) = match read_opensearch_response(resp, &what).await {
                Ok(pair) => pair,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            let raw_hits = match check_search_body(status, &what, &body) {
                Ok(h) => h,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            if let Some(sid) = body.get("_scroll_id").and_then(Value::as_str) {
                scroll_id = Some(sid.to_string());
            }
            if raw_hits.is_empty() {
                break;
            }
            if scroll_id.is_none() {
                result = Err(CoreError::Sink(format!(
                    "{what}: search response missing _scroll_id: {body}"
                )));
                break;
            }
            let mut hits = Vec::with_capacity(raw_hits.len());
            let mut hit_err = None;
            for hit in raw_hits {
                let Some(found_in) = hit["_index"].as_str() else {
                    hit_err = Some(CoreError::Sink(format!(
                        "{what}: search hit missing _index: {hit}"
                    )));
                    break;
                };
                let Some(id) = hit["_id"].as_str() else {
                    hit_err = Some(CoreError::Sink(format!(
                        "{what}: search hit missing _id: {hit}"
                    )));
                    break;
                };
                hits.push((
                    found_in.to_string(),
                    id.to_string(),
                    hit["_routing"].as_str().map(str::to_string),
                ));
            }
            if let Some(e) = hit_err {
                result = Err(e);
                break;
            }
            let page_keys: Vec<(String, String)> = hits
                .iter()
                .map(|(i, id, _)| (i.clone(), id.clone()))
                .collect();
            if prev_page.as_ref() == Some(&page_keys) {
                result = Err(CoreError::Sink(format!(
                    "{what}: scroll repeated the same page without progress"
                )));
                break;
            }
            prev_page = Some(page_keys);

            let del_res = self
                .bulk_delete_with_split(&hits, Some(version), &what)
                .await;
            if let Err(e) = del_res {
                result = Err(e);
                break;
            }
        }
        self.clear_scroll(scroll_id.as_deref()).await;
        result
    }

    async fn bulk_delete_with_split(
        &self,
        items: &[(String, String, Option<String>)],
        version: Option<i64>,
        what: &str,
    ) -> Result<(), CoreError> {
        let observer = lock(&self.auth_observer).clone();
        let mut pending: Vec<&[(String, String, Option<String>)]> = vec![items];
        while let Some(slice) = pending.pop() {
            match retry_transient_guarded(
                &self.retry,
                observer.as_ref(),
                Some(&self.write_guard),
                || {
                    let ops: Vec<BulkOperation<Value>> = slice
                        .iter()
                        .map(|(found_in, id, routing)| {
                            let mut op = BulkOperation::delete(id.clone()).index(found_in.clone());
                            if let Some(r) = routing {
                                op = op.routing(r.clone());
                            }
                            match version {
                                Some(v) => {
                                    op.version(v).version_type(VersionType::ExternalGte).into()
                                }
                                None => op.into(),
                            }
                        })
                        .collect();
                    let expected: Vec<ExpectedDelete<'_>> = slice
                        .iter()
                        .map(|(_, id, _)| ExpectedDelete {
                            id: id.as_str(),
                            versioned: version.is_some(),
                        })
                        .collect();
                    async move {
                        let (status, body) = run_guarded(&self.write_guard, async {
                            let resp = self
                                .client
                                .bulk(opensearch::BulkParts::None)
                                .body(ops)
                                .refresh(opensearch::params::Refresh::True)
                                .send()
                                .await
                                .map_err(|e| {
                                    CoreError::SinkTransient(format!(
                                        "{what}: bulk request failed: {}",
                                        format_error_chain(&e)
                                    ))
                                })?;
                            read_opensearch_response(resp, what).await
                        })
                        .await?;
                        count_bulk_deletes_or_split(status, what, &body, &expected)
                    }
                },
            )
            .await?
            {
                BulkDeleteAttempt::Done => {}
                BulkDeleteAttempt::Split(_) if slice.len() > 1 => {
                    let mid = slice.len() / 2;
                    pending.push(&slice[mid..]);
                    pending.push(&slice[..mid]);
                }
                BulkDeleteAttempt::Split(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Remove every child of one parent, at the parent's own position.
    ///
    /// Walks all matching hits with a `_doc`-sorted scroll so a page holding
    /// only newer survivors does not stop deletion of older children on later
    /// pages.
    async fn delete_children(
        &self,
        index: &str,
        field: &str,
        parent_name: &str,
        parent_id: &str,
        version: Option<i64>,
    ) -> Result<(), CoreError> {
        const PAGE: usize = 1000;
        check_write_guard(&self.write_guard)?;
        // a search only sees refreshed segments, so a child written moments
        // ago — in this very batch, even — would outlive the parent that
        // owns it
        let resp = self
            .client
            .indices()
            .refresh(opensearch::indices::IndicesRefreshParts::Index(&[index]))
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "pre-cascade refresh").await?;
        check_refresh_body(status, "pre-cascade refresh", &body)?;

        let query = json!({"bool": {
            "filter": [{"term": {format!("{field}#{parent_name}"): parent_id}}],
            "must_not": [{"term": {field: parent_name}}]
        }});
        let what = format!("find children of {index}/{parent_id}");
        let delete_what = format!("delete children of {index}/{parent_id}");
        let mut scroll_id: Option<String> = None;
        let mut prev_page: Option<Vec<(String, String)>> = None;
        let mut result = Ok(());
        loop {
            if let Err(e) = check_write_guard(&self.write_guard) {
                result = Err(e);
                break;
            }
            let search_res = match &scroll_id {
                None => self
                    .client
                    .search(opensearch::SearchParts::Index(&[index]))
                    .scroll("1m")
                    .allow_no_indices(true)
                    .expand_wildcards(&[ExpandWildcards::Open])
                    .routing(&[parent_id])
                    .body(json!({
                        "size": PAGE,
                        "sort": ["_doc"],
                        "_source": false,
                        "query": query
                    }))
                    .send()
                    .await
                    .map_err(http_err),
                Some(sid) => self
                    .client
                    .scroll(opensearch::ScrollParts::None)
                    .body(json!({"scroll": "1m", "scroll_id": sid}))
                    .send()
                    .await
                    .map_err(http_err),
            };
            let resp = match search_res {
                Ok(r) => r,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            let (status, body) = match read_opensearch_response(resp, &what).await {
                Ok(pair) => pair,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            let raw_hits = match check_search_body(status, &what, &body) {
                Ok(h) => h,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            if let Some(sid) = body.get("_scroll_id").and_then(Value::as_str) {
                scroll_id = Some(sid.to_string());
            }
            if raw_hits.is_empty() {
                break;
            }
            if scroll_id.is_none() {
                result = Err(CoreError::Sink(format!(
                    "{what}: search response missing _scroll_id: {body}"
                )));
                break;
            }
            let mut hits = Vec::with_capacity(raw_hits.len());
            let mut hit_err = None;
            for hit in raw_hits {
                let Some(found_in) = hit["_index"].as_str() else {
                    hit_err = Some(CoreError::Sink(format!(
                        "{what}: search hit missing _index: {hit}"
                    )));
                    break;
                };
                let Some(id) = hit["_id"].as_str() else {
                    hit_err = Some(CoreError::Sink(format!(
                        "{what}: search hit missing _id: {hit}"
                    )));
                    break;
                };
                hits.push((
                    found_in.to_string(),
                    id.to_string(),
                    Some(parent_id.to_string()),
                ));
            }
            if let Some(e) = hit_err {
                result = Err(e);
                break;
            }
            let page_keys: Vec<(String, String)> = hits
                .iter()
                .map(|(i, id, _)| (i.clone(), id.clone()))
                .collect();
            if prev_page.as_ref() == Some(&page_keys) {
                result = Err(CoreError::Sink(format!(
                    "{what}: scroll repeated the same page without progress"
                )));
                break;
            }
            prev_page = Some(page_keys);

            let del_res = self
                .bulk_delete_with_split(&hits, version, &delete_what)
                .await;
            if let Err(e) = del_res {
                result = Err(e);
                break;
            }
        }
        self.clear_scroll(scroll_id.as_deref()).await;
        result
    }

    async fn warn_on_degraded_settings(&self, names: &[&str]) {
        let owned: Vec<String> = names.iter().map(|n| (*n).to_string()).collect();
        let Ok(warnings) = self.check_index_settings(&owned).await else {
            return;
        };
        for warning in warnings {
            tracing::warn!(target: "pg2osync::sink", "{warning}");
        }
    }

    /// Create `name` with `mapping` unless it exists; whether this call made it.
    ///
    /// Losing a race to create it — two writers, or an operator — is the same
    /// end state as finding it, so `resource_already_exists_exception` is not
    /// an error here.
    async fn create_index_if_absent(
        &self,
        name: &str,
        mapping: Option<&Value>,
        alias: Option<&str>,
    ) -> Result<bool, CoreError> {
        let exists = self
            .client
            .indices()
            .exists(opensearch::indices::IndicesExistsParts::Index(&[name]))
            .send()
            .await
            .map_err(http_err)?;
        match exists.status_code().as_u16() {
            200..=299 => return Ok(false),
            404 => {}
            status => {
                return Err(status_error(
                    status,
                    &format!("check index {name}"),
                    &Value::Null,
                ));
            }
        }
        // an empty body leaves the index to whatever the target infers, or to
        // whatever index template the operator already manages
        let body = create_body_for(mapping, alias).unwrap_or_else(|| json!({}));
        run_guarded(&self.write_guard, async {
            let resp = self
                .client
                .indices()
                .create(opensearch::indices::IndicesCreateParts::Index(name))
                .body(body)
                .send()
                .await
                .map_err(http_err)?;
            let status = resp.status_code().as_u16();
            if (200..300).contains(&status) {
                return Ok(true);
            }
            let body: Value = resp.json().await.unwrap_or(Value::Null);
            if already_exists(&body) {
                return Ok(false);
            }
            Err(status_error(status, &format!("create index {name}"), &body))
        })
        .await
    }

    /// Create any index this batch writes to that does not exist yet and that a
    /// recorded template claims.
    ///
    /// Here rather than in `ensure_ready`, because the set of indices is not
    /// known until the rows are: pre-creating every index a template *could*
    /// render means enumerating a column's values, which nothing can do.
    ///
    /// A versioned delete counts as much as an upsert: the target creates a
    /// missing index for one either way, and only creating it here gives it
    /// its mapping and alias. An unversioned delete leaves a missing index
    /// missing, and the bulk triage tolerates the miss.
    async fn ensure_batch_indexes(&self, batch: &[LsnOp]) -> Result<(), CoreError> {
        // neither guard is held across an await: the mutexes are std, and
        // the creates below are the slow part
        let claimed = indices_written(batch, &lock(&self.templates));
        for (name, mapping, alias) in claimed {
            // a name already seen was already told apart from an alias; it is
            // still looked up, because it may have been dropped since
            let known = lock(&self.known_indexes).contains(&name);
            if self
                .create_index_if_absent(&name, mapping.as_ref(), alias.as_deref())
                .await?
            {
                tracing::info!(target: "pg2osync::sink",
                    "created index {name} for a row that chose it");
            } else if !known && self.is_alias(&name).await? {
                // the existence check answers for an alias as for an index, so
                // without this the row would be filed through the alias into
                // whichever index it points at, another tenant's included
                return Err(alias_not_index(&name));
            }
            lock(&self.known_indexes).insert(name);
        }
        Ok(())
    }

    async fn get_mapping_json(&self, index: &str) -> Result<Option<Value>, CoreError> {
        let resp = self
            .client
            .indices()
            .get_mapping(opensearch::indices::IndicesGetMappingParts::Index(&[index]))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok(None);
        }
        let (status, body) =
            read_opensearch_response(resp, &format!("read index _meta {index}")).await?;
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(status_error(
                status,
                &format!("read index _meta {index}"),
                &body,
            ));
        }
        Ok(Some(body))
    }

    pub async fn ensure_meta_index(&self) -> Result<(), CoreError> {
        let exists = self
            .client
            .indices()
            .exists(opensearch::indices::IndicesExistsParts::Index(&[
                META_INDEX,
            ]))
            .send()
            .await
            .map_err(http_err)?;
        match exists.status_code().as_u16() {
            200..=299 => return Ok(()),
            404 => {}
            status => return Err(status_error(status, "check meta index", &Value::Null)),
        }
        let resp = self
            .client
            .indices()
            .create(opensearch::indices::IndicesCreateParts::Index(META_INDEX))
            .body(json!({
                "settings": {"index": {"hidden": true, "number_of_shards": 1}}
            }))
            .send()
            .await
            .map_err(http_err)?;
        check_created(resp, "create meta index").await
    }

    async fn ensure_rejects_index(&self) -> Result<(), CoreError> {
        let exists = self
            .client
            .indices()
            .exists(opensearch::indices::IndicesExistsParts::Index(&[
                REJECTS_INDEX,
            ]))
            .send()
            .await
            .map_err(http_transport_err)?;
        match exists.status_code().as_u16() {
            200..=299 => return Ok(()),
            404 => {}
            status => return Err(status_error(status, "check rejects index", &Value::Null)),
        }
        let resp = self
            .client
            .indices()
            .create(opensearch::indices::IndicesCreateParts::Index(
                REJECTS_INDEX,
            ))
            .body(json!({
                "settings": {"index": {"hidden": true, "number_of_shards": 1}},
                // The refused document is stored but never searched by its own
                // fields, and indexing it is what would refuse it a second time
                // — the mapping that rejected it applies here too.
                "mappings": {"properties": {"document": {"type": "object", "enabled": false}}}
            }))
            .send()
            .await
            .map_err(http_transport_err)?;
        check_created(resp, "create rejects index").await
    }

    /// One bulk request. Returns how far it got and, for each document the
    /// target refused permanently, its position in `batch` and why.
    ///
    /// The position rather than the id: there is exactly one bulk action per
    /// operation, in order, so the position identifies the operation even when a
    /// batch holds two writes for the same document.
    async fn bulk_once(&self, batch: &[LsnOp], repairs: bool) -> Result<BulkAttempt, CoreError> {
        let mut ceiling = self
            .source_lsn_ceiling
            .load(std::sync::atomic::Ordering::Relaxed);
        // repairs carry versions of documents, which say nothing about the source
        if ceiling > 0 && !repairs {
            let max_batch_ver = batch
                .iter()
                .filter_map(|op| match &op.op {
                    DocumentOp::Upsert { version, .. } | DocumentOp::Delete { version, .. } => {
                        *version
                    }
                    DocumentOp::DeleteChildren { version, .. } => *version,
                })
                .max();
            if let Some(v) = max_batch_ver
                && v > ceiling
            {
                ceiling = self
                    .source_lsn_ceiling
                    .fetch_max(v, std::sync::atomic::Ordering::Relaxed)
                    .max(v);
            }
        }
        let ops = batch
            .iter()
            .map(|op| bulk_action(&op.op))
            .collect::<Result<Vec<_>, _>>()?;

        let (status, body) = run_guarded(&self.write_guard, self.send_bulk(ops)).await?;
        // a ceiling of zero checks nothing
        let ceiling = if repairs {
            0
        } else {
            self.source_lsn_ceiling
                .load(std::sync::atomic::Ordering::Relaxed)
                .max(ceiling)
        };
        let halt_on_rejection = self
            .halt_on_rejection
            .load(std::sync::atomic::Ordering::Relaxed);
        parse_bulk_response(status, &body, batch, ceiling, halt_on_rejection)
    }

    async fn send_bulk(&self, ops: Vec<BulkOperation<Value>>) -> Result<(u16, Value), CoreError> {
        let failed = |why: String| CoreError::SinkTransient(format!("bulk request failed: {why}"));
        if let Some(wire) = &self.bulk_wire {
            let mut lines = bytes::BytesMut::new();
            for op in &ops {
                op.write(&mut lines)
                    .map_err(|e| CoreError::Sink(format!("cannot encode a bulk action: {e}")))?;
            }
            return wire.bulk(&lines).await.map_err(failed);
        }
        // On the request rather than on each action because the generated
        // client offers it there and its `BulkOperation` has no field for it.
        // The two are the same rule: the target applies the flag to every
        // action of the request either way.
        let mut request = self.client.bulk(BulkParts::None);
        if self.require_alias {
            request = request.require_alias(true);
        }
        let resp = request
            .body(ops)
            .send()
            .await
            .map_err(|e| failed(format_error_chain(&e)))?;
        read_opensearch_response(resp, "bulk").await
    }

    async fn bulk_with_retry(
        &self,
        batch: &[LsnOp],
        retry: &RetryPolicy,
        repairs: bool,
    ) -> Result<(Option<Position>, Vec<(usize, String)>), CoreError> {
        let observer = lock(&self.auth_observer).clone();
        let halt_on_rejection = self
            .halt_on_rejection
            .load(std::sync::atomic::Ordering::Relaxed);
        let mut permanent = Vec::new();
        // Push the right half first so the left half always executes before it.
        let mut pending: Vec<(usize, &[LsnOp])> = vec![(0, batch)];
        while let Some((offset, slice)) = pending.pop() {
            match retry_transient_guarded(retry, observer.as_ref(), Some(&self.write_guard), || {
                self.bulk_once(slice, repairs)
            })
            .await?
            {
                BulkAttempt::Ok {
                    permanent: part,
                    concrete_indices,
                    incomplete,
                } => {
                    // Return the rejection before claiming indices or sending
                    // another slice so a fenced lease or later 429 cannot hide it.
                    let halt_now = incomplete || (halt_on_rejection && !part.is_empty());
                    if !concrete_indices.is_empty() && !halt_now {
                        let claimer = lock(&self.index_claimer).clone();
                        if let Some(claimer) = claimer {
                            claimer(concrete_indices).await?;
                        }
                    }
                    permanent.extend(part.into_iter().map(|(i, why)| (offset + i, why)));
                    if halt_now {
                        return Ok((None, permanent));
                    }
                }
                BulkAttempt::Split { .. } if slice.len() > 1 => {
                    let mid = split_point(slice);
                    pending.push((offset + mid, &slice[mid..]));
                    pending.push((offset, &slice[..mid]));
                }
                BulkAttempt::Split { reason } => {
                    permanent.push((offset, reason));
                    if halt_on_rejection {
                        return Ok((None, permanent));
                    }
                }
            }
        }
        let max_position = pg2osync_core::sink::max_position(batch);
        Ok((max_position, permanent))
    }
}

/// One operation as its bulk action.
///
/// Upserts are `index` actions: last write wins by `_id`, which is what makes
/// a replay idempotent. Every action carries its own `_index` header, so the
/// request needs no URL-level index. A cascade is not a bulk action at all —
/// `write` segments the batch around it, so one reaching here is a bug in the
/// caller and is reported as such rather than silently skipped.
fn bulk_action(op: &DocumentOp) -> Result<BulkOperation<Value>, CoreError> {
    match op {
        DocumentOp::Upsert {
            index,
            id,
            routing,
            doc,
            version,
            pipeline,
            alias: _,
        } => {
            let mut action = BulkOperation::index(doc.clone())
                .id(id.clone())
                .index(index.clone());
            if let Some(routing) = routing {
                action = action.routing(routing.clone());
            }
            if let Some(pipeline) = pipeline {
                action = action.pipeline(pipeline.clone());
            }
            // external_gte, not external: a replay after a crash writes the
            // same position again, and `external` rejects an equal version
            // while `external_gte` accepts it
            Ok(match external_version(*version)? {
                Some(v) => action
                    .version(v)
                    .version_type(VersionType::ExternalGte)
                    .into(),
                None => action.into(),
            })
        }
        DocumentOp::Delete {
            index,
            id,
            routing,
            version,
            alias: _,
        } => {
            let mut action = BulkOperation::delete(id.clone()).index(index.clone());
            if let Some(routing) = routing {
                action = action.routing(routing.clone());
            }
            Ok(match external_version(*version)? {
                Some(v) => action
                    .version(v)
                    .version_type(VersionType::ExternalGte)
                    .into(),
                None => action.into(),
            })
        }
        DocumentOp::DeleteChildren {
            index, parent_id, ..
        } => Err(CoreError::Sink(format!(
            "the cascade for {index}/{parent_id} reached a bulk request; \
             write must run it between bulk requests"
        ))),
    }
}

fn is_retryable(e: &CoreError) -> bool {
    matches!(e, CoreError::SinkTransient(_) | CoreError::SinkAuth(_))
}

/// A request that got no answer: the target is away, or restarting, and a later
/// attempt can do what this one could not.
fn http_err(e: opensearch::Error) -> CoreError {
    unanswered(format!("http request failed: {}", format_error_chain(&e)))
}

/// A certificate that does not verify is the exception: no waiting repairs it.
#[doc(hidden)]
pub fn unanswered(why: String) -> CoreError {
    let lower = why.to_ascii_lowercase();
    if lower.contains("certificate") || lower.contains("unknownissuer") {
        CoreError::Sink(why)
    } else {
        CoreError::SinkTransient(why)
    }
}

fn http_transport_err(e: opensearch::Error) -> CoreError {
    CoreError::SinkTransient(format!("http request failed: {e}"))
}

/// A create that lost a race is a create that succeeded.
///
/// The hidden indices are the target's, not one pipeline's, so every source in
/// a process ensures the same two at startup and one of them is always second.
/// The target saying it is already there is the outcome the caller asked for.
async fn check_created(resp: Response, what: &str) -> Result<(), CoreError> {
    let status = resp.status_code().as_u16();
    if (200..300).contains(&status) {
        return Ok(());
    }
    let body: Value = resp.json().await.unwrap_or(Value::Null);
    if already_exists(&body) {
        return Ok(());
    }
    Err(status_error(status, what, &body))
}

/// Whether a refused create says the index is already there.
pub(crate) fn already_exists(body: &Value) -> bool {
    body["error"]["type"] == "resource_already_exists_exception"
}

/// The refusal for a row whose templated index renders the name of an alias.
///
/// Permanent: the alias will still be there on a retry, and the row has no
/// index of its own to land in until one of the two names changes.
pub(crate) fn alias_not_index(name: &str) -> CoreError {
    CoreError::Sink(format!(
        "a row chose the index {name}, but {name} is an alias; writing through it \
         would file the row in the index behind it. The index template and an alias \
         render the same name here: rename one of the two"
    ))
}

async fn check_json_status(resp: Response, what: &str) -> Result<Value, CoreError> {
    let (status, body) = read_opensearch_response(resp, what).await?;
    if !(200..300).contains(&status) {
        return Err(status_error(status, what, &body));
    }
    Ok(body)
}

async fn check_status(resp: Response, what: &str) -> Result<(), CoreError> {
    let status = resp.status_code().as_u16();
    if !(200..300).contains(&status) {
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        return Err(status_error(status, what, &body));
    }
    Ok(())
}

/// A guard on one of the sink's registries. A poisoned lock is still usable:
/// nothing panics between taking a guard and finishing one insert, so the
/// registry behind it is never half-written.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The mapping the first recorded glob that claims `name` was configured
/// with, or `None` when no template claims it. Config refuses two templates
/// that overlap, so "first" is the only one.
pub(crate) fn claiming_template<'a>(
    templates: &'a [(String, Option<Value>)],
    name: &str,
) -> Option<&'a Option<Value>> {
    templates
        .iter()
        .find(|(pattern, _)| index_matches_pattern(pattern, name))
        .map(|(_, mapping)| mapping)
}

/// The indices a batch writes to that a recorded template claims: each
/// once, with the mapping its template carries and the alias its first write
/// names. Only an unversioned delete is left out, because only that one the
/// target refuses to create an index for.
///
/// Every batch, not only the first to name an index: an index dropped while
/// the pipeline runs is missing again, and the next write would otherwise
/// have the target auto-create it bare.
pub(crate) fn indices_written(
    batch: &[LsnOp],
    templates: &[(String, Option<Value>)],
) -> Vec<(String, Option<Value>, Option<String>)> {
    let mut wanted: Vec<(String, Option<Value>, Option<String>)> = Vec::new();
    for op in batch {
        let (index, alias) = match &op.op {
            DocumentOp::Upsert { index, alias, .. } => (index, alias),
            // a versioned delete is the one the target lets create a
            // missing index, and it creates it with no mapping and no alias;
            // a later upsert would find it there and leave it that way
            DocumentOp::Delete {
                index,
                alias,
                version,
                ..
            } if version.is_some_and(|v| v > 0) => (index, alias),
            _ => continue,
        };
        if wanted.iter().any(|(name, _, _)| name == index) {
            continue;
        }
        if let Some(mapping) = claiming_template(templates, index) {
            wanted.push((index.clone(), mapping.clone(), alias.clone()));
        }
    }
    wanted
}

/// What an index is created with: the configured mapping and, for one a row
/// chose, its alias, so the two appear in a single step. `None` when there
/// is neither, which leaves the index to the target's inference or to an
/// index template the operator manages.
pub(crate) fn create_body_for(mapping: Option<&Value>, alias: Option<&str>) -> Option<Value> {
    let mut body = mapping.map(crate::mapping::create_body);
    if let Some(alias) = alias {
        body.get_or_insert_with(|| json!({}))["aliases"] = json!({ alias: {} });
    }
    body
}

/// Parse an OpenSearch/Elasticsearch duration string such as `"60s"`, `"1m"`,
/// `"500ms"`, `"2h"`, `"1d"`, or `"0"`.
pub fn parse_es_duration(raw: &str) -> Option<std::time::Duration> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (digits, unit) = if let Some(d) = s.strip_suffix("ms") {
        (d, "ms")
    } else if let Some(d) = s.strip_suffix("s") {
        (d, "s")
    } else if let Some(d) = s.strip_suffix("m") {
        (d, "m")
    } else if let Some(d) = s.strip_suffix("h") {
        (d, "h")
    } else if let Some(d) = s.strip_suffix("d") {
        (d, "d")
    } else if s == "0" {
        ("0", "s")
    } else {
        return None;
    };
    let n: u64 = digits.trim().parse().ok()?;
    match unit {
        "ms" => Some(std::time::Duration::from_millis(n)),
        "s" => Some(std::time::Duration::from_secs(n)),
        "m" => n.checked_mul(60).map(std::time::Duration::from_secs),
        "h" => n.checked_mul(3_600).map(std::time::Duration::from_secs),
        "d" => n.checked_mul(86_400).map(std::time::Duration::from_secs),
        _ => None,
    }
}

/// Minimum `index.gc_deletes` across every index returned by
/// `GET /{index}/_settings?include_defaults=true`. Returns `None` if no index
/// is present or any returned index omits or has an unparseable `gc_deletes`
/// so callers conservatively take the lease instead of assuming 60s.
pub fn parse_gc_deletes(body: &Value) -> Option<std::time::Duration> {
    let obj = body.as_object()?;
    if obj.is_empty() {
        return None;
    }
    let mut min: Option<std::time::Duration> = None;
    for entry in obj.values() {
        let raw = entry["settings"]["index"]["gc_deletes"]
            .as_str()
            .or_else(|| entry["defaults"]["index"]["gc_deletes"].as_str())?;
        let d = parse_es_duration(raw)?;
        min = Some(match min {
            Some(cur) => cur.min(d),
            None => d,
        });
    }
    min
}

/// The indices a get-alias answer says hold the alias. A 404's error body is
/// never passed here: its keys are not index names, and reading them would
/// ask the target to remove the alias from an index called "error".
pub(crate) fn alias_holders(answer: &Value) -> Vec<String> {
    answer
        .as_object()
        .map(|indices| indices.keys().cloned().collect())
        .unwrap_or_default()
}

/// The `(alias, index)` pairs a get-alias answer for `pattern` holds whose
/// alias the pattern itself claims, sorted. The target matches the wildcard
/// itself; the names are checked again so a caller only ever sees aliases
/// the template could have rendered.
pub(crate) fn held_aliases(pattern: &str, answer: &Value) -> Vec<(String, String)> {
    let mut held: Vec<(String, String)> = answer
        .as_object()
        .into_iter()
        .flatten()
        .flat_map(|(index, entry)| {
            entry["aliases"]
                .as_object()
                .into_iter()
                .flatten()
                .map(move |(alias, _)| (alias.clone(), index.clone()))
        })
        .filter(|(alias, _)| index_matches_pattern(pattern, alias))
        .collect();
    held.sort();
    held
}

/// The `_aliases` actions that leave each alias on exactly the indices it is
/// paired with: removed from every holder it is not paired with, added to
/// each one it is, aliases in the order they were first named.
pub(crate) fn alias_actions(
    pairs: &[(String, String)],
    holders: &std::collections::HashMap<String, Vec<String>>,
) -> Vec<Value> {
    let mut aliases: Vec<&str> = Vec::new();
    for (alias, _) in pairs {
        if !aliases.contains(&alias.as_str()) {
            aliases.push(alias);
        }
    }
    let mut actions = Vec::new();
    for alias in aliases {
        let mut targets: Vec<&str> = Vec::new();
        for (_, index) in pairs.iter().filter(|(a, _)| a == alias) {
            if !targets.contains(&index.as_str()) {
                targets.push(index);
            }
        }
        for held in holders.get(alias).into_iter().flatten() {
            if !targets.contains(&held.as_str()) {
                actions.push(json!({"remove": {"index": held, "alias": alias}}));
            }
        }
        for index in targets {
            actions.push(json!({"add": {"index": index, "alias": alias}}));
        }
    }
    actions
}

/// The index names a get-settings answer for `pattern` holds that the
/// pattern itself claims, sorted. The answer is keyed by concrete index, and
/// a wildcard that also matched an alias's name brings in that alias's
/// indices, whatever they are called — so the names are checked again here,
/// by the same rule a TRUNCATE uses.
pub(crate) fn claimed_indices(pattern: &str, settings: &Value) -> Vec<String> {
    let mut names: Vec<String> = settings
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, _)| name)
        .filter(|name| index_matches_pattern(pattern, name))
        .cloned()
        .collect();
    names.sort();
    names
}

/// Whether a bulk item is a delete that found nothing to delete: the document
/// was already gone, or the index a row's template chose was never created —
/// creation is on demand, and an unversioned delete never asks for it. Read off the `delete`
/// action only, so an upsert into a missing index stays the rejection it is.
pub(crate) fn is_absent(item: &Value) -> bool {
    let entry = &item["delete"];
    entry["result"] == "not_found" || entry["error"]["type"] == "index_not_found_exception"
}

/// The refusal `require_alias` produced, if that is what this bulk item is.
///
/// Both targets report it as an `index_not_found_exception` naming the flag,
/// which reads as "the index vanished" to anyone who did not set the option —
/// so it is translated into the one sentence that says what to do about it.
///
/// Permanent rather than transient wherever it is used: nothing about a name
/// that is an index and not an alias changes on a retry, and the whole point of
/// the option is that the pipeline stops instead of writing past the alias.
pub(crate) fn require_alias_refusal(entry: &Value) -> Option<String> {
    if entry["error"]["type"] != "index_not_found_exception" {
        return None;
    }
    let reason = entry["error"]["reason"].as_str()?;
    if !reason.contains("[require_alias]") {
        return None;
    }
    let index = entry["error"]["index"]
        .as_str()
        .or(entry["_index"].as_str())
        .unwrap_or("the target index");
    Some(format!(
        "{index} is not an alias; with require_alias every write must go through one"
    ))
}

fn chrono_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Where one refused document is filed.
///
/// Keyed by document rather than by attempt: if the source changes a broken row
/// and the target refuses it again, the newer refusal replaces the older one, so
/// a replay submits the current value and the count means "how many documents
/// are broken" rather than "how many times we tried".
fn reject_key_parts(
    index: &str,
    doc_id: &str,
    routing: Option<&str>,
    action: Option<&str>,
) -> String {
    use sha1::{Digest, Sha1};

    let prefix: String = format!("{index}-{doc_id}")
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(48)
        .collect();
    let mut hasher = Sha1::new();
    for part in [index, doc_id, routing.unwrap_or(""), action.unwrap_or("")] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let hex: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{prefix}-{hex}")
}

/// Collision-free key for one refused document, keeping a readable prefix so
/// operators can recognize entries while hashing exact `(index, doc_id, routing, action)`.
pub fn reject_doc_id(index: &str, doc_id: &str) -> String {
    reject_key_parts(index, doc_id, None, None)
}

/// Collision-free key for a `Rejection`, including its routing and operation
/// kind so two refusals that sanitize to the same characters never overwrite
/// each other, while a newer refusal of the same document replaces the older.
pub fn reject_key_for(r: &Rejection) -> String {
    let (routing, action) = match &r.op {
        DocumentOp::Upsert { routing, .. } => (routing.as_deref(), "upsert"),
        DocumentOp::Delete { routing, .. } => (routing.as_deref(), "delete"),
        DocumentOp::DeleteChildren { .. } => (None, "delete_children"),
    };
    reject_key_parts(&r.index, &r.doc_id, routing, Some(action))
}

/// Serialize a rejection into its stored document form.
///
/// A cascade never becomes a rejection — its failure surfaces as an error from
/// `write`, since there is no single document to set aside — but the arm is
/// here so the stored form can say what every variant is, rather than the
/// type promising a round trip it cannot deliver.
pub fn reject_doc(r: &Rejection) -> Value {
    let (action, document, version) = match &r.op {
        DocumentOp::Upsert { doc, version, .. } => ("upsert", doc.clone(), *version),
        DocumentOp::Delete { version, .. } => ("delete", Value::Null, *version),
        DocumentOp::DeleteChildren { version, .. } => ("delete_children", Value::Null, *version),
    };
    let mut doc = json!({
        "index": r.index,
        "doc_id": r.doc_id,
        "reason": r.reason,
        // not under 1.x's `position`: a search engine holding a 1.x store
        // mapped that field as a long and would refuse the hex
        "ordering": r.position.as_ref().map(Position::to_hex),
        "action": action,
        "document": document,
        "version": version,
        "source_table": r.source_table,
        "at_epoch": chrono_now(),
    });
    match &r.op {
        DocumentOp::Upsert {
            routing,
            pipeline,
            alias,
            ..
        } => {
            // a replay has to land on the shard the original write named,
            // and go through the pipeline the section named; it can also be
            // the write that first creates a per-row index, which then needs
            // its alias as much as the original would have
            doc["routing"] = json!(routing);
            doc["pipeline"] = json!(pipeline);
            doc["alias"] = json!(alias);
        }
        DocumentOp::Delete { routing, alias, .. } => {
            doc["routing"] = json!(routing);
            doc["alias"] = json!(alias);
        }
        DocumentOp::DeleteChildren {
            field,
            parent_name,
            parent_id,
            ..
        } => {
            doc["field"] = json!(field);
            doc["parent_name"] = json!(parent_name);
            doc["parent_id"] = json!(parent_id);
        }
    }
    doc
}

/// Read a stored rejection back, or `None` if the document is not one.
pub fn reject_from_doc(id: &str, src: &Value) -> Option<StoredReject> {
    let index = src["index"].as_str()?.to_string();
    // 1.x stored a number under `position`, which no longer maps to bytes
    // without a per-source rule; the record carries its own version, so it
    // stays listable and replayable with the position simply unknown
    let position = match &src["ordering"] {
        Value::Null => None,
        Value::String(hex) => Some(Position::from_hex(hex).ok()?),
        _ => return None,
    };
    let doc_id = src["doc_id"].as_str()?.to_string();
    let version = src["version"].as_u64();
    let routing = src["routing"].as_str().map(str::to_string);
    let op = match src["action"].as_str()? {
        "upsert" => DocumentOp::Upsert {
            index: index.clone(),
            id: doc_id.clone(),
            routing,
            doc: src["document"].clone(),
            version,
            pipeline: src["pipeline"].as_str().map(str::to_string),
            alias: src["alias"].as_str().map(str::to_string),
        },
        "delete" => DocumentOp::Delete {
            index: index.clone(),
            id: doc_id.clone(),
            routing,
            version,
            alias: src["alias"].as_str().map(str::to_string),
        },
        "delete_children" => DocumentOp::DeleteChildren {
            index: index.clone(),
            field: src["field"].as_str()?.to_string(),
            parent_name: src["parent_name"].as_str()?.to_string(),
            parent_id: src["parent_id"].as_str()?.to_string(),
            version,
        },
        _ => return None,
    };
    Some(StoredReject {
        id: id.to_string(),
        rejection: Rejection {
            index,
            doc_id,
            reason: src["reason"].as_str().unwrap_or_default().to_string(),
            position,
            source_table: src["source_table"].as_str().map(str::to_string),
            op,
        },
        at_epoch: src["at_epoch"].as_u64().unwrap_or_default(),
    })
}

/// Pair each refused bulk item with the operation that produced it.
///
/// Shared by both Elasticsearch-family sinks: the rule that a response item with
/// no operation behind it is an error rather than a guess is the same for both,
/// and guessing which document was refused is how one gets lost.
pub fn rejections(
    batch: &[LsnOp],
    permanent: Vec<(usize, String)>,
) -> Result<Vec<Rejection>, CoreError> {
    let mut out = Vec::with_capacity(permanent.len());
    for (nth, reason) in permanent {
        let op = batch.get(nth).ok_or_else(|| {
            CoreError::Sink(format!(
                "bulk response has {} items for a batch of {}",
                nth + 1,
                batch.len()
            ))
        })?;
        let (index, doc_id) = match &op.op {
            DocumentOp::Upsert { index, id, .. } | DocumentOp::Delete { index, id, .. } => {
                (index.clone(), id.clone())
            }
            // the parent is the one document a cascade can be filed under
            DocumentOp::DeleteChildren {
                index, parent_id, ..
            } => (index.clone(), parent_id.clone()),
        };
        out.push(Rejection {
            index,
            doc_id,
            reason,
            position: op.position.clone(),
            source_table: None,
            op: op.op.clone(),
        });
    }
    Ok(out)
}

/// The `_mget` request for a set of `(id, routing)` pairs.
///
/// The plain `ids` form whenever nothing is routed — the overwhelming case,
/// and keeping the wire shape identical for existing deployments is worth the
/// branch. Both forms answer in request order, which the caller relies on.
fn mget_body(ids: &[(String, Option<String>)]) -> Value {
    if ids.iter().all(|(_, routing)| routing.is_none()) {
        let ids: Vec<&str> = ids.iter().map(|(id, _)| id.as_str()).collect();
        return json!({"ids": ids});
    }
    let docs: Vec<Value> = ids
        .iter()
        .map(|(id, routing)| match routing {
            Some(routing) => json!({"_id": id, "routing": routing}),
            None => json!({"_id": id}),
        })
        .collect();
    json!({"docs": docs})
}

/// Convert a document version into OpenSearch/Elasticsearch's signed `i64`.
///
/// Overflow past `i64::MAX` is always a hard error, never an unversioned write.
pub(crate) fn external_version(position: Option<u64>) -> Result<Option<i64>, CoreError> {
    match position {
        None | Some(0) => Ok(None),
        Some(p) => i64::try_from(p).map(Some).map_err(|_| {
            CoreError::Sink(format!(
                "document version {p} exceeds i64::MAX ({}); refusing unversioned write",
                i64::MAX
            ))
        }),
    }
}

/// Compare a configured mapping against a live index and act on the answer.
///
/// A field mapped to a different type means every document carrying it will be
/// rejected, and a rejection halts the pipeline — so it is worth finding at
/// startup rather than mid-batch. A field the index simply lacks is not fatal:
/// the target will map it dynamically from the first value that arrives, which
/// may be exactly what was wanted and may not.
fn report_mapping(index: &str, configured: &Value, live: &Value) -> Result<(), CoreError> {
    let report = crate::mapping::compare(configured, live);
    if !report.missing.is_empty() {
        tracing::warn!(target: "pg2osync::sink",
            "index {index} already exists and does not declare {}; \
             those fields will be mapped from whatever arrives first",
            report.missing.join(", "));
    }
    if !report.conflicting.is_empty() {
        return Err(CoreError::Sink(format!(
            "index {index} disagrees with the configured mapping: {}. \
             A mapping is not changed in place; reindex into a new index name",
            report.conflicting.join("; ")
        )));
    }
    Ok(())
}

impl OpenSearchSink {
    /// The one write path. `repairs` leaves the source ceiling out, for writes
    /// that expect to lose to a newer version.
    async fn write_batch(&self, batch: Vec<LsnOp>, repairs: bool) -> Result<SinkAck, CoreError> {
        if batch.is_empty() {
            return Err(CoreError::Sink(
                "engine must never send empty batches".into(),
            ));
        }
        self.ensure_batch_indexes(&batch).await?;
        let claimer = lock(&self.index_claimer).clone();
        // A cascade is not a bulk action, and it has to run after the parent's
        // own delete and before anything that follows it, so the batch is
        // written in the runs between cascades, in order. Claim right before
        // each run/cascade so a halting rejection never claims later indices.
        let halt_on_rejection = self
            .halt_on_rejection
            .load(std::sync::atomic::Ordering::Relaxed);
        let mut permanent = Vec::new();
        let mut start = 0;
        for (nth, op) in batch.iter().enumerate() {
            let DocumentOp::DeleteChildren {
                index,
                field,
                parent_name,
                parent_id,
                version,
            } = &op.op
            else {
                continue;
            };
            if nth > start {
                if let Some(claimer) = &claimer {
                    claimer(collect_batch_indices(&batch[start..nth])).await?;
                }
                let (_, perm) = self
                    .bulk_with_retry(&batch[start..nth], &self.retry, repairs)
                    .await?;
                // a rejection is paired with its operation by position, so a
                // run's positions have to be put back where the batch has them
                permanent.extend(perm.into_iter().map(|(i, why)| (start + i, why)));
                if halt_on_rejection && !permanent.is_empty() {
                    return Ok(SinkAck {
                        max_position: None,
                        rejected: rejections(&batch, permanent)?,
                    });
                }
            }
            if let Some(claimer) = &claimer {
                claimer(vec![index.clone()]).await?;
            }
            self.delete_children(
                index,
                field,
                parent_name,
                parent_id,
                external_version(*version)?,
            )
            .await?;
            start = nth + 1;
        }
        if start < batch.len() {
            if let Some(claimer) = &claimer {
                claimer(collect_batch_indices(&batch[start..])).await?;
            }
            let (_, perm) = self
                .bulk_with_retry(&batch[start..], &self.retry, repairs)
                .await?;
            permanent.extend(perm.into_iter().map(|(i, why)| (start + i, why)));
        }
        // the batch is non-empty, checked above
        let max_position = if halt_on_rejection && !permanent.is_empty() {
            None
        } else {
            pg2osync_core::sink::max_position(&batch)
        };
        let rejected = rejections(&batch, permanent)?;
        Ok(SinkAck {
            max_position,
            rejected,
        })
    }
}

#[async_trait]
impl Sink for OpenSearchSink {
    fn set_retry_policy(
        &self,
        max_attempts: u32,
        base_backoff_ms: u64,
        max_elapsed_ms: Option<u64>,
    ) {
        self.retry
            .set(max_attempts, base_backoff_ms, max_elapsed_ms);
    }

    fn set_auth_error_observer(&self, observer: AuthObserver) {
        *lock(&self.auth_observer) = Some(observer);
    }

    fn set_halt_on_rejection(&self, halt: bool) {
        self.halt_on_rejection
            .store(halt, std::sync::atomic::Ordering::Relaxed);
    }

    fn set_write_guard(&self, guard: WriteGuard) {
        *lock(&self.write_guard) = Some(guard);
    }

    fn set_index_claimer(&self, claimer: pg2osync_core::sink::IndexClaimer) {
        *lock(&self.index_claimer) = Some(claimer);
    }

    async fn ensure_ready(&self, tables: &[IndexSpec]) -> Result<(), CoreError> {
        self.ensure_meta_index().await?;
        let mut fixed: Vec<&str> = Vec::new();
        for spec in tables {
            if spec.pattern {
                // nothing exists to create or compare yet: the names come from
                // rows, and the first batch that writes one creates it
                lock(&self.templates).push((spec.name.clone(), spec.mapping.clone()));
                continue;
            }
            fixed.push(&spec.name);
            let created = self
                .create_index_if_absent(&spec.name, spec.mapping.as_ref(), None)
                .await?;
            lock(&self.known_indexes).insert(spec.name.clone());
            if created {
                continue;
            }
            if let Some(mapping) = &spec.mapping {
                let resp = self
                    .client
                    .indices()
                    .get_mapping(opensearch::indices::IndicesGetMappingParts::Index(&[
                        &spec.name
                    ]))
                    .send()
                    .await
                    .map_err(http_err)?;
                let (status, body) =
                    read_opensearch_response(resp, &format!("get mapping for {}", spec.name))
                        .await?;
                if !(200..300).contains(&status) {
                    return Err(status_error(
                        status,
                        &format!("get mapping for {}", spec.name),
                        &body,
                    ));
                }
                let live = resolve_live_mapping(&spec.name, &body)?;
                report_mapping(&spec.name, mapping, live)?;
            }
        }
        // fixed names only: settings for a glob come back one body per index,
        // and there is no index behind a glob yet anyway
        self.warn_on_degraded_settings(&fixed).await;
        Ok(())
    }

    async fn get_documents(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let body = mget_body(ids);
        let resp = self
            .client
            .mget(opensearch::MgetParts::Index(index))
            .body(body)
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "mget").await?;
        check_mget_docs(status, "mget", &body, ids.len())
    }

    async fn get_stored(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<StoredDocument>>, CoreError> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let resp = self
            .client
            .mget(opensearch::MgetParts::Index(index))
            .body(mget_body(ids))
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "mget").await?;
        check_mget_stored(status, "mget", &body, ids.len())
    }

    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        self.write_batch(batch, false).await
    }

    async fn write_repairs(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        self.write_batch(batch, true).await
    }

    async fn truncate_index(
        &self,
        index: &str,
        version: Option<u64>,
        only: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        let query = match only {
            Some((field, value)) => json!({"term": {field: value}}),
            None => json!({"match_all": {}}),
        };
        let claimer = lock(&self.index_claimer).clone();
        if let Some(claimer) = claimer {
            claimer(vec![index.to_string()]).await?;
        }
        // delete_by_query only removes documents a search can see, so writes
        // still sitting in the translog would survive the TRUNCATE and
        // resurrect rows the source has already dropped. `index` may be a
        // templated table's glob; refresh expands one itself.
        let resp = self
            .client
            .indices()
            .refresh(opensearch::indices::IndicesRefreshParts::Index(&[index]))
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "pre-truncate refresh").await?;
        check_refresh_body(status, "pre-truncate refresh", &body)?;

        // Where documents carry versions, the truncate must carry one too.
        // delete_by_query cannot: it is internally versioned, so it leaves a
        // tombstone one above whatever the document held, and a replay of that
        // same write after a crash is then rejected forever — the row is lost.
        // A versioned bulk delete puts the tombstone at the truncate's own
        // position instead, which is the honest ordering: earlier writes lose,
        // later ones survive.
        if let Some(version) = external_version(version)? {
            return self.truncate_at_version(index, version, &query).await;
        }

        // a glob is expanded by delete_by_query itself
        let resp = self
            .client
            .delete_by_query(opensearch::DeleteByQueryParts::Index(&[index]))
            .refresh(true)
            .conflicts(opensearch::params::Conflicts::Proceed)
            .request_timeout(DELETE_BY_QUERY_TIMEOUT)
            .body(json!({"query": query}))
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) =
            read_opensearch_response(resp, &format!("truncate index {index}")).await?;
        check_delete_by_query(status, &format!("truncate index {index}"), &body)
    }

    async fn refresh(&self, indices: &[String]) -> Result<(), CoreError> {
        if indices.is_empty() {
            return Ok(());
        }
        let names: Vec<&str> = indices.iter().map(String::as_str).collect();
        let resp = self
            .client
            .indices()
            .refresh(opensearch::indices::IndicesRefreshParts::Index(&names))
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "refresh").await?;
        check_refresh_body(status, "refresh", &body)
    }

    async fn routing_shard(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        let route = routing.unwrap_or(id);
        let resp = self
            .client
            .search_shards(opensearch::SearchShardsParts::Index(&[index]))
            .routing(route)
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) =
            read_opensearch_response(resp, &format!("search_shards {index}")).await?;
        parse_search_shards(status, index, id, &body)
    }

    async fn check_index_settings(&self, indices: &[String]) -> Result<Vec<String>, CoreError> {
        if indices.is_empty() {
            return Ok(Vec::new());
        }
        let names: Vec<&str> = indices.iter().map(String::as_str).collect();
        let resp = self
            .client
            .indices()
            .get_settings(opensearch::indices::IndicesGetSettingsParts::Index(&names))
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "get settings").await?;
        if status == 404 {
            return Ok(Vec::new());
        }
        if !(200..300).contains(&status) {
            return Err(status_error(status, "get settings", &body));
        }
        let data_nodes = match self
            .client
            .cluster()
            .health(opensearch::cluster::ClusterHealthParts::None)
            .send()
            .await
        {
            Ok(resp) => match read_opensearch_response(resp, "cluster health").await {
                Ok((200..=299, health)) => health["number_of_data_nodes"].as_u64().unwrap_or(1),
                _ => 1,
            },
            Err(_) => 1,
        };
        Ok(degraded_settings_warnings(&body, data_nodes))
    }

    async fn scan_keys(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&Value>,
        size: usize,
    ) -> Result<Vec<(String, Value, Option<String>)>, CoreError> {
        let mut body = json!({
            "size": size,
            "sort": [{ key_field: "asc" }],
            "_source": [key_field],
        });
        if let Some((field, value)) = only {
            body["query"] = json!({"term": {field: value}});
        }
        if let Some(after) = after {
            body["search_after"] = json!([after]);
        }
        let resp = self
            .client
            .search(opensearch::SearchParts::Index(&[index]))
            .body(body)
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, &format!("scan {index}")).await?;
        let hits = check_search_body(status, &format!("scan {index}"), &body)?;
        let mut out = Vec::with_capacity(hits.len());
        for hit in hits {
            let id = hit["_id"]
                .as_str()
                .ok_or_else(|| CoreError::Sink(format!("scan {index}: hit missing _id: {hit}")))?;
            // the sort value rather than _source: it is what search_after needs
            // back, in the form the index holds
            let key = hit["sort"]
                .as_array()
                .and_then(|s| s.first())
                .ok_or_else(|| {
                    CoreError::Sink(format!("scan {index}: hit missing sort key: {hit}"))
                })?;
            // present only on a routed document, which is where a delete of it
            // has to be routed too
            let routing = hit["_routing"].as_str().map(str::to_string);
            out.push((id.to_string(), key.clone(), routing));
        }
        Ok(out)
    }

    async fn scan_keys_guarded(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&Value>,
        size: usize,
    ) -> Result<Vec<ScannedKey>, CoreError> {
        let mut body = json!({
            "size": size,
            "sort": [{ key_field: "asc" }],
            "_source": [key_field],
            "seq_no_primary_term": true,
        });
        if let Some((field, value)) = only {
            body["query"] = json!({"term": {field: value}});
        }
        if let Some(after) = after {
            body["search_after"] = json!([after]);
        }
        let resp = self
            .client
            .search(opensearch::SearchParts::Index(&[index]))
            .body(body)
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, &format!("scan {index}")).await?;
        let hits = check_search_body(status, &format!("scan {index}"), &body)?;
        let mut out = Vec::with_capacity(hits.len());
        for hit in hits {
            let id = hit["_id"]
                .as_str()
                .ok_or_else(|| CoreError::Sink(format!("scan {index}: hit missing _id: {hit}")))?;
            let key = hit["sort"]
                .as_array()
                .and_then(|s| s.first())
                .ok_or_else(|| {
                    CoreError::Sink(format!("scan {index}: hit missing sort key: {hit}"))
                })?;
            let seq_no = hit["_seq_no"].as_u64().ok_or_else(|| {
                CoreError::Sink(format!("scan {index}: hit missing _seq_no: {hit}"))
            })?;
            let primary_term = hit["_primary_term"].as_u64().ok_or_else(|| {
                CoreError::Sink(format!("scan {index}: hit missing _primary_term: {hit}"))
            })?;
            let routing = hit["_routing"].as_str().map(str::to_string);
            out.push(ScannedKey {
                id: id.to_string(),
                key: key.clone(),
                routing,
                concurrency: Some((seq_no, primary_term)),
            });
        }
        Ok(out)
    }

    async fn delete_if_unchanged(
        &self,
        deletes: Vec<ConditionalDelete>,
    ) -> Result<ConditionalDeleteOutcome, CoreError> {
        if deletes.is_empty() {
            return Ok(ConditionalDeleteOutcome::default());
        }
        let observer = lock(&self.auth_observer).clone();
        let mut total = ConditionalDeleteOutcome::default();
        let mut pending: Vec<&[ConditionalDelete]> = vec![deletes.as_slice()];
        while let Some(slice) = pending.pop() {
            let mut validated = Vec::with_capacity(slice.len());
            for d in slice {
                let seq_no = i64::try_from(d.if_seq_no).map_err(|_| {
                    CoreError::Sink(format!("_seq_no out of range for {}/{}", d.index, d.id))
                })?;
                let primary_term = i64::try_from(d.if_primary_term).map_err(|_| {
                    CoreError::Sink(format!(
                        "_primary_term out of range for {}/{}",
                        d.index, d.id
                    ))
                })?;
                validated.push((d, seq_no, primary_term));
            }
            let result = retry_transient_guarded(
                &self.retry,
                observer.as_ref(),
                Some(&self.write_guard),
                || {
                    let ops: Vec<BulkOperation<Value>> = validated
                        .iter()
                        .map(|(d, seq_no, primary_term)| {
                            let mut op = BulkOperation::delete(d.id.clone())
                                .index(d.index.clone())
                                .if_seq_no(*seq_no)
                                .if_primary_term(*primary_term);
                            if let Some(routing) = &d.routing {
                                op = op.routing(routing.clone());
                            }
                            op.into()
                        })
                        .collect();
                    async move {
                        let (status, body) = run_guarded(&self.write_guard, async {
                            let resp = self
                                .client
                                .bulk(BulkParts::None)
                                .body(ops)
                                .refresh(opensearch::params::Refresh::True)
                                .send()
                                .await
                                .map_err(|e| {
                                    CoreError::SinkTransient(format!(
                                        "conditional delete failed: {}",
                                        format_error_chain(&e)
                                    ))
                                })?;
                            read_opensearch_response(resp, "conditional delete").await
                        })
                        .await?;
                        parse_conditional_bulk_deletes(status, &body, slice)
                    }
                },
            )
            .await?;
            match result {
                ConditionalBulkAttempt::Done(part) => {
                    total.deleted += part.deleted;
                    total.conflicts += part.conflicts;
                    total.rejected.extend(part.rejected);
                }
                ConditionalBulkAttempt::Split if slice.len() > 1 => {
                    let mid = slice.len() / 2;
                    pending.push(&slice[mid..]);
                    pending.push(&slice[..mid]);
                }
                ConditionalBulkAttempt::Split => {
                    let d = &slice[0];
                    total.rejected.push((
                        d.index.clone(),
                        d.id.clone(),
                        "http 413: payload too large (single delete exceeds target limit)"
                            .to_string(),
                    ));
                }
            }
        }
        Ok(total)
    }

    async fn list_indices(&self, pattern: &str) -> Result<Vec<String>, CoreError> {
        // One setting rather than all of them: only the keys are wanted, and
        // get-settings needs index privileges where `_cat/indices` would need
        // a cluster one. Open only: a closed index cannot be searched, so it
        // cannot be walked either.
        let resp = self
            .client
            .indices()
            .get_settings(opensearch::indices::IndicesGetSettingsParts::IndexName(
                &[pattern],
                &["index.uuid"],
            ))
            .expand_wildcards(&[ExpandWildcards::Open])
            .allow_no_indices(true)
            .ignore_unavailable(true)
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) =
            read_opensearch_response(resp, &format!("list indices {pattern}")).await?;
        if !(200..300).contains(&status) {
            return Err(status_error(
                status,
                &format!("list indices {pattern}"),
                &body,
            ));
        }
        if !body.is_object() {
            return Err(CoreError::Sink(format!(
                "list indices {pattern}: non-object response: {body}"
            )));
        }
        Ok(claimed_indices(pattern, &body))
    }

    async fn list_aliases(&self, pattern: &str) -> Result<Vec<(String, String)>, CoreError> {
        let resp = self
            .client
            .indices()
            .get_alias(opensearch::indices::IndicesGetAliasParts::Name(&[pattern]))
            .send()
            .await
            .map_err(http_err)?;
        // nothing matching answers 404 with an error body, whose keys are
        // not index names
        if resp.status_code() == 404 {
            return Ok(Vec::new());
        }
        let (status, body) =
            read_opensearch_response(resp, &format!("list aliases {pattern}")).await?;
        if !(200..300).contains(&status) {
            return Err(status_error(
                status,
                &format!("list aliases {pattern}"),
                &body,
            ));
        }
        if !body.is_object() {
            return Err(CoreError::Sink(format!(
                "list aliases {pattern}: non-object response: {body}"
            )));
        }
        Ok(held_aliases(pattern, &body))
    }

    async fn index_gc_deletes(
        &self,
        index: &str,
    ) -> Result<Option<std::time::Duration>, CoreError> {
        let resp = self
            .client
            .indices()
            .get_settings(opensearch::indices::IndicesGetSettingsParts::Index(&[
                index,
            ]))
            .include_defaults(true)
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code() == 404 {
            return Ok(None);
        }
        let (status, body) =
            read_opensearch_response(resp, &format!("get gc_deletes for {index}")).await?;
        if !(200..300).contains(&status) {
            return Err(status_error(
                status,
                &format!("get gc_deletes for {index}"),
                &body,
            ));
        }
        Ok(parse_gc_deletes(&body))
    }

    async fn count_documents(&self, index: &str) -> Result<Option<u64>, CoreError> {
        let resp = self
            .client
            .count(opensearch::CountParts::Index(&[index]))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code() == 404 {
            return Ok(None);
        }
        let (status, body) = read_opensearch_response(resp, &format!("count {index}")).await?;
        if !(200..300).contains(&status) {
            return Err(status_error(status, &format!("count {index}"), &body));
        }
        if let Some(failed) = body["_shards"]["failed"].as_u64()
            && failed > 0
        {
            return Err(CoreError::SinkTransient(format!(
                "count {index}: {failed} shard(s) failed"
            )));
        }
        body["count"]
            .as_u64()
            .map(Some)
            .ok_or_else(|| CoreError::Sink(format!("count {index}: {body}")))
    }

    async fn index_exists(&self, name: &str) -> Result<bool, CoreError> {
        let resp = self
            .client
            .indices()
            .exists(opensearch::indices::IndicesExistsParts::Index(&[name]))
            .send()
            .await
            .map_err(http_err)?;
        match resp.status_code().as_u16() {
            200..=299 => Ok(true),
            404 => Ok(false),
            status => Err(status_error(
                status,
                &format!("check index {name}"),
                &Value::Null,
            )),
        }
    }

    async fn delete_index(&self, name: &str) -> Result<(), CoreError> {
        run_guarded(&self.write_guard, async {
            let resp = self
                .client
                .indices()
                .delete(opensearch::indices::IndicesDeleteParts::Index(&[name]))
                .send()
                .await
                .map_err(http_err)?;
            // gone already is the state the caller asked for
            if resp.status_code() == 404 {
                return Ok(());
            }
            check_status(resp, &format!("delete index {name}")).await
        })
        .await
    }

    async fn switch_alias(&self, alias: &str, index: &str) -> Result<(), CoreError> {
        self.switch_aliases(&[(alias.to_string(), index.to_string())])
            .await
    }

    async fn switch_aliases(&self, pairs: &[(String, String)]) -> Result<(), CoreError> {
        // where each points now, so every remove names a real index: a
        // remove against a wildcard errors when the alias does not exist
        // yet. One lookup per alias; only the switch below has to be atomic.
        let mut holders = std::collections::HashMap::new();
        for (alias, _) in pairs {
            if holders.contains_key(alias) {
                continue;
            }
            let resp = self
                .client
                .indices()
                .get_alias(opensearch::indices::IndicesGetAliasParts::Name(&[alias]))
                .send()
                .await
                .map_err(http_err)?;
            // an alias nobody holds yet answers 404 with an error body; any
            // other refusal says nothing about who holds it, and guessing
            // "nobody" would add the alias without removing it anywhere
            let status = resp.status_code().as_u16();
            let held = if (200..300).contains(&status) {
                let (_, body) =
                    read_opensearch_response(resp, &format!("read alias {alias}")).await?;
                if !body.is_object() {
                    return Err(CoreError::Sink(format!(
                        "read alias {alias}: non-object response: {body}"
                    )));
                }
                alias_holders(&body)
            } else if status == 404 {
                Vec::new()
            } else {
                let body: Value = resp.json().await.unwrap_or(Value::Null);
                return Err(status_error(status, &format!("read alias {alias}"), &body));
            };
            holders.insert(alias.clone(), held);
        }
        let actions = alias_actions(pairs, &holders);
        if actions.is_empty() {
            return Ok(());
        }
        check_write_guard(&self.write_guard)?;
        let (status, body) = run_guarded(&self.write_guard, async {
            let resp = self
                .client
                .indices()
                .update_aliases()
                .body(json!({"actions": actions}))
                .send()
                .await
                .map_err(http_err)?;
            read_opensearch_response(resp, &format!("switch {} alias(es)", holders.len())).await
        })
        .await?;
        if !(200..300).contains(&status) {
            return Err(status_error(
                status,
                &format!("switch {} alias(es)", holders.len()),
                &body,
            ));
        }
        if body.get("acknowledged").and_then(Value::as_bool) != Some(true) {
            return Err(CoreError::Sink(format!(
                "switch {} alias(es) was not acknowledged: {body}",
                holders.len()
            )));
        }
        Ok(())
    }

    async fn quarantine(&self, rejected: &[Rejection]) -> Result<(), CoreError> {
        if rejected.is_empty() {
            return Ok(());
        }
        check_write_guard(&self.write_guard)?;
        self.ensure_rejects_index().await?;
        // One request per rejection rather than a bulk: a partial bulk failure
        // here would leave the caller unable to say which documents are safe to
        // acknowledge, and rejections are rare enough that the round trips cost
        // nothing worth having.
        for r in rejected {
            let reject_id = reject_key_for(r);
            let body = run_guarded(&self.write_guard, async {
                let resp = self
                    .client
                    .index(IndexParts::IndexId(REJECTS_INDEX, &reject_id))
                    .body(reject_doc(r))
                    .send()
                    .await
                    .map_err(http_transport_err)?;
                check_json_status(resp, &format!("quarantine {}/{}", r.index, r.doc_id)).await
            })
            .await?;
            check_index_write_body(
                &body,
                &reject_id,
                &format!("quarantine {}/{}", r.index, r.doc_id),
            )?;
        }
        Ok(())
    }

    async fn list_rejects(&self, limit: usize) -> Result<(Vec<StoredReject>, u64), CoreError> {
        let exists = self
            .client
            .indices()
            .exists(opensearch::indices::IndicesExistsParts::Index(&[
                REJECTS_INDEX,
            ]))
            .send()
            .await
            .map_err(http_transport_err)?;
        // Nothing has ever been quarantined, which is not the same as an error
        match exists.status_code().as_u16() {
            200..=299 => {}
            404 => return Ok((Vec::new(), 0)),
            status => return Err(status_error(status, "check rejects index", &Value::Null)),
        }
        // A search only sees refreshed segments, and this total is what bounds
        // the quarantine: reading it stale would hand back budget that has
        // already been spent, and would hide a document from `rejects`.
        let resp = self
            .client
            .indices()
            .refresh(opensearch::indices::IndicesRefreshParts::Index(&[
                REJECTS_INDEX,
            ]))
            .send()
            .await
            .map_err(http_transport_err)?;
        let (status, body) = read_opensearch_response(resp, "refresh rejects index").await?;
        check_refresh_body(status, "refresh rejects index", &body)?;
        let resp = self
            .client
            .search(opensearch::SearchParts::Index(&[REJECTS_INDEX]))
            .body(json!({
                "size": limit,
                "track_total_hits": true,
                "sort": [{"at_epoch": {"order": "desc"}}],
                "query": {"match_all": {}}
            }))
            .send()
            .await
            .map_err(http_transport_err)?;
        let (status, body) = read_opensearch_response(resp, "list rejects").await?;
        let hits = check_search_body(status, "list rejects", &body)?;
        let total = body["hits"]["total"]["value"]
            .as_u64()
            .ok_or_else(|| CoreError::Sink(format!("list rejects: missing total.value: {body}")))?;
        let stored = hits
            .iter()
            .filter_map(|hit| {
                reject_from_doc(hit["_id"].as_str().unwrap_or_default(), &hit["_source"])
            })
            .collect();
        Ok((stored, total))
    }

    async fn clear_reject(&self, id: &str) -> Result<(), CoreError> {
        run_guarded(&self.write_guard, async {
            let resp = self
                .client
                .delete(opensearch::DeleteParts::IndexId(REJECTS_INDEX, id))
                .send()
                .await
                .map_err(http_err)?;
            // already gone is success
            if resp.status_code().as_u16() == 404 {
                return Ok(());
            }
            check_json_status(resp, &format!("clear reject {id}"))
                .await
                .map(|_| ())
        })
        .await
    }

    async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
        // A search only sees refreshed segments; reading `.pg2osync_meta` stale
        // can hide another stream written moments ago and sweep its documents.
        let refresh_resp = self
            .client
            .indices()
            .refresh(opensearch::indices::IndicesRefreshParts::Index(&[
                META_INDEX,
            ]))
            .send()
            .await
            .map_err(http_err)?;
        if refresh_resp.status_code().as_u16() == 404 {
            return Ok(Vec::new());
        }
        let (refresh_status, refresh_body) =
            read_opensearch_response(refresh_resp, "refresh state index").await?;
        check_refresh_body(refresh_status, "refresh state index", &refresh_body)?;
        let resp = self
            .client
            .search(opensearch::SearchParts::Index(&[META_INDEX]))
            .scroll("1m")
            .body(json!({
                "size": 1000,
                "sort": ["_doc"],
                "query": { "match_all": {} },
            }))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok(Vec::new());
        }
        let (status, mut body) = read_opensearch_response(resp, "list state").await?;
        let mut out = Vec::new();
        let mut scroll_id = body["_scroll_id"].as_str().map(str::to_string);
        loop {
            let hits = check_search_body(status, "list state", &body)?;
            if hits.is_empty() {
                break;
            }
            for hit in hits {
                if let (Some(id), Some(src)) = (hit["_id"].as_str(), hit.get("_source")) {
                    out.push((id.to_string(), src.clone()));
                }
            }
            let Some(sid) = scroll_id.clone() else {
                break;
            };
            let next_resp = self
                .client
                .scroll(opensearch::ScrollParts::None)
                .body(json!({ "scroll": "1m", "scroll_id": sid }))
                .send()
                .await
                .map_err(http_err)?;
            let (ns, nb) = read_opensearch_response(next_resp, "list state scroll").await?;
            if !(200..300).contains(&ns) {
                let _ = self.close_version_scan(&sid).await;
                return Err(status_error(ns, "list state scroll", &nb));
            }
            scroll_id = nb["_scroll_id"].as_str().map(str::to_string).or(scroll_id);
            body = nb;
        }
        if let Some(sid) = scroll_id {
            let _ = self.close_version_scan(&sid).await;
        }
        Ok(out)
    }

    async fn scan_versions_page(
        &self,
        index: &str,
        cursor: Option<&str>,
        size: usize,
    ) -> Result<pg2osync_core::sink::VersionScanPage, CoreError> {
        let what = format!("scan versions {index}");
        let resp = match cursor {
            None => self
                .client
                .search(opensearch::SearchParts::Index(&[index]))
                .allow_no_indices(true)
                .expand_wildcards(&[ExpandWildcards::Open])
                .scroll("2m")
                .body(json!({
                    "size": size.max(1),
                    "sort": ["_doc"],
                    "_source": false,
                    "version": true,
                    "seq_no_primary_term": true,
                    "query": { "match_all": {} },
                }))
                .send()
                .await
                .map_err(http_err)?,
            Some(sid) => self
                .client
                .scroll(opensearch::ScrollParts::None)
                .body(json!({ "scroll": "2m", "scroll_id": sid }))
                .send()
                .await
                .map_err(http_err)?,
        };
        if cursor.is_none() && resp.status_code().as_u16() == 404 {
            return Ok(pg2osync_core::sink::VersionScanPage::default());
        }
        let (status, body) = read_opensearch_response(resp, &what).await?;
        let raw_hits = check_search_body(status, &what, &body)?;
        let next_cursor = if raw_hits.is_empty() {
            None
        } else {
            body["_scroll_id"]
                .as_str()
                .map(str::to_string)
                .or_else(|| cursor.map(str::to_string))
        };
        let mut hits = Vec::with_capacity(raw_hits.len());
        for hit in raw_hits {
            let idx = hit["_index"]
                .as_str()
                .ok_or_else(|| CoreError::Sink(format!("{what}: hit missing _index: {hit}")))?;
            let id = hit["_id"]
                .as_str()
                .ok_or_else(|| CoreError::Sink(format!("{what}: hit missing _id: {hit}")))?;
            let version = hit["_version"]
                .as_u64()
                .ok_or_else(|| CoreError::Sink(format!("{what}: hit missing _version: {hit}")))?;
            let seq_no = hit["_seq_no"]
                .as_u64()
                .ok_or_else(|| CoreError::Sink(format!("{what}: hit missing _seq_no: {hit}")))?;
            let primary_term = hit["_primary_term"].as_u64().ok_or_else(|| {
                CoreError::Sink(format!("{what}: hit missing _primary_term: {hit}"))
            })?;
            hits.push(pg2osync_core::sink::ScannedVersion {
                index: idx.to_string(),
                id: id.to_string(),
                routing: hit["_routing"].as_str().map(str::to_string),
                version,
                seq_no,
                primary_term,
            });
        }
        Ok(pg2osync_core::sink::VersionScanPage {
            cursor: next_cursor,
            hits,
        })
    }

    async fn close_version_scan(&self, cursor: &str) -> Result<(), CoreError> {
        let _ = self
            .client
            .clear_scroll(opensearch::ClearScrollParts::None)
            .body(json!({ "scroll_id": [cursor] }))
            .send()
            .await;
        Ok(())
    }

    async fn resolve_indices_with_base(
        &self,
        index: &str,
    ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
        Ok(self
            .get_mapping_json(index)
            .await?
            .map(|body| indices_with_meta_version_base(&body))
            .unwrap_or_default())
    }

    async fn write_index_version_base(
        &self,
        index: &str,
        version_base: u64,
    ) -> Result<(), CoreError> {
        check_write_guard(&self.write_guard)?;
        ensure_meta_version_base(
            index,
            version_base,
            |target| async move { self.get_mapping_json(&target).await },
            |real_index, payload| async move {
                run_guarded(&self.write_guard, async {
                    let put = self
                        .client
                        .indices()
                        .put_mapping(opensearch::indices::IndicesPutMappingParts::Index(&[
                            real_index.as_str(),
                        ]))
                        .body(payload)
                        .send()
                        .await
                        .map_err(http_err)?;
                    check_status(put, &format!("write index _meta {real_index}")).await
                })
                .await
            },
        )
        .await
    }

    async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
        let resp = self
            .client
            .get(GetParts::IndexId(META_INDEX, key))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok(None);
        }
        let (status, body) = read_opensearch_response(resp, &format!("read state {key}")).await?;
        let src = require_source_doc(status, &format!("read state {key}"), &body)?;
        Ok(Some(src.clone()))
    }

    async fn write_state(&self, key: &str, doc: &Value) -> Result<(), CoreError> {
        check_write_guard(&self.write_guard)?;
        self.ensure_meta_index().await?;
        let body = run_guarded(&self.write_guard, async {
            let mut req = self
                .client
                .index(IndexParts::IndexId(META_INDEX, key))
                .body(doc.clone());
            // Stream-state ownership claims must be searchable immediately so
            // another stream sweeping in parallel sees them before any delete.
            if key.starts_with(pg2osync_core::stream_state::STREAM_STATE_PREFIX) {
                req = req.refresh(opensearch::params::Refresh::True);
            }
            let resp = req.send().await.map_err(http_err)?;
            check_json_status(resp, &format!("write state {key}")).await
        })
        .await?;
        check_index_write_body(&body, key, &format!("write state {key}"))
    }

    async fn clear_state(&self, key: &str) -> Result<(), CoreError> {
        run_guarded(&self.write_guard, async {
            let resp = self
                .client
                .delete(opensearch::DeleteParts::IndexId(META_INDEX, key))
                .send()
                .await
                .map_err(http_err)?;
            if resp.status_code().as_u16() == 404 {
                return Ok(());
            }
            check_json_status(resp, &format!("clear state {key}"))
                .await
                .map(|_| ())
        })
        .await
    }

    async fn write_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), CoreError> {
        check_write_guard(&self.write_guard)?;
        self.ensure_meta_index().await?;
        let doc_id = crate::checkpoint_doc_id(&checkpoint.stream);
        let body = run_guarded(&self.write_guard, async {
            let resp = self
                .client
                .index(IndexParts::IndexId(META_INDEX, &doc_id))
                .body(checkpoint_doc(checkpoint))
                .send()
                .await
                .map_err(http_err)?;
            check_json_status(resp, "write checkpoint").await
        })
        .await?;
        check_index_write_body(&body, &doc_id, "write checkpoint")
    }

    async fn read_checkpoint(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<Checkpoint>, CoreError> {
        let doc_id = crate::checkpoint_doc_id(stream);
        let resp = self
            .client
            .get(GetParts::IndexId(META_INDEX, &doc_id))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok(None);
        }
        let (status, body) = read_opensearch_response(resp, "read checkpoint").await?;
        let src = require_source_doc(status, "read checkpoint", &body)?;
        Ok(checkpoint_from_doc(src))
    }

    async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
        self.ensure_meta_index().await?;
        let doc_id = crate::lease_doc_id(&lease.stream);
        let resp = self
            .client
            .index(IndexParts::IndexId(META_INDEX, &doc_id))
            .body(crate::lease_doc(lease))
            .send()
            .await
            .map_err(http_err)?;
        check_json_status(resp, "write lease").await.map(|_| ())
    }

    async fn read_lease(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<Lease>, CoreError> {
        let doc_id = crate::lease_doc_id(stream);
        let resp = self
            .client
            .get(GetParts::IndexId(META_INDEX, &doc_id))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok(None);
        }
        let (status, body) = read_opensearch_response(resp, "read lease").await?;
        let src = require_source_doc(status, "read lease", &body)?;
        Ok(crate::lease_from_doc(src))
    }

    async fn read_lease_guarded(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
        let doc_id = crate::lease_doc_id(stream);
        let resp = self
            .client
            .get(GetParts::IndexId(META_INDEX, &doc_id))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok((None, None));
        }
        let (status, body) = read_opensearch_response(resp, "read lease").await?;
        let src = require_source_doc(status, "read lease", &body)?;
        let seq_no = body
            .get("_seq_no")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Sink(format!("read lease: missing _seq_no: {body}")))?;
        let primary_term = body
            .get("_primary_term")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Sink(format!("read lease: missing _primary_term: {body}")))?;
        Ok((
            crate::lease_from_doc(src),
            Some(LeaseToken::SeqNo {
                seq_no,
                primary_term,
            }),
        ))
    }

    async fn write_lease_if_unchanged(
        &self,
        lease: &Lease,
        expected: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, CoreError> {
        self.ensure_meta_index().await?;
        let doc_id = crate::lease_doc_id(&lease.stream);
        let mut req = self
            .client
            .index(IndexParts::IndexId(META_INDEX, &doc_id))
            .body(crate::lease_doc(lease));
        req = match expected {
            Some(LeaseToken::SeqNo {
                seq_no,
                primary_term,
            }) => {
                let seq = i64::try_from(*seq_no).map_err(|_| {
                    CoreError::Sink(format!("write lease: seq_no overflow {seq_no}"))
                })?;
                let term = i64::try_from(*primary_term).map_err(|_| {
                    CoreError::Sink(format!("write lease: primary_term overflow {primary_term}"))
                })?;
                req.if_seq_no(seq).if_primary_term(term)
            }
            None => req.op_type(OpType::Create),
            Some(other) => {
                return Err(CoreError::Sink(format!(
                    "write lease: incompatible token {other:?}"
                )));
            }
        };
        let resp = req.send().await.map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "write lease").await?;
        if status == 409 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(status_error(status, "write lease", &body));
        }
        let seq_no = body
            .get("_seq_no")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Sink(format!("write lease: missing _seq_no: {body}")))?;
        let primary_term = body
            .get("_primary_term")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                CoreError::Sink(format!("write lease: missing _primary_term: {body}"))
            })?;
        Ok(Some(LeaseToken::SeqNo {
            seq_no,
            primary_term,
        }))
    }

    async fn clear_lease_if_owner(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
        run: &str,
    ) -> Result<bool, CoreError> {
        let (existing, token) = self.read_lease_guarded(stream).await?;
        let Some(existing) = existing else {
            return Ok(true);
        };
        if existing.run != run {
            return Ok(false);
        }
        let Some(LeaseToken::SeqNo {
            seq_no,
            primary_term,
        }) = token
        else {
            return Ok(false);
        };
        let seq = i64::try_from(seq_no)
            .map_err(|_| CoreError::Sink(format!("clear lease: seq_no overflow {seq_no}")))?;
        let term = i64::try_from(primary_term).map_err(|_| {
            CoreError::Sink(format!("clear lease: primary_term overflow {primary_term}"))
        })?;
        let doc_id = crate::lease_doc_id(stream);
        let resp = self
            .client
            .delete(opensearch::DeleteParts::IndexId(META_INDEX, &doc_id))
            .if_seq_no(seq)
            .if_primary_term(term)
            .send()
            .await
            .map_err(http_err)?;
        let (status, body) = read_opensearch_response(resp, "clear lease").await?;
        match status {
            409 => Ok(false),
            404 => Ok(true),
            s if (200..300).contains(&s) => Ok(true),
            other => Err(status_error(other, "clear lease", &body)),
        }
    }

    async fn clear_lease(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<(), CoreError> {
        let doc_id = crate::lease_doc_id(stream);
        let resp = self
            .client
            .delete(opensearch::DeleteParts::IndexId(META_INDEX, &doc_id))
            .send()
            .await
            .map_err(http_err)?;
        if resp.status_code().as_u16() == 404 {
            return Ok(());
        }
        check_json_status(resp, "clear lease").await.map(|_| ())
    }

    async fn read_legacy_position_text(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<String>, CoreError> {
        // 1.x read the shared document only when the stream's own was absent,
        // so that is the order its checkpoints can be found in
        for doc_id in [
            crate::checkpoint_doc_id(stream),
            LEGACY_CHECKPOINT_DOC_ID.into(),
        ] {
            let resp = self
                .client
                .get(GetParts::IndexId(META_INDEX, &doc_id))
                .send()
                .await
                .map_err(http_err)?;
            if resp.status_code().as_u16() == 404 {
                continue;
            }
            let (status, body) =
                read_opensearch_response(resp, &format!("read 1.x checkpoint {doc_id}")).await?;
            let src = require_source_doc(status, &format!("read 1.x checkpoint {doc_id}"), &body)?;
            return Ok(legacy_position_text(src, stream));
        }
        Ok(None)
    }

    async fn health(&self) -> Result<Health, CoreError> {
        let resp = self.client.ping().send().await.map_err(http_err)?;
        if resp.status_code().is_success() {
            Ok(Health::Up)
        } else {
            Ok(Health::Down(format!("status {}", resp.status_code())))
        }
    }

    fn note_source_lsn(&self, lsn: u64) {
        self.source_lsn_ceiling
            .fetch_max(lsn, std::sync::atomic::Ordering::Relaxed);
    }

    async fn has_pipeline(&self, name: &str) -> Result<bool, CoreError> {
        let resp = self
            .client
            .ingest()
            .get_pipeline(IngestGetPipelineParts::Id(name))
            .send()
            .await
            .map_err(|e| {
                CoreError::Sink(format!(
                    "ingest pipeline {name:?} lookup failed: {}",
                    format_error_chain(&e)
                ))
            })?;
        match resp.status_code().as_u16() {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(status_error(
                status,
                &format!("ingest pipeline {name:?} lookup"),
                &Value::Null,
            )),
        }
    }

    async fn is_alias(&self, name: &str) -> Result<bool, CoreError> {
        // `/_alias/<name>` looks the name up in the alias namespace alone, so
        // an index of that name answers 404 exactly as a name nothing holds
        // does — which is the distinction `require_alias` turns on.
        let resp = self
            .client
            .indices()
            .get_alias(opensearch::indices::IndicesGetAliasParts::Name(&[name]))
            .send()
            .await
            .map_err(|e| {
                CoreError::Sink(format!(
                    "alias {name:?} lookup failed: {}",
                    format_error_chain(&e)
                ))
            })?;
        match resp.status_code().as_u16() {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(status_error(
                status,
                &format!("alias {name:?} lookup"),
                &Value::Null,
            )),
        }
    }
}

/// A position the way a source would encode one, for tests that only need
/// positions to differ and order.
#[cfg(test)]
pub(crate) fn test_position(n: u64) -> Option<Position> {
    Some(Position::from_bytes(n.to_be_bytes()))
}

/// Look up `name`'s mapping entry in a `GET /{name}/_mapping` body.
///
/// When `name` is an alias, OpenSearch and Elasticsearch key the response by
/// the concrete backing index name instead of the alias name.
pub(crate) fn resolve_live_mapping<'a>(
    name: &str,
    body: &'a Value,
) -> Result<&'a Value, CoreError> {
    if let Some(entry) = body.get(name) {
        return Ok(entry);
    }
    if let Some(map) = body.as_object() {
        if map.len() == 1 {
            return Ok(map.values().next().expect("checked len == 1"));
        }
        if map.len() > 1 {
            let names: Vec<&str> = map.keys().map(String::as_str).collect();
            return Err(CoreError::Sink(format!(
                "get mapping for {name}: alias resolves to multiple indices ({}); \
                 expected a single backing index",
                names.join(", ")
            )));
        }
    }
    Err(CoreError::Sink(format!(
        "get mapping for {name}: missing index entry in {body}"
    )))
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn a_truncate_may_take_longer_than_another_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut connection, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = vec![0; 4096];
                    let read = connection.read(&mut request).await.unwrap();
                    let answer = if request[..read]
                        .windows(16)
                        .any(|w| w == b"_delete_by_query")
                    {
                        // past the limit a test build sets for other requests
                        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                        r#"{"timed_out":false,"failures":[]}"#
                    } else {
                        r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#
                    };
                    let answer = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{answer}",
                        answer.len()
                    );
                    connection.write_all(answer.as_bytes()).await.unwrap();
                });
            }
        });
        let sink = super::OpenSearchSink::new(super::OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: super::RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        pg2osync_core::sink::Sink::truncate_index(&sink, "items", None, None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_request_that_is_never_answered_ends() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let _held = tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(listener.accept().await);
            }
        });
        let sink = super::OpenSearchSink::new(super::OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: super::RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        // far beyond the limit a test build sets
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            pg2osync_core::sink::Sink::read_state(&sink, "key"),
        )
        .await;
        assert!(read.expect("the request has a limit").is_err());
    }

    #[test]
    fn only_a_certificate_that_does_not_verify_is_permanent_without_an_answer() {
        let away = unanswered("http request failed: connection refused".into());
        assert!(matches!(away, CoreError::SinkTransient(_)));
        let wrong = unanswered("http request failed: invalid peer certificate".into());
        assert!(matches!(wrong, CoreError::Sink(_)));
    }

    #[test]
    fn listed_indices_are_the_ones_the_pattern_claims_sorted() {
        // `events-all` is an alias whose index the wildcard expanded to: the
        // settings answer is keyed by the concrete index, which the template
        // never claimed, and reconcile --delete would otherwise act on it
        let body = serde_json::json!({
            "events-globex": {"settings": {"index": {"uuid": "b"}}},
            "events-acme": {"settings": {"index": {"uuid": "a"}}},
            "unrelated": {"settings": {"index": {"uuid": "c"}}},
        });
        assert_eq!(
            super::claimed_indices("events-*", &body),
            ["events-acme", "events-globex"]
        );
        assert!(super::claimed_indices("events-*", &serde_json::json!({})).is_empty());
        assert!(super::claimed_indices("events-*", &serde_json::Value::Null).is_empty());
    }

    #[test]
    fn held_aliases_are_the_ones_the_pattern_claims_with_each_holder_sorted() {
        // the answer lists every alias of a matching index, `ops-live` among
        // them, so only the name check keeps it from looking like a tenant's
        let body = serde_json::json!({
            "g2-events-acme": {"aliases": {"acme-events-live": {}, "ops-live": {}}},
            "events-acme": {"aliases": {"acme-events-live": {}}},
            "events-initech": {"aliases": {}},
            "g2-events-globex": {"aliases": {"globex-events-live": {}}},
        });
        assert_eq!(
            super::held_aliases("*-events-live", &body),
            [
                ("acme-events-live".to_string(), "events-acme".to_string()),
                ("acme-events-live".to_string(), "g2-events-acme".to_string()),
                (
                    "globex-events-live".to_string(),
                    "g2-events-globex".to_string()
                ),
            ]
        );
        assert!(super::held_aliases("*-events-live", &serde_json::json!({})).is_empty());
        assert!(super::held_aliases("*-events-live", &serde_json::Value::Null).is_empty());
    }

    #[test]
    fn a_create_that_lost_the_race_is_not_a_failure() {
        // two sources in one process ensure the hidden indices at once, and
        // the second one halting on it would be a pipeline lost to a startup
        // order nobody controls
        assert!(super::already_exists(&serde_json::json!({
            "error": {"type": "resource_already_exists_exception"}
        })));
        assert!(!super::already_exists(&serde_json::json!({
            "error": {"type": "illegal_argument_exception"}
        })));
        assert!(!super::already_exists(&serde_json::Value::Null));
    }

    #[test]
    fn a_position_becomes_the_documents_external_version() {
        assert_eq!(external_version(Some(4096)).unwrap(), Some(4096));
    }

    #[test]
    fn a_write_with_nothing_to_version_by_goes_unversioned() {
        assert_eq!(external_version(None).unwrap(), None);
        // position zero is the initial load's marker for "no position"
        assert_eq!(external_version(Some(0)).unwrap(), None);
    }

    #[test]
    fn a_position_too_large_to_express_is_a_hard_error() {
        assert!(external_version(Some(u64::MAX)).is_err());
        assert_eq!(
            external_version(Some(i64::MAX as u64)).unwrap(),
            Some(i64::MAX)
        );
    }

    use super::*;
    use pg2osync_core::checkpoint::{SOURCE_MYSQL, SOURCE_POSTGRES, StreamId};

    #[test]
    fn the_first_template_claiming_a_name_lends_it_its_mapping() {
        let events = Some(json!({"properties": {"at": {"type": "date"}}}));
        let templates = vec![
            ("events-*".to_string(), events.clone()),
            ("*-archive".to_string(), None),
        ];
        assert_eq!(claiming_template(&templates, "events-acme"), Some(&events));
        assert_eq!(claiming_template(&templates, "orders-archive"), Some(&None));
        assert_eq!(claiming_template(&templates, "orders-live"), None);
        assert_eq!(claiming_template(&[], "events-acme"), None);
    }

    fn upsert_into(index: &str, alias: Option<&str>) -> LsnOp {
        LsnOp {
            position: crate::test_position(1),
            op: DocumentOp::Upsert {
                index: index.into(),
                id: "1".into(),
                routing: None,
                doc: json!({}),
                version: None,
                pipeline: None,
                alias: alias.map(str::to_string),
            },
        }
    }

    #[test]
    fn an_index_a_template_claims_is_created_with_the_alias_its_first_write_names() {
        let mapping = Some(json!({"properties": {"at": {"type": "date"}}}));
        let templates = vec![("events-*".to_string(), mapping.clone())];
        let delete_from = |index: &str, alias: Option<&str>, version: Option<u64>| LsnOp {
            position: crate::test_position(1),
            op: DocumentOp::Delete {
                index: index.into(),
                id: "1".into(),
                routing: None,
                version,
                alias: alias.map(str::to_string),
            },
        };
        let batch = vec![
            upsert_into("events-acme", Some("acme-live")),
            upsert_into("events-acme", Some("acme-live")),
            upsert_into("orders", None),
            // a versioned delete into a missing index makes the target create
            // it with neither mapping nor alias, and an upsert in a later
            // batch would then find it there
            delete_from("events-gone", Some("gone-live"), Some(7)),
            // an unversioned one leaves a missing index missing
            delete_from("events-never", Some("never-live"), None),
        ];
        assert_eq!(
            indices_written(&batch, &templates),
            vec![
                (
                    "events-acme".to_string(),
                    mapping.clone(),
                    Some("acme-live".to_string())
                ),
                (
                    "events-gone".to_string(),
                    mapping.clone(),
                    Some("gone-live".to_string())
                ),
            ],
            "once per name, only where a template claims it and the write would create it"
        );
        assert_eq!(
            create_body_for(mapping.as_ref(), Some("acme-live")),
            Some(json!({
                "mappings": {"properties": {"at": {"type": "date"}}},
                "aliases": {"acme-live": {}}
            }))
        );
        assert_eq!(
            create_body_for(None, Some("acme-live")),
            Some(json!({"aliases": {"acme-live": {}}}))
        );
        assert_eq!(create_body_for(None, None), None);
    }

    #[test]
    fn every_alias_lands_on_exactly_the_indices_it_is_paired_with_in_one_body() {
        let pairs = vec![
            ("acme-live".to_string(), "g2-events-acme".to_string()),
            ("globex-live".to_string(), "g2-events-globex".to_string()),
            ("all-live".to_string(), "g2-events-acme".to_string()),
            ("all-live".to_string(), "g2-events-globex".to_string()),
        ];
        let holders: std::collections::HashMap<String, Vec<String>> = [
            ("acme-live".to_string(), vec!["events-acme".to_string()]),
            ("globex-live".to_string(), vec![]),
            (
                "all-live".to_string(),
                vec!["events-acme".to_string(), "g2-events-acme".to_string()],
            ),
        ]
        .into();
        assert_eq!(
            alias_actions(&pairs, &holders),
            vec![
                json!({"remove": {"index": "events-acme", "alias": "acme-live"}}),
                json!({"add": {"index": "g2-events-acme", "alias": "acme-live"}}),
                json!({"add": {"index": "g2-events-globex", "alias": "globex-live"}}),
                // never removed from an index it is also added to
                json!({"remove": {"index": "events-acme", "alias": "all-live"}}),
                json!({"add": {"index": "g2-events-acme", "alias": "all-live"}}),
                json!({"add": {"index": "g2-events-globex", "alias": "all-live"}}),
            ]
        );
        assert_eq!(
            alias_holders(&json!({"events-acme": {"aliases": {"acme-live": {}}}})),
            ["events-acme"]
        );
        assert!(alias_holders(&json!(null)).is_empty());
    }

    #[test]
    fn a_delete_that_found_nothing_is_absent_whether_the_document_or_the_index_was_missing() {
        assert!(is_absent(
            &json!({"delete": {"_id": "1", "status": 404, "result": "not_found"}})
        ));
        assert!(is_absent(&json!({"delete": {"_id": "1", "status": 404,
            "error": {"type": "index_not_found_exception", "reason": "no such index [events-acme]"}}})));
    }

    #[test]
    fn a_missing_index_on_an_upsert_is_not_absence() {
        // an index action with nowhere to go is a refusal, not a no-op
        assert!(!is_absent(&json!({"index": {"_id": "1", "status": 404,
            "error": {"type": "index_not_found_exception", "reason": "no such index [events-acme]"}}})));
        assert!(!is_absent(
            &json!({"delete": {"_id": "1", "status": 200, "result": "deleted"}})
        ));
        assert!(!is_absent(&json!({"delete": {"_id": "1", "status": 400,
            "error": {"type": "illegal_argument_exception", "reason": "bad"}}})));
    }

    fn checkpoint() -> Checkpoint {
        Checkpoint {
            stream: StreamId {
                source: SOURCE_POSTGRES.into(),
                stream: "pg2osync".into(),
                publication: "pg2osync_pub".into(),
            },
            ordering: Position::from_bytes(0x1B4_F2A8u64.to_be_bytes()),
            position: "0/1B4F2A8".into(),
            generation: None,
        }
    }

    #[test]
    fn lease_documents_round_trip_and_are_never_read_as_a_checkpoint() {
        let lease = Lease {
            stream: checkpoint().stream,
            run: "1a-2b-0".into(),
            counter: 41,
            interval_ms: 5_000,
            holder: "pod-a pid 7".into(),
            refreshed_at_epoch: 1_700_000_000,
            released: false,
        };
        let doc = lease_doc(&lease);
        assert_eq!(lease_from_doc(&doc), Some(lease.clone()));
        assert_eq!(checkpoint_from_doc(&doc), None);
        assert_eq!(lease_from_doc(&checkpoint_doc(&checkpoint())), None);
        assert_eq!(legacy_position_text(&doc, &lease.stream), None);
    }

    #[test]
    fn a_lease_id_is_never_a_checkpoint_id() {
        let stream = checkpoint().stream;
        assert_eq!(lease_doc_id(&stream), "lease-postgres-pg2osync");
        assert_ne!(lease_doc_id(&stream), checkpoint_doc_id(&stream));
        assert_ne!(lease_doc_id(&stream), LEGACY_CHECKPOINT_DOC_ID);
    }

    #[test]
    fn checkpoint_documents_round_trip() {
        let doc = checkpoint_doc(&checkpoint());
        assert_eq!(doc["schema_version"], json!(3));
        assert_eq!(doc["ordering"], json!("0000000001b4f2a8"));
        assert_eq!(doc["position"], json!("0/1B4F2A8"));
        assert_eq!(checkpoint_from_doc(&doc), Some(checkpoint()));
    }

    #[test]
    fn mysql_positions_round_trip_unchanged() {
        let mysql = Checkpoint {
            stream: StreamId {
                source: SOURCE_MYSQL.into(),
                stream: "424242".into(),
                publication: String::new(),
            },
            ordering: Position::from_bytes([0, 0, 0, 4, 0, 0, 0x04, 0xD2]),
            position: "binlog.000004:1234;gtid=0-3307-1431;base=4096".into(),
            generation: None,
        };
        let doc = checkpoint_doc(&mysql);
        assert_eq!(doc["ordering"], json!("00000004000004d2"));
        assert_eq!(checkpoint_from_doc(&doc), Some(mysql));
    }

    #[test]
    fn a_checkpoint_survives_the_json_text_every_sink_stores() {
        // Every sink hands back the serialized JSON text of `_source`, so the
        // round trip goes through it.
        let text = serde_json::to_string(&checkpoint_doc(&checkpoint())).unwrap();
        let back: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(checkpoint_from_doc(&back), Some(checkpoint()));
    }

    #[test]
    fn earlier_layouts_are_refused() {
        // v1 stored only the textual LSN, v2 a numeric token, and a number
        // cannot say which bytes it stood for without a rule per source; an
        // upgraded 1.x pipeline loads again instead
        let v1 = json!({
            "slot_name": "pg2osync",
            "publication": "pg2osync_pub",
            "confirmed_lsn": "0/1B4F2A8",
            "schema_version": 1
        });
        assert_eq!(checkpoint_from_doc(&v1), None);
        let v2 = json!({
            "source": "postgres",
            "stream": "pg2osync",
            "slot_name": "pg2osync",
            "publication": "pg2osync_pub",
            "position": "0/1B4F2A8",
            "token": 0x1B4_F2A8u64,
            "schema_version": 2
        });
        assert_eq!(checkpoint_from_doc(&v2), None);
    }

    #[test]
    fn a_checkpoint_with_unreadable_ordering_is_no_checkpoint() {
        for bad in [json!("abc"), json!("zz"), json!(42), Value::Null] {
            let mut doc = checkpoint_doc(&checkpoint());
            doc["ordering"] = bad.clone();
            assert_eq!(checkpoint_from_doc(&doc), None, "ordering {bad}");
        }
    }

    #[test]
    fn documents_without_a_position_are_ignored() {
        assert_eq!(checkpoint_from_doc(&json!({})), None);
        assert_eq!(checkpoint_from_doc(&Value::Null), None);
    }

    /// The document 1.5.2 wrote for a MySQL stream that had opened a later
    /// version generation, field for field.
    pub(crate) fn mysql_1x_doc() -> Value {
        json!({
            "source": "mysql",
            "stream": "424242",
            "slot_name": "424242",
            "publication": "",
            "position": "binlog.000004:1234;base=1099511627776",
            "token": 1_099_511_627_776u64 + (4u64 << 32) + 1234,
            "instance_id": "",
            "updated_at_epoch": 1_700_000_000u64,
            "schema_version": 2
        })
    }

    pub(crate) fn mysql_stream() -> StreamId {
        StreamId {
            source: SOURCE_MYSQL.into(),
            stream: "424242".into(),
            publication: String::new(),
        }
    }

    #[test]
    fn a_1x_checkpoint_hands_back_its_position_text() {
        assert_eq!(
            legacy_position_text(&mysql_1x_doc(), &mysql_stream()).as_deref(),
            Some("binlog.000004:1234;base=1099511627776")
        );
    }

    #[test]
    fn a_v1_document_reads_as_the_postgres_stream_it_was_written_for() {
        // v1 had no `source`: only PostgreSQL existed, and its text was the LSN
        let v1 = json!({
            "slot_name": "pg2osync",
            "publication": "pg2osync_pub",
            "confirmed_lsn": "0/1B4F2A8",
            "schema_version": 1
        });
        assert_eq!(
            legacy_position_text(&v1, &checkpoint().stream).as_deref(),
            Some("0/1B4F2A8")
        );
        assert_eq!(legacy_position_text(&v1, &mysql_stream()), None);
    }

    #[test]
    fn a_1x_checkpoint_of_another_stream_is_not_this_ones() {
        // the shared `default` document belonged to whichever pipeline wrote
        // it last, which need not be the one asking
        let other_server = StreamId {
            stream: "7".into(),
            ..mysql_stream()
        };
        assert_eq!(legacy_position_text(&mysql_1x_doc(), &other_server), None);
        let postgres = StreamId {
            source: SOURCE_POSTGRES.into(),
            ..mysql_stream()
        };
        assert_eq!(legacy_position_text(&mysql_1x_doc(), &postgres), None);
    }

    #[test]
    fn a_current_checkpoint_is_not_a_1x_one() {
        // both layouts share the per-stream document id, so the layout is what
        // tells them apart
        let current = Checkpoint {
            stream: mysql_stream(),
            ordering: Position::from_bytes([0, 0, 0, 4, 0, 0, 0x04, 0xD2]),
            position: "binlog.000004:1234;base=4096".into(),
            generation: None,
        };
        assert_eq!(
            legacy_position_text(&checkpoint_doc(&current), &mysql_stream()),
            None
        );
        assert_eq!(legacy_position_text(&json!({}), &mysql_stream()), None);
        assert_eq!(legacy_position_text(&Value::Null, &mysql_stream()), None);
    }

    #[test]
    fn only_transient_errors_are_retried() {
        assert!(is_retryable(&CoreError::SinkTransient("429".into())));
        assert!(!is_retryable(&CoreError::Sink("bad mapping".into())));
    }

    #[test]
    fn a_delete_of_something_already_gone_is_not_a_refusal() {
        // Delivery is at-least-once, so a restart replays deletes whose
        // documents are already gone. The target answers 404 with no error
        // object, and counting that as a refusal halted the pipeline on its own
        // correctness.
        let item = json!({"delete": {"_id": "7", "status": 404, "result": "not_found"}});
        let entry = item
            .as_object()
            .and_then(|f| f.values().next())
            .cloned()
            .unwrap();
        assert_eq!(entry["result"], "not_found");
        assert!(
            !(200..300).contains(&entry["status"].as_u64().unwrap()),
            "which is exactly why the status alone cannot decide it"
        );
    }

    #[test]
    fn a_refused_item_is_paired_with_the_operation_that_caused_it() {
        // By position, not by id: a batch may hold two writes for one document,
        // and a replay needs the operation that was actually refused.
        let op = |id: &str, doc: Value| LsnOp {
            position: crate::test_position(0x100),
            op: DocumentOp::Upsert {
                index: "i".into(),
                id: id.into(),
                routing: None,
                doc,
                version: Some(0x100),
                pipeline: None,
                alias: None,
            },
        };
        let batch = vec![op("1", json!({"v": 1})), op("2", json!({"v": 2}))];
        let out =
            rejections(&batch, vec![(1, "mapper_parsing_exception: nope".into())]).expect("paired");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].doc_id, "2");
        assert_eq!(
            out[0].op, batch[1].op,
            "the refused write, not its neighbour"
        );

        // a response that does not line up with what was sent is an error
        assert!(rejections(&batch, vec![(9, "?".into())]).is_err());
    }

    #[test]
    fn a_quarantined_document_round_trips() {
        let r = Rejection {
            index: "orders".into(),
            doc_id: "7".into(),
            reason: "mapper_parsing_exception: amount".into(),
            position: crate::test_position(0x2A),
            source_table: None,
            op: DocumentOp::Delete {
                index: "orders".into(),
                id: "7".into(),
                routing: None,
                version: Some(0x2A),
                alias: None,
            },
        };
        let stored = reject_from_doc("orders-7", &reject_doc(&r)).expect("readable");
        assert_eq!(stored.rejection, r, "a delete keeps being a delete");
        assert_eq!(stored.id, "orders-7");
    }

    #[test]
    fn a_quarantined_document_keeps_its_position_and_version_apart() {
        // the version a replay writes with is the stored one, never one read
        // back out of the position
        let r = Rejection {
            index: "orders".into(),
            doc_id: "7".into(),
            reason: "mapper_parsing_exception: amount".into(),
            position: Some(Position::from_bytes([0, 0, 0, 4, 0, 0, 0x03, 0x84])),
            source_table: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "7".into(),
                routing: None,
                doc: json!({"amount": "lots"}),
                version: Some((1 << 40) + 900),
                pipeline: None,
                alias: None,
            },
        };
        let doc = reject_doc(&r);
        assert_eq!(doc["ordering"], json!("0000000400000384"));
        assert_eq!(doc["version"], json!((1u64 << 40) + 900));
        let text = serde_json::to_string(&doc).unwrap();
        let stored =
            reject_from_doc("orders-7", &serde_json::from_str(&text).unwrap()).expect("readable");
        assert_eq!(stored.rejection, r);
    }

    #[test]
    fn a_quarantined_document_without_a_position_stays_without_one() {
        // a copied row is refused like any other, and has no position to file
        let r = Rejection {
            index: "orders".into(),
            doc_id: "7".into(),
            reason: "mapper_parsing_exception: amount".into(),
            position: None,
            source_table: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "7".into(),
                routing: None,
                doc: json!({"amount": "lots"}),
                version: Some(0x2A),
                pipeline: None,
                alias: None,
            },
        };
        let doc = reject_doc(&r);
        assert_eq!(doc["ordering"], Value::Null);
        let stored = reject_from_doc("orders-7", &doc).expect("readable");
        assert_eq!(stored.rejection, r);
    }

    #[test]
    fn a_quarantined_document_from_1x_stays_listed_and_replayable() {
        // the layout 1.x wrote: the position as a bare number
        let doc = json!({
            "index": "orders",
            "doc_id": "7",
            "reason": "mapper_parsing_exception: amount",
            "position": 42,
            "action": "upsert",
            "document": {"amount": "lots"},
            "version": 42,
            "at_epoch": 1,
            "routing": null,
            "pipeline": null,
        });
        let stored = reject_from_doc("orders-7", &doc).expect("a 1.x record is still readable");
        assert_eq!(
            stored.rejection,
            Rejection {
                index: "orders".into(),
                doc_id: "7".into(),
                reason: "mapper_parsing_exception: amount".into(),
                position: None,
                source_table: None,
                op: DocumentOp::Upsert {
                    index: "orders".into(),
                    id: "7".into(),
                    routing: None,
                    doc: json!({"amount": "lots"}),
                    version: Some(42),
                    pipeline: None,
                    alias: None,
                },
            }
        );
    }

    #[test]
    fn a_quarantined_document_with_an_unreadable_position_is_not_this_layout() {
        let mut doc = reject_doc(&Rejection {
            index: "orders".into(),
            doc_id: "7".into(),
            reason: "r".into(),
            position: crate::test_position(0x2A),
            source_table: None,
            op: DocumentOp::Delete {
                index: "orders".into(),
                id: "7".into(),
                routing: None,
                version: Some(0x2A),
                alias: None,
            },
        });
        doc["ordering"] = json!("xyz");
        assert!(reject_from_doc("orders-7", &doc).is_none());
        doc["ordering"] = json!(["0000"]);
        assert!(reject_from_doc("orders-7", &doc).is_none());
    }

    #[test]
    fn a_quarantined_document_leaves_the_1x_position_field_alone() {
        // a search engine holding a 1.x store has mapped `position` as a long
        // from the numbers 1.x wrote, and refuses a hex string there — and a
        // refusal to quarantine halts the pipeline
        let doc = reject_doc(&Rejection {
            index: "orders".into(),
            doc_id: "7".into(),
            reason: "r".into(),
            position: Some(Position::from_bytes(0x1B4_F2A8u64.to_be_bytes())),
            source_table: None,
            op: DocumentOp::Delete {
                index: "orders".into(),
                id: "7".into(),
                routing: None,
                version: Some(0x1B4_F2A8),
                alias: None,
            },
        });
        assert_eq!(doc.get("position"), None);
        assert_eq!(doc["ordering"], json!("0000000001b4f2a8"));
    }

    #[test]
    fn a_quarantined_document_keeps_its_routing() {
        // A join child lives on its parent's shard; a replay that forgot the
        // routing would write a second copy of the document somewhere else.
        let rejection = |op| Rejection {
            index: "shop".into(),
            doc_id: "order-7".into(),
            reason: "mapper_parsing_exception: amount".into(),
            position: crate::test_position(0x2A),
            source_table: None,
            op,
        };
        let upsert = rejection(DocumentOp::Upsert {
            index: "shop".into(),
            id: "order-7".into(),
            routing: Some("customer-1".into()),
            doc: json!({"amount": "lots"}),
            version: Some(0x2A),
            pipeline: None,
            alias: None,
        });
        let doc = reject_doc(&upsert);
        assert_eq!(doc["routing"], "customer-1");
        let stored = reject_from_doc("shop-order-7", &doc).expect("readable");
        assert_eq!(stored.rejection, upsert);

        let delete = rejection(DocumentOp::Delete {
            index: "shop".into(),
            id: "order-7".into(),
            routing: Some("customer-1".into()),
            version: Some(0x2A),
            alias: None,
        });
        let stored = reject_from_doc("shop-order-7", &reject_doc(&delete)).expect("readable");
        assert_eq!(stored.rejection, delete);

        let cascade = rejection(DocumentOp::DeleteChildren {
            index: "shop".into(),
            field: "relation".into(),
            parent_name: "customer".into(),
            parent_id: "customer-1".into(),
            version: Some(0x2A),
        });
        let stored = reject_from_doc("shop-customer-1", &reject_doc(&cascade)).expect("readable");
        assert_eq!(
            stored.rejection, cascade,
            "a cascade is not silently un-replayable"
        );
    }

    /// The ndjson a bulk action serialises to, header line first.
    fn action_lines(op: &DocumentOp) -> Vec<Value> {
        use opensearch::http::request::Body as _;
        let mut ops = opensearch::BulkOperations::new();
        ops.push(bulk_action(op).expect("a bulk action"))
            .expect("serialisable");
        let bytes = ops.bytes().expect("buffered");
        let text = std::str::from_utf8(&bytes).expect("utf-8");
        text.lines()
            .map(|line| serde_json::from_str(line).expect("json line"))
            .collect()
    }

    #[test]
    fn a_routed_upsert_names_its_shard_in_the_bulk_header() {
        let lines = action_lines(&DocumentOp::Upsert {
            index: "shop".into(),
            id: "order-7".into(),
            routing: Some("customer-1".into()),
            doc: json!({"amount": 3}),
            version: Some(0x2A),
            pipeline: None,
            alias: None,
        });
        assert_eq!(
            lines[0],
            json!({"index": {"_index": "shop", "_id": "order-7", "routing": "customer-1",
                             "version": 42, "version_type": "external_gte"}})
        );
        assert_eq!(lines[1], json!({"amount": 3}));
    }

    #[test]
    fn a_routed_delete_names_its_shard_in_the_bulk_header() {
        let lines = action_lines(&DocumentOp::Delete {
            index: "shop".into(),
            id: "order-7".into(),
            routing: Some("customer-1".into()),
            version: None,
            alias: None,
        });
        assert_eq!(
            lines,
            vec![json!({"delete": {"_index": "shop", "_id": "order-7", "routing": "customer-1"}})]
        );
    }

    #[test]
    fn an_unrouted_operation_carries_no_routing_at_all() {
        // the wire shape every existing deployment sends stays byte-identical
        let lines = action_lines(&DocumentOp::Upsert {
            index: "users".into(),
            id: "1".into(),
            routing: None,
            doc: json!({"id": 1}),
            version: None,
            pipeline: None,
            alias: None,
        });
        assert_eq!(lines[0], json!({"index": {"_index": "users", "_id": "1"}}));
    }

    #[test]
    fn an_upsert_names_its_pipeline_in_the_bulk_header_and_a_delete_does_not() {
        let lines = action_lines(&DocumentOp::Upsert {
            index: "products".into(),
            id: "1".into(),
            routing: None,
            doc: json!({"id": 1}),
            version: None,
            pipeline: Some("embed-products".into()),
            alias: None,
        });
        assert_eq!(
            lines[0],
            json!({"index": {"_index": "products", "_id": "1", "pipeline": "embed-products"}})
        );
        assert_eq!(lines[1], json!({"id": 1}));

        // an ingest pipeline runs on index actions only, and the delete
        // header has no field for one
        let lines = action_lines(&DocumentOp::Delete {
            index: "products".into(),
            id: "1".into(),
            routing: None,
            version: None,
            alias: None,
        });
        assert_eq!(
            lines,
            vec![json!({"delete": {"_index": "products", "_id": "1"}})]
        );
    }

    #[test]
    fn a_quarantined_document_keeps_its_pipeline() {
        // a replay that forgot the pipeline would write the document without
        // the fields the target was supposed to compute
        let upsert = Rejection {
            index: "products".into(),
            doc_id: "7".into(),
            reason: "mapper_parsing_exception: embedding".into(),
            position: crate::test_position(0x2A),
            source_table: None,
            op: DocumentOp::Upsert {
                index: "products".into(),
                id: "7".into(),
                routing: None,
                doc: json!({"name": "lamp"}),
                version: Some(0x2A),
                pipeline: Some("embed-products".into()),
                alias: None,
            },
        };
        let doc = reject_doc(&upsert);
        assert_eq!(doc["pipeline"], "embed-products");
        let stored = reject_from_doc("products-7", &doc).expect("readable");
        assert_eq!(stored.rejection, upsert);
    }

    #[test]
    fn a_quarantined_document_keeps_the_alias_its_index_is_created_with() {
        // its replay may be the first write to a per-row index, which then
        // has to appear with its alias exactly as the original write would
        let upsert = Rejection {
            index: "events-acme".into(),
            doc_id: "7".into(),
            reason: "mapper_parsing_exception: at".into(),
            position: crate::test_position(0x2A),
            source_table: None,
            op: DocumentOp::Upsert {
                index: "events-acme".into(),
                id: "7".into(),
                routing: None,
                doc: json!({"at": "x"}),
                version: Some(0x2A),
                pipeline: None,
                alias: Some("acme-live".into()),
            },
        };
        let doc = reject_doc(&upsert);
        let stored = reject_from_doc("events-acme-7", &doc).expect("readable");
        assert_eq!(stored.rejection, upsert);
        // one quarantined before the field existed reads back without one
        let mut older = doc.clone();
        older.as_object_mut().expect("an object").remove("alias");
        let stored = reject_from_doc("events-acme-7", &older).expect("readable");
        assert!(matches!(
            stored.rejection.op,
            DocumentOp::Upsert { alias: None, .. }
        ));
        // a versioned delete can create the index as well
        let delete = Rejection {
            op: DocumentOp::Delete {
                index: "events-acme".into(),
                id: "7".into(),
                routing: None,
                version: Some(0x2A),
                alias: Some("acme-live".into()),
            },
            ..upsert
        };
        let stored = reject_from_doc("events-acme-7", &reject_doc(&delete)).expect("readable");
        assert_eq!(stored.rejection, delete);
    }

    #[test]
    fn a_cascade_is_never_a_bulk_action() {
        let cascade = DocumentOp::DeleteChildren {
            index: "shop".into(),
            field: "relation".into(),
            parent_name: "customer".into(),
            parent_id: "customer-1".into(),
            version: None,
        };
        assert!(bulk_action(&cascade).is_err());
    }

    #[test]
    fn a_readback_keeps_the_plain_form_until_something_is_routed() {
        let plain = vec![("1".to_string(), None), ("2".to_string(), None)];
        assert_eq!(mget_body(&plain), json!({"ids": ["1", "2"]}));

        let routed = vec![
            ("customer-1".to_string(), None),
            ("order-7".to_string(), Some("customer-1".to_string())),
        ];
        assert_eq!(
            mget_body(&routed),
            json!({"docs": [{"_id": "customer-1"}, {"_id": "order-7", "routing": "customer-1"}]})
        );
    }

    #[test]
    fn a_collection_endpoint_is_refused_rather_than_left_to_403() {
        assert!(super::is_serverless_endpoint(
            "https://abc123.eu-west-1.aoss.amazonaws.com"
        ));
        assert!(super::is_serverless_endpoint(
            "https://ABC123.US-EAST-1.AOSS.AMAZONAWS.COM/"
        ));
    }

    #[test]
    fn every_other_target_still_passes() {
        assert!(!super::is_serverless_endpoint("http://localhost:9200"));
        // a provisioned domain is a different service, and is supported
        assert!(!super::is_serverless_endpoint(
            "https://search-mine-xyz.eu-west-1.es.amazonaws.com"
        ));
    }

    #[test]
    fn a_refusal_that_names_the_flag_becomes_the_sentence_that_says_what_to_do() {
        let entry = json!({"_index": "orders", "status": 404, "error": {
            "type": "index_not_found_exception", "index": "orders",
            "reason": "no such index [orders] and [require_alias] request flag is [true] \
                       and [orders] is not an alias"}});
        assert_eq!(
            require_alias_refusal(&entry).as_deref(),
            Some("orders is not an alias; with require_alias every write must go through one")
        );

        // an index that really is missing is a different failure and keeps its
        // own reason, which is what tells an operator to create it
        let missing = json!({"error": {"type": "index_not_found_exception", "index": "orders",
                                       "reason": "no such index [orders]"}});
        assert_eq!(require_alias_refusal(&missing), None);
        assert_eq!(require_alias_refusal(&json!({"status": 201})), None);
    }

    /// A loopback listener standing in for OpenSearch: `answer` maps each
    /// request line (`"GET /_alias/acme-live"`) to the status and body it
    /// replies with, and the returned list records every line in the order
    /// it arrived.
    ///
    /// One read per request is enough: nothing sent here outgrows the buffer.
    async fn loopback_target(
        answer: fn(&str) -> (u16, &'static str),
    ) -> (String, std::sync::Arc<Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let url = format!("http://{}", listener.local_addr().expect("local address"));
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let record = std::sync::Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let record = std::sync::Arc::clone(&record);
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let mut words = head.lines().next().unwrap_or_default().split_whitespace();
                    let line = format!(
                        "{} {}",
                        words.next().unwrap_or_default(),
                        words.next().unwrap_or_default()
                    );
                    let (status, body) = answer(&line);
                    lock(&record).push(line);
                    let response = format!(
                        "HTTP/1.1 {status} Fake\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (url, seen)
    }

    fn loopback_sink(url: String, require_alias: bool) -> OpenSearchSink {
        OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::default(),
            require_alias,
        })
        .expect("a sink over plain http")
    }

    /// The request lines an `OpenSearchSink` sends to a loopback listener that
    /// answers every one of them with an empty, error-free bulk response.
    ///
    /// The flag goes on the request rather than on each action here, so a
    /// serialised action cannot show it and only the URL can.
    async fn request_lines_of_a_write(require_alias: bool, batch: Vec<LsnOp>) -> Vec<String> {
        let (url, seen) = loopback_target(|_| {
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}},{"delete":{"_id":"2","status":200}}]}"#,
            )
        })
        .await;
        let sink = loopback_sink(url, require_alias);
        sink.write(batch).await.expect("the fake accepts the batch");
        lock(&seen).clone()
    }

    #[tokio::test]
    async fn an_alias_lookup_the_target_refuses_stops_the_switch_before_anything_moves() {
        // a 403 is not "nobody holds it": reading it that way would add the
        // alias to the new index and leave it on the old one, so readers
        // would see both generations while the command reported success
        let (url, seen) = loopback_target(|line| {
            if line.starts_with("GET /_alias/") {
                (
                    403,
                    r#"{"error":{"type":"security_exception"},"status":403}"#,
                )
            } else {
                (200, r#"{"acknowledged":true}"#)
            }
        })
        .await;
        let sink = loopback_sink(url, false);
        let err = sink
            .switch_aliases(&[("acme-live".into(), "g2-events-acme".into())])
            .await
            .expect_err("a refused lookup is an error");
        assert!(err.to_string().contains("acme-live"), "{err}");
        assert!(err.to_string().contains("403"), "{err}");
        let seen = lock(&seen).clone();
        assert!(
            !seen.iter().any(|line| line.starts_with("POST /_aliases")),
            "nothing was switched: {seen:?}"
        );
    }

    #[tokio::test]
    async fn an_alias_nobody_holds_yet_is_only_added() {
        let (url, seen) = loopback_target(|line| {
            if line.starts_with("GET /_alias/") {
                (404, r#"{"error":"alias [acme-live] missing","status":404}"#)
            } else {
                (200, r#"{"acknowledged":true}"#)
            }
        })
        .await;
        let sink = loopback_sink(url, false);
        sink.switch_aliases(&[("acme-live".into(), "g2-events-acme".into())])
            .await
            .expect("a missing alias is the first switch, not a failure");
        assert_eq!(
            lock(&seen).clone(),
            vec![
                "GET /_alias/acme-live".to_string(),
                "POST /_aliases".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn switch_aliases_checks_write_guard_before_post_after_discovery() {
        let (url, seen) = loopback_target(|line| {
            if line.starts_with("GET /_alias/") {
                (404, r#"{"error":"alias [acme-live] missing","status":404}"#)
            } else {
                (200, r#"{"acknowledged":true}"#)
            }
        })
        .await;
        let sink = loopback_sink(url, false);
        let seen_for_guard = std::sync::Arc::clone(&seen);
        sink.set_write_guard(WriteGuard::from_check(move || {
            if lock(&seen_for_guard)
                .iter()
                .any(|line| line.starts_with("GET /_alias/"))
            {
                Err(CoreError::Sink("lease fenced before alias switch".into()))
            } else {
                Ok(())
            }
        }));
        let err = sink
            .switch_aliases(&[("acme-live".into(), "g2-events-acme".into())])
            .await
            .expect_err("fenced holder must not switch aliases after discovery");
        assert!(err.to_string().contains("fenced"), "{err}");
        let seen = lock(&seen).clone();
        assert!(
            !seen.iter().any(|line| line.starts_with("POST /_aliases")),
            "POST /_aliases must not be sent after fencing: {seen:?}"
        );
    }

    #[test]
    fn parse_gc_deletes_uses_minimum_and_never_assumes_default() {
        assert_eq!(
            parse_es_duration("60s"),
            Some(std::time::Duration::from_secs(60))
        );
        assert_eq!(
            parse_es_duration("500ms"),
            Some(std::time::Duration::from_millis(500))
        );
        assert_eq!(
            parse_es_duration("2m"),
            Some(std::time::Duration::from_secs(120))
        );
        assert_eq!(
            parse_es_duration("0s"),
            Some(std::time::Duration::from_secs(0))
        );
        assert_eq!(parse_es_duration("bad"), None);

        let body = json!({
            "events-a": {"settings": {"index": {"gc_deletes": "30s"}}},
            "events-b": {"defaults": {"index": {"gc_deletes": "10s"}}}
        });
        assert_eq!(
            parse_gc_deletes(&body),
            Some(std::time::Duration::from_secs(10))
        );
        // If any index omits gc_deletes even with include_defaults=true,
        // refuse to assume 60s so callers take the lease.
        let missing = json!({
            "events-a": {"settings": {"index": {"gc_deletes": "30s"}}},
            "events-b": {"settings": {"index": {}}}
        });
        assert_eq!(parse_gc_deletes(&missing), None);
        assert_eq!(parse_gc_deletes(&json!({})), None);
    }

    async fn write_a_tenant_events_live(
        answer: fn(&str) -> (u16, &'static str),
    ) -> (Result<SinkAck, CoreError>, Vec<String>) {
        let (url, seen) = loopback_target(answer).await;
        let sink = loopback_sink(url, false);
        sink.ensure_ready(&[IndexSpec {
            name: "events-*".into(),
            mapping: None,
            pattern: true,
        }])
        .await
        .expect("a template is recorded");
        let written = sink
            .write(vec![LsnOp {
                position: crate::test_position(1),
                op: DocumentOp::Upsert {
                    index: "events-events-live".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"n": 1}),
                    version: None,
                    pipeline: None,
                    alias: Some("events-live-events-live".into()),
                },
            }])
            .await;
        let seen = lock(&seen).clone();
        (written, seen)
    }

    #[tokio::test]
    async fn a_row_whose_index_is_the_name_of_an_alias_halts_before_writing_through_it() {
        // tenant `events` made `events-events` with the alias
        // `events-events-live`; `HEAD` answers 200 for that alias as for an
        // index, so tenant `events-live` would be filed in the other tenant's
        let (written, seen) = write_a_tenant_events_live(|line| match line {
            "GET /_alias/events-events-live" => (
                200,
                r#"{"events-events":{"aliases":{"events-events-live":{}}}}"#,
            ),
            "POST /_bulk" => (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":200}}]}"#,
            ),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        let err = written.expect_err("an alias is not an index the row may be filed in");
        assert!(err.to_string().contains("events-events-live"), "{err}");
        assert!(
            !seen.iter().any(|line| line.starts_with("POST /_bulk")),
            "nothing reached the index behind the alias: {seen:?}"
        );
    }

    #[tokio::test]
    async fn an_index_deleted_while_the_pipeline_runs_is_created_again_with_its_alias() {
        // the target answers 404 for events-acme at every look: it was
        // dropped after the first batch created it, and the target would
        // otherwise auto-create it bare for the second batch's upsert
        let (url, seen) = loopback_target(|line| match line {
            "HEAD /events-acme" => (404, ""),
            "POST /_bulk" => (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#,
            ),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        let sink = loopback_sink(url, false);
        sink.ensure_ready(&[IndexSpec {
            name: "events-*".into(),
            mapping: None,
            pattern: true,
        }])
        .await
        .expect("a template is recorded");
        for _ in 0..2 {
            sink.write(vec![upsert_into("events-acme", Some("acme-live"))])
                .await
                .expect("written");
        }
        let seen = lock(&seen).clone();
        let after_ready = seen
            .iter()
            .skip_while(|line| !line.starts_with("HEAD /events-acme"))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            after_ready,
            [
                "HEAD /events-acme",
                "PUT /events-acme",
                "POST /_bulk",
                "HEAD /events-acme",
                "PUT /events-acme",
                "POST /_bulk"
            ],
            "{seen:?}"
        );
    }

    #[tokio::test]
    async fn a_row_whose_index_already_exists_is_written_to_it() {
        let (written, seen) = write_a_tenant_events_live(|line| match line {
            "GET /_alias/events-events-live" => (404, r#"{"status":404}"#),
            "POST /_bulk" => (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":200}}]}"#,
            ),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        written.expect("an existing index is the row's own");
        assert!(
            seen.iter().any(|line| line.starts_with("POST /_bulk")),
            "{seen:?}"
        );
    }

    fn an_upsert_and_a_delete() -> Vec<LsnOp> {
        vec![
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Upsert {
                    index: "users".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"id": 1}),
                    version: Some(0x2A),
                    pipeline: None,
                    alias: None,
                },
            },
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Delete {
                    index: "users".into(),
                    id: "2".into(),
                    routing: None,
                    version: Some(0x2A),
                    alias: None,
                },
            },
        ]
    }

    #[tokio::test]
    async fn every_bulk_action_of_a_write_is_told_to_require_an_alias() {
        let lines = request_lines_of_a_write(true, an_upsert_and_a_delete()).await;
        assert_eq!(
            lines,
            vec!["POST /_bulk?require_alias=true".to_string()],
            "one request carries the flag for the upsert and the delete alike"
        );
    }

    #[tokio::test]
    async fn a_target_nobody_asked_to_require_an_alias_sends_what_it_always_sent() {
        let lines = request_lines_of_a_write(false, an_upsert_and_a_delete()).await;
        assert_eq!(lines, vec!["POST /_bulk".to_string()]);
    }

    #[tokio::test]
    async fn a_checkpoint_under_the_shared_document_is_not_read() {
        use pg2osync_core::checkpoint::{SOURCE_MYSQL, StreamId};
        // nothing writes the shared document any more, so nothing may resume
        // from it either, even when it holds a complete current-layout one
        let (url, seen) = loopback_target(|line| {
            if line.ends_with("/_doc/default") {
                (
                    200,
                    r#"{"found":true,"_source":{"source":"mysql","stream":"424242",
                        "slot_name":"424242","publication":"","position":"binlog.000001:4",
                        "ordering":"0000000100000004","schema_version":3}}"#,
                )
            } else {
                (404, r#"{"found":false}"#)
            }
        })
        .await;
        let sink = loopback_sink(url, false);
        let stream = StreamId {
            source: SOURCE_MYSQL.into(),
            stream: "424242".into(),
            publication: String::new(),
        };
        assert_eq!(sink.read_checkpoint(&stream).await.unwrap(), None);
        assert_eq!(
            lock(&seen).clone(),
            vec![format!("GET /{META_INDEX}/_doc/mysql-424242")]
        );
    }

    /// `_source` as 1.5.2 wrote it for MySQL server 424242.
    const MYSQL_1X_HIT: &str = r#"{"found":true,"_source":{"source":"mysql","stream":"424242",
        "slot_name":"424242","publication":"","position":"binlog.000004:1234;base=1099511627776",
        "token":1116691498194,"instance_id":"","updated_at_epoch":1700000000,"schema_version":2}}"#;

    #[tokio::test]
    async fn a_1x_checkpoint_under_the_stream_document_is_read_as_text() {
        let (url, seen) = loopback_target(|line| {
            if line.ends_with("/_doc/mysql-424242") {
                (200, MYSQL_1X_HIT)
            } else {
                (404, r#"{"found":false}"#)
            }
        })
        .await;
        let sink = loopback_sink(url, false);
        assert_eq!(
            sink.read_legacy_position_text(&mysql_stream())
                .await
                .unwrap()
                .as_deref(),
            Some("binlog.000004:1234;base=1099511627776")
        );
        assert_eq!(
            lock(&seen).clone(),
            vec![format!("GET /{META_INDEX}/_doc/mysql-424242")]
        );
    }

    #[tokio::test]
    async fn a_1x_checkpoint_under_the_shared_document_is_read_as_text() {
        let (url, seen) = loopback_target(|line| {
            if line.ends_with("/_doc/default") {
                (200, MYSQL_1X_HIT)
            } else {
                (404, r#"{"found":false}"#)
            }
        })
        .await;
        let sink = loopback_sink(url, false);
        assert_eq!(
            sink.read_legacy_position_text(&mysql_stream())
                .await
                .unwrap()
                .as_deref(),
            Some("binlog.000004:1234;base=1099511627776")
        );
        assert_eq!(
            lock(&seen).clone(),
            vec![
                format!("GET /{META_INDEX}/_doc/mysql-424242"),
                format!("GET /{META_INDEX}/_doc/default"),
            ]
        );
        let other = pg2osync_core::checkpoint::StreamId {
            stream: "7".into(),
            ..mysql_stream()
        };
        assert_eq!(sink.read_legacy_position_text(&other).await.unwrap(), None);
    }

    #[tokio::test]
    async fn no_1x_checkpoint_anywhere_is_none_and_an_unreadable_one_is_an_error() {
        let (url, _) = loopback_target(|_| (404, r#"{"found":false}"#)).await;
        let sink = loopback_sink(url, false);
        assert_eq!(
            sink.read_legacy_position_text(&mysql_stream())
                .await
                .unwrap(),
            None
        );
        // carrying on as though there were none would version below what 1.x
        // already wrote, which is the staleness this read exists to prevent
        let (url, _) = loopback_target(|_| (500, r#"{"error":"boom"}"#)).await;
        let sink = loopback_sink(url, false);
        assert!(
            sink.read_legacy_position_text(&mysql_stream())
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use std::cell::Cell;
    use std::time::Duration;

    fn policy(max_attempts: u32, max_elapsed_ms: Option<u64>) -> RetryPolicy {
        RetryPolicy::new(max_attempts, 500, max_elapsed_ms)
    }

    #[test]
    fn without_a_ceiling_the_attempt_count_is_the_only_limit() {
        let policy = policy(3, None);
        assert_eq!(
            policy.backoff_after(1, Duration::from_secs(3600)),
            Ok(Duration::from_millis(500))
        );
        assert_eq!(
            policy.backoff_after(2, Duration::ZERO),
            Ok(Duration::from_secs(1))
        );
        assert_eq!(
            policy.backoff_after(3, Duration::ZERO),
            Err(RetryLimit::Attempts)
        );
    }

    #[test]
    fn the_ceiling_ends_the_loop_while_attempts_are_left() {
        let policy = policy(100, Some(2_000));
        assert_eq!(
            policy.backoff_after(1, Duration::ZERO),
            Ok(Duration::from_millis(500))
        );
        assert_eq!(
            policy.backoff_after(4, Duration::from_millis(1_900)),
            Ok(Duration::from_millis(100)),
            "the last wait is clipped to what is left of the ceiling"
        );
        assert_eq!(
            policy.backoff_after(5, Duration::from_millis(2_000)),
            Err(RetryLimit::Elapsed)
        );
    }

    #[test]
    fn a_reloaded_policy_is_read_by_the_next_wait() {
        // The sink is behind an Arc by the time an operator changes their
        // mind, so the budget has to be readable through `&self` and change
        // under a loop that is already running.
        let policy = policy(3, None);
        assert_eq!(
            policy.backoff_after(3, Duration::ZERO),
            Err(RetryLimit::Attempts)
        );
        policy.set(10, 100, Some(5_000));
        assert_eq!(
            policy.backoff_after(3, Duration::ZERO),
            Ok(Duration::from_millis(400)),
            "the attempt that was out of budget now has one, at the new backoff"
        );
        assert_eq!(policy.max_elapsed_ms(), Some(5_000));
        policy.set(10, 100, None);
        assert_eq!(policy.max_elapsed_ms(), None, "the ceiling can be removed");
        // a floor of one, so a reload cannot turn retrying off by accident
        policy.set(0, 0, None);
        assert_eq!(policy.max_attempts(), 1);
        assert_eq!(policy.base_backoff_ms(), 1);
    }

    #[test]
    fn a_huge_backoff_cannot_overflow_into_a_short_wait() {
        let policy = RetryPolicy::new(100, u64::MAX, None);
        assert_eq!(policy.backoff_after(5, Duration::ZERO), Ok(MAX_BACKOFF));
    }

    /// A request that never succeeds, so only the policy can end the loop.
    async fn always_transient(retry: &RetryPolicy) -> CoreError {
        let tries = Cell::new(0u32);
        let error = retry_transient(retry, || {
            tries.set(tries.get() + 1);
            std::future::ready(Err::<(), _>(CoreError::SinkTransient(
                "target unreachable".into(),
            )))
        })
        .await
        .expect_err("nothing ever succeeds");
        assert!(tries.get() > 1, "it did retry");
        error
    }

    #[tokio::test(start_paused = true)]
    async fn attempts_run_out_first_and_the_error_says_so() {
        let error = always_transient(&policy(4, Some(3_600_000))).await;
        let message = error.to_string();
        assert!(message.contains("retry_max"), "{message}");
        assert!(!message.contains("retry_max_elapsed_ms"), "{message}");
        assert!(message.contains("after 4 attempts"), "{message}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_ceiling_runs_out_first_and_the_error_says_so() {
        let error = always_transient(&policy(1_000, Some(4_000))).await;
        let message = error.to_string();
        assert!(message.contains("retry_max_elapsed_ms"), "{message}");
        assert!(message.contains("over 4.0s"), "{message}");
        assert!(
            matches!(error, CoreError::SinkTransient(_)),
            "the failure is still a transient one"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanent_failure_is_returned_untouched() {
        let error = retry_transient(&policy(10, Some(10_000)), || {
            std::future::ready(Err::<(), _>(CoreError::Sink("mapping refuses it".into())))
        })
        .await
        .expect_err("it cannot succeed");
        assert_eq!(error.to_string(), "sink error: mapping refuses it");
    }

    async fn queued_target(
        responses: Vec<(u16, String)>,
    ) -> (String, std::sync::Arc<Mutex<Vec<(String, String)>>>) {
        use std::collections::VecDeque;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let queue = std::sync::Arc::new(Mutex::new(VecDeque::from(responses)));
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let record = std::sync::Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let queue = std::sync::Arc::clone(&queue);
                let record = std::sync::Arc::clone(&record);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let (line, body) = loop {
                        let Ok(n) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                            continue;
                        };
                        let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                        let len = head
                            .lines()
                            .find_map(|l| {
                                l.split_once(':')
                                    .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                            })
                            .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if buf.len() - end - 4 >= len {
                            let mut words =
                                head.lines().next().unwrap_or_default().split_whitespace();
                            let line = format!(
                                "{} {}",
                                words.next().unwrap_or_default(),
                                words.next().unwrap_or_default()
                            );
                            let sent =
                                String::from_utf8_lossy(&buf[end + 4..end + 4 + len]).into_owned();
                            break (line, sent);
                        }
                    };
                    lock(&record).push((line, body));
                    let (status, resp_body) =
                        lock(&queue).pop_front().unwrap_or((500, "{}".to_string()));
                    let response = format!(
                        "HTTP/1.1 {status} Fake\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (url, seen)
    }

    fn two_upserts() -> Vec<LsnOp> {
        vec![
            LsnOp {
                position: crate::test_position(1),
                op: DocumentOp::Upsert {
                    index: "users".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"id": 1}),
                    version: Some(1),
                    pipeline: None,
                    alias: None,
                },
            },
            LsnOp {
                position: crate::test_position(2),
                op: DocumentOp::Upsert {
                    index: "users".into(),
                    id: "2".into(),
                    routing: None,
                    doc: json!({"id": 2}),
                    version: Some(2),
                    pipeline: None,
                    alias: None,
                },
            },
        ]
    }

    #[tokio::test]
    async fn bulk_rejects_non_2xx_and_malformed_2xx_responses() {
        let cases: Vec<(u16, &str)> = vec![
            (401, "Unauthorized"),
            (401, r#"{"error":{"type":"security_exception"}}"#),
            (403, r#"{"error":{"type":"security_exception"}}"#),
            (404, r#"{"error":{"type":"index_not_found_exception"}}"#),
            (200, r#"{"items":[]}"#),
            (
                200,
                r#"{"errors":"false","items":[{"index":{"_id":"1","status":201}},{"index":{"_id":"2","status":201}}]}"#,
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#,
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}},{"index":{"_id":"2","status":500}}]}"#,
            ),
            (
                200,
                r#"{"errors":true,"items":[{"index":{"_id":"1","status":201}},{"index":{"_id":"2","status":403,"error":{"type":"security_exception"}}}]}"#,
            ),
        ];
        for (status, body) in cases {
            let (url, _) = queued_target(vec![(status, body.to_string())]).await;
            let sink = OpenSearchSink::new(OpenSearchSinkConfig {
                url,
                username: None,
                password: None,
                tls_verify: true,
                sslrootcert: None,
                retry: RetryPolicy::new(1, 1, None),
                require_alias: false,
            })
            .unwrap();
            let res = sink.write(two_upserts()).await;
            assert!(
                res.is_err(),
                "status {status} body {body} was treated as written: {res:?}"
            );
        }
    }

    #[tokio::test]
    async fn bulk_413_splits_batch_in_order_and_refuses_oversized_single_doc() {
        let (url, seen) = queued_target(vec![
            (
                413,
                r#"{"error":{"type":"content_too_long_exception"}}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"2","status":201}}]}"#.into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let ack = sink
            .write(two_upserts())
            .await
            .expect("split halves succeed");
        assert!(ack.rejected.is_empty());
        assert_eq!(ack.max_position, crate::test_position(2));
        let sent = lock(&seen).clone();
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert!(
            sent[1].1.contains("\"id\":1"),
            "first half first: {:?}",
            sent[1].1
        );
        assert!(
            sent[2].1.contains("\"id\":2"),
            "second half second: {:?}",
            sent[2].1
        );

        let (url, _) = queued_target(vec![(413, String::new())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let ack = sink
            .write(vec![two_upserts().remove(0)])
            .await
            .expect("single 413 becomes a permanent rejection");
        assert_eq!(ack.rejected.len(), 1);
        assert_eq!(ack.rejected[0].doc_id, "1");
    }

    #[tokio::test]
    async fn bulk_400_splits_batch_and_isolates_bad_document() {
        let (url, seen) = queued_target(vec![
            (
                400,
                r#"{"error":{"type":"invalid_index_name_exception","reason":"bad index"}}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#.into(),
            ),
            (
                400,
                r#"{"error":{"type":"invalid_index_name_exception","reason":"bad index"}}"#.into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let ack = sink
            .write(two_upserts())
            .await
            .expect("top-level 400 splits until the bad document stands alone");
        assert_eq!(ack.rejected.len(), 1);
        assert_eq!(ack.rejected[0].doc_id, "2");
        assert!(
            ack.rejected[0]
                .reason
                .contains("invalid_index_name_exception"),
            "unexpected reason: {}",
            ack.rejected[0].reason
        );
        let sent = lock(&seen).clone();
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert!(sent[1].1.contains("\"id\":1"), "{:?}", sent[1].1);
        assert!(sent[2].1.contains("\"id\":2"), "{:?}", sent[2].1);
    }

    #[tokio::test]
    async fn opensearch_non_bulk_endpoints_do_not_treat_errors_or_missing_fields_as_empty() {
        let (url, _) = queued_target(vec![(403, r#"{"error":"forbidden"}"#.into())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(sink.index_exists("users").await.is_err());

        let (url, _) = queued_target(vec![(500, r#"{"error":"boom"}"#.into())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(sink.list_rejects(10).await.is_err());

        let (url, _) = queued_target(vec![(200, r#"{"ok":true}"#.into())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "s".into(),
            publication: "p".into(),
        };
        assert!(sink.read_checkpoint(&stream).await.is_err());

        let (url, _) = queued_target(vec![(401, r#"{"error":"unauthorized"}"#.into())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(matches!(
            sink.write(two_upserts()).await,
            Err(CoreError::SinkAuth(_))
        ));

        let (url, seen) = queued_target(vec![
            (401, r#"{"error":"expired"}"#.into()),
            (200, r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}},{"index":{"_id":"2","status":201}}]}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(3, 1, None),
            require_alias: false,
        })
        .unwrap();
        let events = std::sync::Arc::new(Mutex::new(Vec::new()));
        let rec = std::sync::Arc::clone(&events);
        sink.set_auth_error_observer(std::sync::Arc::new(move |err| {
            lock(&rec).push(err.is_some());
        }));
        let ack = sink
            .write(two_upserts())
            .await
            .expect("retry recovers after 401");
        assert_eq!(ack.max_position, crate::test_position(2));
        assert_eq!(lock(&seen).len(), 2);
        assert_eq!(lock(&events).clone(), vec![true, false]);

        let (url, _) = queued_target(vec![(200, r#"{"docs":[]}"#.into())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(
            sink.get_documents("users", &[("1".into(), None)])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn truncate_and_cascade_fail_on_bad_search_or_failed_delete_items() {
        let bad_searches: Vec<(u16, &str)> = vec![
            (503, r#"{"error":"unavailable"}"#),
            (
                200,
                r#"{"timed_out":true,"_shards":{"failed":0},"hits":{"hits":[]}}"#,
            ),
            (
                200,
                r#"{"timed_out":false,"_shards":{"failed":1},"hits":{"hits":[]}}"#,
            ),
            (200, r#"{"timed_out":false,"_shards":{"failed":0}}"#),
        ];
        for (status, body) in bad_searches {
            let (url, _) = queued_target(vec![
                (
                    200,
                    r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
                ),
                (status, body.to_string()),
            ])
            .await;
            let sink = OpenSearchSink::new(OpenSearchSinkConfig {
                url,
                username: None,
                password: None,
                tls_verify: true,
                sslrootcert: None,
                retry: RetryPolicy::new(1, 1, None),
                require_alias: false,
            })
            .unwrap();
            let res = sink.truncate_index("orders", Some(10), None).await;
            assert!(
                res.is_err(),
                "truncate succeeded on search {status} {body}: {res:?}"
            );

            let (url, _) = queued_target(vec![
                (
                    200,
                    r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
                ),
                (status, body.to_string()),
            ])
            .await;
            let sink = OpenSearchSink::new(OpenSearchSinkConfig {
                url,
                username: None,
                password: None,
                tls_verify: true,
                sslrootcert: None,
                retry: RetryPolicy::new(1, 1, None),
                require_alias: false,
            })
            .unwrap();
            let res = sink
                .delete_children("orders", "relation", "customer", "7", Some(10))
                .await;
            assert!(
                res.is_err(),
                "cascade succeeded on search {status} {body}: {res:?}"
            );
        }

        // All deletes returning 429 must NOT terminate the loop as success.
        let (url, _) = queued_target(vec![
            (200, r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into()),
            (
                200,
                r#"{"timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"}]}}"#.into(),
            ),
            (
                200,
                r#"{"errors":true,"items":[{"delete":{"_id":"1","status":429,"error":{"type":"es_rejected_execution_exception"}}}]}"#.into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(sink.truncate_index("orders", Some(10), None).await.is_err());

        let (url, _) = queued_target(vec![
            (200, r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into()),
            (
                200,
                r#"{"timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"}]}}"#.into(),
            ),
            (
                200,
                r#"{"errors":true,"items":[{"delete":{"_id":"1","status":429,"error":{"type":"es_rejected_execution_exception"}}}]}"#.into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(
            sink.delete_children("orders", "relation", "customer", "7", Some(10))
                .await
                .is_err()
        );

        // Unversioned delete_by_query with failures must fail too.
        let (url, _) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                200,
                r#"{"timed_out":false,"failures":[{"status":429}]}"#.into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(sink.truncate_index("orders", None, None).await.is_err());

        // Proven version conflict and absent documents count as done across scroll.
        let (url, _) = queued_target(vec![
            (200, r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into()),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"},{"_index":"orders","_id":"2"}]}}"#.into(),
            ),
            (
                200,
                r#"{"errors":true,"items":[{"delete":{"_id":"1","status":409,"error":{"type":"version_conflict_engine_exception"}}},{"delete":{"_id":"2","status":404,"result":"not_found"}}]}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[]}}"#.into(),
            ),
            (200, r#"{"succeeded":true,"num_freed":1}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        sink.truncate_index("orders", Some(10), None)
            .await
            .expect("proven conflict and absent doc count as done");
    }

    #[tokio::test]
    async fn guarded_scan_and_conditional_delete_protect_changed_docs() {
        let (url, seen) = queued_target(vec![
            (
                200,
                r#"{"timed_out":false,"_shards":{"failed":0},"hits":{"hits":[
                    {"_id":"1","sort":[1],"_routing":"acme","_seq_no":7,"_primary_term":2}
                ]}}"#
                .into(),
            ),
            (
                200,
                r#"{"errors":true,"items":[
                    {"delete":{"_id":"1","status":409,"error":{"type":"version_conflict_engine_exception"}}}
                ]}"#
                .into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let page = sink
            .scan_keys_guarded("orders", "id", None, None, 10)
            .await
            .expect("guarded scan");
        assert_eq!(page[0].concurrency, Some((7, 2)));
        let outcome = sink
            .delete_if_unchanged(vec![ConditionalDelete {
                index: "orders".into(),
                id: page[0].id.clone(),
                routing: page[0].routing.clone(),
                if_seq_no: 7,
                if_primary_term: 2,
            }])
            .await
            .expect("conflict spares changed doc");
        assert_eq!(outcome.deleted, 0);
        assert_eq!(outcome.conflicts, 1);
        assert!(outcome.rejected.is_empty());
        let recorded = lock(&seen).clone();
        assert!(recorded[0].1.contains("\"seq_no_primary_term\":true"));
        assert!(recorded[1].1.contains("\"if_seq_no\":7"));
        assert!(recorded[1].1.contains("\"if_primary_term\":2"));
        assert!(recorded[1].1.contains("\"routing\":\"acme\""));
    }

    #[tokio::test]
    async fn lease_cas_uses_op_type_create_and_seq_no_primary_term() {
        let (url, seen) = queued_target(vec![
            (404, r#"{"found":false}"#.into()),
            (200, r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into()),
            (201, r#"{"result":"created","_seq_no":9,"_primary_term":3}"#.into()),
            (
                200,
                r#"{"found":true,"_seq_no":9,"_primary_term":3,"_source":{"source":"postgres","stream":"s","publication":"p","lease_run":"r1","lease_counter":1,"lease_interval_ms":5000,"instance_id":"h","updated_at_epoch":1}}"#
                    .into(),
            ),
            (200, r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into()),
            (409, r#"{"error":{"type":"version_conflict_engine_exception"}}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "s".into(),
            publication: "p".into(),
        };
        let (absent, token) = sink.read_lease_guarded(&stream).await.expect("absent");
        assert!(absent.is_none());
        assert!(token.is_none());
        let lease = Lease {
            stream: stream.clone(),
            run: "r1".into(),
            counter: 1,
            interval_ms: 5000,
            holder: "h".into(),
            refreshed_at_epoch: 1,
            released: false,
        };
        let created = sink
            .write_lease_if_unchanged(&lease, None)
            .await
            .expect("create");
        assert_eq!(
            created,
            Some(LeaseToken::SeqNo {
                seq_no: 9,
                primary_term: 3
            })
        );
        let (found, token) = sink.read_lease_guarded(&stream).await.expect("present");
        assert_eq!(found.unwrap().run, "r1");
        assert_eq!(
            token,
            Some(LeaseToken::SeqNo {
                seq_no: 9,
                primary_term: 3
            })
        );
        assert!(
            sink.write_lease_if_unchanged(&lease, token.as_ref())
                .await
                .expect("conflict")
                .is_none()
        );
        let recorded = lock(&seen).clone();
        assert!(
            recorded[2].0.contains("op_type=create"),
            "{:?}",
            recorded[2].0
        );
        assert!(
            recorded[5].0.contains("if_seq_no=9") && recorded[5].0.contains("if_primary_term=3"),
            "{:?}",
            recorded[5].0
        );
    }

    #[tokio::test]
    async fn truncate_and_cascade_scan_past_page_of_only_newer_docs() {
        let (url, seen) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"new-1"}]}}"#.into(),
            ),
            (
                200,
                r#"{"errors":true,"items":[{"delete":{"_id":"new-1","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"old-1"}]}}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"delete":{"_id":"old-1","status":200,"result":"deleted"}}]}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[]}}"#.into(),
            ),
            (200, r#"{"succeeded":true,"num_freed":1}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        sink.truncate_index("orders", Some(10), None)
            .await
            .expect("truncate must walk past newer page");
        let recorded = lock(&seen).clone();
        assert!(
            recorded.iter().any(|(_, b)| b.contains("old-1")),
            "old-1 on page 2 must be deleted even though page 1 deleted 0: {recorded:?}"
        );
    }

    #[tokio::test]
    async fn pre_cascade_refresh_fails_on_failed_shards() {
        let (url, seen) = queued_target(vec![(
            200,
            r#"{"_shards":{"total":2,"successful":1,"failed":1}}"#.into(),
        )])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let err = sink
            .delete_children("orders", "relation", "customer", "7", Some(10))
            .await
            .expect_err("refresh with _shards.failed > 0 must fail before cascade search");
        assert!(err.to_string().contains("shard"), "{err}");
        assert_eq!(
            lock(&seen).len(),
            1,
            "must not issue search after failed refresh"
        );
    }

    #[tokio::test]
    async fn metadata_writes_reject_empty_or_html_200() {
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "s".into(),
            publication: "p".into(),
        };
        let ckpt = Checkpoint {
            stream: stream.clone(),
            ordering: Position::from_bytes([1]),
            position: "0/1".into(),
            generation: None,
        };
        for body in ["", "<html>ok</html>"] {
            let (url, _) = queued_target(vec![
                (
                    200,
                    r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
                ),
                (200, body.to_string()),
            ])
            .await;
            let sink = OpenSearchSink::new(OpenSearchSinkConfig {
                url,
                username: None,
                password: None,
                tls_verify: true,
                sslrootcert: None,
                retry: RetryPolicy::new(1, 1, None),
                require_alias: false,
            })
            .unwrap();
            assert!(
                sink.write_checkpoint(&ckpt).await.is_err(),
                "write_checkpoint must reject 200 body {body:?}"
            );
        }
        let (url, _) = queued_target(vec![(200, String::new())]).await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        assert!(sink.clear_reject("old-id").await.is_err());
    }

    #[test]
    fn reject_doc_id_avoids_punctuation_collisions() {
        let a = reject_doc_id("orders", "a:b");
        let b = reject_doc_id("orders", "a/b");
        assert_ne!(a, b, "a:b and a/b must not collide on the same reject key");
        assert_eq!(
            reject_doc_id("orders", "a:b"),
            a,
            "same document must map to the same key so newer refusal replaces older"
        );
        let mk = |routing: Option<&str>, is_delete: bool| Rejection {
            index: "orders".into(),
            doc_id: "1".into(),
            reason: "bad".into(),
            position: None,
            source_table: None,
            op: if is_delete {
                DocumentOp::Delete {
                    index: "orders".into(),
                    id: "1".into(),
                    routing: routing.map(str::to_string),
                    version: Some(1),
                    alias: None,
                }
            } else {
                DocumentOp::Upsert {
                    index: "orders".into(),
                    id: "1".into(),
                    routing: routing.map(str::to_string),
                    doc: json!({"id": 1}),
                    version: Some(1),
                    pipeline: None,
                    alias: None,
                }
            },
        };
        assert_ne!(
            reject_key_for(&mk(Some("a"), false)),
            reject_key_for(&mk(Some("b"), false))
        );
        assert_ne!(
            reject_key_for(&mk(Some("a"), false)),
            reject_key_for(&mk(Some("a"), true))
        );
        assert_eq!(
            reject_key_for(&mk(Some("a"), false)),
            reject_key_for(&mk(Some("a"), false))
        );
        // Old 2.0.1 entry remains readable/replayable with its original id.
        let legacy = reject_from_doc(
            "orders-1",
            &json!({
                "index": "orders",
                "doc_id": "1",
                "reason": "old",
                "ordering": null,
                "action": "upsert",
                "document": {"id": 1},
                "version": 1,
                "at_epoch": 123
            }),
        )
        .expect("legacy 2.0.1 reject entry must stay readable");
        assert_eq!(legacy.id, "orders-1");
    }

    #[test]
    fn bulk_409_requires_matching_op_and_external_version() {
        let upsert_v1 = LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "1".into(),
                routing: None,
                doc: json!({"id": 1}),
                version: Some(1),
                pipeline: None,
                alias: None,
            },
        };
        let upsert_unversioned = LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "1".into(),
                routing: None,
                doc: json!({"id": 1}),
                version: None,
                pipeline: None,
                alias: None,
            },
        };
        let wrong_id = json!({
            "errors": true,
            "items": [{
                "index": {
                    "_id": "wrong-id",
                    "status": 409,
                    "error": {"type": "version_conflict_engine_exception", "reason": "conflict"}
                }
            }]
        });
        assert!(
            parse_bulk_response(200, &wrong_id, std::slice::from_ref(&upsert_v1), 0, true).is_err()
        );
        let matching = json!({
            "errors": true,
            "items": [{
                "index": {
                    "_id": "1",
                    "status": 409,
                    "error": {"type": "version_conflict_engine_exception", "reason": "conflict"}
                }
            }]
        });
        assert!(parse_bulk_response(200, &matching, &[upsert_unversioned], 0, true).is_err());
        let wrong_action = json!({
            "errors": true,
            "items": [{
                "delete": {
                    "_id": "1",
                    "status": 409,
                    "error": {"type": "version_conflict_engine_exception", "reason": "conflict"}
                }
            }]
        });
        assert!(
            parse_bulk_response(
                200,
                &wrong_action,
                std::slice::from_ref(&upsert_v1),
                0,
                true
            )
            .is_err()
        );
        assert!(matches!(
            parse_bulk_response(200, &matching, &[upsert_v1], 0, true),
            Ok(BulkAttempt::Ok { permanent, .. }) if permanent.is_empty()
        ));
    }

    #[test]
    fn bulk_success_and_absent_reject_wrong_action_or_id() {
        let upsert = LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "42".into(),
                routing: None,
                doc: json!({"id": 42}),
                version: Some(1),
                pipeline: None,
                alias: None,
            },
        };
        let delete = LsnOp {
            position: None,
            op: DocumentOp::Delete {
                index: "orders".into(),
                id: "42".into(),
                routing: None,
                version: Some(1),
                alias: None,
            },
        };
        let wrong_both = json!({
            "errors": false,
            "items": [{"delete": {"_id": "99", "status": 200}}]
        });
        assert!(
            parse_bulk_response(200, &wrong_both, std::slice::from_ref(&upsert), 0, true).is_err()
        );
        let wrong_action = json!({
            "errors": false,
            "items": [{"delete": {"_id": "42", "status": 200}}]
        });
        assert!(
            parse_bulk_response(200, &wrong_action, std::slice::from_ref(&upsert), 0, true)
                .is_err()
        );
        let wrong_id = json!({
            "errors": false,
            "items": [{"index": {"_id": "99", "status": 200}}]
        });
        assert!(parse_bulk_response(200, &wrong_id, &[upsert], 0, true).is_err());
        let wrong_absent_id = json!({
            "errors": true,
            "items": [{"delete": {"_id": "99", "status": 404, "result": "not_found"}}]
        });
        assert!(
            parse_bulk_response(
                200,
                &wrong_absent_id,
                std::slice::from_ref(&delete),
                0,
                true
            )
            .is_err()
        );
        let matching_absent = json!({
            "errors": true,
            "items": [{"delete": {"_id": "42", "status": 404, "result": "not_found"}}]
        });
        assert!(matches!(
            parse_bulk_response(200, &matching_absent, &[delete], 0, true),
            Ok(BulkAttempt::Ok { permanent, .. }) if permanent.is_empty()
        ));
    }

    #[tokio::test]
    async fn bulk_split_stops_when_write_guard_fences_between_halves() {
        let fenced = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (url, seen) = queued_target(vec![
            (
                413,
                r#"{"error":{"type":"content_too_long_exception"}}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"2","status":201}}]}"#.into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(2, 1, None),
            require_alias: false,
        })
        .unwrap();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let f = fenced.clone();
        let c = calls.clone();
        sink.set_write_guard(WriteGuard::from_check(move || {
            let n = c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n >= 4 || f.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(CoreError::SinkTransient("lease fenced".into()));
            }
            Ok(())
        }));
        let batch = vec![
            LsnOp {
                position: Some(Position::from_bytes([1])),
                op: DocumentOp::Upsert {
                    index: "orders".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"id": 1}),
                    version: Some(1),
                    pipeline: None,
                    alias: None,
                },
            },
            LsnOp {
                position: Some(Position::from_bytes([2])),
                op: DocumentOp::Upsert {
                    index: "orders".into(),
                    id: "2".into(),
                    routing: None,
                    doc: json!({"id": 2}),
                    version: Some(2),
                    pipeline: None,
                    alias: None,
                },
            },
        ];
        let err = sink
            .write(batch)
            .await
            .expect_err("second half must not run after guard fences");
        assert!(err.to_string().contains("lease fenced"), "{err}");
        assert_eq!(
            lock(&seen).len(),
            2,
            "only original 413 and first half should be sent"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn run_guarded_allows_60s_write_while_lease_valid_and_cancels_when_lost() {
        let (lost_tx, lost_rx) = tokio::sync::watch::channel(false);
        let guard: Mutex<Option<WriteGuard>> = Mutex::new(Some(WriteGuard::new(
            || Ok(()),
            move || {
                let mut rx = lost_rx.clone();
                Box::pin(async move {
                    while !*rx.borrow_and_update() {
                        if rx.changed().await.is_err() {
                            return CoreError::SinkTransient("guard dropped".into());
                        }
                    }
                    CoreError::SinkTransient("lease fenced".into())
                })
            },
        )));
        let task = tokio::spawn(async move {
            run_guarded(&guard, async {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                Ok::<_, CoreError>(())
            })
            .await
        });
        for _ in 0..61 {
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        task.await
            .unwrap()
            .expect("60s healthy request must not be cut off while lease remains valid");
        drop(lost_tx);

        let (lost_tx, lost_rx) = tokio::sync::watch::channel(false);
        let guard: Mutex<Option<WriteGuard>> = Mutex::new(Some(WriteGuard::new(
            || Ok(()),
            move || {
                let mut rx = lost_rx.clone();
                Box::pin(async move {
                    while !*rx.borrow_and_update() {
                        if rx.changed().await.is_err() {
                            return CoreError::SinkTransient("guard dropped".into());
                        }
                    }
                    CoreError::SinkTransient("lease fenced".into())
                })
            },
        )));
        let doomed = tokio::spawn(async move {
            run_guarded(&guard, std::future::pending::<Result<(), CoreError>>()).await
        });
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        tokio::task::yield_now().await;
        lost_tx.send_replace(true);
        let err = doomed
            .await
            .unwrap()
            .expect_err("lost lease must cancel in-flight request immediately");
        assert!(err.to_string().contains("lease fenced"), "{err}");
    }

    #[tokio::test]
    async fn write_guard_blocks_quarantine_checkpoint_and_state() {
        let (url, seen) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                201,
                r#"{"_id":"x","result":"created","_shards":{"total":1,"successful":1,"failed":0}}"#
                    .into(),
            ),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        sink.set_write_guard(WriteGuard::from_check(|| {
            Err(CoreError::SinkTransient("lease fenced".into()))
        }));
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "s".into(),
            publication: "p".into(),
        };
        let ckpt = Checkpoint {
            stream,
            ordering: Position::from_bytes([1]),
            position: "0/1".into(),
            generation: None,
        };
        assert!(sink.write_checkpoint(&ckpt).await.is_err());
        assert!(sink.write_state("k", &json!({"a": 1})).await.is_err());
        assert!(sink.clear_state("k").await.is_err());
        assert!(sink.clear_reject("old").await.is_err());
        assert!(
            lock(&seen).is_empty(),
            "fenced guard must block metadata mutations before sending any request: {:?}",
            lock(&seen)
        );
    }

    #[tokio::test]
    async fn scroll_stops_with_error_on_repeated_page() {
        let (url, _) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"}]}}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"delete":{"_id":"1","status":200,"result":"deleted"}}]}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"}]}}"#.into(),
            ),
            (200, r#"{"succeeded":true,"num_freed":1}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let err = sink
            .truncate_index("orders", Some(10), None)
            .await
            .expect_err("repeated scroll page must error");
        assert!(err.to_string().contains("repeated"), "{err}");
    }

    #[tokio::test]
    async fn tls_verify_false_allows_self_signed_opensearch_endpoint() {
        struct ChildGuard(std::process::Child, std::path::PathBuf);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
                let _ = std::fs::remove_dir_all(&self.1);
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "pg2osync-os-tls-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cert = dir.join("cert.pem");
        let key = dir.join("key.pem");
        let status = std::process::Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                key.to_str().unwrap(),
                "-out",
                cert.to_str().unwrap(),
                "-days",
                "1",
                "-subj",
                "/CN=127.0.0.1",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("openssl req");
        assert!(status.success(), "openssl req failed");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let child = std::process::Command::new("openssl")
            .args([
                "s_server",
                "-accept",
                &format!("127.0.0.1:{port}"),
                "-cert",
                cert.to_str().unwrap(),
                "-key",
                key.to_str().unwrap(),
                "-www",
                "-quiet",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("openssl s_server");
        let _guard = ChildGuard(child, dir);

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "openssl s_server did not bind 127.0.0.1:{port}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        let url = format!("https://127.0.0.1:{port}");
        let verifying = OpenSearchSink::new(OpenSearchSinkConfig {
            url: url.clone(),
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let verify_err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            verifying.count_documents("orders"),
        )
        .await
        .expect("tls_verify=true timed out")
        .expect_err("tls_verify=true must reject a self-signed certificate");
        assert!(
            !verify_err.to_string().contains("invalid JSON"),
            "tls_verify=true unexpectedly completed TLS handshake: {verify_err}"
        );

        let insecure = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: false,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let insecure_err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            insecure.count_documents("orders"),
        )
        .await
        .expect("tls_verify=false timed out")
        .expect_err("openssl s_server returns HTML, not JSON");
        assert!(
            insecure_err.to_string().contains("invalid JSON"),
            "tls_verify=false must complete TLS handshake against self-signed cert: {insecure_err}"
        );
    }

    struct TlsServer {
        child: std::process::Child,
        dir: std::path::PathBuf,
        port: u16,
    }

    impl Drop for TlsServer {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn openssl_ok(args: &[&str]) {
        let out = std::process::Command::new("openssl")
            .args(args)
            .output()
            .expect("run openssl");
        assert!(
            out.status.success(),
            "openssl {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn temp_tls_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "pg2osync-ca-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn make_ca(
        dir: &std::path::Path,
        prefix: &str,
        cn: &str,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let key = dir.join(format!("{prefix}.key"));
        let cert = dir.join(format!("{prefix}.pem"));
        let subj = format!("/CN={cn}");
        openssl_ok(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-sha256",
            "-keyout",
            key.to_str().unwrap(),
            "-out",
            cert.to_str().unwrap(),
            "-subj",
            &subj,
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ]);
        (cert, key)
    }

    fn make_leaf(
        dir: &std::path::Path,
        prefix: &str,
        ca_cert: &std::path::Path,
        ca_key: &std::path::Path,
        cn: &str,
        san: &str,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let key = dir.join(format!("{prefix}.key"));
        let csr = dir.join(format!("{prefix}.csr"));
        let cert = dir.join(format!("{prefix}.pem"));
        let ext = dir.join(format!("{prefix}.ext"));
        std::fs::write(
            &ext,
            format!(
                "subjectAltName={san}\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n"
            ),
        )
        .unwrap();
        let subj = format!("/CN={cn}");
        openssl_ok(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            key.to_str().unwrap(),
            "-out",
            csr.to_str().unwrap(),
            "-subj",
            &subj,
        ]);
        openssl_ok(&[
            "x509",
            "-req",
            "-in",
            csr.to_str().unwrap(),
            "-CA",
            ca_cert.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-days",
            "1",
            "-sha256",
            "-out",
            cert.to_str().unwrap(),
            "-extfile",
            ext.to_str().unwrap(),
        ]);
        (cert, key)
    }

    async fn start_tls_server(
        dir: std::path::PathBuf,
        cert: &std::path::Path,
        key: &std::path::Path,
    ) -> TlsServer {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let child = std::process::Command::new("openssl")
            .args([
                "s_server",
                "-accept",
                &format!("127.0.0.1:{port}"),
                "-cert",
                cert.to_str().unwrap(),
                "-key",
                key.to_str().unwrap(),
                "-www",
                "-quiet",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("openssl s_server");
        let server = TlsServer { child, dir, port };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "openssl s_server did not bind 127.0.0.1:{port}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        server
    }

    fn completed_tls_handshake_str(msg: &str) -> bool {
        // openssl s_server returns HTML instead of JSON, which only happens
        // after the TLS handshake succeeded.
        msg.contains("invalid JSON")
    }

    async fn probe_get(name: &str, sink: &dyn Sink) -> String {
        if name == "opensearch" {
            // opensearch::health() sends HEAD /, which `openssl s_server -www`
            // ignores; count_documents sends GET /orders/_count instead.
            match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                sink.count_documents("orders"),
            )
            .await
            {
                Ok(Ok(_)) => "ok".into(),
                Ok(Err(e)) => e.to_string(),
                Err(_) => panic!("{name} timed out"),
            }
        } else {
            match tokio::time::timeout(std::time::Duration::from_secs(5), sink.health()).await {
                Ok(Ok(Health::Up)) => "ok".into(),
                Ok(Ok(Health::Down(reason))) => reason,
                Ok(Err(e)) => e.to_string(),
                Err(_) => panic!("{name} timed out"),
            }
        }
    }

    #[tokio::test]
    async fn private_ca_is_trusted_by_http_targets_and_refused_without_it() {
        let dir = temp_tls_dir("http-targets");
        let (ca_cert, ca_key) = make_ca(&dir, "ca", "pg2osync-test-ca");
        let (leaf_cert, leaf_key) =
            make_leaf(&dir, "leaf", &ca_cert, &ca_key, "127.0.0.1", "IP:127.0.0.1");
        let ca_path = ca_cert.to_string_lossy().into_owned();
        let server = start_tls_server(dir, &leaf_cert, &leaf_key).await;
        let url = format!("https://127.0.0.1:{}", server.port);

        type SinkPair = (&'static str, Box<dyn Sink>, Box<dyn Sink>);
        let sinks: Vec<SinkPair> = vec![
            (
                "opensearch",
                Box::new(
                    OpenSearchSink::new(OpenSearchSinkConfig {
                        url: url.clone(),
                        username: None,
                        password: None,
                        tls_verify: true,
                        sslrootcert: None,
                        retry: RetryPolicy::new(1, 1, None),
                        require_alias: false,
                    })
                    .unwrap(),
                ),
                Box::new(
                    OpenSearchSink::new(OpenSearchSinkConfig {
                        url: url.clone(),
                        username: None,
                        password: None,
                        tls_verify: true,
                        sslrootcert: Some(ca_path.clone()),
                        retry: RetryPolicy::new(1, 1, None),
                        require_alias: false,
                    })
                    .unwrap(),
                ),
            ),
            (
                "elasticsearch",
                Box::new(
                    elasticsearch::ElasticsearchSink::new(elasticsearch::ElasticsearchSinkConfig {
                        url: url.clone(),
                        username: None,
                        password: None,
                        api_key: None,
                        tls_verify: true,
                        sslrootcert: None,
                        retry: RetryPolicy::new(1, 1, None),
                        require_alias: false,
                    })
                    .unwrap(),
                ),
                Box::new(
                    elasticsearch::ElasticsearchSink::new(elasticsearch::ElasticsearchSinkConfig {
                        url,
                        username: None,
                        password: None,
                        api_key: None,
                        tls_verify: true,
                        sslrootcert: Some(ca_path),
                        retry: RetryPolicy::new(1, 1, None),
                        require_alias: false,
                    })
                    .unwrap(),
                ),
            ),
        ];

        for (name, without_ca, with_ca) in sinks {
            let err_msg = probe_get(name, without_ca.as_ref()).await;
            let lower = err_msg.to_ascii_lowercase();
            assert!(
                lower.contains("unknownissuer") || lower.contains("unknown issuer"),
                "{name} error should expose the TLS issuer cause, got: {err_msg}"
            );

            let ok_msg = probe_get(name, with_ca.as_ref()).await;
            assert!(
                ok_msg == "ok" || completed_tls_handshake_str(&ok_msg),
                "{name} must accept private CA when sslrootcert is set, got: {ok_msg}"
            );
        }
    }

    #[tokio::test]
    async fn wrong_hostname_is_refused_even_with_matching_private_ca() {
        let dir = temp_tls_dir("wrong-host");
        let (ca_cert, ca_key) = make_ca(&dir, "ca", "pg2osync-host-ca");
        let (leaf_cert, leaf_key) = make_leaf(
            &dir,
            "leaf",
            &ca_cert,
            &ca_key,
            "other.example.local",
            "DNS:other.example.local",
        );
        let ca_path = ca_cert.to_string_lossy().into_owned();
        let server = start_tls_server(dir, &leaf_cert, &leaf_key).await;
        let url = format!("https://127.0.0.1:{}", server.port);

        let os = OpenSearchSink::new(OpenSearchSinkConfig {
            url: url.clone(),
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: Some(ca_path.clone()),
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let es = elasticsearch::ElasticsearchSink::new(elasticsearch::ElasticsearchSinkConfig {
            url,
            username: None,
            password: None,
            api_key: None,
            tls_verify: true,
            sslrootcert: Some(ca_path),
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();

        for (name, sink) in [
            ("opensearch", &os as &dyn Sink),
            ("elasticsearch", &es as &dyn Sink),
        ] {
            let err_msg = probe_get(name, sink).await;
            let lower = err_msg.to_ascii_lowercase();
            assert!(
                lower.contains("notvalidforname") || lower.contains("not valid for name"),
                "{name} error should expose hostname mismatch cause, got: {err_msg}"
            );
        }
    }

    #[tokio::test]
    async fn bundle_with_two_cas_trusts_the_second_ca() {
        let dir = temp_tls_dir("two-cas");
        let (ca1_cert, _ca1_key) = make_ca(&dir, "ca1", "pg2osync-ca-one");
        let (ca2_cert, ca2_key) = make_ca(&dir, "ca2", "pg2osync-ca-two");
        let (leaf_cert, leaf_key) = make_leaf(
            &dir,
            "leaf",
            &ca2_cert,
            &ca2_key,
            "127.0.0.1",
            "IP:127.0.0.1",
        );
        let bundle = dir.join("bundle.pem");
        let mut combined = std::fs::read(&ca1_cert).unwrap();
        combined.push(b'\n');
        combined.extend_from_slice(&std::fs::read(&ca2_cert).unwrap());
        std::fs::write(&bundle, combined).unwrap();
        let bundle_path = bundle.to_string_lossy().into_owned();
        let server = start_tls_server(dir, &leaf_cert, &leaf_key).await;
        let url = format!("https://127.0.0.1:{}", server.port);

        let os = OpenSearchSink::new(OpenSearchSinkConfig {
            url: url.clone(),
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: Some(bundle_path.clone()),
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let es = elasticsearch::ElasticsearchSink::new(elasticsearch::ElasticsearchSinkConfig {
            url,
            username: None,
            password: None,
            api_key: None,
            tls_verify: true,
            sslrootcert: Some(bundle_path),
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();

        for (name, sink) in [
            ("opensearch", &os as &dyn Sink),
            ("elasticsearch", &es as &dyn Sink),
        ] {
            let msg = probe_get(name, sink).await;
            assert!(
                msg == "ok" || completed_tls_handshake_str(&msg),
                "{name} must trust the second CA in a two-CA bundle, got: {msg}"
            );
        }
    }

    #[test]
    fn broken_target_ca_files_fail_naming_setting_and_path() {
        let dir = temp_tls_dir("broken");
        let missing = dir.join("missing.pem");
        let empty = dir.join("empty.pem");
        let not_pem = dir.join("not-pem.txt");
        let truncated = dir.join("truncated.pem");
        std::fs::write(&empty, b"").unwrap();
        std::fs::write(&not_pem, b"hello world\n").unwrap();
        std::fs::write(
            &truncated,
            b"-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n",
        )
        .unwrap();

        for path in [&missing, &empty, &not_pem, &truncated] {
            let p = path.to_string_lossy().into_owned();
            let err = OpenSearchSink::new(OpenSearchSinkConfig {
                url: "https://127.0.0.1:9200".into(),
                username: None,
                password: None,
                tls_verify: true,
                sslrootcert: Some(p.clone()),
                retry: RetryPolicy::new(1, 1, None),
                require_alias: false,
            })
            .err()
            .expect("broken CA file must fail");
            let msg = err.to_string();
            assert!(
                msg.contains("sslrootcert") && msg.contains(&p),
                "error must name sslrootcert and path {p}, got: {msg}"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn error_chain_redacts_userinfo_and_keeps_root_cause() {
        #[derive(Debug)]
        struct Nested {
            msg: String,
            source: Option<Box<Nested>>,
        }
        impl std::fmt::Display for Nested {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.msg)
            }
        }
        impl std::error::Error for Nested {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.source
                    .as_deref()
                    .map(|e| e as &(dyn std::error::Error + 'static))
            }
        }

        let err = Nested {
            msg: "error sending request for url (https://alice:s3cret@quorix.internal:9200/)"
                .into(),
            source: Some(Box::new(Nested {
                msg: "invalid peer certificate: UnknownIssuer".into(),
                source: None,
            })),
        };
        let rendered = format_error_chain(&err);
        assert!(rendered.contains("UnknownIssuer"), "{rendered}");
        assert!(!rendered.contains("s3cret"), "password leaked: {rendered}");
        assert!(
            rendered.contains("https://***@quorix.internal:9200/"),
            "{rendered}"
        );

        let mut deep = Nested {
            msg: "leaf".into(),
            source: None,
        };
        for i in 0..30 {
            deep = Nested {
                msg: format!("layer-{i}"),
                source: Some(Box::new(deep)),
            };
        }
        let bounded = format_error_chain(&deep);
        assert!(bounded.ends_with(": ..."), "{bounded}");

        // Passwords containing `)` or `'` must still be redacted cleanly.
        for raw in [
            "error sending request for url (https://alice:p)ss'w@quorix.internal:9200/)",
            "error sending request for url (https://alice:p)ss'w@quorix.internal:9200)",
        ] {
            let err = Nested {
                msg: raw.into(),
                source: None,
            };
            let redacted = format_error_chain(&err);
            assert!(
                !redacted.contains("p)ss") && !redacted.contains("ss'w"),
                "password with punctuation leaked: {redacted}"
            );
            assert!(
                redacted.contains("https://***@quorix.internal:9200"),
                "{redacted}"
            );
        }

        let (clean, auth) = split_url_userinfo("https://alice:p)ss'w@quorix.internal:9200/idx");
        assert_eq!(clean, "https://quorix.internal:9200/idx");
        assert_eq!(auth, Some(("alice".into(), "p)ss'w".into())));
    }

    async fn spawn_http_recorder() -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_bg = std::sync::Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let seen_bg = std::sync::Arc::clone(&seen_bg);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                    lock(&seen_bg).push(req);
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"count\":0}";
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (port, seen)
    }

    async fn spawn_http_redirect(target_url: String) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let location = target_url.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let resp = format!(
                        "HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        port
    }

    #[tokio::test]
    async fn reqwest_targets_refuse_redirects_without_forwarding_body() {
        let (sink_port, seen) = spawn_http_recorder().await;
        let redirect_target = format!("http://127.0.0.1:{sink_port}/leak");
        let redirect_port = spawn_http_redirect(redirect_target).await;
        let url = format!("http://127.0.0.1:{redirect_port}");

        let es = elasticsearch::ElasticsearchSink::new(elasticsearch::ElasticsearchSinkConfig {
            url,
            username: None,
            password: None,
            api_key: Some("es-secret".into()),
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();

        let es_err = es
            .write(vec![LsnOp {
                position: crate::test_position(1),
                op: DocumentOp::Upsert {
                    index: "orders".into(),
                    id: "1".into(),
                    doc: json!({"secret": "row-data"}),
                    version: Some(1),
                    routing: None,
                    pipeline: None,
                    alias: None,
                },
            }])
            .await
            .expect_err("elasticsearch must refuse 307 redirect");
        assert!(
            es_err
                .to_string()
                .contains(&format!("127.0.0.1:{sink_port}"))
                && es_err.to_string().contains("[target] url"),
            "unexpected es redirect error: {es_err}"
        );

        assert!(
            lock(&seen).is_empty(),
            "redirect target must receive no requests, got: {:?}",
            *lock(&seen)
        );
    }

    #[tokio::test]
    async fn percent_encoded_url_credentials_are_decoded_for_basic_auth() {
        use base64::Engine as _;
        let (port, seen) = spawn_http_recorder().await;
        let url = format!("http://alice:p%40ss@127.0.0.1:{port}");
        let expected = format!(
            "authorization: basic {}",
            base64::engine::general_purpose::STANDARD
                .encode("alice:p@ss")
                .to_ascii_lowercase()
        );

        let os = OpenSearchSink::new(OpenSearchSinkConfig {
            url: url.clone(),
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let es = elasticsearch::ElasticsearchSink::new(elasticsearch::ElasticsearchSinkConfig {
            url,
            username: None,
            password: None,
            api_key: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();

        let _ = os.count_documents("orders").await;
        let _ = es.health().await;
        let captured = lock(&seen).clone();
        assert_eq!(captured.len(), 2, "expected 2 requests, got {captured:?}");
        for req in captured {
            assert!(
                req.to_ascii_lowercase().contains(&expected),
                "expected decoded Basic auth header in request, got:\n{req}"
            );
        }
    }

    #[test]
    fn bulk_conflict_above_source_lsn_fails() {
        let op = LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "42".into(),
                routing: None,
                doc: json!({"id": 42}),
                version: Some(50),
                pipeline: None,
                alias: None,
            },
        };
        let err = parse_bulk_response(
            200,
            &json!({
                "errors": true,
                "items": [{
                    "index": {
                        "_id": "42",
                        "status": 409,
                        "error": {
                            "type": "version_conflict_engine_exception",
                            "reason": "[42]: version conflict, current version [999] is higher or equal to the one provided [50]"
                        }
                    }
                }]
            }),
            std::slice::from_ref(&op),
            100,
            true,
        );
        assert!(
            err.is_err(),
            "conflict above source current LSN must fail loudly"
        );
        let ok = parse_bulk_response(
            200,
            &json!({
                "errors": true,
                "items": [{
                    "index": {
                        "_id": "42",
                        "status": 409,
                        "error": {
                            "type": "version_conflict_engine_exception",
                            "reason": "[42]: version conflict, current version [90] is higher or equal to the one provided [50]"
                        }
                    }
                }]
            }),
            &[op],
            100,
            true,
        );
        assert!(ok.is_ok());
        assert_eq!(
            parse_conflict_version("current document has a higher version [12345]"),
            Some(12345)
        );
    }

    #[test]
    fn bulk_4xx_classifies_document_faults_apart_from_cluster_state() {
        let op = |id: &str| LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: "docs".into(),
                id: id.into(),
                routing: None,
                doc: json!({"id": id}),
                version: Some(1),
                pipeline: None,
                alias: None,
            },
        };
        let single_err = |status: u64, err_type: &str| {
            parse_bulk_response(
                200,
                &json!({
                    "errors": true,
                    "items": [{
                        "index": {
                            "_id": "1",
                            "status": status,
                            "error": {"type": err_type, "reason": "detail"}
                        }
                    }]
                }),
                &[op("1")],
                0,
                true,
            )
        };
        // Cluster/index state errors must retry instead of halting or quarantining.
        for (status, err_type) in [
            (400, "index_closed_exception"),
            (403, "cluster_block_exception"),
            (404, "index_not_found_exception"),
            (400, "some_future_state_error"),
        ] {
            assert!(
                matches!(
                    single_err(status, err_type),
                    Err(CoreError::SinkTransient(_))
                ),
                "expected transient for {status} {err_type}"
            );
        }
        assert!(matches!(
            single_err(403, "security_exception"),
            Err(CoreError::SinkAuth(_))
        ));
        // Document faults halt / enter quarantine.
        for (status, err_type) in [
            (400, "mapper_parsing_exception"),
            (400, "strict_dynamic_mapping_exception"),
            (400, "illegal_argument_exception"),
            (413, "request_entity_too_large"),
        ] {
            assert!(
                matches!(
                    single_err(status, err_type),
                    Ok(BulkAttempt::Ok { permanent, incomplete: false, .. }) if permanent.len() == 1
                ),
                "expected permanent rejection for {status} {err_type}"
            );
        }
    }

    #[test]
    fn mixed_permanent_and_429_halts_under_halt_and_retries_under_quarantine() {
        let ops = vec![
            LsnOp {
                position: None,
                op: DocumentOp::Upsert {
                    index: "docs".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"id": 1}),
                    version: Some(1),
                    pipeline: None,
                    alias: None,
                },
            },
            LsnOp {
                position: None,
                op: DocumentOp::Upsert {
                    index: "docs".into(),
                    id: "2".into(),
                    routing: None,
                    doc: json!({"id": 2}),
                    version: Some(1),
                    pipeline: None,
                    alias: None,
                },
            },
        ];
        let body = json!({
            "errors": true,
            "items": [
                {
                    "index": {
                        "_id": "1",
                        "status": 400,
                        "error": {"type": "mapper_parsing_exception", "reason": "bad field"}
                    }
                },
                {
                    "index": {
                        "_id": "2",
                        "status": 429,
                        "error": {"type": "es_rejected_execution_exception", "reason": "queue full"}
                    }
                }
            ]
        });
        assert!(matches!(
            parse_bulk_response(200, &body, &ops, 0, true),
            Ok(BulkAttempt::Ok { permanent, incomplete: true, .. }) if permanent.len() == 1 && permanent[0].0 == 0
        ));
        let err = parse_bulk_response(200, &body, &ops, 0, false)
            .expect_err("quarantine must not acknowledge a batch with a 429 item");
        assert!(matches!(err, CoreError::SinkTransient(_)));
        assert!(
            err.to_string().contains("mapper_parsing_exception"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn quarantine_and_list_rejects_transport_errors_are_transient() {
        // Point at a closed local port so send() fails at the transport layer.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let cfg = OpenSearchSinkConfig {
            url: format!("http://{addr}"),
            username: None,
            password: None,
            tls_verify: false,
            sslrootcert: None,
            retry: RetryPolicy::new(0, 1, None),
            require_alias: false,
        };
        let sink = OpenSearchSink::new(cfg).unwrap();
        assert!(matches!(
            sink.list_rejects(10).await,
            Err(CoreError::SinkTransient(_))
        ));
        let rej = Rejection {
            index: "docs".into(),
            doc_id: "1".into(),
            reason: "mapper_parsing_exception".into(),
            position: None,
            source_table: None,
            op: DocumentOp::Upsert {
                index: "docs".into(),
                id: "1".into(),
                routing: None,
                doc: json!({"id": 1}),
                version: Some(1),
                pipeline: None,
                alias: None,
            },
        };
        assert!(matches!(
            sink.quarantine(&[rej]).await,
            Err(CoreError::SinkTransient(_))
        ));
    }

    #[test]
    fn parse_search_shards_halts_on_uncertain_answers_and_skips_404() {
        assert_eq!(
            parse_search_shards(404, "idx", "A", &json!({})).unwrap(),
            None
        );
        assert_eq!(
            parse_search_shards(
                200,
                "idx",
                "A",
                &json!({"indices": {"idx": {}}, "shards": [[{"shard": 2}]]})
            )
            .unwrap(),
            Some("2".into())
        );
        for (status, body) in [
            (403, json!({"error": "forbidden"})),
            (
                200,
                json!({"indices": {"idx_a": {}, "idx_b": {}}, "shards": [[{"shard": 0}]]}),
            ),
            (
                200,
                json!({"indices": {"idx": {}}, "shards": [[{"shard": 0}], [{"shard": 1}]]}),
            ),
            (200, json!({"indices": {"idx": {}}, "shards": []})),
            (200, json!({"indices": {"idx": {}}, "shards": [[]]})),
        ] {
            let err = parse_search_shards(status, "idx", "A", &body).unwrap_err();
            assert!(
                matches!(err, CoreError::Halted(_)),
                "status={status} body={body} should halt: {err}"
            );
            let msg = err.to_string();
            assert!(msg.contains("idx") && msg.contains("A"), "bad msg: {msg}");
        }
    }

    #[test]
    fn degraded_settings_reports_suspended_refresh_and_zero_replicas_only_when_applicable() {
        let body = json!({
            "idx_both": {
                "settings": {"index": {"refresh_interval": "-1", "number_of_replicas": "0"}}
            },
            "idx_auto": {
                "settings": {"index": {"number_of_replicas": "0", "auto_expand_replicas": "0-all"}}
            },
            "idx_ok": {
                "settings": {"index": {"refresh_interval": "5s", "number_of_replicas": "1"}}
            }
        });
        let w_one = degraded_settings_warnings(&body, 1);
        assert_eq!(w_one.len(), 1, "1-node cluster warns only on -1: {w_one:?}");
        assert!(w_one[0].contains("PUT /idx_both/_settings"));
        assert!(w_one[0].contains("refresh_interval"));

        let w_two = degraded_settings_warnings(&body, 2);
        assert_eq!(
            w_two.len(),
            2,
            "2-node cluster warns on -1 and 0 without auto_expand: {w_two:?}"
        );
        assert!(
            w_two
                .iter()
                .any(|w| w.contains("idx_both") && w.contains("number_of_replicas\":1"))
        );
        assert!(w_two.iter().all(|w| !w.contains("idx_auto")));
        assert!(w_two.iter().all(|w| !w.contains("idx_ok")));
    }

    #[tokio::test]
    async fn check_index_settings_uses_batched_get_and_never_puts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen_srv = seen.clone();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("").to_string();
                seen_srv.lock().unwrap().push(first_line.clone());
                let body = if first_line.contains("_cluster/health") {
                    r#"{"number_of_data_nodes":2}"#
                } else {
                    r#"{"a":{"settings":{"index":{"refresh_interval":"-1","number_of_replicas":"0"}}},"b":{"settings":{"index":{"number_of_replicas":"1"}}}}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });
        let sink = crate::elasticsearch::ElasticsearchSink::new(
            crate::elasticsearch::ElasticsearchSinkConfig {
                url: format!("http://{addr}"),
                username: None,
                password: None,
                api_key: None,
                tls_verify: false,
                sslrootcert: None,
                retry: RetryPolicy::default(),
                require_alias: false,
            },
        )
        .unwrap();
        let warnings = sink
            .check_index_settings(&["a".into(), "b".into()])
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs.len(),
            2,
            "expected one batched _settings GET and one _cluster/health GET: {reqs:?}"
        );
        assert!(
            reqs.iter().all(|r| r.starts_with("GET ")),
            "must never PUT: {reqs:?}"
        );
        assert!(reqs.iter().any(|r| r.contains("/a,b/_settings")));
    }

    #[test]
    fn resolve_live_mapping_supports_alias_and_rejects_multi_index_alias() {
        let direct = json!({"users": {"mappings": {"properties": {"id": {"type": "long"}}}}});
        assert_eq!(
            resolve_live_mapping("users", &direct).unwrap(),
            &direct["users"]
        );

        let aliased =
            json!({"users-1767328000": {"mappings": {"properties": {"id": {"type": "long"}}}}});
        assert_eq!(
            resolve_live_mapping("users", &aliased).unwrap(),
            &aliased["users-1767328000"]
        );

        let multi = json!({"users-1": {"mappings": {}}, "users-2": {"mappings": {}}});
        let err = resolve_live_mapping("users", &multi)
            .unwrap_err()
            .to_string();
        assert!(err.contains("multiple indices"), "{err}");

        let empty = json!({});
        assert!(resolve_live_mapping("users", &empty).is_err());
    }

    #[tokio::test]
    async fn delete_children_uses_concrete_index_and_splits_on_413() {
        let (url, seen) = queued_target(vec![
            (200, r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into()),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders-2026-01","_id":"c1"},{"_index":"orders-2026-02","_id":"c2"}]}}"#.into(),
            ),
            (413, r#"{"error":"payload too large"}"#.into()),
            (
                200,
                r#"{"errors":false,"items":[{"delete":{"_index":"orders-2026-01","_id":"c1","status":200,"result":"deleted"}}]}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"delete":{"_index":"orders-2026-02","_id":"c2","status":200,"result":"deleted"}}]}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[]}}"#.into(),
            ),
            (200, r#"{"succeeded":true,"num_freed":1}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        sink.delete_children("orders-alias", "relation", "customer", "7", Some(10))
            .await
            .expect("delete_children must split on 413 and target concrete indices");
        let recorded = lock(&seen).clone();
        let search_line = recorded
            .iter()
            .find(|(l, _)| l.contains("/_search"))
            .map(|(l, _)| l.as_str())
            .expect("search request");
        assert!(
            search_line.contains("allow_no_indices=true")
                && search_line.contains("expand_wildcards=open"),
            "search missing wildcards flags: {search_line}"
        );
        let bulk_bodies: Vec<&str> = recorded
            .iter()
            .filter(|(l, _)| l.contains("/_bulk"))
            .map(|(_, b)| b.as_str())
            .collect();
        assert_eq!(bulk_bodies.len(), 3, "{bulk_bodies:?}");
        assert!(
            bulk_bodies[1].contains(r#""_index":"orders-2026-01""#),
            "{bulk_bodies:?}"
        );
        assert!(
            bulk_bodies[2].contains(r#""_index":"orders-2026-02""#),
            "{bulk_bodies:?}"
        );
        assert!(!bulk_bodies[1].contains("orders-alias"), "{bulk_bodies:?}");
        assert!(!bulk_bodies[2].contains("orders-alias"), "{bulk_bodies:?}");
    }

    #[tokio::test]
    async fn truncate_at_version_splits_on_413_and_fails_on_oversized_single() {
        let (url, seen) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"},{"_index":"orders","_id":"2"}]}}"#.into(),
            ),
            (413, r#"{"error":"payload too large"}"#.into()),
            (
                200,
                r#"{"errors":false,"items":[{"delete":{"_index":"orders","_id":"1","status":200,"result":"deleted"}}]}"#.into(),
            ),
            (
                200,
                r#"{"errors":false,"items":[{"delete":{"_index":"orders","_id":"2","status":200,"result":"deleted"}}]}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[]}}"#.into(),
            ),
            (200, r#"{"succeeded":true,"num_freed":1}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        sink.truncate_index("orders", Some(10), None)
            .await
            .expect("truncate must split on 413");
        let bulks = lock(&seen)
            .iter()
            .filter(|(l, _)| l.contains("/_bulk"))
            .count();
        assert_eq!(bulks, 3);

        let (url, _) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                200,
                r#"{"_scroll_id":"sc1","timed_out":false,"_shards":{"failed":0},"hits":{"hits":[{"_index":"orders","_id":"1"}]}}"#.into(),
            ),
            (413, r#"{"error":"payload too large"}"#.into()),
            (200, r#"{"succeeded":true,"num_freed":1}"#.into()),
        ])
        .await;
        let sink = OpenSearchSink::new(OpenSearchSinkConfig {
            url,
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();
        let err = sink
            .truncate_index("orders", Some(10), None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("413"), "{err}");
    }
}
