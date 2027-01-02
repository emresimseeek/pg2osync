//! Elasticsearch implementation of the `core::Sink` trait.
//!
//! Deliberately a thin raw-REST client instead of the `elasticsearch` crate:
//! we need only ~6 endpoints and avoid pulling a second generated-client HTTP
//! stack into the binary.

use async_trait::async_trait;
use base64::Engine as _;
use pg2osync_core::checkpoint::{Checkpoint, Lease};
use pg2osync_core::error::CoreError;
use pg2osync_core::position::Position;
use pg2osync_core::sink::{
    ConditionalDelete, ConditionalDeleteOutcome, DocumentOp, Health, IndexSpec, LeaseToken, LsnOp,
    ScannedKey, Sink, SinkAck,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::sync::Mutex;

pub const META_INDEX: &str = ".pg2osync_meta";

pub struct ElasticsearchSink {
    http: reqwest::Client,
    base_url: String,
    retry: crate::RetryPolicy,
    /// Globs recorded by `ensure_ready` for templated tables, with the mapping
    /// an index they claim should be created with. Written once there and
    /// only read afterwards; a mutex because `ensure_ready` takes `&self`.
    templates: Mutex<Vec<(String, Option<Value>)>>,
    /// Index names known to exist, so the ordinary batch costs no request.
    known_indexes: Mutex<HashSet<String>>,
    /// Whether every bulk action has to land on an alias.
    require_alias: bool,
    /// Notified immediately on 401/403 responses and recovery during retries.
    auth_observer: Mutex<Option<crate::AuthObserver>>,
    /// Whether the configured policy halts on permanent document rejections.
    halt_on_rejection: std::sync::atomic::AtomicBool,
    /// Highest source WAL LSN observed on this source (0 when unknown).
    source_lsn_ceiling: std::sync::atomic::AtomicU64,
    /// Checked before every mutating attempt to fence retries and split halves
    /// and cap request timeouts to the remaining lease window.
    write_guard: Mutex<Option<pg2osync_core::sink::WriteGuard>>,
    /// Invoked before the first write into an index to claim ownership and
    /// mirror `_meta.pg2osync.version_base`.
    index_claimer: Mutex<Option<pg2osync_core::sink::IndexClaimer>>,
}

#[derive(Debug, Clone)]
pub struct ElasticsearchSinkConfig {
    pub url: String,
    pub username: Option<String>,
    pub password: Option<String>,
    /// ES Cloud / API-key auth: base64 "id:api_key".
    pub api_key: Option<String>,
    pub tls_verify: bool,
    /// `[target] sslrootcert`: PEM bundle of private CA certificates trusted in
    /// addition to the platform roots. Hostname verification stays enabled.
    pub sslrootcert: Option<String>,
    pub retry: crate::RetryPolicy,
    /// `[target] require_alias`: refuse a write whose target is an index
    /// rather than an alias.
    pub require_alias: bool,
}

/// The version fields of a bulk action header, or nothing when the source has
/// no position to version by.
///
/// `external_gte` rather than `external`: a replay after a crash writes the
/// same position again, which `external` rejects and `external_gte` accepts.
fn version_fields(position: Option<u64>) -> Result<String, CoreError> {
    match crate::external_version(position)? {
        Some(v) => Ok(format!(
            ",\"version\":{v},\"version_type\":\"external_gte\""
        )),
        None => Ok(String::new()),
    }
}

/// The routing field of a bulk action header, or nothing for a document that
/// lives on the shard its own id picks.
fn routing_field(routing: Option<&str>) -> String {
    match routing {
        Some(r) => format!(
            ",\"routing\":{}",
            serde_json::to_string(r).unwrap_or_default()
        ),
        None => String::new(),
    }
}

/// The ingest pipeline field of a bulk action header, or nothing for a
/// document the target indexes as it arrives.
fn pipeline_field(pipeline: Option<&str>) -> String {
    match pipeline {
        Some(p) => format!(
            ",\"pipeline\":{}",
            serde_json::to_string(p).unwrap_or_default()
        ),
        None => String::new(),
    }
}

/// `<base>/<name>` with the name percent-encoded as a path segment, so a `/`
/// or `?` in it cannot turn the lookup into another request.
fn path_under(base: &str, name: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(&format!("http://query.invalid{base}")) else {
        return String::new();
    };
    if let Ok(mut segments) = url.path_segments_mut() {
        segments.push(name);
    }
    url.path().to_string()
}

fn pipeline_path(name: &str) -> String {
    path_under("/_ingest/pipeline", name)
}

fn alias_path(name: &str) -> String {
    path_under("/_alias", name)
}

/// `key=value&…` with every value percent-encoded, so a parent id holding
/// `&` or `#` cannot cut the query short.
///
/// Built on the URL type reqwest already ships rather than a dependency of
/// its own; the host is a placeholder and only the query is kept.
fn query_string(pairs: &[(&str, &str)]) -> String {
    let Ok(mut url) = reqwest::Url::parse("http://query.invalid/") else {
        return String::new();
    };
    url.query_pairs_mut().extend_pairs(pairs);
    url.query().unwrap_or_default().to_string()
}

/// The `require_alias` field of a bulk action header, or nothing when the
/// operator has not asked for it — so the wire shape of every configuration
/// that does not set it stays byte-identical.
fn require_alias_field(require_alias: bool) -> &'static str {
    if require_alias {
        ",\"require_alias\":true"
    } else {
        ""
    }
}

/// One bulk action header line: `{"<action>":{"_index":…,"_id":…,…}}`.
fn action_header(
    action: &str,
    index: &str,
    id: &str,
    routing: Option<&str>,
    version: Option<u64>,
    pipeline: Option<&str>,
    require_alias: bool,
) -> Result<String, CoreError> {
    Ok(format!(
        "{{\"{action}\":{{\"_index\":{},\"_id\":{}{}{}{}{}}}}}\n",
        serde_json::to_string(index).unwrap_or_default(),
        serde_json::to_string(id).unwrap_or_default(),
        routing_field(routing),
        version_fields(version)?,
        pipeline_field(pipeline),
        require_alias_field(require_alias)
    ))
}

impl ElasticsearchSink {
    /// Clear an index by deleting each document at the truncate's own position.
    ///
    /// The loop stops when a round deletes nothing, which is also what makes it
    /// correct: a document written after the truncate carries a higher version,
    /// its delete is refused, and it survives.
    ///
    /// `index` may be the glob of a templated table. The search expands it,
    /// and each hit is deleted from the index it was found in.
    async fn get_mapping_json(&self, index: &str) -> Result<Option<Value>, CoreError> {
        let (status, body) = self
            .send(reqwest::Method::GET, &format!("/{index}/_mapping"), None)
            .await?;
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(crate::status_error(
                status,
                &format!("read index _meta {index}"),
                &body,
            ));
        }
        Ok(Some(body))
    }

    async fn clear_scroll(&self, scroll_id: Option<&str>) {
        let Some(sid) = scroll_id else {
            return;
        };
        match self
            .send(
                reqwest::Method::DELETE,
                "/_search/scroll",
                Some(json!({"scroll_id": [sid]}).to_string()),
            )
            .await
        {
            Ok((status, _)) if (200..300).contains(&status) => {}
            Ok((status, body)) => tracing::warn!(
                target: "pg2osync::sink",
                "failed to clear scroll {sid}: http {status} {body}"
            ),
            Err(e) => tracing::warn!(
                target: "pg2osync::sink",
                "failed to clear scroll {sid}: {e}"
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
            if let Err(e) = crate::check_write_guard(&self.write_guard) {
                result = Err(e);
                break;
            }
            let search_res = match &scroll_id {
                None => {
                    // a glob whose rows have not rendered a single index yet matches
                    // nothing, which is an empty table rather than a missing one
                    self.send(
                        reqwest::Method::POST,
                        &format!(
                            "/{index}/_search?scroll=1m&allow_no_indices=true&expand_wildcards=open"
                        ),
                        Some(
                            json!({
                                "size": PAGE,
                                "sort": ["_doc"],
                                "_source": false,
                                "query": query
                            })
                            .to_string(),
                        ),
                    )
                    .await
                }
                Some(sid) => {
                    self.send(
                        reqwest::Method::POST,
                        "/_search/scroll",
                        Some(json!({"scroll": "1m", "scroll_id": sid}).to_string()),
                    )
                    .await
                }
            };
            let (status, body) = match search_res {
                Ok(pair) => pair,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            let raw_hits = match crate::check_search_body(status, &what, &body) {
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
            let ver = u64::try_from(version)
                .map_err(|_| CoreError::Sink(format!("{what}: negative version {version}")))?;
            let del_res = self.bulk_delete_with_split(&hits, Some(ver), &what).await;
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
        version: Option<u64>,
        what: &str,
    ) -> Result<(), CoreError> {
        let observer = crate::lock(&self.auth_observer).clone();
        let mut pending: Vec<&[(String, String, Option<String>)]> = vec![items];
        while let Some(slice) = pending.pop() {
            match crate::retry_transient_guarded(
                &self.retry,
                observer.as_ref(),
                Some(&self.write_guard),
                || {
                    let mut ndjson = String::new();
                    let mut build_err = None;
                    for (found_in, id, routing) in slice {
                        // never `require_alias`: the index here is the concrete one
                        // a search found the document in, which has to be deleted from
                        match action_header(
                            "delete",
                            found_in,
                            id,
                            routing.as_deref(),
                            version,
                            None,
                            false,
                        ) {
                            Ok(line) => ndjson.push_str(&line),
                            Err(e) => {
                                build_err = Some(e);
                                break;
                            }
                        }
                    }
                    let expected: Vec<crate::ExpectedDelete<'_>> = slice
                        .iter()
                        .map(|(_, id, _)| crate::ExpectedDelete {
                            id: id.as_str(),
                            versioned: version.is_some(),
                        })
                        .collect();
                    async move {
                        if let Some(e) = build_err {
                            return Err(e);
                        }
                        let (status, body) = self
                            .send(reqwest::Method::POST, "/_bulk?refresh=true", Some(ndjson))
                            .await?;
                        crate::count_bulk_deletes_or_split(status, what, &body, &expected)
                    }
                },
            )
            .await?
            {
                crate::BulkDeleteAttempt::Done => {}
                crate::BulkDeleteAttempt::Split(_) if slice.len() > 1 => {
                    let mid = slice.len() / 2;
                    pending.push(&slice[mid..]);
                    pending.push(&slice[..mid]);
                }
                crate::BulkDeleteAttempt::Split(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Remove every child of one parent, at the parent's own position, walking
    /// all matching hits via a `_doc`-sorted scroll.
    async fn delete_children(
        &self,
        index: &str,
        field: &str,
        parent_name: &str,
        parent_id: &str,
        version: Option<u64>,
    ) -> Result<(), CoreError> {
        const PAGE: usize = 1000;
        crate::check_write_guard(&self.write_guard)?;
        // a search only sees refreshed segments, so a child written moments
        // ago — in this very batch, even — would outlive the parent that
        // owns it
        self.refresh_target(index).await?;
        let query = json!({"bool": {
            "filter": [{"term": {format!("{field}#{parent_name}"): parent_id}}],
            "must_not": [{"term": {field: parent_name}}]
        }});
        let routing = query_string(&[("routing", parent_id)]);
        let what = format!("find children of {index}/{parent_id}");
        let delete_what = format!("delete children of {index}/{parent_id}");
        let mut scroll_id: Option<String> = None;
        let mut prev_page: Option<Vec<(String, String)>> = None;
        let mut result = Ok(());
        loop {
            if let Err(e) = crate::check_write_guard(&self.write_guard) {
                result = Err(e);
                break;
            }
            let search_res = match &scroll_id {
                None => {
                    self.send(
                        reqwest::Method::POST,
                        &format!(
                            "/{index}/_search?scroll=1m&allow_no_indices=true&expand_wildcards=open&{routing}"
                        ),
                        Some(
                            json!({
                                "size": PAGE,
                                "sort": ["_doc"],
                                "_source": false,
                                "query": query
                            })
                            .to_string(),
                        ),
                    )
                    .await
                }
                Some(sid) => {
                    self.send(
                        reqwest::Method::POST,
                        "/_search/scroll",
                        Some(json!({"scroll": "1m", "scroll_id": sid}).to_string()),
                    )
                    .await
                }
            };
            let (status, body) = match search_res {
                Ok(pair) => pair,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            };
            let raw_hits = match crate::check_search_body(status, &what, &body) {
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

    pub fn new(cfg: ElasticsearchSinkConfig) -> Result<Self, CoreError> {
        let (clean_url, url_auth) = crate::split_url_userinfo(&cfg.url);
        let mut headers = reqwest::header::HeaderMap::new();
        match (&cfg.api_key, &cfg.username, &cfg.password, url_auth) {
            (Some(key), ..) => {
                let mut v = format!("ApiKey {key}")
                    .parse::<reqwest::header::HeaderValue>()
                    .map_err(|e| CoreError::Sink(format!("bad api key: {e}")))?;
                v.set_sensitive(true);
                headers.insert(reqwest::header::AUTHORIZATION, v);
            }
            (_, Some(u), Some(p), _) => {
                let mut v = format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
                )
                .parse::<reqwest::header::HeaderValue>()
                .map_err(|e| CoreError::Sink(format!("bad credentials: {e}")))?;
                v.set_sensitive(true);
                headers.insert(reqwest::header::AUTHORIZATION, v);
            }
            (_, _, _, Some((u, p))) => {
                let mut v = format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"))
                )
                .parse::<reqwest::header::HeaderValue>()
                .map_err(|e| CoreError::Sink(format!("bad credentials: {e}")))?;
                v.set_sensitive(true);
                headers.insert(reqwest::header::AUTHORIZATION, v);
            }
            _ => {}
        }
        let http = crate::apply_reqwest_tls(
            reqwest::Client::builder()
                .dns_resolver(crate::SystemResolver)
                .default_headers(headers)
                .timeout(std::time::Duration::from_secs(30)),
            &clean_url,
            cfg.tls_verify,
            cfg.sslrootcert.as_deref(),
        )?
        .build()
        .map_err(|e| CoreError::Sink(crate::format_reqwest_error(e)))?;
        Ok(Self {
            http,
            base_url: clean_url.trim_end_matches('/').to_string(),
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

    /// Create `name` with `mapping` unless it already resolves; whether this
    /// call made it.
    ///
    /// The HEAD comes first because a name that resolves is not always an
    /// index: with `require_alias` the section names an alias, and a PUT on an
    /// alias is `invalid_index_name_exception` — a 400 that no amount of
    /// retrying turns into the index that is already there. HEAD resolves the
    /// alias, so the answer is the one that matters: something is there to
    /// write to.
    ///
    /// A create that loses a race to another writer still lands as
    /// `resource_already_exists_exception`, which is the same end state as
    /// finding it, so that is not an error either.
    async fn create_index_if_absent(
        &self,
        name: &str,
        mapping: Option<&Value>,
        alias: Option<&str>,
    ) -> Result<bool, CoreError> {
        if self.index_exists(name).await? {
            return Ok(false);
        }
        // without a body the index takes whatever Elasticsearch infers, or
        // whatever index template the operator already manages
        let create = crate::create_body_for(mapping, alias).map(|body| body.to_string());
        crate::run_guarded(&self.write_guard, async {
            let (status, body) = self
                .send(reqwest::Method::PUT, &format!("/{name}"), create)
                .await?;
            let already = crate::already_exists(&body);
            if !((200..300).contains(&status) || already) {
                return Err(crate::status_error(
                    status,
                    &format!("create index {name}"),
                    &body,
                ));
            }
            Ok(!already)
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
        let claimed = crate::indices_written(batch, &crate::lock(&self.templates));
        for (name, mapping, alias) in claimed {
            // a name already seen was already told apart from an alias; it is
            // still looked up, because it may have been dropped since
            let known = crate::lock(&self.known_indexes).contains(&name);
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
                return Err(crate::alias_not_index(&name));
            }
            crate::lock(&self.known_indexes).insert(name);
        }
        Ok(())
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<String>,
    ) -> Result<(u16, Value), CoreError> {
        self.send_within(method, path, body, None).await
    }

    /// [`Self::send`] for a request that may outlast the client's limit.
    async fn send_within(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<String>,
        limit: Option<std::time::Duration>,
    ) -> Result<(u16, Value), CoreError> {
        let is_lease = path.contains("/_doc/lease-");
        let is_read_post = method == reqwest::Method::POST
            && (path.contains("/_search")
                || path.contains("/_mget")
                || path.contains("/_refresh")
                || path.contains("/_count"));
        let is_clear_scroll =
            method == reqwest::Method::DELETE && path.starts_with("/_search/scroll");
        let guarded = matches!(
            method,
            reqwest::Method::POST | reqwest::Method::PUT | reqwest::Method::DELETE
        ) && !is_lease
            && !is_read_post
            && !is_clear_scroll;
        let fut = async {
            let url = format!("{}{}", self.base_url, path);
            let is_head = method == reqwest::Method::HEAD;
            let mut req = self.http.request(method, &url);
            if let Some(limit) = limit {
                req = req.timeout(limit);
            }
            if let Some(b) = body {
                req = req.header("Content-Type", "application/json").body(b);
            }
            let resp = req.send().await.map_err(|e| {
                CoreError::SinkTransient(format!(
                    "request failed: {}",
                    crate::format_reqwest_error(e)
                ))
            })?;
            let status = resp.status().as_u16();
            crate::check_redirect(
                status,
                resp.headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok()),
            )?;
            let text = resp
                .text()
                .await
                .map_err(|e| CoreError::SinkTransient(crate::format_reqwest_error(e)))?;
            let body = if is_head && text.trim().is_empty() {
                Value::Null
            } else if (200..300).contains(&status) {
                serde_json::from_str(&text)
                    .map_err(|e| CoreError::Sink(format!("invalid JSON from {path}: {e}")))?
            } else {
                serde_json::from_str(&text).unwrap_or_else(|_| {
                    if text.trim().is_empty() {
                        Value::Null
                    } else {
                        json!(text)
                    }
                })
            };
            Ok((status, body))
        };
        if guarded {
            crate::run_guarded(&self.write_guard, fut).await
        } else {
            fut.await
        }
    }

    /// Make every write to `target` — an index, a glob, or a comma-separated
    /// list — visible to the search that follows.
    ///
    /// A refused refresh is an error, not a warning: each caller runs a
    /// search whose result is only right once the refresh has happened, and
    /// acting on a stale one deletes too little or hands out budget twice.
    async fn refresh_target(&self, target: &str) -> Result<(), CoreError> {
        let (status, body) = self
            .send(reqwest::Method::POST, &format!("/{target}/_refresh"), None)
            .await?;
        crate::check_refresh_body(status, &format!("refresh {target}"), &body)
    }

    /// One bulk request. Returns how far it got and, for each refused document,
    /// its position in `batch` and why — the position because there is exactly
    /// one action per operation, in order, so it identifies the operation even
    /// when a batch holds two writes for the same document.
    async fn bulk_once(
        &self,
        batch: &[LsnOp],
        repairs: bool,
    ) -> Result<crate::BulkAttempt, CoreError> {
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
        let ndjson = ndjson_body(batch, self.require_alias)?;

        let (status, body) = crate::run_guarded(&self.write_guard, async {
            let resp = self
                .http
                .post(format!("{}/_bulk", self.base_url))
                .header("Content-Type", "application/x-ndjson")
                .body(ndjson)
                .send()
                .await
                .map_err(|e| {
                    CoreError::SinkTransient(format!(
                        "bulk request failed: {}",
                        crate::format_reqwest_error(e)
                    ))
                })?;
            let status = resp.status().as_u16();
            crate::check_redirect(
                status,
                resp.headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok()),
            )?;
            let text = resp.text().await.map_err(|e| {
                CoreError::SinkTransient(format!(
                    "bulk response read failed: {}",
                    crate::format_reqwest_error(e)
                ))
            })?;
            let body = if (200..300).contains(&status) {
                serde_json::from_str(&text)
                    .map_err(|e| CoreError::Sink(format!("bulk response invalid JSON: {e}")))?
            } else {
                serde_json::from_str(&text).unwrap_or_else(|_| {
                    if text.trim().is_empty() {
                        Value::Null
                    } else {
                        json!(text)
                    }
                })
            };
            Ok((status, body))
        })
        .await?;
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
        crate::parse_bulk_response(status, &body, batch, ceiling, halt_on_rejection)
    }

    async fn bulk_with_retry(
        &self,
        batch: &[LsnOp],
        repairs: bool,
    ) -> Result<(Option<Position>, Vec<(usize, String)>), CoreError> {
        let observer = crate::lock(&self.auth_observer).clone();
        let halt_on_rejection = self
            .halt_on_rejection
            .load(std::sync::atomic::Ordering::Relaxed);
        let mut permanent = Vec::new();
        let mut pending: Vec<(usize, &[LsnOp])> = vec![(0, batch)];
        while let Some((offset, slice)) = pending.pop() {
            match crate::retry_transient_guarded(
                &self.retry,
                observer.as_ref(),
                Some(&self.write_guard),
                || self.bulk_once(slice, repairs),
            )
            .await?
            {
                crate::BulkAttempt::Ok {
                    permanent: part,
                    concrete_indices,
                    incomplete,
                } => {
                    // Return the rejection before claiming indices or sending
                    // another slice so a fenced lease or later 429 cannot hide it.
                    let halt_now = incomplete || (halt_on_rejection && !part.is_empty());
                    if !concrete_indices.is_empty() && !halt_now {
                        let claimer = crate::lock(&self.index_claimer).clone();
                        if let Some(claimer) = claimer {
                            claimer(concrete_indices).await?;
                        }
                    }
                    permanent.extend(part.into_iter().map(|(i, why)| (offset + i, why)));
                    if halt_now {
                        return Ok((None, permanent));
                    }
                }
                crate::BulkAttempt::Split { .. } if slice.len() > 1 => {
                    let mid = crate::split_point(slice);
                    pending.push((offset + mid, &slice[mid..]));
                    pending.push((offset, &slice[..mid]));
                }
                crate::BulkAttempt::Split { reason } => {
                    permanent.push((offset, reason));
                    if halt_on_rejection {
                        return Ok((None, permanent));
                    }
                }
            }
        }
        Ok((pg2osync_core::sink::max_position(batch), permanent))
    }
}

/// The ndjson body of one bulk request, one action per operation in order.
///
/// A cascade is not a bulk action — `write` runs it between bulk requests —
/// so one reaching here is a bug in the caller and is reported rather than
/// skipped, which would silently lose it.
///
/// `require_alias` rides on each action rather than on the request so the
/// header is self-describing: a body captured from a log says on its own line
/// what the target was asked to enforce.
fn ndjson_body(batch: &[LsnOp], require_alias: bool) -> Result<String, CoreError> {
    let mut ndjson = String::new();
    for op in batch {
        match &op.op {
            DocumentOp::Upsert {
                index,
                id,
                routing,
                doc,
                version,
                pipeline,
                alias: _,
            } => {
                ndjson.push_str(&action_header(
                    "index",
                    index,
                    id,
                    routing.as_deref(),
                    *version,
                    pipeline.as_deref(),
                    require_alias,
                )?);
                ndjson.push_str(&serde_json::to_string(doc).unwrap_or_default());
                ndjson.push('\n');
            }
            DocumentOp::Delete {
                index,
                id,
                routing,
                version,
                alias: _,
            } => {
                ndjson.push_str(&action_header(
                    "delete",
                    index,
                    id,
                    routing.as_deref(),
                    *version,
                    None,
                    require_alias,
                )?);
            }
            DocumentOp::DeleteChildren {
                index, parent_id, ..
            } => {
                return Err(CoreError::Sink(format!(
                    "the cascade for {index}/{parent_id} reached a bulk request; \
                     write must run it between bulk requests"
                )));
            }
        }
    }
    ndjson.push('\n');
    Ok(ndjson)
}

impl ElasticsearchSink {
    /// Create the meta index with its settings unless it is known to exist.
    ///
    /// Asked by the lease as well as by `ensure_ready`, because a pipeline
    /// writes its first lease before it gets that far, and a document written
    /// into a missing index has the target create it without being hidden and
    /// with the default shard count.
    async fn ensure_meta_index(&self) -> Result<(), CoreError> {
        if crate::lock(&self.known_indexes).contains(META_INDEX) {
            return Ok(());
        }
        let (status, body) = self
            .send(
                reqwest::Method::PUT,
                &format!("/{META_INDEX}"),
                Some(
                    json!({
                        "settings": {"index": {"hidden": true, "number_of_shards": 1}}
                    })
                    .to_string(),
                ),
            )
            .await?;
        if !((200..300).contains(&status) || crate::already_exists(&body)) {
            return Err(crate::status_error(status, "ensure meta index", &body));
        }
        crate::lock(&self.known_indexes).insert(META_INDEX.to_string());
        Ok(())
    }
}

impl ElasticsearchSink {
    /// The one write path. `repairs` leaves the source ceiling out, for writes
    /// that expect to lose to a newer version.
    async fn write_batch(&self, batch: Vec<LsnOp>, repairs: bool) -> Result<SinkAck, CoreError> {
        if batch.is_empty() {
            return Err(CoreError::Sink(
                "engine must never send empty batches".into(),
            ));
        }
        self.ensure_batch_indexes(&batch).await?;
        let claimer = crate::lock(&self.index_claimer).clone();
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
                    claimer(crate::collect_batch_indices(&batch[start..nth])).await?;
                }
                let (_, perm) = self.bulk_with_retry(&batch[start..nth], repairs).await?;
                // a rejection is paired with its operation by position, so a
                // run's positions have to be put back where the batch has them
                permanent.extend(perm.into_iter().map(|(i, why)| (start + i, why)));
                if halt_on_rejection && !permanent.is_empty() {
                    return Ok(SinkAck {
                        max_position: None,
                        rejected: crate::rejections(&batch, permanent)?,
                    });
                }
            }
            if let Some(claimer) = &claimer {
                claimer(vec![index.clone()]).await?;
            }
            self.delete_children(index, field, parent_name, parent_id, *version)
                .await?;
            start = nth + 1;
        }
        if start < batch.len() {
            if let Some(claimer) = &claimer {
                claimer(crate::collect_batch_indices(&batch[start..])).await?;
            }
            let (_, perm) = self.bulk_with_retry(&batch[start..], repairs).await?;
            permanent.extend(perm.into_iter().map(|(i, why)| (start + i, why)));
        }
        // the batch is non-empty, checked above
        let max_position = if halt_on_rejection && !permanent.is_empty() {
            None
        } else {
            pg2osync_core::sink::max_position(&batch)
        };
        Ok(SinkAck {
            max_position,
            rejected: crate::rejections(&batch, permanent)?,
        })
    }
}

#[async_trait]
impl Sink for ElasticsearchSink {
    fn set_retry_policy(
        &self,
        max_attempts: u32,
        base_backoff_ms: u64,
        max_elapsed_ms: Option<u64>,
    ) {
        self.retry
            .set(max_attempts, base_backoff_ms, max_elapsed_ms);
    }

    fn set_auth_error_observer(&self, observer: crate::AuthObserver) {
        *crate::lock(&self.auth_observer) = Some(observer);
    }

    fn set_halt_on_rejection(&self, halt: bool) {
        self.halt_on_rejection
            .store(halt, std::sync::atomic::Ordering::Relaxed);
    }

    fn set_write_guard(&self, guard: pg2osync_core::sink::WriteGuard) {
        *crate::lock(&self.write_guard) = Some(guard);
    }

    fn set_index_claimer(&self, claimer: pg2osync_core::sink::IndexClaimer) {
        *crate::lock(&self.index_claimer) = Some(claimer);
    }

    async fn ensure_ready(&self, tables: &[IndexSpec]) -> Result<(), CoreError> {
        self.ensure_meta_index().await?;
        for spec in tables {
            if spec.pattern {
                // nothing exists to create or compare yet: the names come from
                // rows, and the first batch that writes one creates it
                crate::lock(&self.templates).push((spec.name.clone(), spec.mapping.clone()));
                continue;
            }
            let created = self
                .create_index_if_absent(&spec.name, spec.mapping.as_ref(), None)
                .await?;
            crate::lock(&self.known_indexes).insert(spec.name.clone());
            if !created && let Some(mapping) = &spec.mapping {
                let (status, live) = self
                    .send(
                        reqwest::Method::GET,
                        &format!("/{}/_mapping", spec.name),
                        None,
                    )
                    .await?;
                if !(200..300).contains(&status) {
                    return Err(crate::status_error(
                        status,
                        &format!("get mapping for {}", spec.name),
                        &live,
                    ));
                }
                let entry = crate::resolve_live_mapping(&spec.name, &live)?;
                crate::report_mapping(&spec.name, mapping, entry)?;
            }
        }
        let fixed: Vec<String> = tables
            .iter()
            .filter(|s| !s.pattern)
            .map(|s| s.name.clone())
            .collect();
        if let Ok(warnings) = self.check_index_settings(&fixed).await {
            for warning in warnings {
                tracing::warn!(target: "pg2osync::sink", "{warning}");
            }
        }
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
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{index}/_mget"),
                Some(crate::mget_body(ids).to_string()),
            )
            .await?;
        crate::check_mget_docs(status, "mget", &body, ids.len())
    }

    async fn get_stored(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<pg2osync_core::sink::StoredDocument>>, CoreError> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{index}/_mget"),
                Some(crate::mget_body(ids).to_string()),
            )
            .await?;
        crate::check_mget_stored(status, "mget", &body, ids.len())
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
        let claimer = crate::lock(&self.index_claimer).clone();
        if let Some(claimer) = claimer {
            claimer(vec![index.to_string()]).await?;
        }
        // an unrefreshed write is invisible to _delete_by_query and would
        // outlive the TRUNCATE that is supposed to remove it. `index` may be a
        // templated table's glob; _refresh and _delete_by_query expand one
        // themselves.
        self.refresh_target(index).await?;
        // delete_by_query is internally versioned, so it leaves a tombstone
        // above the document's own version and a replayed write is then
        // rejected forever. A versioned bulk delete puts the tombstone at the
        // truncate's position instead.
        if let Some(version) = crate::external_version(version)? {
            return self.truncate_at_version(index, version, &query).await;
        }
        let (status, body) = self
            .send_within(
                reqwest::Method::POST,
                &format!("/{index}/_delete_by_query?refresh=true&conflicts=proceed"),
                Some(json!({"query": query}).to_string()),
                Some(crate::DELETE_BY_QUERY_TIMEOUT),
            )
            .await?;
        crate::check_delete_by_query(status, &format!("truncate {index}"), &body)
    }

    async fn refresh(&self, indices: &[String]) -> Result<(), CoreError> {
        if indices.is_empty() {
            return Ok(());
        }
        self.refresh_target(&indices.join(",")).await
    }

    async fn routing_shard(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        let route = routing.unwrap_or(id);
        let encoded: String = url::form_urlencoded::byte_serialize(route.as_bytes()).collect();
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{index}/_search_shards?routing={encoded}"),
                None,
            )
            .await?;
        crate::parse_search_shards(status, index, id, &body)
    }

    async fn check_index_settings(&self, indices: &[String]) -> Result<Vec<String>, CoreError> {
        if indices.is_empty() {
            return Ok(Vec::new());
        }
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{}/_settings", indices.join(",")),
                None,
            )
            .await?;
        if status == 404 {
            return Ok(Vec::new());
        }
        if !(200..300).contains(&status) {
            return Err(crate::status_error(status, "get settings", &body));
        }
        let data_nodes = match self
            .send(reqwest::Method::GET, "/_cluster/health", None)
            .await
        {
            Ok((200..=299, health)) => health["number_of_data_nodes"].as_u64().unwrap_or(1),
            _ => 1,
        };
        Ok(crate::degraded_settings_warnings(&body, data_nodes))
    }

    async fn scan_keys(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&Value>,
        size: usize,
    ) -> Result<Vec<(String, Value, Option<String>)>, CoreError> {
        let mut query = json!({
            "size": size,
            "sort": [{ key_field: "asc" }],
            "_source": [key_field],
        });
        if let Some((field, value)) = only {
            query["query"] = json!({"term": {field: value}});
        }
        if let Some(after) = after {
            query["search_after"] = json!([after]);
        }
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{index}/_search"),
                Some(query.to_string()),
            )
            .await?;
        let hits = crate::check_search_body(status, &format!("scan {index}"), &body)?;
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
        let mut query = json!({
            "size": size,
            "sort": [{ key_field: "asc" }],
            "_source": [key_field],
            "seq_no_primary_term": true,
        });
        if let Some((field, value)) = only {
            query["query"] = json!({"term": {field: value}});
        }
        if let Some(after) = after {
            query["search_after"] = json!([after]);
        }
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{index}/_search"),
                Some(query.to_string()),
            )
            .await?;
        let hits = crate::check_search_body(status, &format!("scan {index}"), &body)?;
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
        let observer = crate::lock(&self.auth_observer).clone();
        let mut total = ConditionalDeleteOutcome::default();
        let mut pending: Vec<&[ConditionalDelete]> = vec![deletes.as_slice()];
        while let Some(slice) = pending.pop() {
            let mut ndjson = String::new();
            for d in slice {
                ndjson.push_str(&format!(
                    "{{\"delete\":{{\"_index\":{},\"_id\":{}{},\"if_seq_no\":{},\"if_primary_term\":{}}}}}\n",
                    serde_json::to_string(&d.index).unwrap_or_default(),
                    serde_json::to_string(&d.id).unwrap_or_default(),
                    routing_field(d.routing.as_deref()),
                    d.if_seq_no,
                    d.if_primary_term,
                ));
            }
            let result = crate::retry_transient_guarded(
                &self.retry,
                observer.as_ref(),
                Some(&self.write_guard),
                || {
                    let ndjson = ndjson.clone();
                    async move {
                        let (status, body) = crate::run_guarded(
                            &self.write_guard,
                            self.send(reqwest::Method::POST, "/_bulk?refresh=true", Some(ndjson)),
                        )
                        .await?;
                        crate::parse_conditional_bulk_deletes(status, &body, slice)
                    }
                },
            )
            .await?;
            match result {
                crate::ConditionalBulkAttempt::Done(part) => {
                    total.deleted += part.deleted;
                    total.conflicts += part.conflicts;
                    total.rejected.extend(part.rejected);
                }
                crate::ConditionalBulkAttempt::Split if slice.len() > 1 => {
                    let mid = slice.len() / 2;
                    pending.push(&slice[mid..]);
                    pending.push(&slice[..mid]);
                }
                crate::ConditionalBulkAttempt::Split => {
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
        // as on OpenSearch: one setting for its keys, index privileges only,
        // and open indices only, since a closed one cannot be searched
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!(
                    "/{pattern}/_settings/index.uuid\
                     ?expand_wildcards=open&allow_no_indices=true&ignore_unavailable=true"
                ),
                None,
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(crate::status_error(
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
        Ok(crate::claimed_indices(pattern, &body))
    }

    async fn list_aliases(&self, pattern: &str) -> Result<Vec<(String, String)>, CoreError> {
        let (status, body) = self
            .send(reqwest::Method::GET, &alias_path(pattern), None)
            .await?;
        match status {
            200..=299 if body.is_object() => Ok(crate::held_aliases(pattern, &body)),
            200..=299 => Err(CoreError::Sink(format!(
                "list aliases {pattern}: non-object response: {body}"
            ))),
            // nothing matching, with an error body whose keys are not index
            // names
            404 => Ok(Vec::new()),
            other => Err(crate::status_error(
                other,
                &format!("list aliases {pattern}"),
                &body,
            )),
        }
    }

    async fn index_gc_deletes(
        &self,
        index: &str,
    ) -> Result<Option<std::time::Duration>, CoreError> {
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{index}/_settings?include_defaults=true"),
                None,
            )
            .await?;
        match status {
            404 => Ok(None),
            200..=299 => Ok(crate::parse_gc_deletes(&body)),
            other => Err(crate::status_error(
                other,
                &format!("get gc_deletes for {index}"),
                &body,
            )),
        }
    }

    async fn count_documents(&self, index: &str) -> Result<Option<u64>, CoreError> {
        let (status, body) = self
            .send(reqwest::Method::GET, &format!("/{index}/_count"), None)
            .await?;
        match status {
            404 => Ok(None),
            200..=299 => {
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
            other => Err(crate::status_error(other, &format!("count {index}"), &body)),
        }
    }

    async fn index_exists(&self, name: &str) -> Result<bool, CoreError> {
        let (status, body) = self
            .send(reqwest::Method::HEAD, &format!("/{name}"), None)
            .await?;
        match status {
            200..=299 => Ok(true),
            404 => Ok(false),
            other => Err(crate::status_error(
                other,
                &format!("check index {name}"),
                &body,
            )),
        }
    }

    async fn delete_index(&self, name: &str) -> Result<(), CoreError> {
        let (status, body) = self
            .send(reqwest::Method::DELETE, &format!("/{name}"), None)
            .await?;
        if !(200..300).contains(&status) && status != 404 {
            return Err(crate::status_error(
                status,
                &format!("delete index {name}"),
                &body,
            ));
        }
        Ok(())
    }

    async fn switch_alias(&self, alias: &str, index: &str) -> Result<(), CoreError> {
        self.switch_aliases(&[(alias.to_string(), index.to_string())])
            .await
    }

    async fn switch_aliases(&self, pairs: &[(String, String)]) -> Result<(), CoreError> {
        // as on OpenSearch: one lookup per alias so each remove names a real
        // index, then the whole switch in one request
        let mut holders = std::collections::HashMap::new();
        for (alias, _) in pairs {
            if holders.contains_key(alias) {
                continue;
            }
            let (status, current) = self
                .send(reqwest::Method::GET, &alias_path(alias), None)
                .await?;
            let held = match status {
                200..=299 if current.is_object() => crate::alias_holders(&current),
                200..=299 => {
                    return Err(CoreError::Sink(format!(
                        "read alias {alias}: non-object response: {current}"
                    )));
                }
                404 => Vec::new(),
                other => {
                    return Err(crate::status_error(
                        other,
                        &format!("read alias {alias}"),
                        &current,
                    ));
                }
            };
            holders.insert(alias.clone(), held);
        }
        let actions = crate::alias_actions(pairs, &holders);
        if actions.is_empty() {
            return Ok(());
        }
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                "/_aliases",
                Some(json!({"actions": actions}).to_string()),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(crate::status_error(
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

    async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
        // A search only sees refreshed segments; reading `.pg2osync_meta` stale
        // can hide another stream written moments ago and sweep its documents.
        let (refresh_status, refresh_body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{META_INDEX}/_refresh"),
                None,
            )
            .await?;
        if refresh_status == 404 {
            return Ok(Vec::new());
        }
        crate::check_refresh_body(
            refresh_status,
            &format!("refresh {META_INDEX}"),
            &refresh_body,
        )?;
        let (status, mut body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{META_INDEX}/_search?scroll=1m"),
                Some(
                    json!({
                        "size": 1000,
                        "sort": ["_doc"],
                        "query": { "match_all": {} },
                    })
                    .to_string(),
                ),
            )
            .await?;
        if status == 404 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut scroll_id = body["_scroll_id"].as_str().map(str::to_string);
        loop {
            let hits = crate::check_search_body(status, "list state", &body)?;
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
            let (ns, nb) = self
                .send(
                    reqwest::Method::POST,
                    "/_search/scroll",
                    Some(json!({ "scroll": "1m", "scroll_id": sid }).to_string()),
                )
                .await?;
            if !(200..300).contains(&ns) {
                let _ = self.close_version_scan(&sid).await;
                return Err(crate::status_error(ns, "list state scroll", &nb));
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
        let (status, body) = match cursor {
            None => {
                self.send(
                    reqwest::Method::POST,
                    &format!(
                        "/{index}/_search?scroll=2m&allow_no_indices=true&expand_wildcards=open"
                    ),
                    Some(
                        json!({
                            "size": size.max(1),
                            "sort": ["_doc"],
                            "_source": false,
                            "version": true,
                            "seq_no_primary_term": true,
                            "query": { "match_all": {} },
                        })
                        .to_string(),
                    ),
                )
                .await?
            }
            Some(sid) => {
                self.send(
                    reqwest::Method::POST,
                    "/_search/scroll",
                    Some(json!({ "scroll": "2m", "scroll_id": sid }).to_string()),
                )
                .await?
            }
        };
        if cursor.is_none() && status == 404 {
            return Ok(pg2osync_core::sink::VersionScanPage::default());
        }
        let raw_hits = crate::check_search_body(status, &what, &body)?;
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
            .send(
                reqwest::Method::DELETE,
                "/_search/scroll",
                Some(json!({ "scroll_id": [cursor] }).to_string()),
            )
            .await;
        Ok(())
    }

    async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{META_INDEX}/_doc/{key}"),
                None,
            )
            .await?;
        match status {
            404 => Ok(None),
            other => Ok(Some(
                crate::require_source_doc(other, &format!("read state {key}"), &body)?.clone(),
            )),
        }
    }

    async fn quarantine(
        &self,
        rejected: &[pg2osync_core::sink::Rejection],
    ) -> Result<(), CoreError> {
        // Created explicitly rather than left to auto-creation: the refused
        // document is stored but never searched by its own fields, and indexing
        // it would let the very mapping conflict that refused it refuse it here
        // too.
        let body = json!({
            "settings": {"index": {"hidden": true, "number_of_shards": 1}},
            "mappings": {"properties": {
                "document": {"type": "object", "enabled": false}
            }}
        });
        self.create_index_if_absent(crate::REJECTS_INDEX, Some(&body), None)
            .await?;
        for r in rejected {
            let id = crate::reject_key_for(r);
            let (status, body) = self
                .send(
                    reqwest::Method::PUT,
                    &format!("/{}/_doc/{id}", crate::REJECTS_INDEX),
                    Some(crate::reject_doc(r).to_string()),
                )
                .await?;
            if status != 200 && status != 201 {
                return Err(crate::status_error(
                    status,
                    &format!("quarantine {}/{}", r.index, r.doc_id),
                    &body,
                ));
            }
            crate::check_index_write_body(
                &body,
                &id,
                &format!("quarantine {}/{}", r.index, r.doc_id),
            )?;
        }
        Ok(())
    }

    async fn list_rejects(
        &self,
        limit: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
        // A search only sees refreshed segments, and this total is what bounds
        // the quarantine: reading it stale would hand back budget already spent.
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{}/_refresh", crate::REJECTS_INDEX),
                None,
            )
            .await?;
        // nothing has ever been quarantined, which is not an error
        if status == 404 {
            return Ok((Vec::new(), 0));
        }
        crate::check_refresh_body(status, &format!("refresh {}", crate::REJECTS_INDEX), &body)?;
        let (status, body) = self
            .send(
                reqwest::Method::POST,
                &format!("/{}/_search", crate::REJECTS_INDEX),
                Some(
                    json!({
                        "size": limit,
                        "track_total_hits": true,
                        "sort": [{"at_epoch": {"order": "desc"}}],
                        "query": {"match_all": {}}
                    })
                    .to_string(),
                ),
            )
            .await?;
        let hits = crate::check_search_body(status, "list rejects", &body)?;
        let total = body["hits"]["total"]["value"]
            .as_u64()
            .ok_or_else(|| CoreError::Sink(format!("list rejects: missing total.value: {body}")))?;
        let stored = hits
            .iter()
            .filter_map(|hit| {
                crate::reject_from_doc(hit["_id"].as_str().unwrap_or_default(), &hit["_source"])
            })
            .collect();
        Ok((stored, total))
    }

    async fn clear_reject(&self, id: &str) -> Result<(), CoreError> {
        let (status, body) = self
            .send(
                reqwest::Method::DELETE,
                &format!("/{}/_doc/{id}", crate::REJECTS_INDEX),
                None,
            )
            .await?;
        if status != 200 && status != 404 {
            return Err(crate::status_error(
                status,
                &format!("clear reject {id}"),
                &body,
            ));
        }
        Ok(())
    }

    async fn resolve_indices_with_base(
        &self,
        index: &str,
    ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
        Ok(self
            .get_mapping_json(index)
            .await?
            .map(|body| crate::indices_with_meta_version_base(&body))
            .unwrap_or_default())
    }

    async fn write_index_version_base(
        &self,
        index: &str,
        version_base: u64,
    ) -> Result<(), CoreError> {
        crate::check_write_guard(&self.write_guard)?;
        crate::ensure_meta_version_base(
            index,
            version_base,
            |target| async move { self.get_mapping_json(&target).await },
            |real_index, payload| async move {
                let (ps, pb) = crate::run_guarded(&self.write_guard, async {
                    self.send(
                        reqwest::Method::PUT,
                        &format!("/{real_index}/_mapping"),
                        Some(payload.to_string()),
                    )
                    .await
                })
                .await?;
                if !(200..300).contains(&ps) {
                    return Err(crate::status_error(
                        ps,
                        &format!("write index _meta {real_index}"),
                        &pb,
                    ));
                }
                Ok(())
            },
        )
        .await
    }

    async fn write_state(&self, key: &str, doc: &Value) -> Result<(), CoreError> {
        let path = if key.starts_with(pg2osync_core::stream_state::STREAM_STATE_PREFIX) {
            format!("/{META_INDEX}/_doc/{key}?refresh=true")
        } else {
            format!("/{META_INDEX}/_doc/{key}")
        };
        let (status, body) = self
            .send(reqwest::Method::PUT, &path, Some(doc.to_string()))
            .await?;
        if status != 200 && status != 201 {
            return Err(crate::status_error(
                status,
                &format!("write state {key}"),
                &body,
            ));
        }
        crate::check_index_write_body(&body, key, &format!("write state {key}"))
    }

    async fn clear_state(&self, key: &str) -> Result<(), CoreError> {
        let (status, body) = self
            .send(
                reqwest::Method::DELETE,
                &format!("/{META_INDEX}/_doc/{key}"),
                None,
            )
            .await?;
        if status != 200 && status != 404 {
            return Err(crate::status_error(
                status,
                &format!("clear state {key}"),
                &body,
            ));
        }
        Ok(())
    }

    async fn write_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), CoreError> {
        let doc_id = crate::checkpoint_doc_id(&checkpoint.stream);
        let (status, body) = self
            .send(
                reqwest::Method::PUT,
                &format!("/{META_INDEX}/_doc/{doc_id}"),
                Some(crate::checkpoint_doc(checkpoint).to_string()),
            )
            .await?;
        if status != 200 && status != 201 {
            return Err(crate::status_error(status, "write checkpoint", &body));
        }
        crate::check_index_write_body(&body, &doc_id, "write checkpoint")
    }

    async fn read_checkpoint(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<Checkpoint>, CoreError> {
        let doc_id = crate::checkpoint_doc_id(stream);
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{META_INDEX}/_doc/{doc_id}"),
                None,
            )
            .await?;
        if status == 404 {
            return Ok(None);
        }
        let src = crate::require_source_doc(status, "read checkpoint", &body)?;
        Ok(crate::checkpoint_from_doc(src))
    }

    async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
        self.ensure_meta_index().await?;
        let doc_id = crate::lease_doc_id(&lease.stream);
        let (status, body) = self
            .send(
                reqwest::Method::PUT,
                &format!("/{META_INDEX}/_doc/{doc_id}"),
                Some(crate::lease_doc(lease).to_string()),
            )
            .await?;
        if !(200..300).contains(&status) {
            return Err(crate::status_error(status, "write lease", &body));
        }
        Ok(())
    }

    async fn read_lease_guarded(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
        let doc_id = crate::lease_doc_id(stream);
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{META_INDEX}/_doc/{doc_id}"),
                None,
            )
            .await?;
        if status == 404 {
            return Ok((None, None));
        }
        let src = crate::require_source_doc(status, "read lease", &body)?;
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
        let query = match expected {
            Some(LeaseToken::SeqNo {
                seq_no,
                primary_term,
            }) => {
                format!("if_seq_no={seq_no}&if_primary_term={primary_term}")
            }
            None => "op_type=create".to_string(),
            Some(other) => {
                return Err(CoreError::Sink(format!(
                    "write lease: incompatible token {other:?}"
                )));
            }
        };
        let (status, body) = self
            .send(
                reqwest::Method::PUT,
                &format!("/{META_INDEX}/_doc/{doc_id}?{query}"),
                Some(crate::lease_doc(lease).to_string()),
            )
            .await?;
        if status == 409 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(crate::status_error(status, "write lease", &body));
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
        let doc_id = crate::lease_doc_id(stream);
        let (status, body) = self
            .send(
                reqwest::Method::DELETE,
                &format!(
                    "/{META_INDEX}/_doc/{doc_id}?if_seq_no={seq_no}&if_primary_term={primary_term}"
                ),
                None,
            )
            .await?;
        match status {
            409 => Ok(false),
            404 => Ok(true),
            s if (200..300).contains(&s) => Ok(true),
            other => Err(crate::status_error(other, "clear lease", &body)),
        }
    }

    async fn read_lease(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<Lease>, CoreError> {
        let doc_id = crate::lease_doc_id(stream);
        let (status, body) = self
            .send(
                reqwest::Method::GET,
                &format!("/{META_INDEX}/_doc/{doc_id}"),
                None,
            )
            .await?;
        match status {
            404 => Ok(None),
            other => Ok(crate::lease_from_doc(crate::require_source_doc(
                other,
                "read lease",
                &body,
            )?)),
        }
    }

    async fn clear_lease(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<(), CoreError> {
        let doc_id = crate::lease_doc_id(stream);
        let (status, _) = self
            .send(
                reqwest::Method::DELETE,
                &format!("/{META_INDEX}/_doc/{doc_id}"),
                None,
            )
            .await?;
        if status != 200 && status != 404 {
            return Err(CoreError::Sink(format!("clear lease: {status}")));
        }
        Ok(())
    }

    async fn read_legacy_position_text(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<String>, CoreError> {
        // 1.x read the shared document only when the stream's own was absent,
        // so that is the order its checkpoints can be found in
        for doc_id in [
            crate::checkpoint_doc_id(stream),
            crate::LEGACY_CHECKPOINT_DOC_ID.into(),
        ] {
            let (status, body) = self
                .send(
                    reqwest::Method::GET,
                    &format!("/{META_INDEX}/_doc/{doc_id}"),
                    None,
                )
                .await?;
            match status {
                404 => continue,
                other => {
                    let src = crate::require_source_doc(
                        other,
                        &format!("read 1.x checkpoint {doc_id}"),
                        &body,
                    )?;
                    return Ok(crate::legacy_position_text(src, stream));
                }
            }
        }
        Ok(None)
    }

    async fn health(&self) -> Result<Health, CoreError> {
        let (status, _) = self.send(reqwest::Method::GET, "/", None).await?;
        if status == 200 {
            Ok(Health::Up)
        } else {
            Ok(Health::Down(format!("status {status}")))
        }
    }

    fn note_source_lsn(&self, lsn: u64) {
        self.source_lsn_ceiling
            .fetch_max(lsn, std::sync::atomic::Ordering::Relaxed);
    }

    async fn has_pipeline(&self, name: &str) -> Result<bool, CoreError> {
        let (status, _) = self
            .send(reqwest::Method::GET, &pipeline_path(name), None)
            .await?;
        match status {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(CoreError::Sink(format!(
                "ingest pipeline {name:?} lookup failed: status {status}"
            ))),
        }
    }

    async fn is_alias(&self, name: &str) -> Result<bool, CoreError> {
        // `/_alias/<name>` looks the name up in the alias namespace alone, so
        // an index of that name answers 404 exactly as a name nothing holds
        // does — which is the distinction `require_alias` turns on.
        let (status, _) = self
            .send(reqwest::Method::GET, &alias_path(name), None)
            .await?;
        match status {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(CoreError::Sink(format!(
                "alias {name:?} lookup failed: status {status}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn lines(batch: &[LsnOp]) -> Vec<Value> {
        lines_with(batch, false)
    }

    fn lines_with(batch: &[LsnOp], require_alias: bool) -> Vec<Value> {
        ndjson_body(batch, require_alias)
            .expect("bulk actions")
            .lines()
            // the body ends with the blank line the bulk API requires
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).expect("json line"))
            .collect()
    }

    #[test]
    fn a_routed_action_header_carries_routing_and_version() {
        let batch = vec![
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Upsert {
                    index: "shop".into(),
                    id: "order-7".into(),
                    routing: Some("7".into()),
                    doc: json!({"amount": 3}),
                    version: Some(0x2A),
                    pipeline: None,
                    alias: None,
                },
            },
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Delete {
                    index: "shop".into(),
                    id: "order-8".into(),
                    routing: Some("7".into()),
                    version: Some(0x2A),
                    alias: None,
                },
            },
        ];
        assert_eq!(
            lines(&batch),
            vec![
                json!({"index": {"_index": "shop", "_id": "order-7", "routing": "7",
                                 "version": 42, "version_type": "external_gte"}}),
                json!({"amount": 3}),
                json!({"delete": {"_index": "shop", "_id": "order-8", "routing": "7",
                                  "version": 42, "version_type": "external_gte"}}),
            ]
        );
    }

    #[test]
    fn a_pipeline_name_is_encoded_before_it_reaches_the_url() {
        assert_eq!(
            pipeline_path("embed-products"),
            "/_ingest/pipeline/embed-products"
        );
        assert_eq!(pipeline_path("a/b?c"), "/_ingest/pipeline/a%2Fb%3Fc");
    }

    #[test]
    fn a_parent_id_is_encoded_before_it_reaches_the_url() {
        assert_eq!(query_string(&[("routing", "a&b#c")]), "routing=a%26b%23c");
        assert_eq!(
            query_string(&[("routing", "customer-1")]),
            "routing=customer-1"
        );
    }

    #[test]
    fn an_upsert_names_its_pipeline_and_a_delete_does_not() {
        let batch = vec![
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Upsert {
                    index: "products".into(),
                    id: "7".into(),
                    routing: None,
                    doc: json!({"name": "lamp"}),
                    version: Some(0x2A),
                    pipeline: Some("embed-products".into()),
                    alias: None,
                },
            },
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Delete {
                    index: "products".into(),
                    id: "8".into(),
                    routing: None,
                    version: Some(0x2A),
                    alias: None,
                },
            },
        ];
        assert_eq!(
            lines(&batch),
            vec![
                json!({"index": {"_index": "products", "_id": "7", "version": 42,
                                 "version_type": "external_gte", "pipeline": "embed-products"}}),
                json!({"name": "lamp"}),
                json!({"delete": {"_index": "products", "_id": "8", "version": 42,
                                  "version_type": "external_gte"}}),
            ]
        );
    }

    #[test]
    fn an_unrouted_action_header_is_unchanged() {
        let batch = vec![LsnOp {
            position: crate::test_position(1),
            op: DocumentOp::Delete {
                index: "users".into(),
                id: "1".into(),
                routing: None,
                version: None,
                alias: None,
            },
        }];
        assert_eq!(
            lines(&batch),
            vec![json!({"delete": {"_index": "users", "_id": "1"}})]
        );
    }

    #[test]
    fn require_alias_rides_on_the_upsert_and_the_delete_alike() {
        let batch = vec![
            LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Upsert {
                    index: "users".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"id": 1}),
                    version: None,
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
                    version: None,
                    alias: None,
                },
            },
        ];
        assert_eq!(
            lines_with(&batch, true),
            vec![
                json!({"index": {"_index": "users", "_id": "1", "require_alias": true}}),
                json!({"id": 1}),
                json!({"delete": {"_index": "users", "_id": "2", "require_alias": true}}),
            ]
        );
        // and the wire shape of a deployment that never asked for it is
        // byte-identical to what it always sent
        assert_eq!(
            lines(&batch),
            vec![
                json!({"index": {"_index": "users", "_id": "1"}}),
                json!({"id": 1}),
                json!({"delete": {"_index": "users", "_id": "2"}}),
            ]
        );
    }

    #[test]
    fn a_name_that_is_an_index_is_not_an_alias_path_away() {
        assert_eq!(alias_path("orders"), "/_alias/orders");
        assert_eq!(alias_path("a/b?c"), "/_alias/a%2Fb%3Fc");
    }

    /// A stand-in for Elasticsearch: `answer` maps each request — its line
    /// (`"POST /orders/_refresh"`) and its body — to the status and body it
    /// replies with, and `seen` records every request in the order it arrived.
    ///
    /// Hand-rolled over the TCP listener tokio already ships rather than a
    /// mocking crate: the sink speaks plain HTTP/1.1 through reqwest, and a
    /// canned status per path is all a refresh test needs.
    struct FakeTarget {
        url: String,
        seen: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl FakeTarget {
        async fn start(answer: fn(&str, &str) -> (u16, &'static str)) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind a loopback port");
            let url = format!("http://{}", listener.local_addr().expect("local address"));
            let seen = Arc::new(Mutex::new(Vec::new()));
            let record = Arc::clone(&seen);
            tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let record = Arc::clone(&record);
                    tokio::spawn(async move {
                        let Some((line, sent)) = read_request(&mut stream).await else {
                            return;
                        };
                        crate::lock(&record).push((line.clone(), sent.clone()));
                        let (status, body) = answer(&line, &sent);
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
            Self { url, seen }
        }

        fn sink(&self) -> ElasticsearchSink {
            self.sink_with(false)
        }

        fn sink_with(&self, require_alias: bool) -> ElasticsearchSink {
            ElasticsearchSink::new(ElasticsearchSinkConfig {
                url: self.url.clone(),
                username: None,
                password: None,
                api_key: None,
                tls_verify: true,
                sslrootcert: None,
                retry: crate::RetryPolicy::default(),
                require_alias,
            })
            .expect("a sink over plain http")
        }

        fn seen(&self) -> Vec<String> {
            crate::lock(&self.seen)
                .iter()
                .map(|(line, _)| line.clone())
                .collect()
        }

        /// The bodies of the requests whose line is `line`, parsed as JSON.
        fn bodies(&self, line: &str) -> Vec<Value> {
            crate::lock(&self.seen)
                .iter()
                .filter(|(seen, _)| seen == line)
                .map(|(_, sent)| serde_json::from_str(sent).unwrap_or(Value::Null))
                .collect()
        }
    }

    /// The request line and body of one HTTP/1.1 request, once the whole
    /// request — headers and the body Content-Length announces — has been
    /// read, so the reply never races the client's own write.
    async fn read_request(stream: &mut tokio::net::TcpStream) -> Option<(String, String)> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
            let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&buf[..end]).into_owned();
            let announced = head
                .lines()
                .find_map(|l| {
                    l.split_once(':')
                        .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                })
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() - end - 4 >= announced {
                let mut words = head.lines().next().unwrap_or_default().split_whitespace();
                let line = format!(
                    "{} {}",
                    words.next().unwrap_or_default(),
                    words.next().unwrap_or_default()
                );
                let body = String::from_utf8_lossy(&buf[end + 4..end + 4 + announced]).into_owned();
                return Some((line, body));
            }
        }
    }

    fn refresh_is_refused(line: &str, _sent: &str) -> (u16, &'static str) {
        if line.ends_with("/_refresh") {
            (503, r#"{"error":{"type":"unavailable_shards_exception"}}"#)
        } else {
            (200, r#"{"hits":{"hits":[],"total":{"value":0}}}"#)
        }
    }

    fn assert_stopped_at_refresh(result: Result<(), CoreError>, seen: &[String]) {
        match result {
            Err(CoreError::Sink(msg) | CoreError::SinkTransient(msg)) => {
                assert!(msg.contains("refresh"), "{msg}")
            }
            other => panic!("a refused refresh was not an error: {other:?}"),
        }
        assert_eq!(
            seen.iter().filter(|l| l.ends_with("/_refresh")).count(),
            1,
            "{seen:?}"
        );
        assert_eq!(seen.len(), 1, "a search ran on a stale index: {seen:?}");
    }

    #[tokio::test]
    async fn a_refused_refresh_stops_a_cascade_delete_before_it_searches() {
        let target = FakeTarget::start(refresh_is_refused).await;
        let result = target
            .sink()
            .delete_children("orders", "relation", "customer", "7", Some(42))
            .await;
        assert_stopped_at_refresh(result, &target.seen());
    }

    #[tokio::test]
    async fn a_refused_refresh_stops_a_truncate_before_it_deletes() {
        let target = FakeTarget::start(refresh_is_refused).await;
        let result = target.sink().truncate_index("orders", None, None).await;
        assert_stopped_at_refresh(result, &target.seen());
    }

    #[tokio::test]
    async fn a_refused_refresh_stops_the_rejects_listing_before_it_counts() {
        let target = FakeTarget::start(refresh_is_refused).await;
        let result = target.sink().list_rejects(10).await.map(|_| ());
        assert_stopped_at_refresh(result, &target.seen());
    }

    #[tokio::test]
    async fn a_refused_refresh_stops_list_state_before_it_searches() {
        let target = FakeTarget::start(refresh_is_refused).await;
        let result = target.sink().list_state().await.map(|_| ());
        assert_stopped_at_refresh(result, &target.seen());
    }

    #[tokio::test]
    async fn a_rejects_index_that_was_never_created_lists_nothing() {
        let target = FakeTarget::start(|line, _sent| {
            if line.ends_with("/_refresh") {
                (404, r#"{"error":{"type":"index_not_found_exception"}}"#)
            } else {
                (200, "{}")
            }
        })
        .await;
        let listed = target
            .sink()
            .list_rejects(10)
            .await
            .expect("an empty quarantine");
        assert_eq!(listed.1, 0);
        assert!(listed.0.is_empty());
        assert_eq!(target.seen().len(), 1, "{:?}", target.seen());
    }

    fn a_rejection() -> pg2osync_core::sink::Rejection {
        pg2osync_core::sink::Rejection {
            index: "orders".into(),
            doc_id: "7".into(),
            reason: "mapper_parsing_exception".into(),
            position: crate::test_position(0x2A),
            source_table: None,
            op: DocumentOp::Upsert {
                index: "orders".into(),
                id: "7".into(),
                routing: None,
                doc: json!({"amount": 3}),
                version: Some(0x2A),
                pipeline: None,
                alias: None,
            },
        }
    }

    #[tokio::test]
    async fn a_rejects_index_that_cannot_be_created_fails_the_quarantine() {
        let target = FakeTarget::start(|line, _sent| match line {
            "HEAD /.pg2osync_rejects" => (404, ""),
            "PUT /.pg2osync_rejects" => (500, r#"{"error":{"type":"illegal_state_exception"}}"#),
            _ => (201, "{}"),
        })
        .await;
        let result = target.sink().quarantine(&[a_rejection()]).await;
        assert!(
            matches!(
                result,
                Err(CoreError::Sink(_) | CoreError::SinkTransient(_))
            ),
            "an index that was never created took a document: {result:?}"
        );
        assert_eq!(
            target.seen(),
            vec![
                "HEAD /.pg2osync_rejects".to_string(),
                "PUT /.pg2osync_rejects".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn a_rejects_index_that_already_exists_is_not_created_twice() {
        // absent when probed and there by the time the create lands, which is
        // the race a second writer wins: the end state is the one asked for
        let target = FakeTarget::start(|line, _sent| match line {
            "HEAD /.pg2osync_rejects" => (404, ""),
            "PUT /.pg2osync_rejects" => (
                400,
                r#"{"error":{"type":"resource_already_exists_exception"}}"#,
            ),
            _ => (
                201,
                r#"{"_id":"orders-7-2cdc2e19fcdcd5dc697b737e072f836225ae52ca","result":"created","_shards":{"total":1,"successful":1,"failed":0}}"#,
            ),
        })
        .await;
        target
            .sink()
            .quarantine(&[a_rejection()])
            .await
            .expect("the existing index takes the document");
        assert_eq!(target.seen().len(), 3, "{:?}", target.seen());
    }

    #[tokio::test]
    async fn a_section_that_names_an_alias_creates_nothing_and_starts() {
        // The 400 is what Elasticsearch answers a PUT on an alias name, and it
        // is not the already-exists it tolerates: sending the PUT at all
        // halted every require_alias run before the first write
        // (emresimseeek/pg2osync#178).
        let target = FakeTarget::start(|line, _sent| match line {
            "HEAD /live" => (200, ""),
            "PUT /live" => (
                400,
                r#"{"error":{"type":"invalid_index_name_exception",
                    "reason":"Invalid index name [live], already exists as alias"}}"#,
            ),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        target
            .sink_with(true)
            .ensure_ready(&[IndexSpec {
                name: "live".to_string(),
                mapping: None,
                pattern: false,
            }])
            .await
            .expect("a section pointed at an alias starts");
        assert!(
            !target.seen().contains(&"PUT /live".to_string()),
            "an alias that already resolves is never created: {:?}",
            target.seen()
        );
    }

    #[tokio::test]
    async fn an_alias_nobody_holds_yet_is_only_added() {
        let target = FakeTarget::start(|line, _sent| match line {
            "GET /_alias/live" => (404, r#"{"error":{"type":"alias_not_found_exception"}}"#),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        target
            .sink()
            .switch_alias("live", "orders_v2")
            .await
            .expect("the alias is pointed at the new index");
        assert_eq!(
            target.bodies("POST /_aliases"),
            vec![json!({"actions": [{"add": {"index": "orders_v2", "alias": "live"}}]})]
        );
    }

    #[tokio::test]
    async fn an_alias_someone_holds_is_removed_and_added_in_one_request() {
        let target = FakeTarget::start(|line, _sent| match line {
            "GET /_alias/live" => (200, r#"{"orders_v1":{"aliases":{"live":{}}}}"#),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        target
            .sink()
            .switch_alias("live", "orders_v2")
            .await
            .expect("the alias moves to the new index");
        assert_eq!(
            target.bodies("POST /_aliases"),
            vec![json!({"actions": [
                {"remove": {"index": "orders_v1", "alias": "live"}},
                {"add": {"index": "orders_v2", "alias": "live"}}
            ]})],
            "the swap has to be one atomic request: {:?}",
            target.seen()
        );
    }

    #[tokio::test]
    async fn every_alias_moves_in_one_request() {
        let target = FakeTarget::start(|line, _sent| match line {
            "GET /_alias/acme-live" => (200, r#"{"events-acme":{"aliases":{"acme-live":{}}}}"#),
            "GET /_alias/globex-live" => (404, r#"{"error":{"type":"alias_not_found_exception"}}"#),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        target
            .sink()
            .switch_aliases(&[
                ("acme-live".into(), "g2-events-acme".into()),
                ("globex-live".into(), "g2-events-globex".into()),
            ])
            .await
            .expect("both aliases move");
        assert_eq!(
            target.bodies("POST /_aliases"),
            vec![json!({"actions": [
                {"remove": {"index": "events-acme", "alias": "acme-live"}},
                {"add": {"index": "g2-events-acme", "alias": "acme-live"}},
                {"add": {"index": "g2-events-globex", "alias": "globex-live"}}
            ]})],
            "one atomic request for every tenant: {:?}",
            target.seen()
        );
    }

    #[tokio::test]
    async fn an_index_a_row_chooses_is_created_with_its_alias() {
        let target = FakeTarget::start(|line, _sent| match line {
            "HEAD /events-acme" => (404, ""),
            "POST /_bulk" => (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#,
            ),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        let sink = target.sink();
        sink.ensure_ready(&[IndexSpec {
            name: "events-*".into(),
            mapping: None,
            pattern: true,
        }])
        .await
        .expect("a template is recorded");
        sink.write(vec![LsnOp {
            position: crate::test_position(1),
            op: DocumentOp::Upsert {
                index: "events-acme".into(),
                id: "1".into(),
                routing: None,
                doc: json!({"n": 1}),
                version: None,
                pipeline: None,
                alias: Some("acme-live".into()),
            },
        }])
        .await
        .expect("written");
        assert_eq!(
            target.bodies("PUT /events-acme"),
            vec![json!({"aliases": {"acme-live": {}}})],
            "the index and its alias appear in one step: {:?}",
            target.seen()
        );
    }

    #[tokio::test]
    async fn an_index_deleted_while_the_pipeline_runs_is_created_again_with_its_alias() {
        // every look finds events-acme missing: it was dropped after the
        // first batch created it, and the second upsert would otherwise make
        // the target auto-create it bare
        let target = FakeTarget::start(|line, _sent| match line {
            "HEAD /events-acme" => (404, ""),
            "POST /_bulk" => (
                200,
                r#"{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}"#,
            ),
            _ => (200, r#"{"acknowledged":true}"#),
        })
        .await;
        let sink = target.sink();
        sink.ensure_ready(&[IndexSpec {
            name: "events-*".into(),
            mapping: None,
            pattern: true,
        }])
        .await
        .expect("a template is recorded");
        for _ in 0..2 {
            sink.write(vec![LsnOp {
                position: crate::test_position(1),
                op: DocumentOp::Upsert {
                    index: "events-acme".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"n": 1}),
                    version: None,
                    pipeline: None,
                    alias: Some("acme-live".into()),
                },
            }])
            .await
            .expect("written");
        }
        assert_eq!(
            target.bodies("PUT /events-acme"),
            vec![
                json!({"aliases": {"acme-live": {}}}),
                json!({"aliases": {"acme-live": {}}})
            ],
            "{:?}",
            target.seen()
        );
    }

    /// A templated name an alias already holds: `HEAD` answers 200 for it
    /// as for an index, so only `/_alias/<name>` tells the two apart.
    fn a_templated_name_held_by(alias_lookup: u16) -> fn(&str, &str) -> (u16, &'static str) {
        match alias_lookup {
            200 => |line, _| match line {
                "GET /_alias/events-events-live" => (
                    200,
                    r#"{"events-events":{"aliases":{"events-events-live":{}}}}"#,
                ),
                "POST /_bulk" => (
                    200,
                    r#"{"errors":false,"items":[{"index":{"_id":"1","status":200}}]}"#,
                ),
                _ => (200, r#"{"acknowledged":true}"#),
            },
            _ => |line, _| match line {
                "GET /_alias/events-events-live" => (404, r#"{"status":404}"#),
                "POST /_bulk" => (
                    200,
                    r#"{"errors":false,"items":[{"index":{"_id":"1","status":200}}]}"#,
                ),
                _ => (200, r#"{"acknowledged":true}"#),
            },
        }
    }

    async fn write_a_tenant_events_live(target: &FakeTarget) -> Result<SinkAck, CoreError> {
        let sink = target.sink();
        sink.ensure_ready(&[IndexSpec {
            name: "events-*".into(),
            mapping: None,
            pattern: true,
        }])
        .await
        .expect("a template is recorded");
        sink.write(vec![LsnOp {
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
        .await
    }

    #[tokio::test]
    async fn a_row_whose_index_is_the_name_of_an_alias_halts_before_writing_through_it() {
        // tenant `events` made `events-events` with the alias
        // `events-events-live`; tenant `events-live` renders that alias's name
        let target = FakeTarget::start(a_templated_name_held_by(200)).await;
        let err = write_a_tenant_events_live(&target)
            .await
            .expect_err("an alias is not an index the row may be filed in");
        assert!(err.to_string().contains("events-events-live"), "{err}");
        assert!(
            !target.seen().iter().any(|line| line == "POST /_bulk"),
            "nothing reached the index behind the alias: {:?}",
            target.seen()
        );
    }

    #[tokio::test]
    async fn a_row_whose_index_already_exists_is_written_to_it() {
        let target = FakeTarget::start(a_templated_name_held_by(404)).await;
        write_a_tenant_events_live(&target)
            .await
            .expect("an existing index is the row's own");
        assert!(
            target.seen().iter().any(|line| line == "POST /_bulk"),
            "{:?}",
            target.seen()
        );
    }

    #[tokio::test]
    async fn a_scan_walks_every_page_and_keeps_the_routing_of_each_hit() {
        let target = FakeTarget::start(|_line, sent| {
            if sent.contains("search_after") {
                (
                    200,
                    r#"{"timed_out":false,"_shards":{"failed":0},"hits":{"hits":[
                        {"_id":"3","sort":[3],"_routing":"7"},
                        {"_id":"4","sort":[4]}
                    ]}}"#,
                )
            } else {
                (
                    200,
                    r#"{"timed_out":false,"_shards":{"failed":0},"hits":{"hits":[
                        {"_id":"1","sort":[1],"_routing":"7"},
                        {"_id":"2","sort":[2]}
                    ]}}"#,
                )
            }
        })
        .await;
        let sink = target.sink();
        let mut seen: Vec<(String, Value, Option<String>)> = Vec::new();
        let mut after: Option<Value> = None;
        for _ in 0..2 {
            let page = sink
                .scan_keys("orders", "id", None, after.as_ref(), 2)
                .await
                .expect("a page of keys");
            after = page.last().map(|(_, key, _)| key.clone());
            seen.extend(page);
        }
        assert_eq!(
            seen,
            vec![
                ("1".to_string(), json!(1), Some("7".to_string())),
                ("2".to_string(), json!(2), None),
                ("3".to_string(), json!(3), Some("7".to_string())),
                ("4".to_string(), json!(4), None),
            ]
        );
        let sent = target.bodies("POST /orders/_search");
        assert_eq!(sent[0]["sort"], json!([{"id": "asc"}]));
        assert_eq!(sent[0].get("search_after"), None);
        assert_eq!(sent[1]["search_after"], json!([2]));
    }

    #[tokio::test]
    async fn a_name_the_alias_namespace_does_not_hold_is_not_an_alias() {
        let target = FakeTarget::start(|line, _sent| match line {
            "GET /_alias/orders_live" => (200, r#"{"orders-1":{"aliases":{"orders_live":{}}}}"#),
            _ => (404, r#"{"error":{"type":"alias_not_found_exception"}}"#),
        })
        .await;
        let sink = target.sink();
        assert!(sink.is_alias("orders_live").await.expect("a lookup"));
        // an index of that name answers the same 404 a name nothing holds
        // does, which is exactly the distinction validate needs
        assert!(!sink.is_alias("orders").await.expect("a lookup"));
    }

    #[tokio::test]
    async fn a_write_past_the_alias_is_refused_permanently_and_says_so() {
        let target = FakeTarget::start(|line, _sent| match line {
            "POST /_bulk" => (
                200,
                r#"{"errors":true,"items":[{"index":{"_index":"orders","_id":"1","status":404,
                   "error":{"type":"index_not_found_exception","index":"orders",
                   "reason":"no such index [orders] and [require_alias] request flag is [true] and [orders] is not an alias"}}}]}"#,
            ),
            _ => (200, "{}"),
        })
        .await;
        let ack = target
            .sink_with(true)
            .write(vec![LsnOp {
                position: crate::test_position(0x2A),
                op: DocumentOp::Upsert {
                    index: "orders".into(),
                    id: "1".into(),
                    routing: None,
                    doc: json!({"id": 1}),
                    version: Some(0x2A),
                    pipeline: None,
                    alias: None,
                },
            }])
            .await
            .expect("a refused item is reported, not raised");
        assert_eq!(ack.rejected.len(), 1, "and it is a rejection, not a retry");
        assert_eq!(
            ack.rejected[0].reason,
            "orders is not an alias; with require_alias every write must go through one"
        );
        assert_eq!(ack.rejected[0].doc_id, "1");
        assert!(
            target.seen().contains(&"POST /_bulk".to_string()),
            "the refusal came out of a real bulk request"
        );
    }

    #[tokio::test]
    async fn a_checkpoint_under_the_shared_document_is_not_read() {
        use pg2osync_core::checkpoint::{SOURCE_MYSQL, StreamId};
        // nothing writes the shared document any more, so nothing may resume
        // from it either, even when it holds a complete current-layout one
        let target = FakeTarget::start(|line, _sent| {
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
        let stream = StreamId {
            source: SOURCE_MYSQL.into(),
            stream: "424242".into(),
            publication: String::new(),
        };
        assert_eq!(target.sink().read_checkpoint(&stream).await.unwrap(), None);
        assert_eq!(
            target.seen(),
            vec![format!("GET /{META_INDEX}/_doc/mysql-424242")]
        );
    }

    /// `_source` as 1.5.2 wrote it for MySQL server 424242.
    const MYSQL_1X_HIT: &str = r#"{"found":true,"_source":{"source":"mysql","stream":"424242",
        "slot_name":"424242","publication":"","position":"binlog.000004:1234;base=1099511627776",
        "token":1116691498194,"instance_id":"","updated_at_epoch":1700000000,"schema_version":2}}"#;

    #[tokio::test]
    async fn a_1x_checkpoint_under_the_stream_document_is_read_as_text() {
        let target = FakeTarget::start(|line, _sent| {
            if line.ends_with("/_doc/mysql-424242") {
                (200, MYSQL_1X_HIT)
            } else {
                (404, r#"{"found":false}"#)
            }
        })
        .await;
        assert_eq!(
            target
                .sink()
                .read_legacy_position_text(&crate::tests::mysql_stream())
                .await
                .unwrap()
                .as_deref(),
            Some("binlog.000004:1234;base=1099511627776")
        );
        assert_eq!(
            target.seen(),
            vec![format!("GET /{META_INDEX}/_doc/mysql-424242")]
        );
    }

    #[tokio::test]
    async fn a_1x_checkpoint_under_the_shared_document_is_read_as_text() {
        let target = FakeTarget::start(|line, _sent| {
            if line.ends_with("/_doc/default") {
                (200, MYSQL_1X_HIT)
            } else {
                (404, r#"{"found":false}"#)
            }
        })
        .await;
        assert_eq!(
            target
                .sink()
                .read_legacy_position_text(&crate::tests::mysql_stream())
                .await
                .unwrap()
                .as_deref(),
            Some("binlog.000004:1234;base=1099511627776")
        );
        assert_eq!(
            target.seen(),
            vec![
                format!("GET /{META_INDEX}/_doc/mysql-424242"),
                format!("GET /{META_INDEX}/_doc/default"),
            ]
        );
        let other = pg2osync_core::checkpoint::StreamId {
            stream: "7".into(),
            ..crate::tests::mysql_stream()
        };
        assert_eq!(
            target
                .sink()
                .read_legacy_position_text(&other)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn no_1x_checkpoint_anywhere_is_none_and_an_unreadable_one_is_an_error() {
        let target = FakeTarget::start(|_, _| (404, r#"{"found":false}"#)).await;
        assert_eq!(
            target
                .sink()
                .read_legacy_position_text(&crate::tests::mysql_stream())
                .await
                .unwrap(),
            None
        );
        let target = FakeTarget::start(|_, _| (500, r#"{"error":"boom"}"#)).await;
        assert!(
            target
                .sink()
                .read_legacy_position_text(&crate::tests::mysql_stream())
                .await
                .is_err()
        );
    }

    async fn queued_target(
        responses: Vec<(u16, String)>,
    ) -> (String, Arc<Mutex<Vec<(String, String)>>>) {
        use std::collections::VecDeque;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let url = format!("http://{}", listener.local_addr().expect("addr"));
        let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let queue = Arc::clone(&queue);
                let record = Arc::clone(&record);
                tokio::spawn(async move {
                    let Some((line, sent)) = read_request(&mut stream).await else {
                        return;
                    };
                    crate::lock(&record).push((line, sent));
                    let (status, body) = crate::lock(&queue)
                        .pop_front()
                        .unwrap_or((500, "{}".to_string()));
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

    fn es_sink(url: String) -> ElasticsearchSink {
        ElasticsearchSink::new(ElasticsearchSinkConfig {
            url,
            username: None,
            password: None,
            api_key: None,
            tls_verify: true,
            sslrootcert: None,
            retry: crate::RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap()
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
            let res = es_sink(url).write(two_upserts()).await;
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
        let ack = es_sink(url)
            .write(two_upserts())
            .await
            .expect("split halves succeed");
        assert!(ack.rejected.is_empty());
        let sent = crate::lock(&seen).clone();
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert!(sent[1].1.contains("\"id\":1"));
        assert!(sent[2].1.contains("\"id\":2"));

        let (url, _) = queued_target(vec![(413, String::new())]).await;
        let ack = es_sink(url)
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
        let ack = es_sink(url)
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
        let sent = crate::lock(&seen).clone();
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert!(sent[1].1.contains("\"id\":1"));
        assert!(sent[2].1.contains("\"id\":2"));
    }

    #[tokio::test]
    async fn es_non_bulk_endpoints_reject_bad_status_and_missing_fields() {
        let (url, _) = queued_target(vec![(
            400,
            r#"{"error":{"type":"illegal_argument_exception"}}"#.into(),
        )])
        .await;
        assert!(es_sink(url).ensure_meta_index().await.is_err());

        let (url, _) = queued_target(vec![(200, r#"{"ok":true}"#.into())]).await;
        let stream = pg2osync_core::checkpoint::StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "s".into(),
            publication: "p".into(),
        };
        assert!(es_sink(url).read_checkpoint(&stream).await.is_err());

        let (url, _) = queued_target(vec![(200, r#"{"docs":[]}"#.into())]).await;
        assert!(
            es_sink(url)
                .get_documents("users", &[("1".into(), None)])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn truncate_and_cascade_fail_on_bad_search_or_failed_delete_items() {
        let (url, _) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (503, r#"{"error":"unavailable"}"#.into()),
        ])
        .await;
        assert!(
            es_sink(url)
                .truncate_index("orders", Some(10), None)
                .await
                .is_err()
        );

        let (url, _) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (
                200,
                r#"{"timed_out":false,"_shards":{"failed":1},"hits":{"hits":[]}}"#.into(),
            ),
        ])
        .await;
        assert!(
            es_sink(url)
                .truncate_index("orders", Some(10), None)
                .await
                .is_err()
        );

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
        assert!(
            es_sink(url)
                .truncate_index("orders", Some(10), None)
                .await
                .is_err()
        );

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
        assert!(
            es_sink(url)
                .delete_children("orders", "relation", "customer", "7", Some(10))
                .await
                .is_err()
        );

        let (url, _) = queued_target(vec![
            (
                200,
                r#"{"_shards":{"total":1,"successful":1,"failed":0}}"#.into(),
            ),
            (200, r#"{"timed_out":true,"failures":[]}"#.into()),
        ])
        .await;
        assert!(
            es_sink(url)
                .truncate_index("orders", None, None)
                .await
                .is_err()
        );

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
        es_sink(url)
            .truncate_index("orders", Some(10), None)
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
        let sink = es_sink(url);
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
        let recorded = crate::lock(&seen).clone();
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
            (409, r#"{"error":{"type":"version_conflict_engine_exception"}}"#.into()),
        ])
        .await;
        let sink = es_sink(url);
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
        let recorded = crate::lock(&seen).clone();
        assert!(
            recorded[2].0.contains("op_type=create"),
            "{:?}",
            recorded[2].0
        );
        assert!(
            recorded[4].0.contains("if_seq_no=9") && recorded[4].0.contains("if_primary_term=3"),
            "{:?}",
            recorded[4].0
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
        let sink = es_sink(url);
        sink.truncate_index("orders", Some(10), None)
            .await
            .expect("truncate must walk past newer page");
        let recorded = crate::lock(&seen).clone();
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
        let sink = es_sink(url);
        let err = sink
            .delete_children("orders", "relation", "customer", "7", Some(10))
            .await
            .expect_err("refresh with _shards.failed > 0 must fail before cascade search");
        assert!(err.to_string().contains("shard"), "{err}");
        assert_eq!(
            crate::lock(&seen).len(),
            1,
            "must not issue search after failed refresh"
        );
    }

    #[tokio::test]
    async fn meta_version_base_noop_when_gte_retries_and_errors_after_three_overwrites() {
        // Review #8: already >= requested base performs a single GET and zero PUTs.
        let (url, seen) = queued_target(vec![(
            200,
            r#"{"orders":{"mappings":{"_meta":{"owner":"app","pg2osync":{"version_base":500}}}}}"#
                .into(),
        )])
        .await;
        let sink = es_sink(url);
        sink.write_index_version_base("orders", 400)
            .await
            .expect("no-op when already >= base");
        assert_eq!(crate::lock(&seen).len(), 1);

        // Concurrent lower overwrite on attempt 1, succeeds on attempt 2, keeps owner key.
        let (url, seen) = queued_target(vec![
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"owner":"app"}}}}"#.into(),
            ),
            (200, r#"{"acknowledged":true}"#.into()),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"owner":"app","pg2osync":{"version_base":100}}}}}"#
                    .into(),
            ),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"owner":"app","pg2osync":{"version_base":100}}}}}"#
                    .into(),
            ),
            (200, r#"{"acknowledged":true}"#.into()),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"owner":"app","pg2osync":{"version_base":500}}}}}"#
                    .into(),
            ),
        ])
        .await;
        let sink = es_sink(url);
        sink.write_index_version_base("orders", 500)
            .await
            .expect("retries and succeeds on second attempt");
        let calls = crate::lock(&seen).clone();
        assert_eq!(calls.len(), 6);
        assert!(calls[1].1.contains(r#""owner":"app""#));
        assert!(calls[1].1.contains(r#""version_base":500"#));

        // Always overwritten by a lower value: errors after 3 attempts.
        let (url, _seen) = queued_target(vec![
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"pg2osync":{"version_base":10}}}}}"#.into(),
            ),
            (200, r#"{"acknowledged":true}"#.into()),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"pg2osync":{"version_base":10}}}}}"#.into(),
            ),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"pg2osync":{"version_base":10}}}}}"#.into(),
            ),
            (200, r#"{"acknowledged":true}"#.into()),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"pg2osync":{"version_base":10}}}}}"#.into(),
            ),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"pg2osync":{"version_base":10}}}}}"#.into(),
            ),
            (200, r#"{"acknowledged":true}"#.into()),
            (
                200,
                r#"{"orders":{"mappings":{"_meta":{"pg2osync":{"version_base":10}}}}}"#.into(),
            ),
        ])
        .await;
        let sink = es_sink(url);
        let err = sink
            .write_index_version_base("orders", 500)
            .await
            .expect_err("must error after 3 failed verifications");
        assert!(err.to_string().contains("after 3 attempts"), "{err}");
    }

    #[tokio::test]
    async fn bulk_response_concrete_index_is_claimed_before_write_returns() {
        // Review #1 (round 3): alias switched mid-flight so the bulk response
        // returns `_index: "orders-v2"` while the request targeted "orders-alias".
        let (url, _seen) = queued_target(vec![(
            200,
            r#"{"errors":false,"items":[{"index":{"_index":"orders-v2","_id":"1","status":201}}]}"#
                .into(),
        )])
        .await;
        let sink = es_sink(url);
        let claimed = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let claimed_ref = claimed.clone();
        sink.set_index_claimer(std::sync::Arc::new(move |names| {
            let claimed_ref = claimed_ref.clone();
            Box::pin(async move {
                claimed_ref.lock().unwrap().push(names);
                Ok(())
            })
        }));
        sink.write(vec![LsnOp {
            position: Some(pg2osync_core::position::Position::from_bytes(b"1")),
            op: DocumentOp::Upsert {
                index: "orders-alias".into(),
                id: "1".into(),
                alias: None,
                routing: None,
                doc: json!({"id": "1"}),
                version: Some(10),
                pipeline: None,
            },
        }])
        .await
        .expect("bulk write succeeds");
        let calls = claimed.lock().unwrap().clone();
        assert_eq!(calls.len(), 2, "must claim pre-write and post-response");
        assert_eq!(calls[0], vec!["orders-alias"]);
        assert_eq!(calls[1], vec!["orders-v2"]);
    }

    #[tokio::test]
    async fn halt_mode_skips_post_rejection_claim_split_second_half_and_cascade() {
        // Post-response claimer must not run after a permanent rejection in halt mode.
        let (url, _seen) = queued_target(vec![(
            200,
            r#"{"errors":true,"items":[{"index":{"_index":"orders-v2","_id":"1","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad"}}}]}"#
                .into(),
        )])
        .await;
        let sink = es_sink(url);
        let claim_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cc = claim_calls.clone();
        sink.set_index_claimer(std::sync::Arc::new(move |_| {
            let n = cc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    Ok(())
                } else {
                    Err(CoreError::Sink("lease fenced".into()))
                }
            })
        }));
        let op = |id: &str| LsnOp {
            position: Some(pg2osync_core::position::Position::from_bytes(id.as_bytes())),
            op: DocumentOp::Upsert {
                index: "orders-alias".into(),
                id: id.into(),
                alias: None,
                routing: None,
                doc: json!({"id": id}),
                version: Some(10),
                pipeline: None,
            },
        };
        let ack = sink
            .write(vec![op("1")])
            .await
            .expect("permanent rejection must beat fenced post-response claim");
        assert_eq!(claim_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(ack.max_position.is_none());
        assert_eq!(ack.rejected.len(), 1);

        // Split bulk stops immediately after the first half is permanently rejected.
        let (url2, seen2) = queued_target(vec![
            (
                400,
                r#"{"error":{"type":"mapper_parsing_exception","reason":"bad batch"}}"#.into(),
            ),
            (
                200,
                r#"{"errors":true,"items":[{"index":{"_id":"1","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad doc"}}}]}"#
                    .into(),
            ),
        ])
        .await;
        let sink2 = es_sink(url2);
        let ack2 = sink2
            .write(vec![op("1"), op("2")])
            .await
            .expect("first half rejection must return without sending second half");
        assert_eq!(ack2.rejected.len(), 1);
        assert_eq!(ack2.rejected[0].doc_id, "1");
        assert_eq!(
            seen2.lock().unwrap().len(),
            2,
            "second half must not be sent"
        );

        // Cascade and later run for another index must not execute or be claimed in halt mode.
        let (url3, seen3) = queued_target(vec![(
            200,
            r#"{"errors":true,"items":[{"index":{"_id":"1","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad doc"}}}]}"#
                .into(),
        )])
        .await;
        let sink3 = es_sink(url3);
        let claimed3 = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let c3 = claimed3.clone();
        sink3.set_index_claimer(std::sync::Arc::new(move |names| {
            let c3 = c3.clone();
            Box::pin(async move {
                c3.lock().unwrap().push(names);
                Ok(())
            })
        }));
        let ack3 = sink3
            .write(vec![
                op("1"),
                LsnOp {
                    position: Some(pg2osync_core::position::Position::from_bytes(b"2")),
                    op: DocumentOp::DeleteChildren {
                        index: "orders-alias".into(),
                        field: "items".into(),
                        parent_name: "order_id".into(),
                        parent_id: "1".into(),
                        version: Some(11),
                    },
                },
                LsnOp {
                    position: Some(pg2osync_core::position::Position::from_bytes(b"3")),
                    op: DocumentOp::Upsert {
                        index: "index-b".into(),
                        id: "3".into(),
                        alias: None,
                        routing: None,
                        doc: json!({"id": "3"}),
                        version: Some(12),
                        pipeline: None,
                    },
                },
            ])
            .await
            .expect("must return rejection before running cascade");
        assert_eq!(ack3.rejected.len(), 1);
        assert_eq!(seen3.lock().unwrap().len(), 1, "cascade must not run");
        assert_eq!(
            *claimed3.lock().unwrap(),
            vec![vec!["orders-alias".to_string()]],
            "must claim only the run before the cascade, never index-b"
        );
    }

    #[test]
    fn split_point_keeps_same_document_groups_together() {
        let mk_del = |index: &str, id: &str, routing: Option<&str>| LsnOp {
            position: None,
            op: DocumentOp::Delete {
                index: index.into(),
                id: id.into(),
                routing: routing.map(str::to_string),
                version: Some(1),
                alias: None,
            },
        };
        let mk_up = |index: &str, id: &str, routing: Option<&str>| LsnOp {
            position: None,
            op: DocumentOp::Upsert {
                index: index.into(),
                id: id.into(),
                routing: routing.map(str::to_string),
                doc: json!({"id": id}),
                version: Some(1),
                pipeline: None,
                alias: None,
            },
        };

        // Blind midpoint (2) would cut between Delete(idx, "b") and Upsert(idx, "b").
        let slice = vec![
            mk_up("idx", "a", None),
            mk_del("idx", "b", Some("r1")),
            mk_up("idx", "b", Some("r2")),
            mk_up("idx", "c", None),
        ];
        let cut = crate::split_point(&slice);
        assert!(
            cut == 1 || cut == 3,
            "unexpected cut {cut} inside move pair"
        );

        // Interleaved move across another document stays in one group.
        let interleaved = vec![
            mk_del("idx", "a", Some("r1")),
            mk_up("idx", "b", None),
            mk_up("idx", "a", Some("r2")),
            mk_up("idx", "c", None),
        ];
        assert_eq!(crate::split_point(&interleaved), 3);

        // Single indivisible pair falls back to midpoint so oversized moves can proceed.
        let single_move = vec![
            mk_del("idx", "a", Some("r1")),
            mk_up("idx", "a", Some("r2")),
        ];
        assert_eq!(crate::split_point(&single_move), 1);
    }

    #[tokio::test]
    async fn randomized_bulk_splits_and_failures_converge_to_model() {
        use std::collections::BTreeMap;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        #[derive(Clone)]
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn range(&mut self, upper: usize) -> usize {
                (self.next() as usize) % upper
            }
        }

        type TargetState = BTreeMap<(String, String, Option<String>), Value>;

        fn apply_model(state: &mut TargetState, op: &DocumentOp) {
            match op {
                DocumentOp::Upsert {
                    index,
                    id,
                    routing,
                    doc,
                    ..
                } => {
                    state.insert((index.clone(), id.clone(), routing.clone()), doc.clone());
                }
                DocumentOp::Delete {
                    index, id, routing, ..
                } => {
                    state.remove(&(index.clone(), id.clone(), routing.clone()));
                }
                DocumentOp::DeleteChildren { .. } => {}
            }
        }

        type ParsedBulkAction = (String, String, String, Option<String>, Option<Value>);

        fn parse_bulk_ndjson(body: &str) -> Vec<ParsedBulkAction> {
            let mut out = Vec::new();
            let mut lines = body.lines().filter(|l| !l.trim().is_empty());
            while let Some(header_line) = lines.next() {
                let header: Value = serde_json::from_str(header_line).expect("valid bulk header");
                if let Some(d) = header.get("delete") {
                    out.push((
                        "delete".into(),
                        d["_index"].as_str().unwrap().into(),
                        d["_id"].as_str().unwrap().into(),
                        d.get("routing").and_then(Value::as_str).map(str::to_string),
                        None,
                    ));
                } else if let Some(ix) = header.get("index") {
                    let doc: Value = serde_json::from_str(lines.next().expect("index doc body"))
                        .expect("valid doc json");
                    out.push((
                        "index".into(),
                        ix["_index"].as_str().unwrap().into(),
                        ix["_id"].as_str().unwrap().into(),
                        ix.get("routing")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        Some(doc),
                    ));
                }
            }
            out
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let target_state = Arc::new(Mutex::new(TargetState::new()));
        let max_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
        let fail_countdown = Arc::new(Mutex::new(Vec::<bool>::new()));
        let split_violations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tracked_pairs = Arc::new(Mutex::new(Vec::<(String, String, Option<String>)>::new()));

        let state_srv = Arc::clone(&target_state);
        let max_srv = Arc::clone(&max_bytes);
        let fail_srv = Arc::clone(&fail_countdown);
        let viol_srv = Arc::clone(&split_violations);
        let pairs_srv = Arc::clone(&tracked_pairs);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end;
                loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let content_len: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body =
                    String::from_utf8_lossy(&buf[header_end..header_end + content_len]).to_string();

                let (status, resp_body) = if head.contains("/_bulk") {
                    let limit = max_srv.load(std::sync::atomic::Ordering::SeqCst);
                    if body.len() > limit {
                        (413, r#"{"error":"payload too large"}"#.to_string())
                    } else if fail_srv.lock().unwrap().pop().unwrap_or(false) {
                        (503, r#"{"error":"injected transient failure"}"#.to_string())
                    } else {
                        let actions = parse_bulk_ndjson(&body);
                        // Check no move pair that fits within `limit` was split across requests.
                        let pairs = pairs_srv.lock().unwrap();
                        for (p_idx, p_id, p_old_r) in pairs.iter() {
                            let has_del = actions.iter().any(|(kind, i, id, r, _)| {
                                kind == "delete" && i == p_idx && id == p_id && r == p_old_r
                            });
                            let has_up = actions.iter().any(|(kind, i, id, _, _)| {
                                kind == "index" && i == p_idx && id == p_id
                            });
                            if has_del && !has_up {
                                viol_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            }
                        }
                        drop(pairs);

                        let mut st = state_srv.lock().unwrap();
                        let mut items = Vec::with_capacity(actions.len());
                        for (kind, idx, id, routing, doc) in actions {
                            if kind == "delete" {
                                st.remove(&(idx.clone(), id.clone(), routing));
                                items.push(json!({"delete": {"_index": idx, "_id": id, "status": 200, "result": "deleted"}}));
                            } else {
                                st.insert((idx.clone(), id.clone(), routing), doc.unwrap());
                                items.push(json!({"index": {"_index": idx, "_id": id, "status": 200, "result": "created"}}));
                            }
                        }
                        (200, json!({"errors": false, "items": items}).to_string())
                    }
                } else {
                    // Index creation / metadata endpoints succeed immediately.
                    (200, r#"{"acknowledged":true}"#.to_string())
                };
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let sink = ElasticsearchSink::new(ElasticsearchSinkConfig {
            url: format!("http://{addr}"),
            username: None,
            password: None,
            api_key: None,
            tls_verify: true,
            sslrootcert: None,
            // Single attempt per write so failures surface to our outer replay loop.
            retry: crate::RetryPolicy::new(1, 1, None),
            require_alias: false,
        })
        .unwrap();

        let mut rng = Rng(0x2027_0102_b17c_5917);
        let mut model = TargetState::new();
        let mut version = 1u64;

        for round in 0..40 {
            let mut batch = Vec::new();
            let mut batch_pairs = Vec::new();
            let n_items = 3 + rng.range(6);
            for slot in 0..n_items {
                let doc_id = format!("d-{round}-{slot}");
                let pad = "x".repeat(20 + rng.range(60));
                match rng.range(4) {
                    0 => {
                        // Simple upsert.
                        let routing = Some(format!("r{}", rng.range(3)));
                        batch.push(LsnOp {
                            position: Some(pg2osync_core::position::Position::from_bytes(
                                (version as u32).to_be_bytes(),
                            )),
                            op: DocumentOp::Upsert {
                                index: "items".into(),
                                id: doc_id,
                                routing,
                                doc: json!({"v": version, "p": pad}),
                                version: Some(version),
                                pipeline: None,
                                alias: None,
                            },
                        });
                        version += 1;
                    }
                    1 => {
                        // same_doc_move: Delete(old routing) + Upsert(new routing).
                        let old_r = Some(format!("r{}", rng.range(2)));
                        let new_r = Some(format!("r{}", 2 + rng.range(2)));
                        batch_pairs.push(("items".into(), doc_id.clone(), old_r.clone()));
                        batch.push(LsnOp {
                            position: None,
                            op: DocumentOp::Delete {
                                index: "items".into(),
                                id: doc_id.clone(),
                                routing: old_r,
                                version: Some(version),
                                alias: None,
                            },
                        });
                        batch.push(LsnOp {
                            position: Some(pg2osync_core::position::Position::from_bytes(
                                (version as u32).to_be_bytes(),
                            )),
                            op: DocumentOp::Upsert {
                                index: "items".into(),
                                id: doc_id,
                                routing: new_r,
                                doc: json!({"v": version, "p": pad}),
                                version: Some(version),
                                pipeline: None,
                                alias: None,
                            },
                        });
                        version += 1;
                    }
                    2 => {
                        // fan_out pre_delete + upsert of element documents.
                        let elem_id = format!("{doc_id}#e0");
                        let old_r = Some("old".into());
                        let new_r = Some("new".into());
                        batch_pairs.push(("items".into(), elem_id.clone(), old_r.clone()));
                        batch.push(LsnOp {
                            position: None,
                            op: DocumentOp::Delete {
                                index: "items".into(),
                                id: elem_id.clone(),
                                routing: old_r,
                                version: Some(version),
                                alias: None,
                            },
                        });
                        batch.push(LsnOp {
                            position: Some(pg2osync_core::position::Position::from_bytes(
                                (version as u32).to_be_bytes(),
                            )),
                            op: DocumentOp::Upsert {
                                index: "items".into(),
                                id: elem_id,
                                routing: new_r,
                                doc: json!({"v": version, "p": pad}),
                                version: Some(version),
                                pipeline: None,
                                alias: None,
                            },
                        });
                        version += 1;
                    }
                    _ => {
                        // Delete of an existing or fresh document.
                        let routing = Some(format!("r{}", rng.range(3)));
                        batch.push(LsnOp {
                            position: Some(pg2osync_core::position::Position::from_bytes(
                                (version as u32).to_be_bytes(),
                            )),
                            op: DocumentOp::Delete {
                                index: "items".into(),
                                id: doc_id,
                                routing,
                                version: Some(version),
                                alias: None,
                            },
                        });
                        version += 1;
                    }
                }
            }

            // Pick a 413 limit large enough for every individual move pair, small enough
            // to force splitting the whole batch across multiple HTTP requests.
            let max_pair_bytes = batch
                .windows(2)
                .map(|w| ndjson_body(w, false).unwrap().len())
                .max()
                .unwrap_or(256);
            let full_bytes = ndjson_body(&batch, false).unwrap().len();
            let limit = if full_bytes > max_pair_bytes + 1 {
                max_pair_bytes + rng.range(full_bytes - max_pair_bytes)
            } else {
                max_pair_bytes
            };
            max_bytes.store(limit, std::sync::atomic::Ordering::SeqCst);
            *tracked_pairs.lock().unwrap() = batch_pairs;

            // Inject transient 503 on a random subset of attempts, then let replay succeed.
            let mut fails = vec![false; 12];
            for slot in &mut fails {
                *slot = rng.range(4) == 0;
            }
            // Ensure replay terminates deterministically.
            fails.insert(0, false);
            *fail_countdown.lock().unwrap() = fails;

            for op in &batch {
                apply_model(&mut model, &op.op);
            }

            let mut acked = false;
            for _ in 0..20 {
                match sink.write(batch.clone()).await {
                    Ok(ack) => {
                        assert!(ack.rejected.is_empty(), "round {round}: {ack:?}");
                        acked = true;
                        break;
                    }
                    Err(CoreError::SinkTransient(_)) => continue,
                    Err(e) => panic!("round {round}: unexpected error: {e}"),
                }
            }
            assert!(acked, "round {round}: batch never succeeded on replay");
            assert_eq!(
                *target_state.lock().unwrap(),
                model,
                "round {round}: target diverged from model"
            );
        }

        assert_eq!(
            split_violations.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a move pair that fit under the 413 limit was split across requests"
        );

        // Indivisible pair (> limit together, fits separately) with transient failure
        // between Delete and Upsert still converges to model after replay.
        let big_pad = "z".repeat(400);
        let indiv = vec![
            LsnOp {
                position: None,
                op: DocumentOp::Delete {
                    index: "items".into(),
                    id: "big".into(),
                    routing: Some("old".into()),
                    version: Some(version),
                    alias: None,
                },
            },
            LsnOp {
                position: Some(pg2osync_core::position::Position::from_bytes(
                    (version as u32).to_be_bytes(),
                )),
                op: DocumentOp::Upsert {
                    index: "items".into(),
                    id: "big".into(),
                    routing: Some("new".into()),
                    doc: json!({"v": version, "p": big_pad}),
                    version: Some(version),
                    pipeline: None,
                    alias: None,
                },
            },
        ];
        let del_bytes = ndjson_body(&indiv[..1], false).unwrap().len();
        let up_bytes = ndjson_body(&indiv[1..], false).unwrap().len();
        let pair_bytes = ndjson_body(&indiv, false).unwrap().len();
        let indiv_limit = del_bytes.max(up_bytes) + 1;
        assert!(indiv_limit < pair_bytes);
        max_bytes.store(indiv_limit, std::sync::atomic::Ordering::SeqCst);
        tracked_pairs.lock().unwrap().clear();
        // First request: Delete succeeds; second request (Upsert): 503; replay succeeds.
        *fail_countdown.lock().unwrap() = vec![false, false, true, false];
        let first = sink.write(indiv.clone()).await;
        assert!(
            matches!(first, Err(CoreError::SinkTransient(_))),
            "{first:?}"
        );
        sink.write(indiv.clone()).await.expect("replay succeeds");
        for op in &indiv {
            apply_model(&mut model, &op.op);
        }
        assert_eq!(*target_state.lock().unwrap(), model);

        server.abort();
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
        es_sink(url)
            .delete_children("orders-alias", "relation", "customer", "7", Some(10))
            .await
            .expect("delete_children must split on 413 and target concrete indices");
        let recorded = crate::lock(&seen).clone();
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
        es_sink(url)
            .truncate_index("orders", Some(10), None)
            .await
            .expect("truncate must split on 413");
        let bulks = crate::lock(&seen)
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
        let err = es_sink(url)
            .truncate_index("orders", Some(10), None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("413"), "{err}");
    }
}
