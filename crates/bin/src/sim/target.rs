//! The search target: documents under `external_gte` versions with delete
//! markers that expire, the metadata documents, and the wire bulk requests
//! travel over, which loses, delays, repeats and partly refuses them.

use super::{GC_DELETES, INDEX, World};
use async_trait::async_trait;
use pg2osync_core::checkpoint::{Checkpoint, Lease, StreamId};
use pg2osync_core::error::CoreError;
use pg2osync_core::sink::{
    ConditionalDelete, ConditionalDeleteOutcome, Health, IndexSpec, LeaseToken, LsnOp, Rejection,
    ScannedVersion, Sink, SinkAck, StoredDocument, StoredReject, VersionScanPage, WriteGuard,
};
use pg2osync_sink::{BulkWire, OpenSearchSink, OpenSearchSinkConfig, RetryPolicy};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone)]
struct Document {
    version: u64,
    source: Option<Value>,
    deleted_at: Option<Instant>,
    seq_no: u64,
}

/// An earlier state of the target, restored to model a snapshot restore or lost
/// newest writes (e.g. `index.translog.durability: async`).
#[derive(Clone)]
pub(crate) struct TargetSnapshot {
    documents: BTreeMap<String, Document>,
    seq_no: u64,
    checkpoint: Option<Checkpoint>,
    state: BTreeMap<String, Value>,
    index_base: BTreeMap<String, u64>,
}

#[derive(Default)]
pub(crate) struct Target {
    documents: BTreeMap<String, Document>,
    /// Highest version a write of each id arrived with and was answered.
    seen: BTreeMap<String, u64>,
    seq_no: u64,
    checkpoint: Option<Checkpoint>,
    lease: Option<(Lease, u64)>,
    state: BTreeMap<String, Value>,
    index_base: BTreeMap<String, u64>,
    /// The refused row was repaired, as an operator would before a restart.
    pub(crate) repaired: bool,
    /// The process that last wrote the lease document.
    lease_owner: Option<usize>,
    truncated: u64,
    /// Documents left as an earlier write of their own transaction had them,
    /// by a request that arrived after its sender had given it up: both writes
    /// carry the commit's version, which the target cannot order. A known
    /// limit, which a pass of `verify` repairs.
    pub(crate) overtaken: BTreeSet<String>,
    /// Documents a sweep removed, whose marker carries the version it found
    /// and so does not outrank a later write that had not arrived.
    swept: BTreeSet<String>,
    /// How often the index has been built anew.
    built: u64,
    /// Documents brought back by a request that arrived after its sender had
    /// given it up. A TRUNCATE and the sweep of a new generation leave no
    /// marker for a document that has not arrived, and a row written and
    /// deleted by one transaction has both at one version, which
    /// `external_gte` accepts again. A known limit, not a fault of the run.
    pub(crate) revived: BTreeSet<String>,
}

impl Target {
    pub(crate) fn seen(&self, id: &str) -> u64 {
        self.seen.get(id).copied().unwrap_or(0).max(self.truncated)
    }

    /// The position of the stored checkpoint.
    pub(crate) fn checkpointed(&self) -> u64 {
        self.checkpoint
            .as_ref()
            .and_then(|c| pg2osync_source::lsn::Lsn::from_position(&c.ordering))
            .map_or(0, |lsn| lsn.0)
    }

    fn stale_generation(&self, version: u64) -> bool {
        self.index_base
            .get(INDEX)
            .is_some_and(|base| version <= *base)
    }

    /// A new index in the place of the old one.
    pub(crate) fn empty_index(&mut self) {
        self.documents.clear();
        self.built += 1;
    }

    pub(crate) fn forget_seen(&mut self) {
        self.seen.clear();
        self.truncated = 0;
    }

    pub(crate) fn snapshot(&self) -> TargetSnapshot {
        TargetSnapshot {
            documents: self.documents.clone(),
            seq_no: self.seq_no,
            checkpoint: self.checkpoint.clone(),
            state: self.state.clone(),
            index_base: self.index_base.clone(),
        }
    }

    /// Put the target back to `snap`. When `keep_state` is true, only documents
    /// and checkpoint roll back while `stream-state` and index `_meta` stay
    /// newer (partial loss of newest writes).
    pub(crate) fn restore(&mut self, snap: TargetSnapshot, keep_state: bool) {
        self.documents = snap.documents;
        self.seq_no = snap.seq_no;
        self.checkpoint = snap.checkpoint;
        if !keep_state {
            self.state = snap.state;
            self.index_base = snap.index_base;
        }
        self.lease = None;
        self.lease_owner = None;
        self.forget_seen();
        self.swept.clear();
        self.revived.clear();
        self.overtaken.clear();
    }

    /// Whether a write of this version has arrived.
    pub(crate) fn wrote(&self, version: u64) -> bool {
        self.seen.values().any(|seen| *seen == version)
    }

    pub(crate) fn live(&self) -> BTreeMap<String, Value> {
        self.documents
            .iter()
            .filter_map(|(id, d)| Some((id.clone(), d.source.clone()?)))
            .collect()
    }

    /// The version the target compares a write of `id` against: that of the
    /// document, or of its delete marker while the marker is kept.
    fn current(&mut self, id: &str) -> Option<u64> {
        let expired = self
            .documents
            .get(id)
            .is_some_and(|d| d.deleted_at.is_some_and(|at| at.elapsed() > GC_DELETES));
        if expired {
            self.documents.remove(id);
        }
        self.documents.get(id).map(|d| d.version)
    }

    fn put(&mut self, id: &str, version: u64, source: Option<Value>) {
        self.seq_no += 1;
        let deleted_at = source.is_none().then(Instant::now);
        self.documents.insert(
            id.to_string(),
            Document {
                version,
                source,
                deleted_at,
                seq_no: self.seq_no,
            },
        );
    }

    /// A write of the version the document has, as a late request of the same
    /// transaction makes it.
    pub(super) fn repeat(&mut self, id: &str, source: Option<Value>) {
        let version = self.current(id).expect("the document is there");
        let action = if source.is_some() { "index" } else { "delete" };
        self.apply(action, id, version, source);
    }

    /// A document as a read by id finds it.
    pub(super) fn stored(&mut self, id: &str) -> Option<StoredDocument> {
        self.current(id)?;
        let document = self.documents.get(id)?;
        Some(StoredDocument {
            source: document.source.clone()?,
            version: document.version,
            routing: None,
            seq_no: document.seq_no,
            primary_term: 1,
        })
    }

    /// A document lost long enough ago that no delete marker is left.
    pub(super) fn forget(&mut self, id: &str) {
        self.documents.remove(id);
    }

    /// A change made by hand, which no write of the pipeline explains. An
    /// edit keeps the version, and a delete leaves its marker one above it,
    /// as a delete without a version of its own does.
    pub(super) fn tamper(&mut self, id: &str, source: Option<Value>) {
        match source {
            Some(source) => {
                let version = self.current(id).unwrap_or(1);
                self.put(id, version, Some(source));
            }
            None => {
                if let Some(version) = self.current(id) {
                    self.put(id, version + 1, None);
                }
            }
        }
    }

    /// One action of a bulk request and the item the target answers it with.
    pub(super) fn apply(
        &mut self,
        action: &str,
        id: &str,
        version: u64,
        source: Option<Value>,
    ) -> Value {
        let item = |status: u64, extra: Value| {
            let mut entry = json!({"_index": INDEX, "_id": id, "status": status});
            entry
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            json!({ action: entry })
        };
        if source.as_ref().is_some_and(|d| d["body"] == "poison") && !self.repaired {
            return item(
                400,
                json!({"error": {"type": "mapper_parsing_exception", "reason": "failed to parse"}}),
            );
        }
        let current = self.current(id);
        let seen = self.seen.entry(id.to_string()).or_default();
        *seen = (*seen).max(version);
        if let Some(current) = current.filter(|c| *c > version) {
            return item(
                409,
                json!({"error": {"type": "version_conflict_engine_exception", "reason": format!(
                    "[{id}]: version conflict, current version [{current}] is higher than the one provided [{version}]"
                )}}),
            );
        }
        let absent = self.documents.get(id).is_none_or(|d| d.source.is_none());
        let removes = source.is_none();
        self.put(id, version, source);
        if removes && absent {
            item(404, json!({"result": "not_found", "_version": version}))
        } else {
            item(200, json!({"_version": version}))
        }
    }

    pub(super) fn truncate(&mut self, version: u64) {
        self.truncated = self.truncated.max(version);
        let older: Vec<String> = self
            .documents
            .iter()
            .filter(|(_, d)| d.source.is_some() && d.version <= version)
            .map(|(id, _)| id.clone())
            .collect();
        for id in older {
            self.put(&id, version, None);
        }
    }
}

/// The wire of one process.
struct Wire {
    world: Arc<World>,
    process: usize,
    /// `resnapshot` and `reindex` write beside whoever holds the lease.
    lease_free: Arc<AtomicBool>,
    /// A refusal for good reached this process, which has to halt on it.
    refused: Arc<AtomicBool>,
}

fn answer(world: &World, lines: &[u8], from: &str, abandoned: bool) -> (u16, Value) {
    let mut target = world.target.lock().unwrap();
    let mut lines = std::str::from_utf8(lines).unwrap().lines();
    let mut items = Vec::new();
    let mut errors = false;
    while let Some(header) = lines.next() {
        let header: Value = serde_json::from_str(header).unwrap();
        let (action, meta) = header.as_object().unwrap().iter().next().unwrap();
        let id = meta["_id"].as_str().unwrap();
        let version = meta["version"].as_u64().unwrap_or(0);
        if meta["version_type"] != "external_gte" {
            world.violation(format!("a write of {id} carries no version"));
        }
        let source = (action == "index")
            .then(|| serde_json::from_str::<Value>(lines.next().unwrap()).unwrap());
        let item = if world.fault(world.scenario.wire_faults / 4)
            || (action == "delete" && world.refuse_deletes.load(Ordering::Relaxed))
        {
            world.count("bulk item refused for now");
            json!({action: {"_index": INDEX, "_id": id, "status": 429,
                "error": {"type": "es_rejected_execution_exception", "reason": "queue full"}}})
        } else {
            let absent = target.documents.get(id).is_none_or(|d| d.source.is_none());
            let unguarded = version <= target.truncated
                || target.stale_generation(version)
                || target.swept.contains(id)
                // deleted by the transaction that wrote it, at the same version
                || target.current(id) == Some(version);
            // exactly one case leaves a wrong document and is no fault: an
            // earlier write of a transaction that wrote the document again,
            // arriving after the later one
            let base = target.index_base.get(INDEX).copied().unwrap_or(0);
            let earlier = from.contains("sent")
                && target.current(id) == Some(version)
                && target.documents.get(id).and_then(|d| d.source.as_ref()) != source.as_ref()
                && world.pg.lock().unwrap().writes_twice(id, version, base);
            if earlier {
                world.count("document overtaken at an equal version");
                target.overtaken.insert(id.to_string());
            } else if !from.contains("sent") {
                target.overtaken.remove(id);
            }
            // one of a generation that is over may arrive behind its sweep
            // while its sender still waits
            let late = from.contains("sent") && target.stale_generation(version);
            if (abandoned || late) && source.is_some() && absent && unguarded {
                world.count("document revived by an abandoned request");
                target.revived.insert(id.to_string());
            } else if !abandoned {
                // a repeat of the late request itself changes nothing
                target.revived.remove(id);
            }
            target.apply(action, id, version, source)
        };
        world.trace(|| {
            format!(
                "{from} {action} {id}@{version} -> {}",
                item[action]["status"]
            )
        });
        errors |= item[action]["error"].is_object();
        items.push(item);
    }
    (200, json!({"errors": errors, "items": items}))
}

#[async_trait]
impl BulkWire for Wire {
    async fn bulk(&self, lines: &[u8]) -> Result<(u16, Value), String> {
        let (status, body) = self.send(lines).await?;
        let refused = body["items"].as_array().is_some_and(|items| {
            items
                .iter()
                .any(|i| i["index"]["error"]["type"] == "mapper_parsing_exception")
        });
        if refused {
            self.refused.store(true, Ordering::Relaxed);
        }
        Ok((status, body))
    }
}

impl Wire {
    async fn send(&self, lines: &[u8]) -> Result<(u16, Value), String> {
        let world = &self.world;
        world.pause(30).await;
        world.running(self.process).await;
        let owner = world.target.lock().unwrap().lease_owner;
        if !self.lease_free.load(Ordering::Relaxed)
            && owner.is_some_and(|owner| owner != self.process)
        {
            world.violation(format!(
                "process {} sent a write while process {} holds the lease",
                self.process,
                owner.unwrap()
            ));
        }
        let from = format!("process {}", self.process);
        let from = from.as_str();
        if !world.fault(world.scenario.wire_faults) {
            return Ok(answer(world, lines, from, false));
        }
        let kind = world.rng().n(6);
        match kind {
            0 => {
                world.count("bulk not sent: connection refused");
                Err("connection refused".into())
            }
            1 => {
                world.count("bulk applied, answer lost");
                answer(world, lines, from, false);
                Err("connection closed before the answer".into())
            }
            2 => {
                world.count("bulk applied twice");
                answer(world, lines, from, false);
                Ok(answer(world, lines, from, false))
            }
            3 => {
                world.count("bulk refused as a whole");
                Ok((
                    429,
                    json!({"error": {"type": "es_rejected_execution_exception"}}),
                ))
            }
            4 => {
                world.count("target unavailable");
                Ok((503, json!("unavailable")))
            }
            _ => {
                // The request is on its way and arrives whether or not anybody
                // still waits for the answer.
                world.count("bulk answered late");
                let (tx, rx) = tokio::sync::oneshot::channel();
                let (world, lines) = (world.clone(), lines.to_vec());
                let process = self.process;
                let ms = world.rng().n(20_000);
                let delay = Duration::from_millis(ms);
                let late = format!("{from} (sent {ms} ms ago)");
                let built = world.target.lock().unwrap().built;
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    // a suspended sender can no more recall it than one that gave up
                    let abandoned = tx.is_closed() || world.is_paused(process);
                    // an index built anew has a name of its own
                    if world.target.lock().unwrap().built == built {
                        let _ = tx.send(answer(&world, &lines, &late, abandoned));
                    }
                });
                rx.await.map_err(|e| e.to_string())
            }
        }
    }
}

/// The sink of one process: bulk requests go through the real
/// [`OpenSearchSink`], everything else is answered by the model.
pub(crate) struct ModelSink {
    world: Arc<World>,
    process: usize,
    pub(crate) refused: Arc<AtomicBool>,
    lease_free: Arc<AtomicBool>,
    bulk: OpenSearchSink,
    guard: Mutex<Option<WriteGuard>>,
}

impl ModelSink {
    pub(crate) fn new(world: Arc<World>, process: usize) -> Self {
        let refused = Arc::new(AtomicBool::new(false));
        let lease_free = Arc::new(AtomicBool::new(false));
        let bulk = OpenSearchSink::new(OpenSearchSinkConfig {
            url: "http://127.0.0.1:1".into(),
            username: None,
            password: None,
            tls_verify: true,
            sslrootcert: None,
            retry: RetryPolicy::new(4, 100, None),
            require_alias: false,
        })
        .unwrap()
        .with_bulk_wire(Arc::new(Wire {
            world: world.clone(),
            process,
            lease_free: lease_free.clone(),
            refused: refused.clone(),
        }));
        Self {
            world,
            process,
            refused,
            lease_free,
            bulk,
            guard: Mutex::new(None),
        }
    }

    /// A ceiling on the source position, as an attempt that started long ago
    /// holds one: whatever the target refuses a write for is above it.
    pub(crate) fn stale_ceiling(&self) {
        self.bulk.note_source_lsn(1);
    }

    /// The sink of a command that copies beside the pipeline.
    pub(crate) fn lease_free(world: Arc<World>) -> Self {
        let sink = Self::new(world, 0);
        sink.lease_free.store(true, Ordering::Relaxed);
        sink
    }

    /// A request about a metadata document, which can go unanswered too.
    async fn request(&self) -> Result<(), CoreError> {
        self.world.pause(10).await;
        let slowness = self.world.slowness.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(slowness)).await;
        self.world.running(self.process).await;
        if self.world.fault(self.world.scenario.wire_faults / 8) {
            self.world.count("metadata request unanswered");
            return Err(pg2osync_sink::unanswered(
                "http request failed: connection refused".into(),
            ));
        }
        Ok(())
    }

    async fn write_request(&self) -> Result<(), CoreError> {
        self.request().await?;
        match &*self.guard.lock().unwrap() {
            Some(guard) => guard.check(),
            None => Ok(()),
        }
    }

    fn target(&self) -> std::sync::MutexGuard<'_, Target> {
        self.world.target.lock().unwrap()
    }
}

#[async_trait]
impl Sink for ModelSink {
    async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
        self.request().await
    }

    async fn get_stored(
        &self,
        _index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<StoredDocument>>, CoreError> {
        self.request().await?;
        let mut target = self.target();
        Ok(ids.iter().map(|(id, _)| target.stored(id)).collect())
    }

    async fn get_documents(
        &self,
        _: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        self.request().await?;
        let target = self.target();
        Ok(ids
            .iter()
            .map(|(id, _)| target.documents.get(id).and_then(|d| d.source.clone()))
            .collect())
    }

    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        self.bulk.write(batch).await
    }

    async fn write_repairs(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        self.bulk.write_repairs(batch).await
    }

    async fn truncate_index(
        &self,
        _: &str,
        version: Option<u64>,
        _: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        self.write_request().await?;
        self.world.trace(|| format!("truncate at {version:?}"));
        self.target().truncate(version.unwrap_or(u64::MAX));
        Ok(())
    }

    async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
        self.request().await
    }

    async fn scan_versions_page(
        &self,
        _: &str,
        cursor: Option<&str>,
        size: usize,
    ) -> Result<VersionScanPage, CoreError> {
        self.request().await?;
        let target = self.target();
        let mut rest = target
            .documents
            .iter()
            .filter(|(id, d)| d.source.is_some() && cursor.is_none_or(|c| id.as_str() > c));
        let hits: Vec<ScannedVersion> = rest
            .by_ref()
            .take(size.min(3))
            .map(|(id, d)| ScannedVersion {
                index: INDEX.into(),
                id: id.clone(),
                routing: None,
                version: d.version,
                seq_no: d.seq_no,
                primary_term: 1,
            })
            .collect();
        let cursor = rest.next().and(hits.last()).map(|h| h.id.clone());
        Ok(VersionScanPage { cursor, hits })
    }

    async fn delete_if_unchanged(
        &self,
        deletes: Vec<ConditionalDelete>,
    ) -> Result<ConditionalDeleteOutcome, CoreError> {
        self.write_request().await?;
        let mut target = self.target();
        let mut outcome = ConditionalDeleteOutcome::default();
        for delete in deletes {
            let version = target
                .documents
                .get(&delete.id)
                .filter(|d| d.seq_no == delete.if_seq_no)
                .map(|d| d.version);
            match version {
                Some(version) => {
                    target.put(&delete.id, version + 1, None);
                    target.swept.insert(delete.id.clone());
                    outcome.deleted += 1;
                    self.world.count("stale document swept");
                }
                None => outcome.conflicts += 1,
            }
        }
        Ok(outcome)
    }

    async fn resolve_indices_with_base(
        &self,
        index: &str,
    ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
        self.request().await?;
        let target = self.target();
        let base = target.index_base.get(index).copied();
        Ok(if base.is_some() || !target.documents.is_empty() {
            vec![(index.to_string(), base)]
        } else {
            Vec::new()
        })
    }

    async fn write_index_version_base(&self, index: &str, base: u64) -> Result<(), CoreError> {
        self.write_request().await?;
        let mut target = self.target();
        let entry = target.index_base.entry(index.to_string()).or_insert(0);
        *entry = (*entry).max(base);
        Ok(())
    }

    async fn write_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), CoreError> {
        self.write_request().await?;
        self.target().checkpoint = Some(checkpoint.clone());
        Ok(())
    }

    async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
        self.request().await?;
        Ok(self.target().checkpoint.clone())
    }

    async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
        self.request().await?;
        let mut target = self.target();
        target.seq_no += 1;
        target.lease = Some((lease.clone(), target.seq_no));
        Ok(())
    }

    async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
        self.request().await?;
        Ok(self.target().lease.as_ref().map(|(l, _)| l.clone()))
    }

    async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
        self.request().await?;
        self.target().lease = None;
        Ok(())
    }

    async fn read_lease_guarded(
        &self,
        _: &StreamId,
    ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
        self.request().await?;
        let target = self.target();
        Ok(match &target.lease {
            Some((lease, seq_no)) => (
                Some(lease.clone()),
                Some(LeaseToken::SeqNo {
                    seq_no: *seq_no,
                    primary_term: 1,
                }),
            ),
            None => (None, None),
        })
    }

    async fn write_lease_if_unchanged(
        &self,
        lease: &Lease,
        expected: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, CoreError> {
        self.request().await?;
        assert!(
            !self.world.lease_task_dies.swap(false, Ordering::Relaxed),
            "the lease task dies here"
        );
        let mut target = self.target();
        let current = target.lease.as_ref().map(|(_, seq_no)| *seq_no);
        let expected = expected.map(|t| match t {
            LeaseToken::SeqNo { seq_no, .. } => *seq_no,
            LeaseToken::Snapshot { .. } => unreachable!(),
        });
        if current != expected {
            return Ok(None);
        }
        target.seq_no += 1;
        let seq_no = target.seq_no;
        target.lease = Some((lease.clone(), seq_no));
        if target.lease_owner.is_some_and(|o| o != self.process) {
            self.world.count("lease taken over by the other process");
        }
        target.lease_owner = Some(self.process);
        Ok(Some(LeaseToken::SeqNo {
            seq_no,
            primary_term: 1,
        }))
    }

    async fn clear_lease_if_owner(&self, _: &StreamId, run: &str) -> Result<bool, CoreError> {
        self.request().await?;
        let mut target = self.target();
        let owned = target.lease.as_ref().is_some_and(|(l, _)| l.run == run);
        if owned {
            target.lease = None;
            target.lease_owner = None;
        }
        Ok(owned)
    }

    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }

    async fn quarantine(&self, _: &[Rejection]) -> Result<(), CoreError> {
        Err(CoreError::Sink("no quarantine".into()))
    }

    async fn list_rejects(&self, _: usize) -> Result<(Vec<StoredReject>, u64), CoreError> {
        Ok((Vec::new(), 0))
    }

    async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
        Ok(())
    }

    async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
        self.request().await?;
        Ok(self.target().state.get(key).cloned())
    }

    async fn write_state(&self, key: &str, doc: &Value) -> Result<(), CoreError> {
        self.write_request().await?;
        self.target().state.insert(key.to_string(), doc.clone());
        Ok(())
    }

    async fn clear_state(&self, key: &str) -> Result<(), CoreError> {
        self.write_request().await?;
        self.target().state.remove(key);
        Ok(())
    }

    async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
        self.request().await?;
        Ok(self.target().state.clone().into_iter().collect())
    }

    fn set_retry_policy(&self, max_attempts: u32, base_backoff_ms: u64, max_elapsed: Option<u64>) {
        self.bulk
            .set_retry_policy(max_attempts, base_backoff_ms, max_elapsed);
    }

    fn set_halt_on_rejection(&self, halt: bool) {
        self.bulk.set_halt_on_rejection(halt);
    }

    fn set_write_guard(&self, guard: WriteGuard) {
        *self.guard.lock().unwrap() = Some(guard.clone());
        self.bulk.set_write_guard(guard);
    }

    fn set_index_claimer(&self, claimer: pg2osync_core::sink::IndexClaimer) {
        self.bulk.set_index_claimer(claimer);
    }
}
