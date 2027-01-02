//! Unified per-stream generation state with stored `version_base`.
//!
//! One document (`stream-state-<source>-<stream>`, `schema_version = 3`) holds
//! everything needed to encode document versions, decide loads/recoveries,
//! run version-border sweeps, and report operator-only incomplete tables:
//!
//! - Every PostgreSQL document version is constructed exclusively via
//!   [`VersionBase::encode`]: `version = version_base + lsn`.
//! - Fresh installs and 2.0.1 upgrades start at `generation = 0`,
//!   `version_base = 0` (identical versions to 2.0.1, no sweep, no migration
//!   guesswork).
//! - Every continuity loss, proven/unproven timeline change, publication change,
//!   or re-add of a removed table into a non-empty index is one durable write:
//!   `generation += 1` and
//!   `version_base = old_base + max(ckpt, accepted_slot, current_wal, highest_handed) + 2^44`.
//! - Sweep deletes live documents in each owned index whose `_version` is
//!   strictly below `version_base` after all configured tables of this stream
//!   feeding that index reach `loaded_generation == generation`.

use crate::checkpoint::StreamId;
use crate::error::CoreError;
use crate::sink::Sink;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

pub const SCHEMA_VERSION: u32 = 3;
pub const AUTO_RECOVERY_WINDOW_SECS: u64 = 24 * 60 * 60;
/// Headroom added above the highest observed LSN whenever `version_base` is
/// raised so writes handed to the sink past the last durable checkpoint always
/// stay strictly below the new generation's border.
pub const BASE_MARGIN: u64 = 1u64 << 44;
/// Maximum external document version accepted by OpenSearch, Quorix and
/// Elasticsearch.
pub const MAX_EXTERNAL_VERSION: u64 = i64::MAX as u64;

/// Single source of truth for constructing external document versions.
///
/// Every writer (initial load, stream, deletes, `TRUNCATE`, `DeleteChildren`,
/// `resnapshot`, `rejects --replay`) must encode through [`VersionBase::encode`].
/// Overflow past `i64::MAX` is always a hard error, never an unversioned write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct VersionBase(u64);

impl VersionBase {
    pub const ZERO: Self = Self(0);

    pub fn new(base: u64) -> Result<Self, CoreError> {
        if base > MAX_EXTERNAL_VERSION {
            return Err(CoreError::Sink(format!(
                "version_base {base} exceeds i64::MAX ({MAX_EXTERNAL_VERSION}); \
                 rebuild into fresh indices with `pg2osync reindex`"
            )));
        }
        Ok(Self(base))
    }

    pub fn as_u64(self) -> u64 {
        self.0
    }

    /// Exclusive lower bound for live documents in the current generation.
    pub fn border(self) -> u64 {
        self.0
    }

    /// True when a target document version predates this generation's border.
    pub fn is_stale(self, doc_version: u64) -> bool {
        self.0 > 0 && doc_version < self.0
    }

    /// Raise the base strictly above every version that could have been written
    /// in the previous generation: `old_base + max_observed_lsn + 2^44`.
    pub fn bump(self, max_observed_lsn: u64) -> Result<Self, CoreError> {
        let next = self
            .0
            .checked_add(max_observed_lsn)
            .and_then(|v| v.checked_add(BASE_MARGIN))
            .ok_or_else(|| {
                CoreError::Sink(format!(
                    "version_base overflow computing {0} + {max_observed_lsn} + {BASE_MARGIN}",
                    self.0
                ))
            })?;
        Self::new(next)
    }

    /// Encode a source LSN into the target's external document version.
    ///
    /// Returns an error rather than truncating or falling back to unversioned
    /// when `version_base + lsn` exceeds `i64::MAX`.
    pub fn encode(self, lsn: u64) -> Result<u64, CoreError> {
        let version = self.0.checked_add(lsn).ok_or_else(|| {
            CoreError::Sink(format!(
                "document version overflow computing {} + {lsn}",
                self.0
            ))
        })?;
        if version > MAX_EXTERNAL_VERSION {
            return Err(CoreError::Sink(format!(
                "document version {version} ({} + {lsn}) exceeds i64::MAX ({MAX_EXTERNAL_VERSION}); \
                 rebuild into fresh indices with `pg2osync reindex`",
                self.0
            )));
        }
        Ok(version)
    }
}

/// Cluster identity observed from `IDENTIFY_SYSTEM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceIdentity {
    pub system_identifier: String,
    pub timeline_id: i32,
}

impl SourceIdentity {
    pub fn to_doc(&self) -> Value {
        json!({
            "system_identifier": self.system_identifier,
            "timeline_id": self.timeline_id,
        })
    }

    pub fn from_doc(src: &Value) -> Result<Self, CoreError> {
        let system_identifier = src
            .get("system_identifier")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                CoreError::Other("stream-state identity missing system_identifier".into())
            })?
            .to_string();
        let timeline_id = src
            .get("timeline_id")
            .and_then(Value::as_i64)
            .ok_or_else(|| CoreError::Other("stream-state identity missing timeline_id".into()))?
            as i32;
        Ok(Self {
            system_identifier,
            timeline_id,
        })
    }
}

/// One configured table's target index and completed generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableEntry {
    pub index: String,
    pub loaded_generation: u64,
}

/// One table whose version-border sweep is due.
///
/// Written into `stream-state-*` **before** the table load starts (both for
/// recovery and for hot-add/re-add) so a crash mid-load or before sweeping
/// always resumes the sweep on the next start. Removed only after the sweep
/// runs to completion; kept with `blocked = Some(...)` when a shared index or
/// non-versioned target prevents sweeping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepDue {
    pub border: u64,
    pub reason: String,
    /// Set when the last attempt could not run for an operator-only reason.
    /// Keeps `/readyz` at `200` while staying reported in metrics, logs, and
    /// `status`. Retried on every start.
    pub blocked: Option<String>,
    /// True for a single-table hot-add/re-add sweep whose border is above
    /// `version_base`, so a sibling table in this stream sharing the same
    /// index is never swept.
    pub single_table: bool,
}

impl SweepDue {
    pub fn to_doc(&self) -> Value {
        json!({
            "border": self.border,
            "reason": self.reason,
            "blocked": self.blocked,
            "single_table": self.single_table,
        })
    }

    pub fn from_doc(src: &Value) -> Result<Self, CoreError> {
        let border = src
            .get("border")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Other("sweeps_due entry missing border".into()))?;
        let reason = src
            .get("reason")
            .and_then(Value::as_str)
            .ok_or_else(|| CoreError::Other("sweeps_due entry missing reason".into()))?
            .to_string();
        let blocked = src
            .get("blocked")
            .and_then(Value::as_str)
            .map(str::to_string);
        let single_table = src
            .get("single_table")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(Self {
            border,
            reason,
            blocked,
            single_table,
        })
    }
}

/// In-flight recovery marker persisted with the new generation and identity so
/// a restart before loads and sweep complete continues this recovery instead of
/// comparing the old checkpoint and raising the generation again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveRecovery {
    pub generation: u64,
    pub start_lsn: Option<u64>,
    pub slot_name: Option<String>,
    pub timeline_id: Option<i32>,
}

impl ActiveRecovery {
    pub fn to_doc(&self) -> Value {
        json!({
            "generation": self.generation,
            "start_lsn": self.start_lsn,
            "slot_name": self.slot_name,
            "timeline_id": self.timeline_id,
        })
    }

    pub fn from_doc(src: &Value) -> Result<Self, CoreError> {
        let generation = src
            .get("generation")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Other("active_recovery missing generation".into()))?;
        let start_lsn = src.get("start_lsn").and_then(Value::as_u64);
        let slot_name = src
            .get("slot_name")
            .and_then(Value::as_str)
            .map(str::to_string);
        let timeline_id = src
            .get("timeline_id")
            .and_then(Value::as_i64)
            .map(|v| v as i32);
        Ok(Self {
            generation,
            start_lsn,
            slot_name,
            timeline_id,
        })
    }
}

/// One continuity-loss recovery entry for the 24-hour cap (timeline changes
/// never appear here). Deduplicated by `generation`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryRecord {
    pub generation: u64,
    pub started_at: u64,
}

impl RecoveryRecord {
    pub fn to_doc(&self) -> Value {
        json!({ "gen": self.generation, "started_at": self.started_at })
    }

    pub fn from_doc(src: &Value) -> Result<Self, CoreError> {
        let generation = src
            .get("gen")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Other("recovery_history entry missing gen".into()))?;
        let started_at = src
            .get("started_at")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Other("recovery_history entry missing started_at".into()))?;
        Ok(Self {
            generation,
            started_at,
        })
    }
}

/// Durable v3 stream state document stored in `.pg2osync_meta`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamState {
    pub schema_version: u32,
    pub generation: u64,
    pub version_base: u64,
    pub generation_reason: Option<String>,
    pub identity: Option<SourceIdentity>,
    pub publication_fingerprint: Option<String>,
    pub accepted_slot_lsn: Option<u64>,
    pub indices: Vec<String>,
    pub tables: BTreeMap<String, TableEntry>,
    pub sweeps_due: BTreeMap<String, SweepDue>,
    pub recovery_blocked: Option<String>,
    pub recovery_history: Vec<RecoveryRecord>,
    pub active_recovery: Option<ActiveRecovery>,
    /// Tables planned for the current generation's load that have not finished
    /// yet. Kept across restarts so a concurrent WAL row or shared index never
    /// makes an unstarted table look newly re-added (B4).
    pub pending_load_tables: Vec<String>,
    /// Unknown fields preserved verbatim across read/modify/write cycles.
    pub extra: Map<String, Value>,
}

impl Default for StreamState {
    fn default() -> Self {
        Self::new()
    }
}

const KNOWN_FIELDS: &[&str] = &[
    "schema_version",
    "generation",
    "version_base",
    "generation_reason",
    "identity",
    "publication_fingerprint",
    "accepted_slot_lsn",
    "indices",
    "tables",
    "sweeps_due",
    "recovery_blocked",
    "recovery_history",
    "active_recovery",
    "pending_load_tables",
];

impl StreamState {
    pub fn new() -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            generation: 0,
            version_base: 0,
            generation_reason: None,
            identity: None,
            publication_fingerprint: None,
            accepted_slot_lsn: None,
            indices: Vec::new(),
            tables: BTreeMap::new(),
            sweeps_due: BTreeMap::new(),
            recovery_blocked: None,
            recovery_history: Vec::new(),
            active_recovery: None,
            pending_load_tables: Vec::new(),
            extra: Map::new(),
        }
    }

    pub fn version_base(&self) -> Result<VersionBase, CoreError> {
        VersionBase::new(self.version_base)
    }

    pub fn loaded_generation(&self, table: &str) -> u64 {
        self.tables
            .get(table)
            .map(|e| e.loaded_generation)
            .unwrap_or(0)
    }

    pub fn set_table_loaded(&mut self, table: &str, index: &str, generation: u64) {
        let entry = self
            .tables
            .entry(table.to_string())
            .or_insert_with(|| TableEntry {
                index: index.to_string(),
                loaded_generation: 0,
            });
        entry.index = index.to_string();
        if generation > entry.loaded_generation {
            entry.loaded_generation = generation;
        }
        self.pending_load_tables.retain(|t| t != table);
    }

    pub fn tables_to_load(&self, configured: &[(String, String)]) -> Vec<String> {
        configured
            .iter()
            .filter(|(t, _)| match self.tables.get(t) {
                None => true,
                Some(entry) => entry.loaded_generation < self.generation,
            })
            .map(|(t, _)| t.clone())
            .collect()
    }

    pub fn has_pending_sweep(&self) -> bool {
        self.sweeps_due.values().any(|s| s.blocked.is_none())
    }

    /// True when work that resolves on its own is pending (readiness -> 503).
    pub fn is_self_healing_incomplete(&self, configured: &[(String, String)]) -> bool {
        !self.tables_to_load(configured).is_empty()
            || self.has_pending_sweep()
            || self.recovery_blocked.is_some()
    }

    /// True when only operator intervention can clear blocked `sweeps_due`
    /// entries (readiness stays 200, reported via metric, error log, and `status`).
    pub fn has_operator_incomplete(&self) -> bool {
        self.sweeps_due.values().any(|s| s.blocked.is_some())
    }

    pub fn is_incomplete(&self, configured: &[(String, String)]) -> bool {
        self.is_self_healing_incomplete(configured) || self.has_operator_incomplete()
    }

    pub fn record_continuity_loss(&mut self, generation: u64, started_at: u64) {
        if !self
            .recovery_history
            .iter()
            .any(|r| r.generation == generation)
        {
            self.recovery_history.push(RecoveryRecord {
                generation,
                started_at,
            });
        }
    }

    pub fn recent_continuity_losses(&self, now_epoch: u64) -> Vec<RecoveryRecord> {
        let cutoff = now_epoch.saturating_sub(AUTO_RECOVERY_WINDOW_SECS);
        self.recovery_history
            .iter()
            .filter(|r| r.started_at >= cutoff)
            .cloned()
            .collect()
    }

    pub fn to_doc(&self) -> Value {
        let tables: Vec<Value> = self
            .tables
            .iter()
            .map(|(table, entry)| {
                json!({
                    "table": table,
                    "index": entry.index,
                    "loaded_generation": entry.loaded_generation,
                })
            })
            .collect();
        let mut obj = self.extra.clone();
        obj.insert("schema_version".into(), json!(SCHEMA_VERSION));
        obj.insert("generation".into(), json!(self.generation));
        obj.insert("version_base".into(), json!(self.version_base));
        obj.insert("generation_reason".into(), json!(self.generation_reason));
        obj.insert(
            "identity".into(),
            self.identity
                .as_ref()
                .map_or(Value::Null, SourceIdentity::to_doc),
        );
        obj.insert(
            "publication_fingerprint".into(),
            json!(self.publication_fingerprint),
        );
        obj.insert("accepted_slot_lsn".into(), json!(self.accepted_slot_lsn));
        obj.insert("indices".into(), json!(self.indices));
        obj.insert("tables".into(), Value::Array(tables));
        let sweeps_due: Map<String, Value> = self
            .sweeps_due
            .iter()
            .map(|(table, entry)| (table.clone(), entry.to_doc()))
            .collect();
        obj.insert("sweeps_due".into(), Value::Object(sweeps_due));
        obj.insert("recovery_blocked".into(), json!(self.recovery_blocked));
        obj.insert(
            "recovery_history".into(),
            Value::Array(
                self.recovery_history
                    .iter()
                    .map(RecoveryRecord::to_doc)
                    .collect(),
            ),
        );
        if let Some(active) = &self.active_recovery {
            obj.insert("active_recovery".into(), active.to_doc());
        }
        if !self.pending_load_tables.is_empty() {
            obj.insert(
                "pending_load_tables".into(),
                json!(self.pending_load_tables),
            );
        }
        Value::Object(obj)
    }

    /// Strict parser: rejects higher schema versions and missing required fields,
    /// while preserving unknown fields in `extra`.
    pub fn from_doc(src: &Value) -> Result<Self, CoreError> {
        let obj = src.as_object().ok_or_else(|| {
            CoreError::Other("stream-state document must be a JSON object".into())
        })?;
        let schema_version = obj
            .get("schema_version")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                CoreError::Other(
                    "stream-state document missing required field schema_version".into(),
                )
            })? as u32;
        if schema_version > SCHEMA_VERSION {
            return Err(CoreError::Other(format!(
                "stream-state schema_version {schema_version} is newer than supported {SCHEMA_VERSION}; \
                 upgrade pg2osync before starting"
            )));
        }
        if schema_version != SCHEMA_VERSION {
            return Err(CoreError::Other(format!(
                "unsupported stream-state schema_version {schema_version} (expected {SCHEMA_VERSION}); \
                 remove the old stream-state-* document or run `pg2osync reindex`"
            )));
        }
        let generation = obj
            .get("generation")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                CoreError::Other("stream-state document missing required field generation".into())
            })?;
        let version_base = obj
            .get("version_base")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                CoreError::Other("stream-state document missing required field version_base".into())
            })?;
        VersionBase::new(version_base)?;
        let active_recovery = match obj.get("active_recovery") {
            Some(v) if !v.is_null() => Some(ActiveRecovery::from_doc(v)?),
            _ => None,
        };
        let identity = match obj.get("identity") {
            Some(v) if !v.is_null() => Some(SourceIdentity::from_doc(v)?),
            _ => None,
        };
        let mut tables = BTreeMap::new();
        if let Some(arr) = obj.get("tables").and_then(Value::as_array) {
            for item in arr {
                let table = item.get("table").and_then(Value::as_str).ok_or_else(|| {
                    CoreError::Other("stream-state tables entry missing table".into())
                })?;
                let index = item.get("index").and_then(Value::as_str).ok_or_else(|| {
                    CoreError::Other("stream-state tables entry missing index".into())
                })?;
                let loaded_generation = item
                    .get("loaded_generation")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        CoreError::Other(
                            "stream-state tables entry missing loaded_generation".into(),
                        )
                    })?;
                tables.insert(
                    table.to_string(),
                    TableEntry {
                        index: index.to_string(),
                        loaded_generation,
                    },
                );
            }
        }
        let indices = obj
            .get("indices")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let mut sweeps_due = BTreeMap::new();
        let sweeps_obj = obj
            .get("sweeps_due")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                CoreError::Other("stream-state document missing required field sweeps_due".into())
            })?;
        for (table, item) in sweeps_obj {
            sweeps_due.insert(table.clone(), SweepDue::from_doc(item)?);
        }
        let mut recovery_history = Vec::new();
        if let Some(arr) = obj.get("recovery_history").and_then(Value::as_array) {
            for item in arr {
                recovery_history.push(RecoveryRecord::from_doc(item)?);
            }
        }
        let pending_load_tables = obj
            .get("pending_load_tables")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let mut extra = Map::new();
        for (k, v) in obj {
            if !KNOWN_FIELDS.contains(&k.as_str()) {
                extra.insert(k.clone(), v.clone());
            }
        }
        Ok(Self {
            schema_version,
            generation,
            version_base,
            generation_reason: obj
                .get("generation_reason")
                .and_then(Value::as_str)
                .map(str::to_string),
            identity,
            publication_fingerprint: obj
                .get("publication_fingerprint")
                .and_then(Value::as_str)
                .map(str::to_string),
            accepted_slot_lsn: obj.get("accepted_slot_lsn").and_then(Value::as_u64),
            indices,
            tables,
            sweeps_due,
            recovery_blocked: obj
                .get("recovery_blocked")
                .and_then(Value::as_str)
                .map(str::to_string),
            recovery_history,
            active_recovery,
            pending_load_tables,
            extra,
        })
    }
}

fn tame(s: &str) -> String {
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

/// Durable document key for one stream's unified state.
pub fn stream_state_key(stream: &StreamId) -> String {
    format!(
        "stream-state-{}-{}",
        tame(&stream.source),
        tame(&stream.stream)
    )
}

/// Prefix matching every stream state document in `.pg2osync_meta`.
pub const STREAM_STATE_PREFIX: &str = "stream-state-";

/// Deterministic fingerprint of a publication's sorted table membership.
pub fn publication_fingerprint(tables: &[String]) -> String {
    let mut sorted = tables.to_vec();
    sorted.sort();
    sorted.dedup();
    // FNV-1a 64-bit: stable across restarts and platforms without adding a crate.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for t in &sorted {
        for b in t.as_bytes() {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        hash ^= u64::from(b'\n');
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}:{}", sorted.len())
}

/// Return true if two index names or `*`-glob patterns can match the same index.
pub fn indices_overlap(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let a_has = a.contains('*');
    let b_has = b.contains('*');
    match (a_has, b_has) {
        (false, false) => false,
        (true, false) => glob_matches(a, b),
        (false, true) => glob_matches(b, a),
        (true, true) => {
            // Conservative check for two globs: compare literal prefixes and
            // suffixes up to the first/last '*'.
            let ap = a.split('*').next().unwrap_or("");
            let bp = b.split('*').next().unwrap_or("");
            let asfx = a.rsplit('*').next().unwrap_or("");
            let bsfx = b.rsplit('*').next().unwrap_or("");
            let prefix_ok = ap.starts_with(bp) || bp.starts_with(ap);
            let suffix_ok = asfx.ends_with(bsfx) || bsfx.ends_with(asfx);
            prefix_ok && suffix_ok
        }
    }
}

fn glob_matches(pattern: &str, text: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == text;
    }
    let mut rest = text;
    if !rest.starts_with(parts[0]) {
        return false;
    }
    rest = &rest[parts[0].len()..];
    for mid in &parts[1..parts.len() - 1] {
        let Some(pos) = rest.find(mid) else {
            return false;
        };
        rest = &rest[pos + mid.len()..];
    }
    rest.ends_with(parts[parts.len() - 1])
}

/// Check `.pg2osync_meta` entries to detect another stream sharing `index`
/// (including a 2.0.1 stream that stores only a `checkpoint-*` with no `indices`).
pub fn find_shared_index_conflict(
    own_state_key: &str,
    own_stream_id: &StreamId,
    index: &str,
    meta_docs: &[(String, Value)],
) -> Option<String> {
    let mut known_streams_with_indices = std::collections::HashSet::new();
    for (key, doc) in meta_docs {
        if !key.starts_with(STREAM_STATE_PREFIX) {
            continue;
        }
        if key == own_state_key {
            continue;
        }
        let stem = key.strip_prefix(STREAM_STATE_PREFIX).unwrap_or(key);
        let indices = doc.get("indices").and_then(Value::as_array);
        match indices {
            Some(arr) => {
                known_streams_with_indices.insert(stem.to_string());
                for item in arr {
                    if let Some(other_idx) = item.as_str()
                        && indices_overlap(index, other_idx)
                    {
                        return Some(format!(
                            "index {index:?} overlaps index {other_idx:?} owned by stream {stem}"
                        ));
                    }
                }
            }
            None => {
                return Some(format!(
                    "stream {stem} has no indices list in metadata; cannot prove {index:?} is exclusive"
                ));
            }
        }
    }
    // Check foreign checkpoints that have no stream-state-* with indices (e.g. 2.0.1).
    let own_source = &own_stream_id.source;
    let own_stream = &own_stream_id.stream;
    for (key, doc) in meta_docs {
        if key.starts_with(STREAM_STATE_PREFIX)
            || key.starts_with("lease-")
            || key.starts_with("load-")
            || key.starts_with("stream-meta-")
        {
            continue;
        }
        let (Some(src), Some(stream)) = (
            doc.get("source").and_then(Value::as_str),
            doc.get("slot_name")
                .and_then(Value::as_str)
                .or_else(|| doc.get("stream").and_then(Value::as_str)),
        ) else {
            continue;
        };
        if src == own_source && stream == own_stream {
            continue;
        }
        let stem = format!("{}-{}", tame(src), tame(stream));
        if !known_streams_with_indices.contains(&stem) {
            return Some(format!(
                "foreign stream {src}/{stream} has a checkpoint with no indices list (likely 2.0.1); \
                 upgrade it — or, only after confirming that pipeline is gone for good, delete \
                 checkpoint document {key:?} from the checkpoint store — so {index:?} can be swept safely"
            ));
        }
    }
    None
}

/// Observed state of the PostgreSQL replication slot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlotObservation {
    pub exists: bool,
    pub lost: bool,
    pub reason: Option<String>,
    pub confirmed_flush_lsn: Option<u64>,
    pub restart_lsn: Option<u64>,
    pub current_lsn: Option<u64>,
}

/// Snapshot of source, slot, and target state passed to [`decide`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    pub checkpoint_lsn: Option<u64>,
    /// Stream generation recorded on the checkpoint document (if any).
    pub checkpoint_generation: Option<u64>,
    pub current_wal_lsn: Option<u64>,
    pub highest_handed_lsn: Option<u64>,
    pub identity: Option<SourceIdentity>,
    pub publication_fingerprint: Option<String>,
    pub slot: SlotObservation,
    /// Configured slot name so an active recovery detects slot replacement
    /// under a different slot name across restarts.
    pub slot_name: Option<String>,
    /// `(qualified_table, index_name_or_pattern)` for every configured table.
    pub configured_tables: Vec<(String, String)>,
    /// Owned index set built anew at start from `configured_tables` (aliases
    /// resolved to concrete names, template `*` patterns kept as patterns).
    /// When `None`, derived directly from `configured_tables`.
    pub resolved_indices: Option<Vec<String>>,
    /// Target indices known to hold at least one document right now. Used only
    /// when a removed/new table joins an already-running stream (B4).
    pub non_empty_indices: Vec<String>,
    /// Command printed when recovery is blocked and operator rebuild is needed.
    pub rebuild_command: String,
    pub now_epoch: u64,
}

impl Default for Observation {
    fn default() -> Self {
        Self {
            checkpoint_lsn: None,
            checkpoint_generation: None,
            current_wal_lsn: None,
            highest_handed_lsn: None,
            identity: None,
            publication_fingerprint: None,
            slot: SlotObservation::default(),
            slot_name: None,
            configured_tables: Vec::new(),
            resolved_indices: None,
            non_empty_indices: Vec::new(),
            rebuild_command: "pg2osync reindex --table <table>".into(),
            now_epoch: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecisionConfig {
    pub auto_recover_lost_slot: bool,
    /// Operator override (`pg2osync run --allow-recovery`) to bypass the
    /// 24-hour continuity-loss cap.
    pub allow_recovery: bool,
}

impl Default for DecisionConfig {
    fn default() -> Self {
        Self {
            auto_recover_lost_slot: true,
            allow_recovery: false,
        }
    }
}

/// Action returned by [`decide`] for startup, bootstrap, reconnect, failover,
/// lost slot, publication change, and added/removed tables.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Run {
        next_state: StreamState,
        state_changed: bool,
        tables_to_load: Vec<String>,
        needs_slot_action: bool,
        record_slot_lsn: bool,
        sweep_due: bool,
    },
    Block {
        reason: String,
        command: String,
        is_cap: bool,
    },
}

pub fn fmt_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Pure decision function driving the generation + `version_base` state machine.
pub fn decide(state: &StreamState, obs: &Observation, cfg: &DecisionConfig) -> Decision {
    // 1. A different cluster is never the same stream.
    if let (Some(prev), Some(curr)) = (&state.identity, &obs.identity)
        && prev.system_identifier != curr.system_identifier
    {
        return Decision::Block {
            reason: format!(
                "PostgreSQL system_identifier changed from {} to {}",
                prev.system_identifier, curr.system_identifier
            ),
            command: obs.rebuild_command.clone(),
            is_cap: false,
        };
    }

    let current_lsn = obs.slot.current_lsn.or(obs.current_wal_lsn);
    let mut next = state.clone();
    next.schema_version = SCHEMA_VERSION;
    let mut state_changed = false;

    // 2. At startup/plan time, build `indices` anew from the resolved
    //    configuration (aliases resolved, template patterns kept as patterns).
    //    When resolution is unavailable (`None`), keep previously recorded
    //    names as well (union) so we never drop a live concrete index.
    let mut desired_indices = match &obs.resolved_indices {
        Some(resolved) => resolved.clone(),
        None => {
            let mut union = next.indices.clone();
            for (_, idx) in &obs.configured_tables {
                union.push(idx.clone());
            }
            union
        }
    };
    desired_indices.sort();
    desired_indices.dedup();
    if next.indices != desired_indices {
        next.indices = desired_indices;
        state_changed = true;
    }

    // 3. B4: remove any table that left the configuration in the same write.
    let configured_set: std::collections::HashSet<&str> = obs
        .configured_tables
        .iter()
        .map(|(t, _)| t.as_str())
        .collect();
    let before_len = next.tables.len();
    next.tables
        .retain(|t, _| configured_set.contains(t.as_str()));
    let before_sweeps = next.sweeps_due.len();
    next.sweeps_due
        .retain(|t, _| configured_set.contains(t.as_str()));
    let before_pending = next.pending_load_tables.len();
    next.pending_load_tables
        .retain(|t| configured_set.contains(t.as_str()));
    if next.tables.len() != before_len
        || next.sweeps_due.len() != before_sweeps
        || next.pending_load_tables.len() != before_pending
    {
        state_changed = true;
    }

    // 4. First start on a fresh install or 2.0.1 upgrade stays at generation 0
    //    with version_base = 0 so versions match 2.0.1 and no sweep runs (B5, B6).
    let needs_slot_action = !obs.slot.exists || obs.slot.lost;
    let stream_ever_started = !state.tables.is_empty()
        || state.accepted_slot_lsn.is_some()
        || obs.checkpoint_lsn.is_some()
        || state.generation > 0;

    if !stream_ever_started {
        if next.identity != obs.identity && obs.identity.is_some() {
            next.identity = obs.identity.clone();
            state_changed = true;
        }
        if next.publication_fingerprint != obs.publication_fingerprint
            && obs.publication_fingerprint.is_some()
        {
            next.publication_fingerprint = obs.publication_fingerprint.clone();
            state_changed = true;
        }
        if !needs_slot_action && next.accepted_slot_lsn.is_none() {
            next.accepted_slot_lsn = obs.slot.confirmed_flush_lsn.or(current_lsn);
            state_changed = true;
        }
        let tables_to_load = next.tables_to_load(&obs.configured_tables);
        let mut planned = tables_to_load.clone();
        planned.sort();
        planned.dedup();
        if next.pending_load_tables != planned {
            next.pending_load_tables = planned;
            state_changed = true;
        }
        if next.recovery_blocked.take().is_some() {
            state_changed = true;
        }
        return Decision::Run {
            state_changed,
            sweep_due: false,
            record_slot_lsn: needs_slot_action || next.accepted_slot_lsn.is_none(),
            tables_to_load,
            next_state: next,
            needs_slot_action,
        };
    }

    // 5. Detect continuity loss, timeline change, publication change, or
    //    a newly/re-added table writing into an already non-empty index (B4).
    // Prefer the checkpoint the target actually stores right now: falling back
    // to `max(checkpoint, accepted_slot_lsn)` would mask a rollback that moved
    // the checkpoint back behind `accepted_slot_lsn` while `stream-state`
    // stayed newer. A checkpoint from an older generation, however, predates
    // this generation's `accepted_slot_lsn` (e.g. right after a recovery load
    // finishes, before the first streaming commit writes a new checkpoint).
    let ckpt_matches_gen =
        state.generation == 0 || obs.checkpoint_generation == Some(state.generation);
    let effective_ckpt = if ckpt_matches_gen {
        obs.checkpoint_lsn.or(state.accepted_slot_lsn)
    } else {
        state.accepted_slot_lsn.or(obs.checkpoint_lsn)
    };

    let recovering_same_gen = state
        .active_recovery
        .as_ref()
        .is_some_and(|r| r.generation == state.generation);
    let awaiting_replacement_slot = state.generation >= 1
        && state.accepted_slot_lsn.is_none()
        && (recovering_same_gen
            || state
                .recovery_history
                .iter()
                .any(|r| r.generation == state.generation));

    let timeline_changed = matches!(
        (&state.identity, &obs.identity),
        (Some(prev), Some(curr)) if prev.timeline_id != curr.timeline_id
    );
    let publication_changed = matches!(
        (&state.publication_fingerprint, &obs.publication_fingerprint),
        (Some(prev), Some(curr)) if prev != curr
    );
    // While a recovery is in progress, the stored checkpoint predates it and
    // must not be compared against the new server WAL or replacement slot.
    let wal_regressed = !recovering_same_gen
        && matches!(
            (current_lsn, obs.checkpoint_lsn),
            (Some(curr), Some(ckpt)) if ckpt > curr
        );

    let mut target_regressed = false;
    let continuity_loss: Option<String> = if awaiting_replacement_slot {
        None
    } else if obs.slot.lost {
        let detail = obs.slot.reason.as_deref().unwrap_or("lost");
        Some(format!(
            "replication slot was invalidated (reason={detail})"
        ))
    } else if !obs.slot.exists {
        Some("replication slot is missing".into())
    } else if recovering_same_gen {
        // Do not compare the pre-recovery checkpoint, but DO verify the slot
        // itself so a second slot loss mid-recovery raises the generation again.
        let active = state.active_recovery.as_ref().expect("checked");
        let slot_changed = matches!(
            (&active.slot_name, &obs.slot_name),
            (Some(prev), Some(curr)) if prev != curr
        );
        let tl_changed = matches!(
            (active.timeline_id, &obs.identity),
            (Some(prev_tl), Some(curr)) if prev_tl != curr.timeline_id
        );
        // Compare the slot against the larger of the recovery's start LSN and
        // any durable checkpoint written *in the running generation* (so our
        // own feedback never looks like a loss, while a pre-failover checkpoint
        // from an older generation can never mask a second slot loss).
        let ckpt_in_gen = obs
            .checkpoint_generation
            .is_some_and(|g| g == state.generation)
            .then_some(obs.checkpoint_lsn)
            .flatten();
        let confirmed = active.start_lsn.into_iter().chain(ckpt_in_gen).max();
        if slot_changed {
            Some("replication slot changed during active recovery".into())
        } else if tl_changed {
            Some("timeline changed during active recovery".into())
        } else if let Some(start) = confirmed {
            if let Some(cf) = obs.slot.confirmed_flush_lsn
                && cf > start
            {
                Some(format!(
                    "slot confirmed_flush_lsn {} moved beyond active recovery start {} (second slot loss)",
                    fmt_lsn(cf),
                    fmt_lsn(start)
                ))
            } else if let Some(restart) = obs.slot.restart_lsn
                && restart > start
            {
                Some(format!(
                    "slot restart_lsn {} moved beyond active recovery start {} (second slot loss)",
                    fmt_lsn(restart),
                    fmt_lsn(start)
                ))
            } else {
                None
            }
        } else {
            None
        }
    } else if let Some(ckpt) = effective_ckpt {
        if let Some(cf) = obs.slot.confirmed_flush_lsn {
            if ckpt < cf {
                target_regressed = true;
                Some(format!(
                    "the target went back behind replication slot confirmed_flush_lsn {}: \
                     stored checkpoint is {} (restored snapshot or lost newest writes)",
                    fmt_lsn(cf),
                    fmt_lsn(ckpt)
                ))
            } else if let Some(restart) = obs.slot.restart_lsn
                && ckpt < restart
            {
                target_regressed = true;
                Some(format!(
                    "the target went back behind replication slot restart_lsn {}: \
                     stored checkpoint is {} (restored snapshot or lost newest writes)",
                    fmt_lsn(restart),
                    fmt_lsn(ckpt)
                ))
            } else if wal_regressed && !timeline_changed {
                Some(format!(
                    "checkpoint {} is ahead of server WAL {} (restored backup)",
                    fmt_lsn(ckpt),
                    fmt_lsn(current_lsn.unwrap_or(0))
                ))
            } else {
                None
            }
        } else {
            Some("replication slot has no confirmed_flush_lsn (new or unused slot)".into())
        }
    } else {
        None
    };

    // Tables from an unfinished initial load (either recorded in
    // `pending_load_tables`, or legacy gen-0 state with no completed table yet)
    // or an active recovery generation are not newly re-added (B4): a
    // concurrent stream row or shared index can make them non-empty before
    // their own load progress document exists.
    let initial_load_in_progress =
        state.generation == 0 && state.tables.is_empty() && state.pending_load_tables.is_empty();
    let readded_non_empty: Option<String> = if recovering_same_gen || initial_load_in_progress {
        None
    } else {
        obs.configured_tables
            .iter()
            .find(|(t, idx)| {
                !state.tables.contains_key(t)
                    && !state.pending_load_tables.contains(t)
                    && obs.non_empty_indices.contains(idx)
            })
            .map(|(t, idx)| format!("table {t} added into non-empty index {idx}"))
    };

    let mut bump_reasons: Vec<String> = Vec::new();
    let mut is_continuity_loss = false;

    if let Some(reason) = continuity_loss {
        if (obs.slot.lost || target_regressed) && !cfg.auto_recover_lost_slot {
            let command = if obs.slot.lost {
                "SELECT pg_drop_replication_slot('<slot>'); SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput');".into()
            } else {
                "PostgreSQL has already moved past the checkpoint stored in the target, so those \
                 changes cannot be replayed from the slot: enable `auto_recover_lost_slot = true` \
                 to reload and sweep stale documents, or run `pg2osync reindex` into fresh indices"
                    .into()
            };
            return Decision::Block {
                reason: format!("{reason} and auto_recover_lost_slot = false"),
                command,
                is_cap: false,
            };
        }
        let recent = state.recent_continuity_losses(obs.now_epoch);
        if !recent.is_empty() && !cfg.allow_recovery {
            let last = recent.last().expect("non-empty").started_at;
            return Decision::Block {
                reason: format!(
                    "automatic recovery already ran within the last 24 hours (at epoch {last}); \
                     refusing another automatic reload for: {reason}"
                ),
                command: "fix the root cause (max_slot_wal_keep_size / slot lag), then restart with `pg2osync run --allow-recovery -c <config>`".into(),
                is_cap: true,
            };
        }
        bump_reasons.push(reason);
        is_continuity_loss = true;
    }

    if timeline_changed {
        let (prev_tl, curr_tl) = match (&state.identity, &obs.identity) {
            (Some(p), Some(c)) => (p.timeline_id, c.timeline_id),
            _ => (0, 0),
        };
        // B1: timeline change before first checkpoint is never blocked;
        // raising generation + version_base reloads cleanly even at a lower LSN.
        bump_reasons.push(format!("timeline changed from {prev_tl} to {curr_tl}"));
    }

    if publication_changed {
        bump_reasons.push("publication membership or identity changed".into());
    }

    if let Some(reason) = readded_non_empty {
        bump_reasons.push(reason);
    }

    if !bump_reasons.is_empty() {
        let max_observed = [
            obs.checkpoint_lsn,
            state.accepted_slot_lsn,
            current_lsn,
            obs.highest_handed_lsn,
            obs.slot.confirmed_flush_lsn,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0);
        let old_base = match VersionBase::new(state.version_base) {
            Ok(b) => b,
            Err(e) => {
                return Decision::Block {
                    reason: e.to_string(),
                    command: obs.rebuild_command.clone(),
                    is_cap: false,
                };
            }
        };
        let new_base = match old_base.bump(max_observed) {
            Ok(b) => b,
            Err(e) => {
                return Decision::Block {
                    reason: e.to_string(),
                    command: obs.rebuild_command.clone(),
                    is_cap: false,
                };
            }
        };
        let new_gen = state.generation.saturating_add(1);
        let reason = bump_reasons.join("; ");
        next.generation = new_gen;
        next.version_base = new_base.as_u64();
        next.generation_reason = Some(reason.clone());
        next.recovery_blocked = None;
        for (tbl, _) in &obs.configured_tables {
            next.sweeps_due.insert(
                tbl.clone(),
                SweepDue {
                    border: new_base.as_u64(),
                    reason: reason.clone(),
                    blocked: None,
                    single_table: false,
                },
            );
        }
        let new_start_lsn = if needs_slot_action {
            None
        } else {
            obs.slot.confirmed_flush_lsn.or(current_lsn)
        };
        next.active_recovery = Some(ActiveRecovery {
            generation: new_gen,
            start_lsn: new_start_lsn,
            slot_name: obs.slot_name.clone(),
            timeline_id: obs.identity.as_ref().map(|i| i.timeline_id),
        });
        next.accepted_slot_lsn = new_start_lsn;
        if is_continuity_loss {
            next.record_continuity_loss(new_gen, obs.now_epoch);
        }
        let mut planned = next.tables_to_load(&obs.configured_tables);
        planned.sort();
        planned.dedup();
        next.pending_load_tables = planned;
        state_changed = true;
    }

    if let Some(curr_id) = &obs.identity
        && next.identity.as_ref() != Some(curr_id)
    {
        next.identity = Some(curr_id.clone());
        state_changed = true;
    }
    if let Some(fp) = &obs.publication_fingerprint
        && next.publication_fingerprint.as_ref() != Some(fp)
    {
        next.publication_fingerprint = Some(fp.clone());
        state_changed = true;
    }
    if next.recovery_blocked.take().is_some() {
        state_changed = true;
    }
    let record_slot_lsn = needs_slot_action
        || (is_continuity_loss && next.accepted_slot_lsn.is_none())
        || (next.accepted_slot_lsn.is_none()
            && obs.slot.exists
            && obs.slot.confirmed_flush_lsn.is_some());
    if !needs_slot_action
        && next.accepted_slot_lsn.is_none()
        && let Some(cf) = obs.slot.confirmed_flush_lsn
    {
        next.accepted_slot_lsn = Some(cf);
        state_changed = true;
    }

    let tables_to_load = next.tables_to_load(&obs.configured_tables);
    let sweep_due = !next.sweeps_due.is_empty();
    Decision::Run {
        next_state: next,
        state_changed,
        tables_to_load,
        needs_slot_action,
        record_slot_lsn,
        sweep_due,
    }
}

/// Load the v3 stream state document.
///
/// - If absent: starts at `generation = 0`, `version_base = 0` (fresh install or
///   2.0.1 upgrade; when `has_checkpoint` is true, existing configured tables
///   are assumed synced at generation 0 with no `_count` probe and no sweep).
/// - If present and invalid or from a newer schema: returns `Err` (B6, B9).
pub async fn load_state(
    sink: &dyn Sink,
    stream: &StreamId,
    configured: &[(String, String)],
    has_checkpoint: bool,
) -> Result<(StreamState, bool), CoreError> {
    if let Some(raw) = sink.read_state(&stream_state_key(stream)).await? {
        let state = StreamState::from_doc(&raw)?;
        return Ok((state, false));
    }
    let mut state = StreamState::new();
    let mut indices: Vec<String> = configured.iter().map(|(_, i)| i.clone()).collect();
    indices.sort();
    indices.dedup();
    state.indices = indices.clone();

    // Recover strictly above any mirrored `_meta.pg2osync.version_base` when
    // `.pg2osync_meta` was deleted; indices without it stay on 2.0.1 behaviour.
    let mut max_meta_base: Option<u64> = None;
    for idx in &indices {
        for (_, base) in sink.resolve_indices_with_base(idx).await? {
            if let Some(base) = base
                && base > 0
            {
                max_meta_base = Some(max_meta_base.map_or(base, |cur| cur.max(base)));
            }
        }
    }
    if let Some(prev_base) = max_meta_base {
        let next_base = VersionBase::new(prev_base)?.bump(0)?;
        state.generation = 1;
        state.version_base = next_base.as_u64();
        let reason = "recovered version_base from index _meta".to_string();
        for (tbl, _) in configured {
            state.sweeps_due.insert(
                tbl.clone(),
                SweepDue {
                    border: next_base.as_u64(),
                    reason: reason.clone(),
                    blocked: None,
                    single_table: false,
                },
            );
        }
        state.generation_reason = Some(reason);
        return Ok((state, true));
    }

    if has_checkpoint {
        // 2.0.1 upgrade: keep generation 0 and version_base 0, and only mark
        // tables proven finished by the old load manifest and progress docs.
        let table_names: Vec<String> = configured.iter().map(|(t, _)| t.clone()).collect();
        match crate::load::plan_load(sink, stream, &table_names, true).await? {
            crate::load::LoadPlan::Complete => {
                for (tbl, idx) in configured {
                    state.set_table_loaded(tbl, idx, 0);
                }
            }
            crate::load::LoadPlan::Tables {
                tables: missing, ..
            } => {
                for (tbl, idx) in configured {
                    if !missing.contains(tbl) {
                        state.set_table_loaded(tbl, idx, 0);
                    }
                }
            }
            crate::load::LoadPlan::Full { .. } => {
                // Record the configured tables as pending so a concurrent stream
                // write into an unstarted table's index never triggers B4 during
                // recovery of an interrupted 2.0.1 initial load.
                let mut pending = table_names;
                pending.sort();
                pending.dedup();
                state.pending_load_tables = pending;
            }
        }
    }
    Ok((state, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(sys: &str, tl: i32) -> SourceIdentity {
        SourceIdentity {
            system_identifier: sys.into(),
            timeline_id: tl,
        }
    }

    fn healthy_slot(cf: u64, restart: u64, current: u64) -> SlotObservation {
        SlotObservation {
            exists: true,
            lost: false,
            reason: None,
            confirmed_flush_lsn: Some(cf),
            restart_lsn: Some(restart),
            current_lsn: Some(current),
        }
    }

    fn tables(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(t, i)| ((*t).to_string(), (*i).to_string()))
            .collect()
    }

    #[test]
    fn version_base_handles_extreme_lsn_100_generations_and_overflow() {
        // LSN 2^52 (4 PiB WAL), 100 generations, restore back to LSN 1.
        let high_lsn = 1u64 << 52;
        let mut base = VersionBase::ZERO;
        assert_eq!(base.encode(high_lsn).unwrap(), high_lsn);
        assert!(!base.is_stale(0));
        let mut prev_high = base.encode(high_lsn).unwrap();
        for gen_num in 1..=100 {
            let next = base
                .bump(high_lsn)
                .expect("must fit i64 for 100 gens at 2^52");
            let restored = next.encode(1).unwrap();
            assert!(
                restored > prev_high,
                "gen {gen_num}: restored version {restored} must beat previous {prev_high}"
            );
            assert!(next.is_stale(prev_high));
            assert!(!next.is_stale(restored));
            prev_high = next.encode(high_lsn).unwrap();
            base = next;
        }
        // Overflow past i64::MAX is always a hard error, never silent None.
        let near_max = VersionBase::new(MAX_EXTERNAL_VERSION - 10).unwrap();
        assert!(near_max.encode(11).is_err());
        assert!(near_max.bump(0).is_err());
        assert!(VersionBase::new(MAX_EXTERNAL_VERSION + 1).is_err());
    }

    #[test]
    fn b1_promotion_before_first_checkpoint_bumps_and_reloads() {
        let cfg = DecisionConfig::default();
        let mut st = StreamState::new();
        st.identity = Some(id("sys1", 1));
        st.accepted_slot_lsn = Some(100);
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(50),
            identity: Some(id("sys1", 2)),
            slot: healthy_slot(50, 40, 50),
            configured_tables: tables(&[("public.a", "idx_a")]),
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(&st, &obs, &cfg) {
            Decision::Run {
                next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 1);
                assert_eq!(next_state.version_base, 100 + BASE_MARGIN);
                assert_eq!(tables_to_load, vec!["public.a"]);
                assert!(sweep_due);
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn b4_removed_table_entry_is_dropped_so_readd_reloads_and_sweeps() {
        let cfg = DecisionConfig::default();
        let mut st = StreamState::new();
        st.identity = Some(id("sys1", 1));
        st.generation = 1;
        st.version_base = 100 + BASE_MARGIN;
        st.accepted_slot_lsn = Some(100);
        st.set_table_loaded("public.a", "idx_a", 1);
        st.set_table_loaded("public.b", "idx_b", 1);

        let obs_without_b = Observation {
            checkpoint_lsn: Some(100),
            current_wal_lsn: Some(150),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(100, 90, 150),
            configured_tables: tables(&[("public.a", "idx_a")]),
            now_epoch: 1000,
            ..Default::default()
        };
        let after_drop = match decide(&st, &obs_without_b, &cfg) {
            Decision::Run { next_state, .. } => next_state,
            other => panic!("expected Run, got {other:?}"),
        };
        assert_eq!(after_drop.loaded_generation("public.b"), 0);
        assert!(!after_drop.tables.contains_key("public.b"));

        // Re-adding B into a non-empty index bumps generation and sweeps.
        let obs_with_b = Observation {
            configured_tables: tables(&[("public.a", "idx_a"), ("public.b", "idx_b")]),
            non_empty_indices: vec!["idx_b".into()],
            ..obs_without_b
        };
        match decide(&after_drop, &obs_with_b, &cfg) {
            Decision::Run {
                next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 2);
                assert!(next_state.version_base > after_drop.version_base);
                assert_eq!(tables_to_load, vec!["public.a", "public.b"]);
                assert!(sweep_due);
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn b5_initial_load_never_requests_sweep_on_fresh_target() {
        let cfg = DecisionConfig::default();
        let st = StreamState::new();
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(100),
            identity: Some(id("sys1", 1)),
            slot: SlotObservation {
                exists: false,
                current_lsn: Some(100),
                ..Default::default()
            },
            configured_tables: tables(&[("public.events", "events")]),
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(&st, &obs, &cfg) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 0);
                assert_eq!(next_state.version_base, 0);
                assert!(!sweep_due);
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn initial_load_halt_with_non_empty_unstarted_table_keeps_generation_zero() {
        let cfg = DecisionConfig::default();
        // First start persisted accepted_slot_lsn before the initial load hit a
        // permanent rejection; no table has finished loading yet, and a
        // concurrent WAL row or shared index left the second table's index
        // non-empty before its progress document existed.
        let mut st = StreamState::new();
        st.identity = Some(id("sys1", 1));
        st.accepted_slot_lsn = Some(100);
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(120),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(100, 100, 120),
            configured_tables: tables(&[
                ("public.items_rich", "items_rich"),
                ("public.items_simple", "items_simple"),
            ]),
            non_empty_indices: vec!["items_simple".into()],
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(&st, &obs, &cfg) {
            Decision::Run {
                next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert_eq!(
                    next_state.generation, 0,
                    "unfinished initial load must not start a new generation"
                );
                assert_eq!(next_state.version_base, 0);
                assert!(!sweep_due);
                assert_eq!(
                    tables_to_load,
                    vec!["public.items_rich", "public.items_simple"]
                );
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn initial_load_with_a_done_b_failing_c_non_empty_keeps_generation_zero() {
        let cfg = DecisionConfig::default();
        // A finished during the initial load, B hit a rejection mid-load, and C
        // has not started yet but already received rows from the concurrent WAL.
        let mut st = StreamState::new();
        st.identity = Some(id("sys1", 1));
        st.accepted_slot_lsn = Some(100);
        st.pending_load_tables = vec!["public.a".into(), "public.b".into(), "public.c".into()];
        st.set_table_loaded("public.a", "idx_a", 0);
        assert_eq!(
            st.pending_load_tables,
            vec!["public.b", "public.c"],
            "finishing A removes only A from pending_load_tables"
        );
        // Round-trip through JSON to verify persistence and compatibility.
        let parsed = StreamState::from_doc(&st.to_doc()).unwrap();
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(120),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(100, 100, 120),
            configured_tables: tables(&[
                ("public.a", "idx_a"),
                ("public.b", "idx_b"),
                ("public.c", "idx_c"),
            ]),
            non_empty_indices: vec!["idx_c".into()],
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(&parsed, &obs, &cfg) {
            Decision::Run {
                next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 0);
                assert!(!sweep_due);
                assert_eq!(tables_to_load, vec!["public.b", "public.c"]);
            }
            other => panic!("expected Run, got {other:?}"),
        }

        // A genuinely new table D (absent from both tables and pending_load_tables)
        // with a non-empty index still triggers B4.
        let obs_with_d = Observation {
            configured_tables: tables(&[
                ("public.a", "idx_a"),
                ("public.b", "idx_b"),
                ("public.c", "idx_c"),
                ("public.d", "idx_d"),
            ]),
            non_empty_indices: vec!["idx_c".into(), "idx_d".into()],
            ..obs
        };
        match decide(&parsed, &obs_with_d, &cfg) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 1);
                assert!(sweep_due);
            }
            other => panic!("expected Run, got {other:?}"),
        }

        // Legacy v3 doc from 2.0.1 / main without pending_load_tables still parses.
        let doc_a = json!({
            "schema_version": 3,
            "generation": 0,
            "version_base": 0,
            "sweeps_due": {},
        });
        assert!(
            StreamState::from_doc(&doc_a)
                .unwrap()
                .pending_load_tables
                .is_empty()
        );
    }

    #[test]
    fn active_recovery_with_non_empty_unstarted_table_keeps_current_generation() {
        let cfg = DecisionConfig::default();
        let mut st = StreamState::new();
        st.generation = 1;
        st.version_base = BASE_MARGIN;
        st.identity = Some(id("sys1", 1));
        st.accepted_slot_lsn = Some(100);
        st.active_recovery = Some(ActiveRecovery {
            generation: 1,
            start_lsn: Some(100),
            slot_name: Some("slot_a".into()),
            timeline_id: Some(1),
        });
        st.sweeps_due.insert(
            "public.items_simple".into(),
            SweepDue {
                border: BASE_MARGIN,
                reason: "slot lost".into(),
                blocked: None,
                single_table: false,
            },
        );
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(100),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(100, 100, 100),
            slot_name: Some("slot_a".into()),
            configured_tables: tables(&[
                ("public.items_rich", "items_rich"),
                ("public.items_simple", "items_simple"),
            ]),
            non_empty_indices: vec!["items_simple".into()],
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(&st, &obs, &cfg) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(
                    next_state.generation, 1,
                    "active recovery must not bump generation again on an unstarted table"
                );
                assert!(sweep_due);
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn b6_read_error_is_propagated_and_201_starts_at_gen_zero() {
        struct ErrReadSink;
        #[async_trait::async_trait]
        impl Sink for ErrReadSink {
            async fn ensure_ready(&self, _: &[crate::sink::IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(Vec::new())
            }
            async fn write(
                &self,
                _: Vec<crate::sink::LsnOp>,
            ) -> Result<crate::sink::SinkAck, CoreError> {
                Ok(crate::sink::SinkAck::written(None))
            }
            async fn truncate_index(
                &self,
                _: &str,
                _: Option<u64>,
                _: Option<(&str, &str)>,
            ) -> Result<(), CoreError> {
                Ok(())
            }
            async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_state(&self, _: &str) -> Result<Option<Value>, CoreError> {
                Err(CoreError::SinkTransient("meta timeout".into()))
            }
            async fn write_checkpoint(
                &self,
                _: &crate::checkpoint::Checkpoint,
            ) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(
                &self,
                _: &StreamId,
            ) -> Result<Option<crate::checkpoint::Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, _: &crate::checkpoint::Lease) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_lease(
                &self,
                _: &StreamId,
            ) -> Result<Option<crate::checkpoint::Lease>, CoreError> {
                Ok(None)
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                Ok(())
            }
            async fn quarantine(&self, _: &[crate::sink::Rejection]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<crate::sink::StoredReject>, u64), CoreError> {
                Ok((Vec::new(), 0))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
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
                CoreError,
            > {
                crate::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &crate::checkpoint::Lease,
                e: Option<&crate::sink::LeaseToken>,
            ) -> Result<Option<crate::sink::LeaseToken>, CoreError> {
                crate::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
                crate::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            async fn health(&self) -> Result<crate::sink::Health, CoreError> {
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
        let rt = tokio_block_on(load_state(
            &ErrReadSink,
            &StreamId {
                source: "pg".into(),
                stream: "s".into(),
                publication: "p".into(),
            },
            &tables(&[("public.a", "idx_a")]),
            true,
        ));
        assert!(
            rt.is_err(),
            "B6: sink read error must propagate, never mark loaded"
        );
    }

    #[test]
    fn b9_missing_required_fields_and_future_schema_are_refused_and_extra_preserved() {
        let missing = json!({ "schema_version": 3 });
        assert!(StreamState::from_doc(&missing).is_err());

        let future = json!({
            "schema_version": 99,
            "generation": 1,
            "version_base": 1,
            "sweeps_due": {},
            "future_field": "keep-me",
        });
        assert!(StreamState::from_doc(&future).is_err());

        let with_extra = json!({
            "schema_version": 3,
            "generation": 1,
            "version_base": 100,
            "sweeps_due": {},
            "future_field": { "nested": true },
        });
        let parsed = StreamState::from_doc(&with_extra).unwrap();
        let written = parsed.to_doc();
        assert_eq!(written["future_field"], json!({ "nested": true }));
    }

    #[test]
    fn b2_shared_index_detects_other_stream_and_foreign_201_checkpoint() {
        let own = StreamId {
            source: "postgres".into(),
            stream: "slot_a".into(),
            publication: "pub_a".into(),
        };
        let own_key = stream_state_key(&own);
        let docs = vec![
            (
                own_key.clone(),
                json!({ "schema_version": 3, "indices": ["orders"] }),
            ),
            (
                "stream-state-postgres-slot_b".into(),
                json!({ "schema_version": 3, "indices": ["orders*"] }),
            ),
        ];
        let overlap = find_shared_index_conflict(&own_key, &own, "orders", &docs)
            .expect("overlapping stream must block sweep");
        assert!(
            !overlap.contains("delete checkpoint"),
            "real overlap must not advise deleting a checkpoint: {overlap}"
        );
        assert!(find_shared_index_conflict(&own_key, &own, "users", &docs).is_none());

        let docs_missing_indices = vec![
            (
                own_key.clone(),
                json!({ "schema_version": 3, "indices": ["orders"] }),
            ),
            (
                "stream-state-postgres-slot_c".into(),
                json!({ "schema_version": 3 }),
            ),
        ];
        let missing = find_shared_index_conflict(&own_key, &own, "orders", &docs_missing_indices)
            .expect("missing indices list must block sweep");
        assert!(
            !missing.contains("delete checkpoint"),
            "missing stream-state indices list must not advise deleting a checkpoint: {missing}"
        );

        let docs_201 = vec![
            (
                own_key.clone(),
                json!({ "schema_version": 3, "indices": ["orders"] }),
            ),
            (
                "postgres-slot_old".into(),
                json!({ "source": "postgres", "slot_name": "slot_old", "schema_version": 3 }),
            ),
        ];
        let conflict = find_shared_index_conflict(&own_key, &own, "orders", &docs_201)
            .expect("legacy foreign checkpoint must block sweep");
        assert!(
            conflict.contains("postgres-slot_old")
                && conflict.contains("gone for good")
                && conflict.contains("delete checkpoint"),
            "conflict message must name the checkpoint document and warn first: {conflict}"
        );
    }

    #[test]
    fn upgrade_from_201_only_marks_manifest_completed_tables_loaded() {
        struct MapSink(std::collections::HashMap<String, Value>);
        #[async_trait::async_trait]
        impl Sink for MapSink {
            async fn ensure_ready(&self, _: &[crate::sink::IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(
                &self,
                _: Vec<crate::sink::LsnOp>,
            ) -> Result<crate::sink::SinkAck, CoreError> {
                Ok(crate::sink::SinkAck::written(None))
            }
            async fn truncate_index(
                &self,
                _: &str,
                _: Option<u64>,
                _: Option<(&str, &str)>,
            ) -> Result<(), CoreError> {
                Ok(())
            }
            async fn refresh(&self, _: &[String]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
                Ok(self.0.get(key).cloned())
            }
            async fn write_state(&self, _: &str, _: &Value) -> Result<(), CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _: &str) -> Result<(), CoreError> {
                Ok(())
            }
            async fn write_checkpoint(
                &self,
                _: &crate::checkpoint::Checkpoint,
            ) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(
                &self,
                _: &StreamId,
            ) -> Result<Option<crate::checkpoint::Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, _: &crate::checkpoint::Lease) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_lease(
                &self,
                _: &StreamId,
            ) -> Result<Option<crate::checkpoint::Lease>, CoreError> {
                Ok(None)
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                Ok(())
            }
            async fn quarantine(&self, _: &[crate::sink::Rejection]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<crate::sink::StoredReject>, u64), CoreError> {
                Ok((Vec::new(), 0))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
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
                CoreError,
            > {
                crate::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &crate::checkpoint::Lease,
                e: Option<&crate::sink::LeaseToken>,
            ) -> Result<Option<crate::sink::LeaseToken>, CoreError> {
                crate::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
                crate::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            async fn health(&self) -> Result<crate::sink::Health, CoreError> {
                Ok(crate::sink::Health::Up)
            }
            fn set_write_guard(&self, _guard: crate::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: crate::sink::IndexClaimer) {}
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
        let sid = StreamId {
            source: "postgres".into(),
            stream: "s".into(),
            publication: "p".into(),
        };
        let mut docs = std::collections::HashMap::new();
        docs.insert(
            crate::load::load_manifest_key(&sid),
            json!({ "generation": 0, "tables": ["public.a"], "finished": true }),
        );
        docs.insert(
            crate::load::load_progress_key(&sid, "public.b"),
            json!({ "boundaries": ["m"], "done": 0, "finished": false }),
        );
        let sink = MapSink(docs);
        let (st, created) = tokio_block_on(load_state(
            &sink,
            &sid,
            &tables(&[("public.a", "idx_a"), ("public.b", "idx_b")]),
            true,
        ))
        .unwrap();
        assert!(created);
        assert!(st.tables.contains_key("public.a"));
        assert!(!st.tables.contains_key("public.b"));
        assert_eq!(
            st.tables_to_load(&tables(&[("public.a", "idx_a"), ("public.b", "idx_b")])),
            vec!["public.b".to_string()]
        );

        // Partial 2.0.1 load (no manifest, A finished, B absent) populates
        // pending_load_tables so a non-empty idx_b never bumps the generation.
        let mut partial_docs = std::collections::HashMap::new();
        partial_docs.insert(
            crate::load::load_progress_key(&sid, "public.a"),
            json!({ "boundaries": [], "done": 1, "finished": true }),
        );
        let partial_sink = MapSink(partial_docs);
        let configured = tables(&[("public.a", "idx_a"), ("public.b", "idx_b")]);
        let (partial_st, created) =
            tokio_block_on(load_state(&partial_sink, &sid, &configured, true)).unwrap();
        assert!(created);
        assert_eq!(
            partial_st.pending_load_tables,
            vec!["public.a".to_string(), "public.b".to_string()]
        );
        let obs = Observation {
            checkpoint_lsn: None,
            current_wal_lsn: Some(120),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(100, 100, 120),
            configured_tables: configured,
            non_empty_indices: vec!["idx_b".into()],
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(&partial_st, &obs, &DecisionConfig::default()) {
            Decision::Run {
                next_state,
                sweep_due,
                tables_to_load,
                ..
            } => {
                assert_eq!(next_state.generation, 0);
                assert!(!sweep_due);
                assert_eq!(
                    tables_to_load,
                    vec!["public.a".to_string(), "public.b".to_string()]
                );
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn slot_ahead_of_checkpoint_recovers_or_refuses_with_its_own_reason() {
        let mut st = StreamState::new();
        st.identity = Some(id("sys1", 1));
        st.accepted_slot_lsn = Some(200);
        st.set_table_loaded("public.a", "idx_a", 0);

        // Partial rollback: checkpoint went back to 150 while stream-state
        // still records accepted_slot_lsn = 200 and the slot is at 200.
        let obs = Observation {
            checkpoint_lsn: Some(150),
            current_wal_lsn: Some(250),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(200, 190, 250),
            configured_tables: tables(&[("public.a", "idx_a")]),
            now_epoch: 1000,
            ..Default::default()
        };
        match decide(
            &st,
            &obs,
            &DecisionConfig {
                auto_recover_lost_slot: true,
                allow_recovery: false,
            },
        ) {
            Decision::Run {
                next_state,
                tables_to_load,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 1);
                assert_eq!(tables_to_load, vec!["public.a"]);
                assert!(sweep_due);
                let reason = next_state.generation_reason.as_deref().unwrap_or("");
                assert!(
                    reason.contains("target went back"),
                    "expected distinct target-regression reason, got: {reason}"
                );
            }
            other => panic!("expected Run, got {other:?}"),
        }

        // With auto_recover_lost_slot = false, refuse with its own reason and
        // do not instruct the operator to drop the healthy slot.
        match decide(
            &st,
            &obs,
            &DecisionConfig {
                auto_recover_lost_slot: false,
                allow_recovery: false,
            },
        ) {
            Decision::Block {
                reason,
                command,
                is_cap,
            } => {
                assert!(!is_cap);
                assert!(
                    reason.contains("target went back")
                        && reason.contains("auto_recover_lost_slot = false"),
                    "unexpected block reason: {reason}"
                );
                assert!(
                    !command.contains("pg_drop_replication_slot"),
                    "must not advise dropping a healthy slot: {command}"
                );
            }
            other => panic!("expected Block, got {other:?}"),
        }

        // Normal cases must never trigger a target-regression recovery.
        let no_ckpt_yet = Observation {
            checkpoint_lsn: None,
            slot: healthy_slot(200, 190, 250),
            ..obs.clone()
        };
        match decide(&st, &no_ckpt_yet, &DecisionConfig::default()) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 0);
                assert!(!sweep_due);
            }
            other => panic!("no checkpoint yet should continue normally: {other:?}"),
        }

        // 1.x checkpoint (no accepted_slot_lsn yet) equal to the slot.
        let mut st_1x = StreamState::new();
        st_1x.identity = Some(id("sys1", 1));
        st_1x.set_table_loaded("public.a", "idx_a", 0);
        let obs_1x = Observation {
            checkpoint_lsn: Some(200),
            slot: healthy_slot(200, 190, 250),
            ..obs.clone()
        };
        match decide(&st_1x, &obs_1x, &DecisionConfig::default()) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 0);
                assert!(!sweep_due);
            }
            other => panic!("1.x checkpoint at slot should continue normally: {other:?}"),
        }

        // Keepalive-confirmed position (slot == checkpoint).
        match decide(&st, &obs_1x, &DecisionConfig::default()) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 0);
                assert!(!sweep_due);
            }
            other => panic!("keepalive-confirmed slot should continue normally: {other:?}"),
        }

        // Failover to standby with a synced slot behind the checkpoint.
        let obs_failover = Observation {
            checkpoint_lsn: Some(200),
            current_wal_lsn: Some(250),
            identity: Some(id("sys1", 2)),
            slot: healthy_slot(180, 170, 250),
            ..obs
        };
        match decide(
            &st,
            &obs_failover,
            &DecisionConfig {
                auto_recover_lost_slot: false,
                allow_recovery: false,
            },
        ) {
            Decision::Run {
                next_state,
                sweep_due,
                ..
            } => {
                assert_eq!(next_state.generation, 1);
                assert!(sweep_due);
                let reason = next_state.generation_reason.as_deref().unwrap_or("");
                assert!(
                    reason.contains("timeline changed") && !reason.contains("target went back"),
                    "expected timeline-change reason only, got: {reason}"
                );
            }
            other => panic!("expected Run on failover with synced slot behind ckpt: {other:?}"),
        }

        // Pre-recovery checkpoint from an older generation must not look like a
        // target rollback right after a recovery load finishes.
        let mut st_gen1 = StreamState::new();
        st_gen1.generation = 1;
        st_gen1.version_base = BASE_MARGIN + 100;
        st_gen1.identity = Some(id("sys1", 1));
        st_gen1.accepted_slot_lsn = Some(300);
        st_gen1.set_table_loaded("public.a", "idx_a", 1);
        let obs_stale_ckpt = Observation {
            checkpoint_lsn: Some(100),
            checkpoint_generation: None,
            current_wal_lsn: Some(300),
            identity: Some(id("sys1", 1)),
            slot: healthy_slot(300, 290, 300),
            configured_tables: tables(&[("public.a", "idx_a")]),
            now_epoch: 2000,
            ..Default::default()
        };
        match decide(&st_gen1, &obs_stale_ckpt, &DecisionConfig::default()) {
            Decision::Run { next_state, .. } => assert_eq!(next_state.generation, 1),
            other => panic!("older-generation checkpoint must not bump gen: {other:?}"),
        }

        // A rollback of a checkpoint that DOES belong to generation 1 is caught.
        let obs_gen1_rollback = Observation {
            checkpoint_lsn: Some(200),
            checkpoint_generation: Some(1),
            ..obs_stale_ckpt
        };
        match decide(
            &st_gen1,
            &obs_gen1_rollback,
            &DecisionConfig {
                auto_recover_lost_slot: false,
                allow_recovery: false,
            },
        ) {
            Decision::Block { reason, .. } => {
                assert!(reason.contains("target went back"), "{reason}");
            }
            other => panic!("expected Block for gen-1 checkpoint rollback: {other:?}"),
        }
    }

    fn tokio_block_on<F: std::future::Future>(future: F) -> F::Output {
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
            Poll::Pending => panic!("unexpected Pending"),
        }
    }
}
