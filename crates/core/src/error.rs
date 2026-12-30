//! Shared error taxonomy.
//!
//! Library crates return these typed errors; only the binary converts them
//! into exit codes and human-readable diagnostics via anyhow.

/// Structured cause when the engine, sink, or lease deliberately stops the
/// pipeline so the supervisor halts immediately instead of retrying or
/// starting a new initial load.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HaltReason {
    PermanentRejection {
        index: String,
        doc_id: String,
        reason: String,
        policy: String,
    },
    QuarantineLimitReached {
        quarantined: u64,
        max_rejects: u64,
        index: String,
        doc_id: String,
        reason: String,
        policy: String,
    },
    QuarantineWriteFailed {
        count: usize,
        index: String,
        doc_id: String,
        reason: String,
        error: String,
        policy: String,
    },
    QuarantineReadFailed {
        error: String,
        policy: String,
    },
    SinkTaskFailed {
        error: String,
    },
    EngineTaskFailed {
        error: String,
    },
    RowMapping {
        error: String,
    },
    TxnTrackerCap {
        table: String,
        rows: usize,
        bytes: usize,
        cap_mb: usize,
    },
    ShardLookupFailed {
        index: String,
        id: String,
        reason: String,
    },
    LeaseLost {
        reason: String,
    },
}

impl std::fmt::Display for HaltReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PermanentRejection {
                index,
                doc_id,
                reason,
                policy,
            } => write!(
                f,
                "permanent rejection for {index}/{doc_id}: {reason} \
                 (on_permanent_rejection = \"{policy}\"; set on_permanent_rejection = \
                 \"quarantine\" to record it and carry on)"
            ),
            Self::QuarantineLimitReached {
                quarantined,
                max_rejects,
                index,
                doc_id,
                reason,
                policy,
            } => write!(
                f,
                "quarantine limit reached ({quarantined}/{max_rejects}) on permanent rejection \
                 for {index}/{doc_id}: {reason} (on_permanent_rejection = \"{policy}\"; fix the \
                 mapping and run `pg2osync rejects --replay`)"
            ),
            Self::QuarantineWriteFailed {
                count,
                index,
                doc_id,
                reason,
                error,
                policy,
            } => write!(
                f,
                "{count} document(s) were refused and could not be quarantined (first: \
                 {index}/{doc_id}: {reason}): {error} (on_permanent_rejection = \"{policy}\")"
            ),
            Self::QuarantineReadFailed { error, policy } => write!(
                f,
                "cannot read the quarantine store to enforce max_rejects: {error} \
                 (on_permanent_rejection = \"{policy}\")"
            ),
            Self::SinkTaskFailed { error } => {
                write!(f, "sink task did not finish: {error}")
            }
            Self::EngineTaskFailed { error } => {
                write!(f, "engine task did not finish: {error}")
            }
            Self::RowMapping { error } => write!(f, "{error}"),
            Self::TxnTrackerCap {
                table,
                rows,
                bytes,
                cap_mb,
            } => write!(
                f,
                "open transaction for {table} exceeded txn_buffer_cap_mb ({cap_mb} MB): \
                 {rows} row(s), {bytes} bytes tracked \
                 (raise [engine] txn_buffer_cap_mb or split the transaction at the source)"
            ),
            Self::ShardLookupFailed { index, id, reason } => write!(
                f,
                "cannot determine shard for {index}/{id}: {reason} \
                 (use a single index without routing_partition_size > 1 and ensure the pipeline \
                 can query _search_shards, or avoid non-PK routing changes across colliding rows)"
            ),
            Self::LeaseLost { reason } => write!(f, "{reason}"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("source error: {0}")]
    Source(String),

    #[error("sink error: {0}")]
    Sink(String),

    /// A sink failure that is expected to succeed on a later attempt
    /// (HTTP 429/5xx, connection resets). Classifying at construction time
    /// keeps retry decisions out of string matching.
    #[error("transient sink error: {0}")]
    SinkTransient(String),

    /// Authentication or authorization failure (HTTP 401/403). Never a
    /// refusal of the documents themselves: batches stay unacknowledged and
    /// retry with backoff while readiness reports the source unhealthy.
    #[error("sink authentication error: {0}")]
    SinkAuth(String),

    /// Deliberate halt (permanent rejection, quarantine limit or store failure,
    /// deterministic row-mapping error, lost lease, or crashed pipeline task).
    /// Retrying would repeat the same failure and re-read the source.
    #[error("{0}")]
    Halted(Box<HaltReason>),

    #[error("{0}")]
    Other(String),
}

impl CoreError {
    /// Wrap a deliberate halt reason without inflating every `Result<_, CoreError>`.
    pub fn halted(reason: HaltReason) -> Self {
        Self::Halted(Box::new(reason))
    }

    /// The structured halt reason, when this error is a deliberate halt.
    pub fn halt_reason(&self) -> Option<&HaltReason> {
        match self {
            Self::Halted(reason) => Some(reason),
            _ => None,
        }
    }

    /// Whether this error is a deliberate halt that must stop immediately
    /// without retrying or starting a new initial load.
    pub fn is_halt(&self) -> bool {
        matches!(self, Self::Halted(_))
    }
}
