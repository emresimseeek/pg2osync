//! Shared error taxonomy.
//!
//! Library crates return these typed errors; only the binary converts them
//! into exit codes and human-readable diagnostics via anyhow.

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

    #[error("{0}")]
    Other(String),
}
