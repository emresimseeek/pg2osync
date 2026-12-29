//! What the PostgreSQL source can fail at.
//!
//! The variants exist to be matched, not only printed: the reconnect policy
//! asks whether another attempt could behave differently, and only the error
//! itself knows. The sentence an operator reads is the variant's `context`,
//! and the failure underneath travels in `source`, so the binary can print
//! the whole chain rather than the outermost sentence alone.

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    /// The source could not be reached, or an established connection dropped.
    #[error("{context}")]
    Connect {
        context: String,
        #[source]
        source: Option<BoxError>,
    },

    /// The server was reached and answered with an error of its own: a
    /// password it will not accept, a database that is not there. Separate
    /// from `Connect` because the two want opposite treatment before a stream
    /// exists — one is worth waiting for, the other is a verdict.
    #[error("{context}")]
    Refused {
        context: String,
        #[source]
        source: Option<BoxError>,
    },

    /// A catalogue read, or a statement that prepares the objects the pipeline
    /// needs, failed.
    #[error("{context}")]
    Catalog {
        context: String,
        #[source]
        source: Option<BoxError>,
    },

    /// The stream carried something that cannot be turned into a document, or
    /// an invariant of the decoding bookkeeping broke.
    #[error("{context}")]
    Protocol {
        context: String,
        #[source]
        source: Option<BoxError>,
    },

    /// A configuration the source cannot satisfy. No attempt will do better.
    #[error("{0}")]
    Config(String),

    /// The logical replication slot has been invalidated (`wal_status = 'lost'`,
    /// `invalidation_reason` set, or `SQLSTATE 55000`) and cannot be resumed.
    #[error("{0}")]
    SlotLost(String),

    /// The engine went away, so there is nobody left to send events to.
    #[error("change channel closed")]
    ChannelClosed,

    #[error(transparent)]
    Tls(#[from] pg2osync_tls::TlsError),

    #[error(transparent)]
    Build(#[from] crate::docbuild::BuildError),

    #[error(transparent)]
    Core(#[from] pg2osync_core::CoreError),

    #[error(transparent)]
    InvalidLsn(#[from] crate::lsn::InvalidLsn),
}

impl SourceError {
    /// Whether a later attempt could behave differently.
    ///
    /// Configurations the source cannot satisfy and invalidated replication
    /// slots cannot succeed by retrying the same stream; retrying merely delays
    /// the report or recovery by the whole backoff schedule.
    pub fn is_retryable(&self) -> bool {
        !matches!(self, Self::Config(_) | Self::SlotLost(_))
    }

    /// Whether this error indicates the logical replication slot was
    /// invalidated and can no longer be read.
    pub fn is_slot_lost(&self) -> bool {
        matches!(self, Self::SlotLost(_))
    }

    /// Whether a transport or database error reports an invalidated logical
    /// replication slot (`SQLSTATE 55000`).
    pub fn is_pg_slot_lost_error(err: &(dyn std::error::Error + 'static)) -> bool {
        let matches_msg = |msg: &str| {
            let lower = msg.to_ascii_lowercase();
            lower.contains("replication slot")
                && (lower.contains("can no longer access") || lower.contains("invalidated"))
        };
        if let Some(pgwire) = err.downcast_ref::<pgwire_replication::PgWireError>() {
            return matches!(pgwire, pgwire_replication::PgWireError::Server(msg)
                if msg.contains("55000") && matches_msg(msg));
        }
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.as_db_error().is_some_and(|db| {
                db.code() == &tokio_postgres::error::SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE
                    && matches_msg(db.message())
            });
        }
        false
    }

    /// Whether the server was never reached.
    ///
    /// What the setup phase asks, where `is_retryable` is too generous: before
    /// a stream has ever run, a catalogue read that fails is far more often a
    /// table that is not there than a server that went away mid-read, and an
    /// answer the server sent — a password it refuses — is the same answer
    /// every attempt gets. Waiting is only ever right for something nothing
    /// answered.
    pub fn is_unreachable(&self) -> bool {
        matches!(self, Self::Connect { .. })
    }

    /// Whether the database aborted the statement due to `lock_timeout`
    /// (`55P03`), `statement_timeout` (`57014`), or
    /// `idle_in_transaction_session_timeout` (`25P03`).
    pub fn is_timeout(&self) -> bool {
        use tokio_postgres::error::SqlState;
        let source = match self {
            Self::Catalog { source, .. }
            | Self::Connect { source, .. }
            | Self::Refused { source, .. }
            | Self::Protocol { source, .. } => source.as_deref(),
            _ => None,
        };
        let Some(err) = source.and_then(|e| e.downcast_ref::<tokio_postgres::Error>()) else {
            return false;
        };
        err.as_db_error().is_some_and(|db| {
            matches!(
                db.code(),
                &SqlState::LOCK_NOT_AVAILABLE
                    | &SqlState::QUERY_CANCELED
                    | &SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT
            )
        })
    }

    pub fn connect(context: impl Into<String>, source: impl Into<BoxError>) -> Self {
        Self::Connect {
            context: context.into(),
            source: Some(source.into()),
        }
    }

    pub fn refused(context: impl Into<String>, source: impl Into<BoxError>) -> Self {
        Self::Refused {
            context: context.into(),
            source: Some(source.into()),
        }
    }

    pub fn catalog(context: impl Into<String>, source: impl Into<BoxError>) -> Self {
        Self::Catalog {
            context: context.into(),
            source: Some(source.into()),
        }
    }

    pub fn protocol(context: impl Into<String>) -> Self {
        Self::Protocol {
            context: context.into(),
            source: None,
        }
    }

    pub fn protocol_from(context: impl Into<String>, source: impl Into<BoxError>) -> Self {
        Self::Protocol {
            context: context.into(),
            source: Some(source.into()),
        }
    }
}

/// The sentence an operator needs, attached to whatever failed underneath.
///
/// A bare database or transport error names a symptom and not the operation
/// that hit it, which is the part an operator can act on; the kind chosen here
/// is also what tells a caller whether the operation is worth repeating.
pub(crate) trait Context<T> {
    fn catalog_ctx(self, context: impl FnOnce() -> String) -> Result<T>;
    fn protocol_ctx(self, context: impl FnOnce() -> String) -> Result<T>;
}

impl<T, E> Context<T> for std::result::Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn catalog_ctx(self, context: impl FnOnce() -> String) -> Result<T> {
        self.map_err(|e| SourceError::catalog(context(), e))
    }

    fn protocol_ctx(self, context: impl FnOnce() -> String) -> Result<T> {
        self.map_err(|e| SourceError::protocol_from(context(), e))
    }
}

pub type Result<T, E = SourceError> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_server_that_was_never_reached_is_worth_waiting_for() {
        assert!(
            SourceError::Connect {
                context: "connection failed".into(),
                source: None,
            }
            .is_unreachable()
        );
        assert!(
            !SourceError::Refused {
                context: "password authentication failed".into(),
                source: None,
            }
            .is_unreachable(),
            "an answer the server sent is the answer every attempt gets"
        );
        assert!(
            !SourceError::Catalog {
                context: "relation \"public.orders\" does not exist".into(),
                source: None,
            }
            .is_unreachable()
        );
        assert!(!SourceError::Config("no primary key".into()).is_unreachable());
    }

    #[test]
    fn a_stream_that_dropped_retries_wider_than_a_setup_does() {
        // a server that answered has still lost the connection the stream was
        // on, and the position it left is resumable
        let refused = SourceError::Refused {
            context: "the database system is starting up".into(),
            source: None,
        };
        assert!(refused.is_retryable());
        assert!(!refused.is_unreachable());
    }

    #[test]
    fn invalidated_slot_error_is_recognized_and_not_retryable() {
        let lost_wire = pgwire_replication::PgWireError::Server(
            "can no longer access replication slot \"pgq_sl\" (SQLSTATE 55000)".into(),
        );
        assert!(SourceError::is_pg_slot_lost_error(&lost_wire));

        let admin_term = pgwire_replication::PgWireError::Server(
            "terminating connection due to administrator command (SQLSTATE 57P01)".into(),
        );
        assert!(!SourceError::is_pg_slot_lost_error(&admin_term));

        let err = SourceError::SlotLost("slot lost".into());
        assert!(err.is_slot_lost());
        assert!(!err.is_retryable());
        assert!(!err.is_unreachable());
    }
}
