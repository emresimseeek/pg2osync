//! A commit is in the WAL before anyone sees it, for as long as a synchronous
//! standby takes to answer. A copy of the rows made in between holds the old
//! state, so two rules keep every commit a copy can miss above its version:
//!
//! - a copy takes its version from the end of the WAL and then waits until
//!   every transaction open at that moment has ended ([`copy_position`]):
//!   whatever committed below it is then visible;
//! - the stream passes a transaction on only once it is visible
//!   ([`until_visible`]), so that a delete cannot reach the target, and be
//!   forgotten there, while a copy still sees the row.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio_postgres::Client;

use crate::catalog::reconstruct_xid8;
use crate::error::{Result, SourceError};

/// Waits between two looks, the last one repeating.
const BACKOFF_MS: &[u64] = &[1, 2, 5, 10, 25, 50, 100, 250, 500];
/// How often a wait that goes on is said in the log.
const WARN_EVERY: Duration = Duration::from_secs(10);
/// The same for a copy that waits for open transactions, after its first word.
const BLOCKED_EVERY: Duration = Duration::from_secs(60);

/// The longest one of these questions waits for its answer. Each is answered at
/// once by a server that is there.
pub const ANSWER_LIMIT: Duration = Duration::from_secs(60);

/// An answer within [`ANSWER_LIMIT`]: a server can stop answering without
/// closing the connection.
pub(crate) async fn answered<T>(question: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(ANSWER_LIMIT, question)
        .await
        .unwrap_or_else(|_| {
            Err(SourceError::connect(
                "the source did not answer",
                std::io::Error::from(std::io::ErrorKind::TimedOut),
            ))
        })
}

/// Which transactions were over when a snapshot was taken.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    xmin: u64,
    xmax: u64,
    /// In progress between the two, ascending.
    running: Vec<u64>,
}

impl Snapshot {
    /// Read the text form, `xmin:xmax:xid,xid`.
    pub fn parse(text: &str) -> Option<Self> {
        let mut parts = text.split(':');
        let xmin = parts.next()?.parse().ok()?;
        let xmax = parts.next()?.parse().ok()?;
        let mut running = parts
            .next()?
            .split(',')
            .filter(|xid| !xid.is_empty())
            .map(|xid| xid.parse().ok())
            .collect::<Option<Vec<u64>>>()?;
        running.sort_unstable();
        Some(Self {
            xmin,
            xmax,
            running,
        })
    }

    /// Whether the transaction the replication stream calls `xid` was over.
    /// The stream sends 32 bits of an id that the snapshot counts in 64.
    pub fn finished(&self, xid: u32) -> bool {
        // the reserved ids belong to no running transaction
        if xid < 3 {
            return true;
        }
        let full = reconstruct_xid8(xid, self.xmax);
        full < self.xmax && self.running.binary_search(&full).is_err()
    }
}

/// The questions about transactions the two rules need answered.
#[async_trait::async_trait]
pub trait Transactions: Send + Sync {
    async fn snapshot(&self) -> Result<Snapshot>;

    /// Take a new transaction id: every transaction that has one by now has a
    /// lower one.
    async fn next_xid(&self) -> Result<u64>;

    /// The position the next record of the WAL gets.
    async fn end_of_wal(&self) -> Result<u64>;

    /// Who holds these running transactions, one line each, for a log. Says
    /// less where the role may see less.
    async fn holders(&self, xids: &[u64]) -> Vec<String>;

    /// Whether a walsender holds `slot`.
    async fn slot_in_use(&self, slot: &str) -> Result<bool>;
}

#[async_trait::async_trait]
impl Transactions for Client {
    async fn snapshot(&self) -> Result<Snapshot> {
        // `txid_` rather than `pg_current_snapshot`, which PostgreSQL 12 lacks
        let text: String = self
            .query_one("SELECT txid_current_snapshot()::text", &[])
            .await
            .map_err(|e| SourceError::connect("cannot read the current snapshot", e))?
            .get(0);
        Snapshot::parse(&text)
            .ok_or_else(|| SourceError::protocol(format!("invalid snapshot {text:?}")))
    }

    async fn next_xid(&self) -> Result<u64> {
        let xid: i64 = self
            .query_one("SELECT txid_current()", &[])
            .await
            .map_err(|e| SourceError::connect("cannot take a transaction id", e))?
            .get(0);
        Ok(xid as u64)
    }

    async fn end_of_wal(&self) -> Result<u64> {
        let text: String = self
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .map_err(|e| SourceError::connect("cannot read the current WAL position", e))?
            .get(0);
        text.parse::<crate::lsn::Lsn>()
            .map(|lsn| lsn.0)
            .map_err(|_| SourceError::protocol(format!("invalid WAL position {text:?}")))
    }

    async fn slot_in_use(&self, slot: &str) -> Result<bool> {
        let row = self
            .query_opt(
                "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .map_err(|e| SourceError::connect("cannot read the replication slot", e))?;
        Ok(row.is_some_and(|row| row.get(0)))
    }

    async fn holders(&self, xids: &[u64]) -> Vec<String> {
        // the locks and the list of prepared transactions name an owner to any
        // role; state and age of another role's session may be hidden
        let xids: Vec<String> = xids
            .iter()
            .map(|xid| (xid & u64::from(u32::MAX)).to_string())
            .collect();
        let rows = self
            .query(
                "SELECT format('pid %s, user %s, database %s, %s', a.pid, a.usename, a.datname, \
                        coalesce(a.state || ' for ' || \
                          extract(epoch FROM now() - a.xact_start)::bigint || ' s', \
                          'state and age not visible to this role')) \
                   FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
                  WHERE l.locktype = 'transactionid' AND l.granted \
                    AND l.mode = 'ExclusiveLock' AND l.transactionid::text = ANY($1) \
                 UNION ALL \
                 SELECT format('prepared transaction %L of %s in database %s, %s s old', \
                        gid, owner, database, extract(epoch FROM now() - prepared)::bigint) \
                   FROM pg_prepared_xacts WHERE transaction::text = ANY($1)",
                &[&xids],
            )
            .await;
        match rows {
            Ok(rows) => rows.iter().map(|row| row.get(0)).collect(),
            Err(e) => vec![format!("who holds them cannot be read: {e}")],
        }
    }
}

/// Sets the gauge that says the pipeline waits for a commit, while it lives.
struct Waiting<'a>(Option<&'a AtomicU64>);

impl<'a> Waiting<'a> {
    fn start(gauge: Option<&'a AtomicU64>) -> Self {
        if let Some(gauge) = gauge {
            gauge.store(1, Ordering::Relaxed);
        }
        Self(gauge)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(gauge) = self.0 {
            gauge.store(0, Ordering::Relaxed);
        }
    }
}

/// Sleep before the next look. `false` when told to shut down.
async fn pause(attempt: usize, shutdown: &watch::Receiver<bool>) -> bool {
    let delay = Duration::from_millis(BACKOFF_MS[attempt.min(BACKOFF_MS.len() - 1)]);
    let mut shutdown = shutdown.clone();
    tokio::select! {
        biased;
        Ok(_) = shutdown.wait_for(|stop| *stop) => false,
        () = tokio::time::sleep(delay) => true,
    }
}

/// Return once a new snapshot sees `xid` as over, `false` on shutdown.
///
/// `seen` is the last snapshot taken: what it saw as over stays over, so most
/// transactions of a busy stream pass without a question to the server.
pub async fn until_visible(
    server: &dyn Transactions,
    seen: &mut Snapshot,
    xid: u32,
    shutdown: &watch::Receiver<bool>,
    gauge: Option<&AtomicU64>,
) -> Result<bool> {
    if seen.finished(xid) {
        return Ok(true);
    }
    let started = tokio::time::Instant::now();
    let mut warn_at = started + WARN_EVERY;
    let mut waiting = None;
    for attempt in 0.. {
        *seen = answered(server.snapshot()).await?;
        if seen.finished(xid) {
            break;
        }
        waiting.get_or_insert_with(|| Waiting::start(gauge));
        if tokio::time::Instant::now() >= warn_at {
            warn_at += WARN_EVERY;
            tracing::warn!(target: "pg2osync::source",
                "waiting for transaction {xid} to become visible, {}s so far: its commit is \
                 written and not acknowledged yet (check synchronous_standby_names); nothing \
                 after it is applied until then",
                started.elapsed().as_secs());
        }
        if !pause(attempt, shutdown).await {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The position every row of a copy that starts now is versioned with, `None`
/// on shutdown: no commit below it can be missing from the copy.
///
/// A copy that is resumed asks again and waits again. The rows of its first
/// part keep their lower version, which is still above everything they can
/// have missed.
pub async fn copy_position(
    server: &dyn Transactions,
    shutdown: &watch::Receiver<bool>,
    gauge: Option<&AtomicU64>,
) -> Result<Option<u64>> {
    // the position first: what commits below it has an id by now
    let position = answered(server.end_of_wal()).await?;
    Ok(until_open_writers_end(server, shutdown, gauge)
        .await?
        .then_some(position))
}

/// Return once every transaction that had an id when this was called has
/// ended, `false` on shutdown.
async fn until_open_writers_end(
    server: &dyn Transactions,
    shutdown: &watch::Receiver<bool>,
    gauge: Option<&AtomicU64>,
) -> Result<bool> {
    // Our own connections are not among them: none holds a transaction id for
    // longer than the statement that takes this one.
    let bound = answered(server.next_xid()).await?;
    let started = tokio::time::Instant::now();
    let mut warn_at = started + WARN_EVERY;
    let mut waiting = None;
    for attempt in 0.. {
        let now = answered(server.snapshot()).await?;
        if now.xmin >= bound {
            break;
        }
        waiting.get_or_insert_with(|| Waiting::start(gauge));
        if tokio::time::Instant::now() >= warn_at {
            warn_at += BLOCKED_EVERY;
            let open: Vec<u64> = now.running.iter().copied().filter(|x| *x < bound).collect();
            tracing::warn!(target: "pg2osync::source",
                "a copy has waited {}s for {} transaction(s) that were open when it began, and \
                 reads no row before they end: {}",
                started.elapsed().as_secs(),
                open.len(),
                tokio::time::timeout(ANSWER_LIMIT, server.holders(&open))
                    .await
                    .map_or_else(|_| "the source does not say who".into(), |h| h.join("; ")));
        }
        if !pause(attempt, shutdown).await {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_xid_is_compared_across_the_wraparound() {
        // epoch 2 has just begun: xmax has wrapped, an older commit has not
        let seen = Snapshot::parse("8589934590:8589934602:8589934595").unwrap();
        assert!(seen.finished(u32::MAX - 5), "before the wrap, over");
        assert!(seen.finished(u32::MAX - 1), "before the wrap, over");
        assert!(!seen.finished(3), "after the wrap, still listed as running");
        assert!(seen.finished(5), "after the wrap, over");
        assert!(!seen.finished(10), "not yet assigned at the snapshot");
        assert!(!seen.finished(11));
    }
}
