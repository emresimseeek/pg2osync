//! Binlog positions that a read on another connection has caught up with.
//!
//! A transaction is in the binlog before InnoDB makes it visible: for the length
//! of its group commit, and under semi-synchronous `AFTER_SYNC` until a replica
//! answers. A copy versioned with the end of the binlog can still read the rows
//! as they were before such a transaction, and nothing replays it. A change
//! likewise reaches the target only once it is visible, or a copy running beside
//! the stream could write back what the stream has just removed.

use crate::catalog::{self, pack_coordinate, quote_str};
use crate::connection::MySqlConnection;
use crate::error::Result;
use crate::gtid::MySqlGtidSet;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const PAUSES_MS: &[u64] = &[5, 10, 20, 40, 80, 150, 300, 600, 1_000, 2_000, 5_000];
const WARN_EVERY: Duration = Duration::from_secs(60);
/// `information_schema.innodb_trx` is served from a cache this old at most.
const TRX_CACHE: Duration = Duration::from_millis(150);
const ER_SPECIFIC_ACCESS_DENIED: u16 = 1227;

/// What the copy position is computed from.
pub(crate) trait Commits {
    /// The end of the binlog.
    async fn end(&mut self) -> Result<(String, u32)>;
    /// Names what may still keep a transaction up to `end` from being seen.
    /// Entries of the first answer are waited for until an answer lacks them;
    /// later ones belong to later transactions.
    async fn unfinished(&mut self, end: u64) -> Result<BTreeSet<String>>;
}

/// The end of the binlog, returned once every transaction up to it can be read.
pub(crate) async fn copy_position<C: Commits>(
    server: &mut C,
    waiting: Option<&AtomicU64>,
) -> Result<(String, u32)> {
    let (file, pos) = server.end().await?;
    let end = pack_coordinate(&file, pos);
    let mut held = server.unfinished(end).await?;
    let started = tokio::time::Instant::now();
    let mut warn_at = started + WARN_EVERY;
    let mut attempt = 0;
    while !held.is_empty() {
        if let Some(gauge) = waiting {
            gauge.store(1, Ordering::Relaxed);
        }
        if tokio::time::Instant::now() >= warn_at {
            warn_at += WARN_EVERY;
            tracing::warn!(target: "pg2osync::load",
                "the copy has waited {}s for transactions that are in the binlog and may not be \
                 visible yet: {}",
                started.elapsed().as_secs(),
                held.iter().cloned().collect::<Vec<_>>().join(", "));
        }
        tokio::time::sleep(Duration::from_millis(
            PAUSES_MS[attempt.min(PAUSES_MS.len() - 1)],
        ))
        .await;
        attempt += 1;
        let now = server.unfinished(end).await?;
        held.retain(|entry| now.contains(entry));
    }
    if let Some(gauge) = waiting {
        gauge.store(0, Ordering::Relaxed);
    }
    Ok((file, pos))
}

/// How a server tells which transactions are not visible yet.
enum Way {
    /// MariaDB reports the binlog position of the last visible commit.
    Snapshot,
    /// MySQL with `gtid_mode = ON` owns the GTID of a commit until it is visible.
    OwnedGtids,
    /// Otherwise only the transaction list is left, which needs `PROCESS`.
    Transactions,
}

/// A source server, asked for its [`copy_position`].
pub(crate) struct Server<'a> {
    conn: &'a mut MySqlConnection,
    way: Way,
}

impl<'a> Server<'a> {
    pub(crate) async fn connect(conn: &'a mut MySqlConnection) -> Result<Server<'a>> {
        let way = if catalog::gtid_support(conn).await?.mariadb {
            Way::Snapshot
        } else if gtid_mode_on(conn).await? {
            Way::OwnedGtids
        } else {
            Way::Transactions
        };
        Ok(Self { conn, way })
    }
}

impl Commits for Server<'_> {
    async fn end(&mut self) -> Result<(String, u32)> {
        catalog::master_position(self.conn).await
    }

    async fn unfinished(&mut self, end: u64) -> Result<BTreeSet<String>> {
        match self.way {
            Way::Snapshot => {
                let visible = snapshot_position(self.conn).await?;
                Ok((visible < end)
                    .then(|| "the commits up to the end of the binlog".to_string())
                    .into_iter()
                    .collect())
            }
            Way::OwnedGtids => {
                let row = self
                    .conn
                    .query_text_row("SELECT @@global.gtid_owned")
                    .await?;
                Ok(owned_gtids(
                    row.first().and_then(Option::as_deref).unwrap_or_default(),
                ))
            }
            Way::Transactions => {
                tokio::time::sleep(TRX_CACHE).await;
                let rows = self
                    .conn
                    .query_text_rows(
                        "SELECT trx_id FROM information_schema.innodb_trx \
                         WHERE trx_rows_modified > 0",
                    )
                    .await;
                match rows {
                    Ok(rows) => Ok(rows
                        .into_iter()
                        .filter_map(|row| row.into_iter().next().flatten())
                        .map(|id| format!("trx {id}"))
                        .collect()),
                    Err(e) if e.mysql_error_code() == Some(ER_SPECIFIC_ACCESS_DENIED) => {
                        tracing::warn!(target: "pg2osync::load",
                            "cannot see which transactions are still committing: with gtid_mode \
                             off this needs `GRANT PROCESS ON *.*`. A commit that is slow to \
                             become visible as the copy starts can leave its rows stale or \
                             deleted rows in the index until they change again");
                        Ok(BTreeSet::new())
                    }
                    Err(e) => Err(e),
                }
            }
        }
    }
}

pub(crate) async fn gtid_mode_on(conn: &mut MySqlConnection) -> Result<bool> {
    let row = conn.query_text_row("SELECT @@global.gtid_mode").await?;
    Ok(row
        .first()
        .and_then(Option::as_deref)
        .is_some_and(|mode| mode.eq_ignore_ascii_case("ON")))
}

/// Where MariaDB's binlog stands for a reader: the end of the last commit it
/// can see.
pub(crate) async fn snapshot_position(conn: &mut MySqlConnection) -> Result<u64> {
    let sql = format!("SHOW STATUS LIKE {}", quote_str("binlog\\_snapshot\\_%"));
    let rows = conn.query_text_rows(&sql).await?;
    let value = |name: &str| {
        rows.iter()
            .find(|row| {
                row.first()
                    .and_then(Option::as_deref)
                    .is_some_and(|n| n.eq_ignore_ascii_case(name))
            })
            .and_then(|row| row.get(1).cloned().flatten())
    };
    match (
        value("binlog_snapshot_file"),
        value("binlog_snapshot_position").and_then(|p| p.parse().ok()),
    ) {
        (Some(file), Some(pos)) => Ok(pack_coordinate(&file, pos)),
        _ => Err(crate::error::MySqlError::Config(
            "this MariaDB reports no Binlog_snapshot_position".into(),
        )),
    }
}

/// The GTIDs in `@@global.gtid_owned`, written as `uuid:gno#thread`, one
/// `uuid:` followed by several `gno#thread` where a server owns more than one.
fn owned_gtids(text: &str) -> BTreeSet<String> {
    let mut owned = BTreeSet::new();
    for group in text.split(',') {
        let mut parts = group.trim().split(':');
        let Some(uuid) = parts.next().filter(|u| !u.is_empty()) else {
            continue;
        };
        let mut source = uuid.to_string();
        for part in parts {
            match part.split_once('#') {
                Some((gno, _)) => {
                    owned.insert(format!("{source}:{gno}"));
                }
                // a tag, which names the numbers that follow it
                None => source = format!("{uuid}:{part}"),
            }
        }
    }
    owned
}

/// What the stream knows to be visible, asked again only for a transaction
/// beyond it, so that one question covers all that committed meanwhile.
#[derive(Default)]
pub(crate) struct Visible {
    executed: MySqlGtidSet,
    snapshot: u64,
}

impl Visible {
    /// Whether MySQL has committed `uuid:gno`, without waiting.
    pub(crate) async fn gtid(
        &mut self,
        conn: &mut MySqlConnection,
        uuid: &str,
        gno: u64,
    ) -> Result<bool> {
        if !self.executed.contains(uuid, gno) {
            let row = conn.query_text_row("SELECT @@global.gtid_executed").await?;
            let text = row.first().and_then(Option::as_deref).unwrap_or_default();
            // a set that cannot be read says nothing, and the caller waits on the
            // server instead
            self.executed = MySqlGtidSet::parse(text).unwrap_or_default();
        }
        Ok(self.executed.contains(uuid, gno))
    }

    /// Whether MariaDB shows the group that begins before `after`.
    pub(crate) async fn mariadb(&mut self, conn: &mut MySqlConnection, after: u64) -> Result<bool> {
        if self.snapshot <= after {
            self.snapshot = snapshot_position(conn).await?;
        }
        Ok(self.snapshot > after)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::StdRng};

    /// Transactions written to the binlog in order and made visible in any
    /// order, moving on every question the server is asked.
    struct Model {
        rng: StdRng,
        visible: Vec<bool>,
    }

    impl Model {
        fn step(&mut self) {
            if self.rng.random_range(0..3) == 0 {
                self.visible.push(false);
            }
            if !self.visible.is_empty() && self.rng.random_bool(0.6) {
                let at = self.rng.random_range(0..self.visible.len());
                self.visible[at] = true;
            }
        }
    }

    impl Commits for Model {
        async fn end(&mut self) -> Result<(String, u32)> {
            self.step();
            Ok(("binlog.000001".into(), self.visible.len() as u32))
        }

        async fn unfinished(&mut self, _end: u64) -> Result<BTreeSet<String>> {
            self.step();
            Ok(self
                .visible
                .iter()
                .enumerate()
                .filter(|(_, visible)| !**visible)
                .map(|(i, _)| i.to_string())
                .collect())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn everything_up_to_the_copy_position_is_visible() {
        for seed in 0..2_000 {
            let mut model = Model {
                rng: StdRng::seed_from_u64(seed),
                visible: Vec::new(),
            };
            for _ in 0..model.rng.random_range(0..20) {
                model.step();
            }
            let (_, pos) = copy_position(&mut model, None).await.unwrap();
            assert!(
                model.visible[..pos as usize].iter().all(|v| *v),
                "seed {seed}: {:?} up to {pos}",
                model.visible
            );
        }
    }

    #[test]
    fn owned_gtids_are_read_one_by_one() {
        let owned = owned_gtids("a-1:11#12:14#15,\nb-2:3#9,c-3:blue:7#1");
        assert_eq!(
            owned.into_iter().collect::<Vec<_>>(),
            ["a-1:11", "a-1:14", "b-2:3", "c-3:blue:7"]
        );
        assert!(owned_gtids("").is_empty());
    }
}
