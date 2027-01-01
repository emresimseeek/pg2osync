//! A PostgreSQL with one table, its write-ahead log and one replication slot,
//! speaking pgoutput through [`ReplicationConnection`].

use super::{Scenario, World};
use bytes::Bytes;
use pg2osync_source::runner::ReplicationConnection;
use pg2osync_source::visibility::{Snapshot, Transactions};
use pgwire_replication::client::ReplicationEvent;
use pgwire_replication::{Lsn, PgWireError};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;

const REL_ID: u32 = 16_384;
const INT8: u32 = 20;
const TEXT: u32 = 25;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Row {
    pub(crate) slot: i64,
    pub(crate) body: String,
    /// The value in the column that comes and goes, `None` for NULL.
    pub(crate) extra: Option<i64>,
}

/// A column added to the table while the pipeline runs.
#[derive(Clone, Copy)]
struct Extra {
    name: &'static str,
    int: bool,
}

/// One committed transaction.
pub(crate) struct Txn {
    pub(crate) lsn: u64,
    xid: u32,
    changes: Vec<Vec<u8>>,
    /// The table as the changes describe it.
    relation: Vec<u8>,
    /// The documents it writes or removes, which the target has to have seen
    /// before the slot may pass it.
    pub(crate) touched: Vec<String>,
    /// The table as it is after this transaction, and the next key, which is
    /// what a standby that has replayed up to here holds.
    rows_after: BTreeMap<i64, Row>,
    next_key_after: i64,
}

pub(crate) struct Pg {
    pub(crate) rows: BTreeMap<i64, Row>,
    pub(crate) log: Vec<Arc<Txn>>,
    /// The end of the log.
    pub(crate) lsn: u64,
    pub(crate) confirmed: u64,
    pub(crate) timeline: u64,
    pub(crate) slot_exists: bool,
    pub(crate) slot_lost: bool,
    initial: (BTreeMap<i64, Row>, i64),
    /// Commits readers do not see yet, by position: what their rows were
    /// before. Their row locks keep later transactions off those rows.
    hidden: BTreeMap<u64, Vec<(i64, Option<Row>)>>,
    /// The rows the last commit changed, as they were before it.
    last_before: Vec<(i64, Option<Row>)>,
    /// The process whose replication session holds the slot.
    holder: Option<usize>,
    identity_full: bool,
    derived_id: bool,
    extra: Option<Extra>,
    next_key: i64,
    next_value: i64,
    /// TRUNCATEs committed so far, as the file of the table tells them.
    pub(crate) truncations: u64,
    poisoned: bool,
}

fn tuple(values: &[Option<String>]) -> Vec<u8> {
    let mut out = (values.len() as u16).to_be_bytes().to_vec();
    for value in values {
        match value {
            None => out.push(b'n'),
            Some(text) => {
                out.push(b't');
                out.extend_from_slice(&(text.len() as u32).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
    out
}

fn message(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
    let mut out = vec![tag];
    if tag != b'T' {
        out.extend_from_slice(&REL_ID.to_be_bytes());
    }
    for part in parts {
        out.extend_from_slice(part);
    }
    out
}

impl Pg {
    fn full_tuple(&self, id: i64, row: &Row) -> Vec<u8> {
        let mut values = vec![
            Some(id.to_string()),
            Some(row.slot.to_string()),
            Some(row.body.clone()),
        ];
        if self.extra.is_some() {
            values.push(row.extra.map(|v| v.to_string()));
        }
        tuple(&values)
    }

    fn key_tuple(&self, id: i64) -> Vec<u8> {
        let mut values = vec![Some(id.to_string()), None, None];
        values.extend(self.extra.map(|_| None));
        tuple(&values)
    }

    /// The document a read of the row gives now.
    pub(crate) fn row_doc(&self, id: i64, row: &Row) -> Value {
        let mut doc = json!({"id": id, "slot": row.slot, "body": row.body});
        if let Some(extra) = self.extra {
            doc[extra.name] = match row.extra {
                None => Value::Null,
                Some(v) if extra.int => json!(v),
                Some(v) => json!(v.to_string()),
            };
        }
        doc
    }

    /// `ALTER TABLE`: a column added, dropped, renamed or retyped, or the
    /// replica identity changed. None of it writes a change of a row, and no
    /// row's values are read again by the stream for it.
    fn alter(&mut self, world: &World) {
        // drawn before the match, which would hold the generator for its arms
        let draw = world.rng().n(5);
        match (draw, self.extra) {
            (4, _) if !self.derived_id => {
                // a derived id is refused at a start without FULL, and set
                // back while running it goes stale: a fault that is filed
                self.identity_full = !self.identity_full;
                world.count("replica identity changed");
            }
            (_, None) => {
                self.extra = Some(Extra {
                    name: "extra",
                    int: world.rng().percent(50),
                });
                world.count("column added");
            }
            (0, Some(_)) => {
                self.extra = None;
                for row in self.rows.values_mut() {
                    row.extra = None;
                }
                world.count("column dropped");
            }
            (1, Some(extra)) => {
                let name = if extra.name == "extra" {
                    "other"
                } else {
                    "extra"
                };
                self.extra = Some(Extra { name, ..extra });
                world.count("column renamed");
            }
            (2, Some(extra)) => {
                self.extra = Some(Extra {
                    int: !extra.int,
                    ..extra
                });
                world.count("column retyped");
            }
            _ => {}
        }
        world.trace(|| "alter table".into());
    }

    pub(crate) fn new(scenario: &Scenario, rng: &mut super::Rng) -> Self {
        let mut pg = Self {
            rows: BTreeMap::new(),
            log: Vec::new(),
            lsn: 1_000,
            confirmed: 1_000,
            timeline: 1,
            slot_exists: !scenario.fresh_slot,
            slot_lost: false,
            initial: Default::default(),
            hidden: BTreeMap::new(),
            last_before: Vec::new(),
            holder: None,
            extra: None,
            identity_full: scenario.identity_full,
            derived_id: scenario.derived_id,
            next_key: 0,
            next_value: 0,
            truncations: 0,
            poisoned: false,
        };
        for _ in 0..rng.n(8) {
            let row = pg.new_row();
            pg.next_key += 1;
            pg.rows.insert(pg.next_key, row);
        }
        pg.initial = (pg.rows.clone(), pg.next_key);
        pg
    }

    fn new_row(&mut self) -> Row {
        self.next_value += 1;
        Row {
            slot: self.next_value,
            body: format!("b{}", self.next_value),
            extra: self.extra.map(|_| self.next_value),
        }
    }

    pub(crate) fn doc_id(&self, id: i64, row: &Row) -> String {
        if self.derived_id {
            format!("s{}", row.slot)
        } else {
            id.to_string()
        }
    }

    pub(crate) fn documents(&self, _: &Scenario) -> BTreeMap<String, Value> {
        self.rows
            .iter()
            .map(|(id, row)| (self.doc_id(*id, row), self.row_doc(*id, row)))
            .collect()
    }

    /// Whether the transaction whose writes carry `version`, in a generation
    /// that counts from `base`, writes this document more than once.
    pub(crate) fn writes_twice(&self, id: &str, version: u64, base: u64) -> bool {
        self.log.iter().any(|t| {
            (t.lsn == version || base + t.lsn == version)
                && t.touched.iter().filter(|touched| *touched == id).count() > 1
        })
    }

    /// Whether the pipeline is done: nothing left to load on this timeline,
    /// and the slot at the last commit.
    pub(crate) fn drained(&self, loaded_timeline: u64) -> bool {
        loaded_timeline == self.timeline
            && self.hidden.is_empty()
            && self.slot_exists
            && !self.slot_lost
            && self.confirmed >= self.log.last().map_or(0, |t| t.lsn + 8)
    }

    fn xid(&self, lsn: u64) -> u64 {
        self.log
            .iter()
            .find(|t| t.lsn == lsn)
            .map_or(0, |t| u64::from(t.xid))
    }

    fn next_xid(&self) -> u64 {
        self.log.len() as u64 + 700
    }

    /// The transactions running now, as `txid_current_snapshot` prints them.
    fn snapshot(&self) -> String {
        let running: Vec<u64> = self.hidden.keys().map(|lsn| self.xid(*lsn)).collect();
        let xmax = self.next_xid();
        let xmin = running.iter().min().copied().unwrap_or(xmax);
        let list: Vec<String> = running.iter().map(u64::to_string).collect();
        format!("{xmin}:{xmax}:{}", list.join(","))
    }

    pub(crate) fn slot_usable(&self) -> bool {
        self.slot_exists && !self.slot_lost
    }

    /// Create the slot, or replace an invalidated one.
    ///
    /// Unlike PostgreSQL, which waits for the writers that were open at its
    /// earlier phases, this waits for nobody: a commit that is not visible yet
    /// lies below the slot and is never streamed.
    pub(crate) fn ensure_slot(&mut self) {
        if !self.slot_exists || self.slot_lost {
            self.slot_exists = true;
            self.slot_lost = false;
            self.confirmed = self.lsn;
        }
    }

    /// A standby is promoted, or the slot is invalidated.
    pub(crate) fn break_continuity(&mut self, world: &World) {
        if world.rng().percent(30) {
            self.slot_lost = true;
            world.count("slot invalidated");
            world.trace(|| "slot invalidated".into());
            return;
        }
        // The standby may not have replayed the last transactions.
        let lost = [0, 0, 1, 3][world.rng().n(4) as usize].min(self.log.len() as u64);
        for _ in 0..lost {
            let txn = self.log.pop().unwrap();
            self.lsn = txn.lsn - 100;
            world.count("transaction lost in the promotion");
        }
        let (rows, next_key) = match self.log.last() {
            Some(txn) => (txn.rows_after.clone(), txn.next_key_after),
            None => self.initial.clone(),
        };
        self.rows = rows;
        self.next_key = next_key;
        // the standby shows everything it has replayed
        self.hidden.clear();
        self.timeline += 1;
        // A failover slot is synchronised to the standby, a little behind.
        self.slot_exists = world.rng().percent(50);
        self.confirmed = self.confirmed.min(self.lsn);
        if self.slot_exists {
            world.count("promotion with the slot on the standby");
        } else {
            world.count("promotion without the slot");
        }
        // what the target has seen says nothing about what comes after
        world.target.lock().unwrap().forget_seen();
        let (timeline, slot) = (self.timeline, self.slot_exists);
        let lsn = self.lsn;
        world.trace(|| format!("timeline {timeline} at {lsn}, {lost} lost, slot there: {slot}"));
    }

    pub(crate) fn position(&self) -> String {
        format!(
            "confirmed {} of {}",
            self.confirmed,
            self.log.last().map_or(0, |t| t.lsn + 8)
        )
    }

    fn relation(&self) -> Vec<u8> {
        let mut out = vec![b'R'];
        out.extend_from_slice(&REL_ID.to_be_bytes());
        out.extend_from_slice(b"public\0posts\0");
        out.push(if self.identity_full { b'f' } else { b'd' });
        let mut columns = vec![
            ("id", INT8, true),
            ("slot", INT8, false),
            ("body", TEXT, false),
        ];
        if let Some(extra) = self.extra {
            columns.push((extra.name, if extra.int { INT8 } else { TEXT }, false));
        }
        out.extend_from_slice(&(columns.len() as u16).to_be_bytes());
        for (name, oid, key) in columns {
            out.push(u8::from(key || self.identity_full));
            out.extend_from_slice(name.as_bytes());
            out.push(0);
            out.extend_from_slice(&oid.to_be_bytes());
            out.extend_from_slice(&(-1i32).to_be_bytes());
        }
        out
    }

    /// Commit a transaction that leaves no row behind. Returns its position.
    pub(crate) fn insert_and_delete(&mut self) -> u64 {
        let row = self.new_row();
        self.next_key += 1;
        let id = self.next_key;
        let changes = vec![
            message(b'I', &[b"N", &self.full_tuple(id, &row)]),
            message(b'D', &[b"K", &self.key_tuple(id)]),
        ];
        let touched = vec![self.doc_id(id, &row)];
        self.commit(changes, touched)
    }

    /// Commit one transaction of random changes.
    pub(crate) fn transaction(&mut self, world: &World) {
        // a transaction that changes nothing must not leave the last one to hide
        self.last_before.clear();
        // it takes an exclusive lock, so no commit is on its way
        if world.scenario.ddl && self.hidden.is_empty() && world.rng().percent(12) {
            self.alter(world);
        }
        let before = self.rows.clone();
        let locked: Vec<i64> = self.hidden.values().flatten().map(|(id, _)| *id).collect();
        let mut changes = Vec::new();
        let mut touched = Vec::new();
        let count = 1 + world.rng().n(4);
        for _ in 0..count {
            let pick = world.rng().n(100);
            let ids: Vec<i64> = self
                .rows
                .keys()
                .copied()
                .filter(|id| !locked.contains(id))
                .collect();
            let some = |world: &World| ids[world.rng().n(ids.len() as u64) as usize];
            match pick {
                0..=29 => {
                    let mut row = self.new_row();
                    if world.scenario.poison && !self.poisoned && world.rng().percent(30) {
                        self.poisoned = true;
                        row.body = "poison".into();
                        world.count("poison row written");
                    }
                    self.next_key += 1;
                    let id = self.next_key;
                    changes.push(message(b'I', &[b"N", &self.full_tuple(id, &row)]));
                    touched.push(self.doc_id(id, &row));
                    self.rows.insert(id, row);
                    world.count("insert");
                }
                30..=59 if !ids.is_empty() => {
                    let id = some(world);
                    let old = self.rows[&id].clone();
                    let mut row = old.clone();
                    let new = self.new_row();
                    (row.body, row.extra) = (new.body, new.extra);
                    changes.push(self.update(id, &old, id, &row));
                    touched.push(self.doc_id(id, &row));
                    self.rows.insert(id, row);
                    world.count("update");
                }
                60..=74 if !ids.is_empty() => {
                    let id = some(world);
                    let row = self.rows.remove(&id).unwrap();
                    changes.push(if self.identity_full {
                        message(b'D', &[b"O", &self.full_tuple(id, &row)])
                    } else {
                        message(b'D', &[b"K", &self.key_tuple(id)])
                    });
                    touched.push(self.doc_id(id, &row));
                    world.count("delete");
                }
                75..=84 if !ids.is_empty() => {
                    let id = some(world);
                    let row = self.rows.remove(&id).unwrap();
                    self.next_key += 1;
                    let new = self.next_key;
                    changes.push(self.update(id, &row, new, &row));
                    touched.push(self.doc_id(id, &row));
                    touched.push(self.doc_id(new, &row));
                    self.rows.insert(new, row);
                    world.count("key change");
                }
                85..=94 if self.derived_id && ids.len() >= 2 => {
                    let a = some(world);
                    let b = some(world);
                    if a == b {
                        continue;
                    }
                    let (old_a, old_b) = (self.rows[&a].clone(), self.rows[&b].clone());
                    let (mut new_a, mut new_b) = (old_a.clone(), old_b.clone());
                    std::mem::swap(&mut new_a.slot, &mut new_b.slot);
                    changes.push(self.update(a, &old_a, a, &new_a));
                    changes.push(self.update(b, &old_b, b, &new_b));
                    // each of the two documents is removed by one row's change
                    // and written by the other's
                    for (id, row) in [(a, &new_a), (b, &new_b), (a, &old_a), (b, &old_b)] {
                        touched.push(self.doc_id(id, row));
                    }
                    self.rows.insert(a, new_a);
                    self.rows.insert(b, new_b);
                    world.count("two rows swap their document id");
                }
                // a TRUNCATE waits for the locks of the others
                95..=99 if world.scenario.truncates && self.hidden.is_empty() => {
                    touched.extend(
                        std::mem::take(&mut self.rows)
                            .iter()
                            .map(|(id, row)| self.doc_id(*id, row)),
                    );
                    let mut out = vec![b'T'];
                    out.extend_from_slice(&1u32.to_be_bytes());
                    out.push(0);
                    out.extend_from_slice(&REL_ID.to_be_bytes());
                    changes.push(out);
                    self.truncations += 1;
                    world.count("truncate");
                }
                _ => {}
            }
        }
        if changes.is_empty() {
            return;
        }
        let ops: String = changes.iter().map(|c| c[0] as char).collect();
        world.trace(|| format!("commit {ops} {touched:?}"));
        self.commit(changes, touched);
        self.last_before = before
            .keys()
            .chain(self.rows.keys())
            .filter(|id| before.get(id) != self.rows.get(id))
            .map(|id| (*id, before.get(id).cloned()))
            .collect();
    }

    /// Hide the last commit from readers. Returns its position.
    pub(crate) fn hide_last(&mut self) -> Option<u64> {
        let before = std::mem::take(&mut self.last_before);
        let lsn = self.log.last()?.lsn;
        if before.is_empty() {
            return None;
        }
        self.hidden.insert(lsn, before);
        Some(lsn)
    }

    pub(crate) fn reveal(&mut self, lsn: u64) {
        self.hidden.remove(&lsn);
    }

    /// The table as a reader sees it now.
    pub(crate) fn visible_rows(&self) -> BTreeMap<i64, Row> {
        let mut rows = self.rows.clone();
        for (id, before) in self.hidden.values().flatten() {
            match before {
                Some(row) => rows.insert(*id, row.clone()),
                None => rows.remove(id),
            };
        }
        rows
    }

    fn commit(&mut self, changes: Vec<Vec<u8>>, touched: Vec<String>) -> u64 {
        self.lsn += 100;
        let lsn = self.lsn;
        self.log.push(Arc::new(Txn {
            lsn,
            xid: (self.log.len() + 700) as u32,
            changes,
            relation: self.relation(),
            touched,
            rows_after: self.rows.clone(),
            next_key_after: self.next_key,
        }));
        self.lsn += 8;
        lsn
    }

    fn update(&self, old_id: i64, old: &Row, id: i64, row: &Row) -> Vec<u8> {
        let new = self.full_tuple(id, row);
        if self.identity_full {
            message(b'U', &[b"O", &self.full_tuple(old_id, old), b"N", &new])
        } else if old_id != id {
            message(b'U', &[b"K", &self.key_tuple(old_id), b"N", &new])
        } else {
            message(b'U', &[b"N", &new])
        }
    }
}

/// The questions the pipeline asks the server about transactions, over one
/// connection: it is gone once another server has taken over.
pub(crate) struct Server {
    world: Arc<World>,
    timeline: u64,
    /// The connection answers nothing any more, and does not close.
    silent: std::sync::atomic::AtomicBool,
}

impl Server {
    pub(crate) fn connect(world: Arc<World>) -> Self {
        let timeline = world.pg.lock().unwrap().timeline;
        Self {
            world,
            timeline,
            silent: false.into(),
        }
    }

    /// Never return, if the connection is silent or goes silent now.
    async fn answering(&self) {
        if self.silent.load(Ordering::Relaxed) || self.world.fault(self.world.scenario.silences) {
            if !self.silent.swap(true, Ordering::Relaxed) {
                self.world.count("query connection goes silent");
            }
            std::future::pending::<()>().await;
        }
    }

    fn pg(&self) -> pg2osync_source::error::Result<std::sync::MutexGuard<'_, Pg>> {
        let pg = self.world.pg.lock().unwrap();
        if pg.timeline != self.timeline {
            return Err(pg2osync_source::SourceError::connect(
                "cannot read from the source",
                std::io::Error::other("connection closed"),
            ));
        }
        Ok(pg)
    }
}

#[async_trait::async_trait]
impl Transactions for Server {
    async fn snapshot(&self) -> pg2osync_source::error::Result<Snapshot> {
        self.answering().await;
        self.world.pause(20).await;
        let text = self.pg()?.snapshot();
        Ok(Snapshot::parse(&text).expect("a snapshot"))
    }

    async fn next_xid(&self) -> pg2osync_source::error::Result<u64> {
        self.answering().await;
        Ok(self.pg()?.next_xid())
    }

    async fn end_of_wal(&self) -> pg2osync_source::error::Result<u64> {
        self.answering().await;
        Ok(self.pg()?.lsn)
    }

    async fn holders(&self, _: &[u64]) -> Vec<String> {
        Vec::new()
    }

    async fn slot_in_use(&self, _: &str) -> pg2osync_source::error::Result<bool> {
        self.answering().await;
        Ok(self.pg()?.holder.is_some())
    }
}

/// One replication session.
pub(crate) struct Connection {
    world: Arc<World>,
    process: usize,
    timeline: u64,
    /// Transactions up to here were already sent in this session.
    sent: u64,
    queue: VecDeque<ReplicationEvent>,
    /// The description of the table sent last in this session.
    described: Vec<u8>,
    /// The server is gone from this connection, which stays open.
    silent: bool,
}

impl Connection {
    /// `START_REPLICATION` from `start`, never before what the slot confirmed.
    pub(crate) fn open(world: Arc<World>, process: usize, start: u64) -> Result<Self, PgWireError> {
        let (sent, timeline) = {
            let mut pg = world.pg.lock().unwrap();
            // the server drops the session of a client that stopped answering
            if pg.holder.is_some_and(|holder| !world.is_paused(holder)) {
                drop(pg);
                world.count("replication slot still active");
                return Err(PgWireError::Server("replication slot is active".into()));
            }
            if !pg.slot_exists || pg.slot_lost {
                return Err(PgWireError::Server(
                    "can no longer get changes from replication slot".into(),
                ));
            }
            pg.holder = Some(process);
            (start.max(pg.confirmed), pg.timeline)
        };
        world.trace(|| format!("process {process} replicates from {sent}"));
        Ok(Self {
            world,
            process,
            timeline,
            sent,
            queue: VecDeque::new(),
            described: Vec::new(),
            silent: false,
        })
    }

    fn fill(&mut self) {
        let pg = self.world.pg.lock().unwrap();
        let Some(txn) = pg.log.iter().find(|t| t.lsn + 8 > self.sent) else {
            return;
        };
        let data = |data: Vec<u8>| ReplicationEvent::XLogData {
            wal_start: Lsn(txn.lsn),
            wal_end: Lsn(0),
            server_time_micros: 0,
            data: Bytes::from(data),
        };
        self.queue.push_back(ReplicationEvent::Begin {
            final_lsn: Lsn(txn.lsn),
            xid: txn.xid,
            commit_time_micros: 0,
        });
        if self.described != txn.relation {
            self.described.clone_from(&txn.relation);
            self.queue.push_back(data(txn.relation.clone()));
        }
        for change in &txn.changes {
            self.queue.push_back(data(change.clone()));
        }
        self.queue.push_back(ReplicationEvent::Commit {
            lsn: Lsn(txn.lsn),
            end_lsn: Lsn(txn.lsn + 8),
            commit_time_micros: 0,
        });
        self.sent = txn.lsn + 8;
    }
}

#[async_trait::async_trait]
impl ReplicationConnection for Connection {
    async fn recv(&mut self) -> pgwire_replication::Result<Option<ReplicationEvent>> {
        loop {
            if !self.silent && self.world.fault(self.world.scenario.silences) {
                self.silent = true;
                self.world.count("replication connection goes silent");
                // the server ends its walsender by its own timeout
                self.world.pg.lock().unwrap().holder = None;
            }
            if self.silent {
                return std::future::pending().await;
            }
            self.world.pause(20).await;
            self.world.running(self.process).await;
            if self.world.break_stream.swap(false, Ordering::Relaxed)
                || self.world.fault(self.world.scenario.stream_breaks)
            {
                self.world.count("replication connection breaks");
                return Err(PgWireError::Server("connection reset".into()));
            }
            if self.world.pg.lock().unwrap().timeline != self.timeline {
                return Err(PgWireError::Server("the server was promoted".into()));
            }
            if self.world.pg.lock().unwrap().slot_lost {
                return Err(PgWireError::Server(
                    "can no longer get changes from replication slot".into(),
                ));
            }
            if self.queue.is_empty() {
                self.fill();
            }
            if let Some(event) = self.queue.pop_front() {
                return Ok(Some(event));
            }
            self.world.pause(500).await;
            if self.queue.is_empty() {
                self.fill();
            }
            if self.queue.is_empty() {
                let (end, behind) = {
                    let pg = self.world.pg.lock().unwrap();
                    (pg.lsn, pg.confirmed < pg.lsn)
                };
                // without a timeout a walsender still sends while the client
                // has not confirmed all it was sent, and then no more
                if self.world.scenario.mute_walsender && !behind {
                    continue;
                }
                return Ok(Some(ReplicationEvent::KeepAlive {
                    wal_end: Lsn(end),
                    reply_requested: false,
                    server_time_micros: 0,
                }));
            }
        }
    }

    fn confirm(&mut self, lsn: Lsn) {
        if self.world.is_paused(self.process) || self.world.feedback_lost.load(Ordering::Relaxed) {
            return;
        }
        let mut pg = self.world.pg.lock().unwrap();
        if lsn.0 <= pg.confirmed || pg.timeline != self.timeline || pg.slot_lost {
            return;
        }
        let target = self.world.target.lock().unwrap();
        if lsn.0 > target.checkpointed() {
            self.world.violation(format!(
                "the slot was confirmed to {}, past the checkpoint at {}",
                lsn.0,
                target.checkpointed()
            ));
        }
        let from = pg.confirmed;
        for txn in pg
            .log
            .iter()
            .filter(|t| t.lsn + 8 > from && t.lsn + 8 <= lsn.0)
        {
            for id in &txn.touched {
                if target.seen(id) < txn.lsn {
                    self.world.violation(format!(
                        "the slot passed {} before the target had {id} of it",
                        txn.lsn
                    ));
                }
            }
        }
        drop(target);
        self.world.trace(|| format!("slot confirmed {}", lsn.0));
        pg.confirmed = lsn.0;
    }

    async fn close(&mut self) {}
}

impl Drop for Connection {
    fn drop(&mut self) {
        let mut pg = self.world.pg.lock().unwrap();
        if pg.holder == Some(self.process) {
            pg.holder = None;
        }
    }
}
