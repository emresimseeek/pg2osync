//! Deterministic simulator of the pipeline from the replication connection to
//! the target. Real code: the pgoutput decoder and stream loop, the engine, the
//! bulk retry and answer handling of the sink, the lease, the recovery plan and
//! sweeps, and the reconnect loop. Modelled: PostgreSQL, the wire to the target
//! and the target itself. One thread, virtual time, no sockets.
//!
//! `SIM_SEEDS` sets how many seeds [`tests::random_histories`] and the passes of
//! `verify` beside it run, from `SIM_FROM` on, so that a long run can be spread
//! over cores. `SIM_SEED` runs one of the former with its trace.

mod pg;
mod pipeline;
mod target;
mod verify;
mod verify_pipeline;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

pub(crate) const INDEX: &str = "posts";
pub(crate) const TABLE: &str = "public.posts";
/// How long the target keeps the marker of a deleted document.
pub(crate) const GC_DELETES: Duration = Duration::from_secs(60);
/// How long the pipeline has, once nothing fails any more, to catch up.
const DRAIN: Duration = Duration::from_secs(900);

pub(crate) struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub(crate) fn n(&mut self, k: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % k
    }

    pub(crate) fn percent(&mut self, p: u64) -> bool {
        self.n(100) < p
    }
}

/// What one seed runs under.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Scenario {
    /// Documents are filed under `slot` instead of the key, so rows can trade ids.
    pub(crate) derived_id: bool,
    pub(crate) identity_full: bool,
    /// Percent of bulk requests that fail in one of the ways a network does.
    pub(crate) wire_faults: u64,
    /// Percent of turns on which the replication connection breaks.
    pub(crate) stream_breaks: u64,
    pub(crate) transactions: u64,
    pub(crate) truncates: bool,
    /// Whether one row is written that the target refuses for good.
    pub(crate) poison: bool,
    /// One process, or two that share the lease.
    pub(crate) processes: usize,
    /// Percent of turns on which a process is stopped for a while, as by a
    /// suspended machine.
    pub(crate) pauses: u64,
    /// Percent of transactions after which a standby is promoted or the slot
    /// is invalidated.
    pub(crate) failovers: u64,
    /// Percent of transactions whose commit is in the log for a while before
    /// readers see it, as while a synchronous standby has not answered.
    pub(crate) slow_commits: u64,
    /// The pipeline creates its slot itself, while writers are at work.
    pub(crate) fresh_slot: bool,
    /// Percent of turns on which a connection to the source goes silent for
    /// good without closing.
    pub(crate) silences: u64,
    /// The server has `wal_sender_timeout = 0` and asks for no reply.
    pub(crate) mute_walsender: bool,
    /// Columns are added, dropped, renamed and retyped, and the replica
    /// identity changed, while the pipeline runs.
    pub(crate) ddl: bool,
    /// The table is read again beside the running pipeline.
    pub(crate) resnapshot: bool,
    /// The pipelines are stopped, the index is built again, and they go on.
    pub(crate) reindex: bool,
    /// The target loses its newest writes (restored snapshot or lost tail)
    /// while the replication slot keeps its confirmed position.
    pub(crate) target_rollback: bool,
}

impl Scenario {
    fn draw(rng: &mut Rng) -> Self {
        let derived_id = rng.percent(40);
        let failovers = [0, 0, 4, 10][rng.n(4) as usize];
        let truncates = rng.percent(20);
        let target_rollback = rng.percent(25) && failovers == 0;
        Self {
            derived_id,
            // a derived id needs the old row to delete what it was filed under
            identity_full: derived_id || rng.percent(50),
            wire_faults: [0, 5, 15, 40][rng.n(4) as usize],
            stream_breaks: [0, 1, 4][rng.n(3) as usize],
            transactions: 3 + rng.n(20),
            truncates,
            poison: rng.percent(10),
            processes: 1 + usize::from(rng.percent(50)),
            pauses: [0, 3, 10][rng.n(3) as usize],
            failovers,
            slow_commits: [0, 20, 60][rng.n(3) as usize],
            fresh_slot: rng.percent(40),
            silences: [0, 0, 1][rng.n(3) as usize],
            mute_walsender: rng.percent(20),
            // Not beside a failover or a target rollback: a `resnapshot` that
            // lives across one has pages in flight that the new generation's
            // sweep cannot reach.
            // not beside a promotion, whose standby has its own history of the
            // table
            ddl: failovers == 0 && rng.percent(40),
            resnapshot: rng.percent(40) && failovers == 0 && !target_rollback,
            // a failover would take the slot away while nothing recreates it
            reindex: rng.percent(15) && failovers == 0 && !target_rollback,
            target_rollback,
        }
    }
}

/// State shared by the model servers and the checks.
pub(crate) struct World {
    pub(crate) scenario: Scenario,
    started: tokio::time::Instant,
    rng: Mutex<Rng>,
    pub(crate) pg: Mutex<pg::Pg>,
    pub(crate) target: Mutex<target::Target>,
    /// Faults stop once the writer is done, so that the pipeline can catch up.
    healed: std::sync::atomic::AtomicBool,
    /// Faults a directed history switches on itself.
    pub(crate) feedback_lost: std::sync::atomic::AtomicBool,
    pub(crate) break_stream: std::sync::atomic::AtomicBool,
    pub(crate) refuse_deletes: std::sync::atomic::AtomicBool,
    /// The next request about the lease takes its task down with it.
    pub(crate) lease_task_dies: std::sync::atomic::AtomicBool,
    /// How long every metadata request takes, in milliseconds.
    pub(crate) slowness: std::sync::atomic::AtomicU64,
    /// The timeline on which the running attempt has nothing left to load or
    /// sweep, or 0.
    pub(crate) loaded: std::sync::atomic::AtomicU64,
    paused: [tokio::sync::watch::Sender<bool>; 2],
    counters: Mutex<BTreeMap<&'static str, u64>>,
    violations: Mutex<Vec<String>>,
    trace: Mutex<Vec<String>>,
}

impl World {
    fn new(seed: u64) -> Arc<Self> {
        Self::with(seed, None)
    }

    fn with(seed: u64, fixed: Option<Scenario>) -> Arc<Self> {
        let mut rng = Rng::new(seed);
        let drawn = Scenario::draw(&mut rng);
        let scenario = fixed.unwrap_or(drawn);
        let pg = pg::Pg::new(&scenario, &mut rng);
        Arc::new(Self {
            scenario,
            started: tokio::time::Instant::now(),
            rng: Mutex::new(rng),
            pg: Mutex::new(pg),
            target: Mutex::new(target::Target::default()),
            healed: false.into(),
            feedback_lost: false.into(),
            break_stream: false.into(),
            refuse_deletes: false.into(),
            slowness: 0.into(),
            lease_task_dies: false.into(),
            loaded: 0.into(),
            paused: Default::default(),
            counters: Mutex::default(),
            violations: Mutex::default(),
            trace: Mutex::default(),
        })
    }

    /// Seconds since this history began.
    pub(crate) fn seconds(&self) -> u64 {
        self.started.elapsed().as_secs() + 1
    }

    pub(crate) fn rng(&self) -> MutexGuard<'_, Rng> {
        self.rng.lock().unwrap()
    }

    pub(crate) fn healed(&self) -> bool {
        self.healed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Return once `process` runs again.
    pub(crate) async fn running(&self, process: usize) {
        let mut paused = self.paused[process].subscribe();
        let _ = paused.wait_for(|paused| !paused).await;
    }

    pub(crate) fn is_paused(&self, process: usize) -> bool {
        *self.paused[process].borrow()
    }

    /// Stop one process for a while, now and then.
    fn pause_one(self: &Arc<Self>) {
        if !self.fault(self.scenario.pauses) {
            return;
        }
        let (process, long) = {
            let mut rng = self.rng();
            let process = rng.n(self.scenario.processes as u64) as usize;
            (process, rng.n(150_000))
        };
        if self.paused[process].send_replace(true) {
            return;
        }
        self.count("process paused");
        self.trace(|| format!("process {process} paused for {long} ms"));
        let world = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(long)).await;
            world.trace(|| format!("process {process} resumed"));
            world.paused[process].send_replace(false);
        });
    }

    /// Keep the commit just made from readers for a while, now and then.
    fn hide_the_last_commit(self: &Arc<Self>) {
        if !self.fault(self.scenario.slow_commits) {
            return;
        }
        let Some(lsn) = self.pg.lock().unwrap().hide_last() else {
            return;
        };
        let long = {
            let mut rng = self.rng();
            // now and then longer than the target keeps a delete in mind
            let most = if rng.percent(10) { 150_000 } else { 5_000 };
            rng.n(most)
        };
        self.count("commit seen late");
        let world = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(long)).await;
            world.trace(|| format!("commit {lsn} visible"));
            world.pg.lock().unwrap().reveal(lsn);
        });
    }

    /// Whether a fault with this chance happens now.
    pub(crate) fn fault(&self, percent: u64) -> bool {
        !self.healed() && self.rng().percent(percent)
    }

    pub(crate) fn pause(&self, up_to_ms: u64) -> tokio::time::Sleep {
        let ms = self.rng().n(up_to_ms.max(1));
        tokio::time::sleep(Duration::from_millis(ms))
    }

    pub(crate) fn count(&self, what: &'static str) {
        *self.counters.lock().unwrap().entry(what).or_default() += 1;
    }

    pub(crate) fn violation(&self, what: String) {
        self.trace(|| format!("VIOLATION {what}"));
        self.violations.lock().unwrap().push(what);
    }

    pub(crate) fn trace(&self, line: impl FnOnce() -> String) {
        let at = tokio::time::Instant::now();
        let mut trace = self.trace.lock().unwrap();
        trace.push(format!("{:?} {}", at, line()));
    }

    /// Every row has its document and nothing else is in the index.
    fn check_index(&self) {
        let mut expected = self.pg.lock().unwrap().documents(&self.scenario);
        let (mut found, revived, overtaken) = {
            let target = self.target.lock().unwrap();
            (
                target.live(),
                target.revived.clone(),
                target.overtaken.clone(),
            )
        };
        found.retain(|id, _| expected.contains_key(id) || !revived.contains(id));
        expected.retain(|id, _| !overtaken.contains(id));
        found.retain(|id, _| !overtaken.contains(id));
        if expected.len() == found.len()
            && expected
                .iter()
                .all(|(id, doc)| found.get(id).is_some_and(|have| same_row(doc, have)))
        {
            return;
        }
        for (id, doc) in &expected {
            match found.get(id) {
                None => self.violation(format!("row lost: {id} is not in the index")),
                Some(have) if !same_row(doc, have) => {
                    self.violation(format!("stale document {id}: {have}, the row is {doc}"));
                }
                Some(_) => {}
            }
        }
        for id in found.keys().filter(|id| !expected.contains_key(*id)) {
            self.violation(format!("deleted row is back: {id}"));
        }
    }
}

/// Whether a document is the row. One written before an `ALTER TABLE` keeps
/// the shape of then: it may lack the added column, or hold it under an old
/// name or type, or after it was dropped. The column's value is always the one
/// written with the body, so any other is a value of an older row.
fn same_row(row: &serde_json::Value, document: &serde_json::Value) -> bool {
    let core = ["id", "slot", "body"];
    let text = |v: &serde_json::Value| v.to_string().trim_matches('"').to_string();
    let written = row["body"].as_str().and_then(|b| b.strip_prefix('b'));
    core.iter().all(|key| row.get(key) == document.get(key))
        && document.as_object().is_some_and(|fields| {
            fields
                .iter()
                .filter(|(key, _)| !core.contains(&key.as_str()))
                .all(|(_, v)| v.is_null() || written.is_none_or(|n| text(v) == n))
        })
}

/// The seeds a run goes over.
pub(crate) fn seeds(default: u64) -> std::ops::Range<u64> {
    let set = |name| std::env::var(name).ok().and_then(|s| s.parse().ok());
    let from = set("SIM_FROM").unwrap_or(1);
    from..from + set("SIM_SEEDS").unwrap_or(default)
}

pub(crate) struct Outcome {
    pub(crate) violations: Vec<String>,
    pub(crate) counters: BTreeMap<&'static str, u64>,
    pub(crate) trace: Vec<String>,
}

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(future)
}

pub(crate) fn run_seed(seed: u64) -> Outcome {
    block_on(async {
        let world = World::new(seed);
        history(&world).await;
        let counters = world.counters.lock().unwrap().clone();
        let violations = world.violations.lock().unwrap().clone();
        let trace = world.trace.lock().unwrap().clone();
        Outcome {
            violations,
            counters,
            trace,
        }
    })
}

/// Start the pipelines. What stops them is returned.
fn start(
    world: &Arc<World>,
    processes: &mut tokio::task::JoinSet<()>,
) -> tokio::sync::watch::Sender<bool> {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    for id in 0..world.scenario.processes {
        processes.spawn(pipeline::process(world.clone(), id, stopped.clone()));
    }
    stop
}

/// `reindex`: a new index, filled again until it succeeds.
async fn rebuild(world: Arc<World>) {
    for _ in 0..100 {
        world.target.lock().unwrap().empty_index();
        match pipeline::copy_table(world.clone(), None).await {
            Ok(()) => return world.count("reindexed"),
            Err(e) => {
                world.trace(|| format!("reindex: {e:#}"));
                world.target.lock().unwrap().repaired = true;
                world.pause(2_000).await;
            }
        }
    }
    world.violation("reindex never finished".into());
}

async fn history(world: &Arc<World>) {
    world.trace(|| format!("{:?}", world.scenario));
    drive(world).await;
    world.check_index();
}

/// Write, fault and heal, then wait for the pipelines to catch up and stop.
async fn drive(world: &Arc<World>) {
    let mut processes: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    if world.scenario.fresh_slot {
        // not in the range: it would hold the generator's lock for the loop
        let before = world.rng().n(4);
        for _ in 0..before {
            world.pg.lock().unwrap().transaction(world);
            world.hide_the_last_commit();
        }
    }
    let mut stop = start(world, &mut processes);
    let turn = |wanted: bool| wanted.then(|| world.rng().n(world.scenario.transactions));
    let resnapshot_at = turn(world.scenario.resnapshot);
    let reindex_at = turn(world.scenario.reindex);
    let rollback_snap_at = turn(world.scenario.target_rollback);
    let mut rollback_snap: Option<(u64, target::TargetSnapshot)> = None;
    let mut resnapshot = None;
    let mut reindex: Option<tokio::task::JoinHandle<()>> = None;
    for n in 0..world.scenario.transactions {
        world.pause(800).await;
        if rollback_snap_at == Some(n) && rollback_snap.is_none() {
            let target = world.target.lock().unwrap();
            let ckpt = target.checkpointed();
            if ckpt > 0 {
                rollback_snap = Some((ckpt, target.snapshot()));
                world.trace(|| format!("target snapshot taken at checkpoint {ckpt}"));
            }
        }
        // it repairs a pipeline that runs, which has its slot
        if resnapshot_at == Some(n) && world.pg.lock().unwrap().slot_usable() {
            let world = world.clone();
            world.trace(|| "resnapshot starts".into());
            resnapshot = Some(tokio::spawn(async move {
                let limit = Some(GC_DELETES / 2);
                match pipeline::copy_table(world.clone(), limit).await {
                    Ok(()) => {
                        world.count("resnapshot finished");
                        false
                    }
                    Err(e) => {
                        world.count("resnapshot gave up");
                        world.trace(|| format!("resnapshot: {e:#}"));
                        // the errors that send the operator to `reindex`
                        let text = format!("{e:#}");
                        text.contains(pipeline::REBUILD)
                            || text.contains(crate::resnapshot::PAGE_EXPIRED_MARKER)
                    }
                }
            }));
        }
        // The command refuses to start without a slot to version its copy by.
        // It runs with the pipelines stopped while the writers go on.
        if reindex_at == Some(n)
            && resnapshot.as_ref().is_none_or(|r| r.is_finished())
            && world.pg.lock().unwrap().slot_usable()
        {
            world.trace(|| "reindex starts".into());
            let _ = stop.send(true);
            while processes.join_next().await.is_some() {}
            reindex = Some(tokio::spawn(rebuild(world.clone())));
        }
        if reindex.as_ref().is_some_and(|r| r.is_finished()) {
            reindex = None;
            stop = start(world, &mut processes);
        }
        world.pg.lock().unwrap().transaction(world);
        world.hide_the_last_commit();
        world.pause_one();
        if world.fault(world.scenario.failovers) {
            world.pg.lock().unwrap().break_continuity(world);
        }
    }
    world.pause(5_000).await;
    world
        .healed
        .store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(reindex) = reindex {
        match tokio::time::timeout(DRAIN, reindex).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => world.violation(format!("the reindex panicked: {e}")),
            Err(_) => world.violation("the reindex never ended".into()),
        }
        stop = start(world, &mut processes);
    }
    let mut rebuild_needed = false;
    if let Some(resnapshot) = resnapshot {
        match tokio::time::timeout(DRAIN, resnapshot).await {
            Ok(Ok(needed)) => rebuild_needed = needed,
            Ok(Err(e)) => world.violation(format!("the resnapshot panicked: {e}")),
            Err(_) => world.violation("the resnapshot never ended".into()),
        }
    }
    // the operator does as the message says
    if rebuild_needed && world.pg.lock().unwrap().slot_usable() {
        let _ = stop.send(true);
        while processes.join_next().await.is_some() {}
        if tokio::time::timeout(DRAIN, rebuild(world.clone()))
            .await
            .is_err()
        {
            world.violation("the reindex never ended".into());
        }
        stop = start(world, &mut processes);
    }
    catch_up(world).await;
    if let Some((snap_ckpt, snap)) = rollback_snap {
        let confirmed = world.pg.lock().unwrap().confirmed;
        if confirmed > snap_ckpt && world.pg.lock().unwrap().slot_usable() {
            let keep_state = world.rng().percent(50);
            stop_all(world, &stop, &mut processes).await;
            world.target.lock().unwrap().restore(snap, keep_state);
            // The restarted attempt must finish reloading and sweeping before
            // catch_up returns; the old attempt's loaded mark and confirmed
            // slot are already past the last commit.
            world.loaded.store(0, std::sync::atomic::Ordering::Relaxed);
            world.count(if keep_state {
                "target lost newest writes (state kept)"
            } else {
                "target restored to earlier snapshot"
            });
            world.trace(|| {
                format!(
                    "target rolled back to checkpoint {snap_ckpt} (slot confirmed {confirmed}, keep_state={keep_state})"
                )
            });
            stop = start(world, &mut processes);
            catch_up(world).await;
        }
    }
    // A stop between a write and its checkpoint, which the last one of a
    // stopping pipeline is. A clean stop with a target that answers leaves
    // nothing to read again.
    let before = world.pg.lock().unwrap().log.len();
    for _ in 0..20 {
        let mut pg = world.pg.lock().unwrap();
        pg.transaction(world);
        if pg.log.len() > before {
            break;
        }
    }
    let last = world.pg.lock().unwrap().log.last().map(|t| t.lsn);
    let checkpointed = world.target.lock().unwrap().checkpointed();
    if let Some(last) = last {
        let written = async {
            while !world.target.lock().unwrap().wrote(last) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        // a transaction can have nothing to write
        let _ = tokio::time::timeout(Duration::from_secs(5), written).await;
    }
    stop_all(world, &stop, &mut processes).await;
    {
        let pg = world.pg.lock().unwrap();
        let checkpoint = world.target.lock().unwrap().checkpointed();
        // An older checkpoint can be from a server or a slot that is gone,
        // which this slot need not be at.
        if pg.slot_usable() && checkpoint != checkpointed && pg.confirmed != checkpoint {
            world.violation(format!(
                "stopped with the slot at {} and the checkpoint at {checkpoint}",
                pg.confirmed
            ));
        }
    }
    let stop = start(world, &mut processes);
    catch_up(world).await;
    stop_all(world, &stop, &mut processes).await;
}

async fn catch_up(world: &Arc<World>) {
    let deadline = tokio::time::Instant::now() + DRAIN;
    loop {
        let loaded = world.loaded.load(std::sync::atomic::Ordering::Relaxed);
        if world.pg.lock().unwrap().drained(loaded) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            world.violation(format!(
                "never caught up: {}",
                world.pg.lock().unwrap().position()
            ));
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn stop_all(
    world: &Arc<World>,
    stop: &tokio::sync::watch::Sender<bool>,
    processes: &mut tokio::task::JoinSet<()>,
) {
    let _ = stop.send(true);
    let stopped = tokio::time::timeout(DRAIN, async {
        while let Some(ended) = processes.join_next().await {
            if let Err(e) = ended {
                world.violation(format!("a process panicked: {e}"));
            }
        }
    });
    if stopped.await.is_err() {
        world.violation("a process did not stop".into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lease is fenced and taken again while no synced table changes: the
    /// slot still has to reach the last commit.
    #[test]
    fn a_lease_taken_again_on_a_quiet_table_still_moves_the_slot() {
        let quiet = Scenario {
            derived_id: false,
            identity_full: false,
            wire_faults: 0,
            stream_breaks: 0,
            transactions: 1,
            truncates: false,
            poison: false,
            processes: 1,
            pauses: 0,
            failovers: 0,
            slow_commits: 0,
            fresh_slot: false,
            silences: 0,
            mute_walsender: false,
            ddl: false,
            resnapshot: false,
            reindex: false,
            target_rollback: false,
        };
        block_on(async {
            let world = World::with(1, Some(quiet));
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let process = tokio::spawn(pipeline::process(world.clone(), 0, stopped));
            tokio::time::sleep(Duration::from_secs(5)).await;
            // a drawn transaction can turn out to change nothing
            while world.pg.lock().unwrap().log.is_empty() {
                world.pg.lock().unwrap().transaction(&world);
            }
            // written, but not yet checkpointed
            let lsn = world.pg.lock().unwrap().log[0].lsn;
            while !world.target.lock().unwrap().wrote(lsn) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            world.paused[0].send_replace(true);
            tokio::time::sleep(Duration::from_secs(20)).await;
            world.paused[0].send_replace(false);
            tokio::time::sleep(Duration::from_secs(60)).await;
            let position = world.pg.lock().unwrap().position();
            let loaded = world.loaded.load(std::sync::atomic::Ordering::Relaxed);
            let drained = world.pg.lock().unwrap().drained(loaded);
            let _ = stop.send(true);
            process.await.unwrap();
            assert!(drained, "{position}");
        });
    }

    /// A reconnect replays from the slot, which lags the checkpoint. The
    /// replay of a transaction that inserts and deletes one row fails half way:
    /// the slot must not pass it, or the row stays for good.
    #[test]
    fn the_slot_stays_behind_a_replay_that_is_not_written_yet() {
        use std::sync::atomic::Ordering::Relaxed;
        let quiet = Scenario {
            derived_id: false,
            identity_full: false,
            wire_faults: 0,
            stream_breaks: 0,
            transactions: 0,
            truncates: false,
            poison: false,
            processes: 1,
            pauses: 0,
            failovers: 0,
            slow_commits: 0,
            fresh_slot: false,
            silences: 0,
            mute_walsender: false,
            ddl: false,
            resnapshot: false,
            reindex: false,
            target_rollback: false,
        };
        block_on(async {
            let world = World::with(1, Some(quiet));
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let process = tokio::spawn(pipeline::process(world.clone(), 0, stopped));
            tokio::time::sleep(Duration::from_secs(5)).await;
            world.feedback_lost.store(true, Relaxed);
            let lsn = world.pg.lock().unwrap().insert_and_delete();
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(world.target.lock().unwrap().checkpointed() > lsn);
            world.refuse_deletes.store(true, Relaxed);
            world.break_stream.store(true, Relaxed);
            while world.break_stream.load(Relaxed) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            world.feedback_lost.store(false, Relaxed);
            tokio::time::sleep(Duration::from_secs(20)).await;
            world.refuse_deletes.store(false, Relaxed);
            tokio::time::sleep(Duration::from_secs(120)).await;
            let _ = stop.send(true);
            process.await.unwrap();
            world.check_index();
            let violations = world.violations.lock().unwrap().clone();
            assert!(violations.is_empty(), "{violations:#?}");
        });
    }

    /// Every answer takes longer than the lease gives a request at first, as
    /// with a slow name server. The pipeline has to get the lease back and go
    /// on.
    #[test]
    fn a_target_that_answers_slowly_is_still_reached() {
        use std::sync::atomic::Ordering::Relaxed;
        let quiet = Scenario {
            derived_id: false,
            identity_full: false,
            wire_faults: 0,
            stream_breaks: 0,
            transactions: 0,
            truncates: false,
            poison: false,
            processes: 1,
            pauses: 0,
            failovers: 0,
            slow_commits: 0,
            fresh_slot: false,
            silences: 0,
            mute_walsender: false,
            ddl: false,
            resnapshot: false,
            reindex: false,
            target_rollback: false,
        };
        block_on(async {
            let world = World::with(1, Some(quiet));
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let process = tokio::spawn(pipeline::process(world.clone(), 0, stopped));
            tokio::time::sleep(Duration::from_secs(5)).await;
            // the default lease interval is 2 s here, so an attempt gets 800 ms
            world.slowness.store(2_000, Relaxed);
            tokio::time::sleep(Duration::from_secs(60)).await;
            world.pg.lock().unwrap().insert_and_delete();
            tokio::time::sleep(Duration::from_secs(300)).await;
            let loaded = world.loaded.load(Relaxed);
            let drained = world.pg.lock().unwrap().drained(loaded);
            let position = world.pg.lock().unwrap().position();
            world.slowness.store(0, Relaxed);
            tokio::time::sleep(Duration::from_secs(60)).await;
            let _ = stop.send(true);
            process.await.unwrap();
            assert!(drained, "{position}");
        });
    }

    /// A lease task that is gone renews and reclaims nothing. The process has
    /// to stop, so that it is started again, and not wait for it for ever.
    #[test]
    fn a_process_whose_lease_task_is_gone_is_started_again() {
        use std::sync::atomic::Ordering::Relaxed;
        let quiet = Scenario {
            derived_id: false,
            identity_full: false,
            wire_faults: 0,
            stream_breaks: 0,
            transactions: 0,
            truncates: false,
            poison: false,
            processes: 1,
            pauses: 0,
            failovers: 0,
            slow_commits: 0,
            fresh_slot: false,
            silences: 0,
            mute_walsender: false,
            ddl: false,
            resnapshot: false,
            reindex: false,
            target_rollback: false,
        };
        block_on(async {
            let world = World::with(1, Some(quiet));
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let process = tokio::spawn(pipeline::process(world.clone(), 0, stopped));
            tokio::time::sleep(Duration::from_secs(5)).await;
            world.lease_task_dies.store(true, Relaxed);
            tokio::time::sleep(Duration::from_secs(60)).await;
            world.pg.lock().unwrap().insert_and_delete();
            tokio::time::sleep(Duration::from_secs(300)).await;
            let loaded = world.loaded.load(Relaxed);
            let drained = world.pg.lock().unwrap().drained(loaded);
            let position = world.pg.lock().unwrap().position();
            let _ = stop.send(true);
            tokio::time::timeout(Duration::from_secs(60), process)
                .await
                .expect("the process stops")
                .unwrap();
            assert!(drained, "{position}");
        });
    }

    /// Restoring an earlier target snapshot (with or without keeping
    /// `stream-state`) leaves the slot ahead of the checkpoint; the restart
    /// must notice, reload and sweep so no row written in between is lost.
    #[test]
    fn a_target_that_loses_its_newest_writes_is_reloaded_and_swept() {
        for keep_state in [false, true] {
            let quiet = Scenario {
                derived_id: false,
                identity_full: false,
                wire_faults: 0,
                stream_breaks: 0,
                transactions: 0,
                truncates: false,
                poison: false,
                processes: 1,
                pauses: 0,
                failovers: 0,
                slow_commits: 0,
                fresh_slot: false,
                silences: 0,
                mute_walsender: false,
                ddl: false,
                resnapshot: false,
                reindex: false,
                target_rollback: false,
            };
            block_on(async {
                let world = World::with(1, Some(quiet));
                let (stop, stopped) = tokio::sync::watch::channel(false);
                let mut processes = tokio::task::JoinSet::new();
                processes.spawn(pipeline::process(world.clone(), 0, stopped));
                world.pg.lock().unwrap().transaction(&world);
                catch_up(&world).await;
                let snap = world.target.lock().unwrap().snapshot();
                let snap_ckpt = world.target.lock().unwrap().checkpointed();
                assert!(snap_ckpt > 0);
                for _ in 0..3 {
                    world.pg.lock().unwrap().transaction(&world);
                }
                catch_up(&world).await;
                let confirmed = world.pg.lock().unwrap().confirmed;
                assert!(confirmed > snap_ckpt);
                stop_all(&world, &stop, &mut processes).await;
                world.target.lock().unwrap().restore(snap, keep_state);
                world.loaded.store(0, std::sync::atomic::Ordering::Relaxed);
                let (stop, stopped) = tokio::sync::watch::channel(false);
                processes.spawn(pipeline::process(world.clone(), 0, stopped));
                catch_up(&world).await;
                stop_all(&world, &stop, &mut processes).await;
                world.check_index();
                let violations = world.violations.lock().unwrap().clone();
                assert!(
                    violations.is_empty(),
                    "keep_state={keep_state}: {violations:#?}"
                );
            });
        }
    }

    #[test]
    fn random_histories() {
        if let Some(seed) = std::env::var("SIM_SEED").ok().and_then(|s| s.parse().ok()) {
            let outcome = run_seed(seed);
            for line in &outcome.trace {
                println!("{line}");
            }
            assert!(outcome.violations.is_empty(), "{:#?}", outcome.violations);
            return;
        }
        let mut total: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut failed = Vec::new();
        let seeds = super::seeds(100);
        let count = seeds.end - seeds.start;
        for seed in seeds {
            let outcome = run_seed(seed);
            for (name, n) in outcome.counters {
                *total.entry(name).or_default() += n;
            }
            if !outcome.violations.is_empty() {
                failed.push((seed, outcome.violations));
                if failed.len() >= 5 {
                    break;
                }
            }
        }
        println!("seeds {count}");
        for (name, n) in &total {
            println!("{n:>10} {name}");
        }
        assert!(failed.is_empty(), "{failed:#?}");
    }
}
