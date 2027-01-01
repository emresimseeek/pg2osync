//! The lease a running pipeline keeps in the target, and how a command that
//! must not run beside one reads it.
//!
//! A pipeline with nothing to stream leaves no trace anywhere else: MySQL does
//! not list it, a PostgreSQL slot is inactive between reconnects, and the
//! checkpoint only moves when something is written. So `run` refreshes a lease
//! per stream, and `reindex` and `switch-alias` watch whether it changes. Only
//! the change is evidence — the recorded time is never compared with a clock,
//! so two hosts disagreeing about the time cannot make a dead pipeline look
//! alive, and a killed pipeline's lease, which never changes again, never
//! blocks anything.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
#[cfg(test)]
use anyhow::bail;
use pg2osync_core::checkpoint::{Lease, StreamId};
use pg2osync_core::error::CoreError;
use pg2osync_core::sink::{
    ConditionalDelete, ConditionalDeleteOutcome, Health, IndexSpec, LeaseToken, LsnOp, Rejection,
    ScannedKey, Sink, SinkAck, StoredReject,
};
use pg2osync_engine::metrics::{LeaseState as MetricLeaseState, Metrics};
use serde_json::Value;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

/// How often a running pipeline refreshes its lease.
pub(crate) const REFRESH: Duration = Duration::from_secs(5);

/// Shortens [`REFRESH`] for both the pipeline and the reader, so the e2e
/// suites do not spend minutes waiting. Not documented as configuration: a
/// longer interval only makes every check slower, and a reader still waits
/// for the interval the holder recorded.
const INTERVAL_ENV: &str = "PG2OSYNC_LEASE_INTERVAL_MS";

/// The longest a reader waits, whatever a lease records: a document holding a
/// nonsense interval must not hang a command for hours.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// Cap the writer's fence below [`LONGEST_WAIT`] so the inequality
/// `fence_after(interval) < wait_for(interval)` holds even for huge intervals.
const LONGEST_FENCE: Duration = Duration::from_secs(50);

/// A clean shutdown waits at most this long to clear the lease. A target that
/// does not answer must not hold the process up; the lease it leaves behind
/// stops moving, which is all a reader asks of a stopped pipeline.
const CLEAR_TIMEOUT: Duration = Duration::from_secs(5);

/// Failures during initial startup are logged once and then at most this often.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// The refresh interval this process uses.
pub(crate) fn interval() -> Duration {
    std::env::var(INTERVAL_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map_or(REFRESH, Duration::from_millis)
}

/// Timeout of a single lease read or write attempt, derived from `interval`.
/// Strictly shorter than `interval` so several attempts fit before the fence
/// (`2s` at the `5s` default).
pub(crate) fn attempt_timeout(interval: Duration) -> Duration {
    (interval * 2 / 5).max(Duration::from_millis(1))
}

/// The longest a lease request is given, however often shorter ones ran out.
const LONGEST_ATTEMPT: Duration = Duration::from_secs(30);

/// The time the next lease request gets. A request that runs out of it is
/// given twice as long the next time: with a fixed limit, a name that takes
/// longer to resolve than the limit, or a target that answers slower, is never
/// reached again, however long this process goes on trying.
struct Patience {
    base: Duration,
    now: Duration,
}

impl Patience {
    fn new(base: Duration) -> Self {
        Self { base, now: base }
    }

    /// Await `request` for at most this long, or for `limit` if that is less.
    async fn give<F: std::future::Future>(
        &mut self,
        limit: Duration,
        request: F,
    ) -> Result<F::Output, tokio::time::error::Elapsed> {
        let started = Instant::now();
        let answer = tokio::time::timeout(self.now.min(limit), request).await;
        match &answer {
            Err(_) => self.now = (self.now * 2).min(LONGEST_ATTEMPT),
            // shorter again only when there is plenty of room, so that a slow
            // target is not missed every other time
            Ok(_) if started.elapsed() * 4 < self.now => {
                self.now = (self.now / 2).max(self.base);
            }
            Ok(_) => {}
        }
        answer
    }
}

/// Delay between failed renewal attempts inside the fence window (`1s` at `5s`).
pub(crate) fn retry_delay(interval: Duration) -> Duration {
    (interval / 5).max(Duration::from_millis(10))
}

/// How long a writer may keep writing after its last successful renewal:
/// three intervals (`15s` at the `5s` default), strictly longer than
/// `interval + 2 * attempt_timeout + retry_delay` (`10s`) so several attempts
/// fit, and strictly shorter than [`wait_for`] (`18s`).
pub(crate) fn fence_after(interval: Duration) -> Duration {
    (interval * 3).min(LONGEST_FENCE)
}

/// How long a reader waits between its two reads for a holder refreshing
/// every `interval`: strictly longer than [`fence_after`] (`18s` at the `5s`
/// default) so a writer fences itself before a maintenance command concludes
/// it is gone.
pub(crate) fn wait_for(interval: Duration) -> Duration {
    (interval * 18 / 5).min(LONGEST_WAIT)
}

/// The wait after reading `first`: the interval its holder recorded, or this
/// process's own when there is no lease to say.
#[cfg(test)]
pub(crate) fn wait_after(first: Option<&Lease>) -> Duration {
    let interval = first
        .map(|l| Duration::from_millis(l.interval_ms))
        .filter(|i| !i.is_zero())
        .unwrap_or_else(interval);
    wait_for(interval)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseStatus {
    Pending,
    Held,
    Fenced,
    TakenOver,
    Failed,
}

struct LeaseState {
    every: Duration,
    desc: String,
    last_ok: Mutex<Option<Instant>>,
    released: AtomicBool,
    reclaim_gen: AtomicU64,
    taken_over_reason: Mutex<Option<String>>,
    status: watch::Sender<LeaseStatus>,
    wake_refresher: Notify,
    metrics: Option<Arc<Metrics>>,
    fenced_at: Mutex<Option<Instant>>,
}

impl LeaseState {
    fn new(every: Duration, desc: String, metrics: Option<Arc<Metrics>>) -> Self {
        let (status, _) = watch::channel(LeaseStatus::Pending);
        if let Some(m) = &metrics {
            m.set_lease_state(MetricLeaseState::Pending);
        }
        Self {
            every,
            desc,
            last_ok: Mutex::new(None),
            released: AtomicBool::new(false),
            reclaim_gen: AtomicU64::new(0),
            taken_over_reason: Mutex::new(None),
            status,
            wake_refresher: Notify::new(),
            metrics,
            fenced_at: Mutex::new(None),
        }
    }

    fn status(&self) -> LeaseStatus {
        *self.status.borrow()
    }

    fn generation(&self) -> u64 {
        self.reclaim_gen.load(Ordering::Acquire)
    }

    fn remaining(&self) -> Option<Duration> {
        self.last_ok
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .map(|at| fence_after(self.every).saturating_sub(at.elapsed()))
    }

    fn is_expired(&self) -> bool {
        self.remaining().is_some_and(|left| left.is_zero())
    }

    fn is_terminal(&self) -> bool {
        matches!(self.status(), LeaseStatus::TakenOver | LeaseStatus::Failed)
    }

    fn taken_over_reason(&self) -> Option<String> {
        self.taken_over_reason
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn mark_released(&self) {
        self.released.store(true, Ordering::Release);
        self.wake_refresher.notify_one();
    }

    fn set_waiting(&self, who: Option<&str>) {
        if let Some(m) = &self.metrics {
            m.set_lease_waiting(who);
        }
    }

    fn mark_initial_held(&self, at: Instant) {
        if self.released.load(Ordering::Acquire) || self.is_terminal() {
            return;
        }
        *self
            .last_ok
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(at);
        self.set_waiting(None);
        self.status.send_replace(LeaseStatus::Held);
        if let Some(m) = &self.metrics {
            m.set_lease_state(MetricLeaseState::Held);
        }
    }

    fn mark_reclaimed(&self, at: Instant) {
        if self.released.load(Ordering::Acquire) || self.is_terminal() {
            return;
        }
        *self
            .last_ok
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(at);
        self.reclaim_gen.fetch_add(1, Ordering::AcqRel);
        self.set_waiting(None);
        self.status.send_replace(LeaseStatus::Held);
        if let Some(m) = &self.metrics {
            m.set_lease_state(MetricLeaseState::Held);
        }
        let away = self
            .fenced_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .map_or(0, |since| at.saturating_duration_since(since).as_secs());
        tracing::info!(
            target: "pg2osync::lease",
            "lease reclaimed for {} after {away}s without it; resuming from durable checkpoint",
            self.desc
        );
    }

    fn enter_fenced(&self) {
        if self.released.load(Ordering::Acquire) {
            return;
        }
        let mut entered = false;
        self.status.send_if_modified(|current| {
            if *current == LeaseStatus::Held {
                *current = LeaseStatus::Fenced;
                entered = true;
                true
            } else {
                false
            }
        });
        if entered {
            *self
                .fenced_at
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Instant::now());
            if let Some(m) = &self.metrics {
                m.set_lease_state(MetricLeaseState::Fenced);
            }
            tracing::warn!(
                target: "pg2osync::lease",
                "lease fenced for {}; stopping writes until the target answers and the lease is reclaimed",
                self.desc
            );
            self.wake_refresher.notify_one();
        }
    }

    fn mark_taken_over(&self, reason: String) {
        *self
            .taken_over_reason
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(reason.clone());
        let mut changed = false;
        self.status.send_if_modified(|current| {
            if *current != LeaseStatus::TakenOver {
                *current = LeaseStatus::TakenOver;
                changed = true;
                true
            } else {
                false
            }
        });
        if changed {
            self.set_waiting(None);
            if let Some(m) = &self.metrics {
                m.set_lease_state(MetricLeaseState::Lost);
            }
            tracing::error!(target: "pg2osync::lease", "{reason}");
        }
    }

    fn mark_failed(&self, reason: String) {
        *self
            .taken_over_reason
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(reason.clone());
        let mut changed = false;
        self.status.send_if_modified(|current| {
            if *current != LeaseStatus::Failed {
                *current = LeaseStatus::Failed;
                changed = true;
                true
            } else {
                false
            }
        });
        if changed {
            self.set_waiting(None);
            if let Some(m) = &self.metrics {
                m.set_lease_state(MetricLeaseState::Lost);
            }
            tracing::error!(target: "pg2osync::lease", "{reason}");
        }
    }

    fn mark_renewed(&self, at: Instant) -> bool {
        if self.released.load(Ordering::Acquire) || self.status() != LeaseStatus::Held {
            return false;
        }
        let mut last_ok = self
            .last_ok
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last_ok.is_some_and(|prev| at.saturating_duration_since(prev) >= fence_after(self.every))
        {
            drop(last_ok);
            self.enter_fenced();
            return false;
        }
        *last_ok = Some(at);
        true
    }

    fn mark_auth_failed(&self, reason: String) {
        if let Some(m) = &self.metrics {
            m.sink_auth_errors_total.fetch_add(1, Ordering::Relaxed);
            m.set_sink_auth_failed(true);
        }
        self.mark_failed(reason);
    }

    fn clear_auth_failed(&self) {
        if let Some(m) = &self.metrics {
            m.set_sink_auth_failed(false);
        }
    }

    fn check_guard_now(&self, pinned_gen: Option<u64>) -> Result<Duration, CoreError> {
        if self.released.load(Ordering::Acquire) {
            return Err(CoreError::Sink("lease released; refusing to write".into()));
        }
        match self.status() {
            LeaseStatus::TakenOver | LeaseStatus::Failed => Err(self.taken_over_error()),
            LeaseStatus::Fenced => Err(self.fenced_error()),
            LeaseStatus::Pending => Err(CoreError::SinkTransient(format!(
                "initial lease for {} not established yet; refusing to write",
                self.desc
            ))),
            LeaseStatus::Held => {
                let Some(left) = self.remaining() else {
                    self.enter_fenced();
                    return Err(self.fenced_error());
                };
                if left.is_zero() {
                    self.enter_fenced();
                    return Err(self.fenced_error());
                }
                if let Some(expected) = pinned_gen
                    && self.generation() != expected
                {
                    return Err(self.discarded_error());
                }
                Ok(left)
            }
        }
    }

    fn make_write_guard(
        self: &Arc<Self>,
        pinned_gen: Option<u64>,
    ) -> pg2osync_core::sink::WriteGuard {
        let check_state = Arc::clone(self);
        let wait_state = Arc::clone(self);
        pg2osync_core::sink::WriteGuard::new(
            move || check_state.check_guard_now(pinned_gen).map(|_| ()),
            move || {
                let state = Arc::clone(&wait_state);
                Box::pin(async move {
                    let mut rx = state.status.subscribe();
                    loop {
                        match state.check_guard_now(pinned_gen) {
                            Err(e) => return e,
                            Ok(left) => {
                                tokio::select! {
                                    res = rx.changed() => {
                                        if res.is_err() {
                                            return CoreError::SinkTransient(format!(
                                                "lease task stopped for {}",
                                                state.desc
                                            ));
                                        }
                                    }
                                    _ = tokio::time::sleep(left) => {}
                                }
                            }
                        }
                    }
                })
            },
        )
    }

    fn discarded_error(&self) -> CoreError {
        CoreError::SinkTransient(format!(
            "lease reclaimed for {}; discarding in-flight work to resume from checkpoint",
            self.desc
        ))
    }

    fn fenced_error(&self) -> CoreError {
        CoreError::SinkTransient(format!(
            "lease fenced for {}; waiting to reclaim lease before writing",
            self.desc
        ))
    }

    fn taken_over_error(&self) -> CoreError {
        CoreError::halted(pg2osync_core::error::HaltReason::LeaseLost {
            reason: self
                .taken_over_reason()
                .unwrap_or_else(|| format!("lease taken over for {}; stopping", self.desc)),
        })
    }

    async fn ensure_valid(&self, pinned_gen: Option<u64>) -> Result<(), CoreError> {
        if self.released.load(Ordering::Acquire) {
            return Err(CoreError::Sink("lease released; refusing to write".into()));
        }
        match self.status() {
            LeaseStatus::TakenOver | LeaseStatus::Failed => Err(self.taken_over_error()),
            LeaseStatus::Fenced => Err(self.fenced_error()),
            LeaseStatus::Held => {
                if self.is_expired() {
                    self.enter_fenced();
                    return Err(self.fenced_error());
                }
                if let Some(expected) = pinned_gen
                    && self.generation() != expected
                {
                    return Err(self.discarded_error());
                }
                Ok(())
            }
            LeaseStatus::Pending => {
                // Wait briefly at startup so no data write runs before the
                // initial lease is established in the target.
                let mut rx = self.status.subscribe();
                let wait = tokio::time::timeout(fence_after(self.every), async {
                    loop {
                        let current = *rx.borrow_and_update();
                        match current {
                            LeaseStatus::Held => return Ok(()),
                            LeaseStatus::Fenced => return Err(self.fenced_error()),
                            LeaseStatus::TakenOver | LeaseStatus::Failed => {
                                return Err(self.taken_over_error());
                            }
                            LeaseStatus::Pending => {
                                if self.released.load(Ordering::Acquire) {
                                    return Err(CoreError::Sink(
                                        "lease released; refusing to write".into(),
                                    ));
                                }
                                if rx.changed().await.is_err() {
                                    return Err(self.fenced_error());
                                }
                            }
                        }
                    }
                })
                .await;
                match wait {
                    Ok(Ok(())) => {
                        if self.is_expired() {
                            self.enter_fenced();
                            return Err(self.fenced_error());
                        }
                        if let Some(expected) = pinned_gen
                            && self.generation() != expected
                        {
                            return Err(self.discarded_error());
                        }
                        Ok(())
                    }
                    Ok(Err(e)) => Err(e),
                    Err(_) => Err(CoreError::SinkTransient(format!(
                        "initial lease for {} not established within {}ms; waiting",
                        self.desc,
                        fence_after(self.every).as_millis()
                    ))),
                }
            }
        }
    }
}

/// Cloneable handle shared with the reconnect loop so it can wait for a fenced
/// lease to be reclaimed or exit immediately when another owner takes over.
#[derive(Clone)]
pub(crate) struct LeaseHandle {
    state: Arc<LeaseState>,
}

impl LeaseHandle {
    pub(crate) fn status(&self) -> LeaseStatus {
        self.state.status()
    }

    pub(crate) fn taken_over_reason(&self) -> Option<String> {
        self.state.taken_over_reason()
    }

    /// Wrap a sink pinned to the current reclaim generation so an in-flight
    /// batch from before a fence/reclaim is discarded and replayed from the
    /// durable checkpoint.
    pub(crate) fn wrap_attempt(&self, sink: Arc<dyn Sink>) -> Arc<dyn Sink> {
        let pinned = self.state.generation();
        sink.set_write_guard(self.state.make_write_guard(Some(pinned)));
        Arc::new(FencedSink {
            inner: sink,
            state: self.state.clone(),
            pinned_gen: Some(pinned),
        })
    }

    /// How often the lease has been taken again after a fence.
    pub(crate) fn generation(&self) -> u64 {
        self.state.generation()
    }

    /// Wait until the lease has been taken again since generation `pinned`.
    /// A sink pinned to it refuses every write from then on, the checkpoint
    /// included, so the attempt that holds it has to be replaced. Returns the
    /// refusal.
    pub(crate) async fn wait_reclaimed(&self, pinned: u64) -> CoreError {
        let mut rx = self.state.status.subscribe();
        while self.state.generation() == pinned {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        self.state.discarded_error()
    }

    /// Wait until another owner takes over the lease, startup fails, or the holder closes.
    pub(crate) async fn wait_taken_over(&self) -> String {
        let mut rx = self.state.status.subscribe();
        loop {
            match *rx.borrow_and_update() {
                LeaseStatus::TakenOver | LeaseStatus::Failed => {
                    return self
                        .state
                        .taken_over_reason()
                        .unwrap_or_else(|| format!("lease taken over for {}", self.state.desc));
                }
                _ => {}
            }
            if rx.changed().await.is_err() {
                return format!("lease task stopped for {}", self.state.desc);
            }
        }
    }

    /// Wait until the lease is `Held` again, or return `Err(reason)` if
    /// another owner took it over, startup failed permanently, or the handle closed.
    pub(crate) async fn wait_held_or_lost(&self) -> Result<(), String> {
        let mut rx = self.state.status.subscribe();
        loop {
            let current = *rx.borrow_and_update();
            match current {
                LeaseStatus::Held => {
                    if !self.state.is_expired() {
                        return Ok(());
                    }
                    self.state.enter_fenced();
                }
                LeaseStatus::TakenOver | LeaseStatus::Failed => {
                    return Err(self
                        .state
                        .taken_over_reason()
                        .unwrap_or_else(|| format!("lease taken over for {}", self.state.desc)));
                }
                LeaseStatus::Pending | LeaseStatus::Fenced => {
                    if self.state.released.load(Ordering::Acquire) {
                        return Err(format!("lease released for {}", self.state.desc));
                    }
                    if rx.changed().await.is_err() {
                        return Err(format!("lease task stopped for {}", self.state.desc));
                    }
                }
            }
        }
    }
}

/// A sink wrapper that refuses mutating operations whenever the lease is not
/// proven `Held`, including immediately after a process pause.
struct FencedSink {
    inner: Arc<dyn Sink>,
    state: Arc<LeaseState>,
    pinned_gen: Option<u64>,
}

#[async_trait::async_trait]
impl Sink for FencedSink {
    async fn ensure_ready(&self, tables: &[IndexSpec]) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.ensure_ready(tables).await
    }

    async fn get_documents(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<Value>>, CoreError> {
        self.inner.get_documents(index, ids).await
    }

    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.write(batch).await
    }

    async fn truncate_index(
        &self,
        index: &str,
        version: Option<u64>,
        only: Option<(&str, &str)>,
    ) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.truncate_index(index, version, only).await
    }

    fn set_retry_policy(
        &self,
        max_attempts: u32,
        base_backoff_ms: u64,
        max_elapsed_ms: Option<u64>,
    ) {
        self.inner
            .set_retry_policy(max_attempts, base_backoff_ms, max_elapsed_ms);
    }

    fn set_auth_error_observer(&self, observer: pg2osync_core::sink::AuthErrorObserver) {
        self.inner.set_auth_error_observer(observer);
    }
    fn set_halt_on_rejection(&self, halt: bool) {
        self.inner.set_halt_on_rejection(halt);
    }

    fn set_write_guard(&self, guard: pg2osync_core::sink::WriteGuard) {
        self.inner.set_write_guard(guard);
    }

    fn set_index_claimer(&self, claimer: pg2osync_core::sink::IndexClaimer) {
        self.inner.set_index_claimer(claimer);
    }

    async fn refresh(&self, indices: &[String]) -> Result<(), CoreError> {
        self.inner.refresh(indices).await
    }

    async fn routing_shard(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, CoreError> {
        self.inner.routing_shard(index, id, routing).await
    }

    async fn check_index_settings(&self, indices: &[String]) -> Result<Vec<String>, CoreError> {
        self.inner.check_index_settings(indices).await
    }

    async fn scan_keys(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&Value>,
        size: usize,
    ) -> Result<Vec<(String, Value, Option<String>)>, CoreError> {
        self.inner
            .scan_keys(index, key_field, only, after, size)
            .await
    }

    async fn scan_keys_guarded(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&Value>,
        size: usize,
    ) -> Result<Vec<ScannedKey>, CoreError> {
        self.inner
            .scan_keys_guarded(index, key_field, only, after, size)
            .await
    }

    async fn write_repairs(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.write_repairs(batch).await
    }

    async fn get_stored(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<pg2osync_core::sink::StoredDocument>>, CoreError> {
        self.inner.get_stored(index, ids).await
    }

    async fn delete_if_unchanged(
        &self,
        deletes: Vec<ConditionalDelete>,
    ) -> Result<ConditionalDeleteOutcome, CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.delete_if_unchanged(deletes).await
    }

    async fn list_indices(&self, pattern: &str) -> Result<Vec<String>, CoreError> {
        self.inner.list_indices(pattern).await
    }

    async fn list_aliases(&self, pattern: &str) -> Result<Vec<(String, String)>, CoreError> {
        self.inner.list_aliases(pattern).await
    }

    async fn index_gc_deletes(
        &self,
        index: &str,
    ) -> Result<Option<std::time::Duration>, CoreError> {
        self.inner.index_gc_deletes(index).await
    }

    async fn count_documents(&self, index: &str) -> Result<Option<u64>, CoreError> {
        self.inner.count_documents(index).await
    }

    async fn index_exists(&self, name: &str) -> Result<bool, CoreError> {
        self.inner.index_exists(name).await
    }

    async fn delete_index(&self, name: &str) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.delete_index(name).await
    }

    async fn switch_alias(&self, alias: &str, index: &str) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.switch_alias(alias, index).await
    }

    async fn switch_aliases(&self, pairs: &[(String, String)]) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.switch_aliases(pairs).await
    }

    async fn quarantine(&self, rejected: &[Rejection]) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.quarantine(rejected).await
    }

    async fn list_rejects(&self, limit: usize) -> Result<(Vec<StoredReject>, u64), CoreError> {
        self.inner.list_rejects(limit).await
    }

    async fn clear_reject(&self, id: &str) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.clear_reject(id).await
    }

    async fn scan_versions_page(
        &self,
        index: &str,
        cursor: Option<&str>,
        size: usize,
    ) -> Result<pg2osync_core::sink::VersionScanPage, CoreError> {
        self.inner.scan_versions_page(index, cursor, size).await
    }

    async fn close_version_scan(&self, cursor: &str) -> Result<(), CoreError> {
        self.inner.close_version_scan(cursor).await
    }

    async fn resolve_indices_with_base(
        &self,
        index: &str,
    ) -> Result<Vec<(String, Option<u64>)>, CoreError> {
        self.inner.resolve_indices_with_base(index).await
    }

    async fn write_index_version_base(
        &self,
        index: &str,
        version_base: u64,
    ) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner
            .write_index_version_base(index, version_base)
            .await
    }

    async fn list_state(&self) -> Result<Vec<(String, Value)>, CoreError> {
        self.inner.list_state().await
    }

    fn note_source_lsn(&self, lsn: u64) {
        self.inner.note_source_lsn(lsn);
    }

    async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
        self.inner.read_state(key).await
    }

    async fn write_state(&self, key: &str, doc: &Value) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.write_state(key, doc).await
    }

    async fn clear_state(&self, key: &str) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.clear_state(key).await
    }

    async fn write_checkpoint(
        &self,
        checkpoint: &pg2osync_core::checkpoint::Checkpoint,
    ) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.write_checkpoint(checkpoint).await
    }

    async fn read_checkpoint(
        &self,
        stream: &StreamId,
    ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, CoreError> {
        self.inner.read_checkpoint(stream).await
    }

    async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.write_lease(lease).await
    }

    async fn read_lease(&self, stream: &StreamId) -> Result<Option<Lease>, CoreError> {
        self.inner.read_lease(stream).await
    }

    async fn clear_lease(&self, stream: &StreamId) -> Result<(), CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.clear_lease(stream).await
    }

    async fn read_lease_guarded(
        &self,
        stream: &StreamId,
    ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
        self.inner.read_lease_guarded(stream).await
    }

    async fn write_lease_if_unchanged(
        &self,
        lease: &Lease,
        expected: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.write_lease_if_unchanged(lease, expected).await
    }

    async fn clear_lease_if_owner(&self, stream: &StreamId, run: &str) -> Result<bool, CoreError> {
        self.state.ensure_valid(self.pinned_gen).await?;
        self.inner.clear_lease_if_owner(stream, run).await
    }

    async fn read_legacy_position_text(
        &self,
        stream: &StreamId,
    ) -> Result<Option<String>, CoreError> {
        self.inner.read_legacy_position_text(stream).await
    }

    async fn health(&self) -> Result<Health, CoreError> {
        self.inner.health().await
    }

    async fn has_pipeline(&self, name: &str) -> Result<bool, CoreError> {
        self.inner.has_pipeline(name).await
    }

    async fn is_alias(&self, name: &str) -> Result<bool, CoreError> {
        self.inner.is_alias(name).await
    }
}

/// A refreshing lease, held for as long as one stream's pipeline runs.
pub(crate) struct Holder {
    sink: Arc<dyn Sink>,
    stream: StreamId,
    run: String,
    state: Arc<LeaseState>,
    task: tokio::task::JoinHandle<()>,
}

/// Whether waiting for a live lease holder should wait forever (`run`) or
/// refuse once the holder proves alive (all one-shot commands).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitMode {
    WaitForever,
    RefuseIfLive,
}

/// Deferred lease parameters so read-only preflight checks finish before the
/// lease task starts or touches the target's metadata index.
pub(crate) struct DeferredLease {
    sink: Arc<dyn Sink>,
    stream: StreamId,
    every: Duration,
    metrics: Option<Arc<Metrics>>,
    probe: StreamStateProbe,
    mode: WaitMode,
}

impl DeferredLease {
    pub(crate) fn new(
        sink: Arc<dyn Sink>,
        stream: StreamId,
        every: Duration,
        metrics: Option<Arc<Metrics>>,
        probe: StreamStateProbe,
        mode: WaitMode,
    ) -> Self {
        Self {
            sink,
            stream,
            every,
            metrics,
            probe,
            mode,
        }
    }

    pub(crate) fn start(self) -> Holder {
        hold_with_mode(
            self.sink,
            self.stream,
            self.every,
            self.metrics,
            self.probe,
            self.mode,
        )
    }
}

/// Acquire the stream's lease for a one-shot command: refuse immediately with
/// the holder's name if an active pipeline refreshes it; take it over by CAS
/// if the lease is released, absent, or stale; wrap `sink` with the write
/// guard; run `f`; and release cleanly even on error.
pub(crate) async fn with_lease<T, F, Fut>(
    sink: Arc<dyn Sink>,
    lease_sink: Arc<dyn Sink>,
    stream: StreamId,
    every: Duration,
    f: F,
) -> Result<T>
where
    F: FnOnce(Arc<dyn Sink>) -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let desc = describe(&stream);
    let holder = hold_with_mode(
        lease_sink,
        stream,
        every,
        None,
        StreamStateProbe::default(),
        WaitMode::RefuseIfLive,
    );
    let deadline = LONGEST_WAIT + attempt_timeout(every) * 3;
    let outcome = async {
        match tokio::time::timeout(deadline, holder.handle().wait_held_or_lost()).await {
            Ok(Ok(())) => {}
            Ok(Err(reason)) => return Err(anyhow::anyhow!("{reason}")),
            Err(_) => {
                return Err(anyhow::anyhow!(
                    "could not acquire lease for {desc} within {}s; refusing to write",
                    deadline.as_secs()
                ));
            }
        }
        let guarded = holder.wrap(sink);
        f(guarded).await
    }
    .await;
    holder.release().await;
    outcome
}

/// Extra state keys probed when a lease document is absent.
///
/// An interrupted initial load stores progress under `load_progress_key`.
/// Only stream-owned state documents trigger the wait — never user indices,
/// which operators commonly pre-create before the first start.
#[derive(Clone, Default)]
pub(crate) struct StreamStateProbe {
    pub(crate) state_keys: Vec<String>,
}

/// Start refreshing `stream`'s lease every `every`, the first time at once.
///
/// `sink` should be one of its own: a sink shared with the replication path
/// can queue the refresh behind a long batch and make a busy pipeline look
/// stopped.
#[cfg(test)]
pub(crate) fn hold(sink: Arc<dyn Sink>, stream: StreamId, every: Duration) -> Holder {
    hold_with_metrics(sink, stream, every, None)
}

#[cfg(test)]
pub(crate) fn hold_with_metrics(
    sink: Arc<dyn Sink>,
    stream: StreamId,
    every: Duration,
    metrics: Option<Arc<Metrics>>,
) -> Holder {
    hold_with_probe(sink, stream, every, metrics, StreamStateProbe::default())
}

#[cfg(test)]
pub(crate) fn hold_with_probe(
    sink: Arc<dyn Sink>,
    stream: StreamId,
    every: Duration,
    metrics: Option<Arc<Metrics>>,
    probe: StreamStateProbe,
) -> Holder {
    hold_with_mode(sink, stream, every, metrics, probe, WaitMode::WaitForever)
}

pub(crate) fn hold_with_mode(
    sink: Arc<dyn Sink>,
    stream: StreamId,
    every: Duration,
    metrics: Option<Arc<Metrics>>,
    probe: StreamStateProbe,
    mode: WaitMode,
) -> Holder {
    let run = run_token();
    let lease = Lease {
        stream: stream.clone(),
        run: run.clone(),
        counter: 0,
        interval_ms: u64::try_from(every.as_millis()).unwrap_or(u64::MAX),
        holder: holder_name(),
        refreshed_at_epoch: 0,
        released: false,
    };
    let state = Arc::new(LeaseState::new(every, describe(&stream), metrics));
    let watched = Watched(state.clone());
    let refreshing = refresh(sink.clone(), lease, every, state.clone(), probe, mode);
    let task = tokio::spawn(async move {
        let _watched = watched;
        refreshing.await;
    });
    Holder {
        sink,
        stream,
        run,
        state,
        task,
    }
}

/// Held by the lease task for as long as it runs. Without the task nothing
/// renews or reclaims the lease, and a pipeline that waits for it would wait
/// for ever while its process still answers as alive. A task that ends without
/// having been told to therefore stops the pipeline. One that waits out a
/// target that is away has not ended.
struct Watched(Arc<LeaseState>);

impl Drop for Watched {
    fn drop(&mut self) {
        if !self.0.released.load(Ordering::Acquire) && !self.0.is_terminal() {
            self.0.mark_failed(format!(
                "the lease task stopped for {}; stopping this pipeline",
                self.0.desc
            ));
        }
    }
}

impl Holder {
    pub(crate) fn handle(&self) -> LeaseHandle {
        LeaseHandle {
            state: self.state.clone(),
        }
    }

    /// Wrap the pipeline's write sink so writes stop while the lease is fenced
    /// or after another owner takes it over.
    pub(crate) fn wrap(&self, sink: Arc<dyn Sink>) -> Arc<dyn Sink> {
        sink.set_write_guard(self.state.make_write_guard(None));
        Arc::new(FencedSink {
            inner: sink,
            state: self.state.clone(),
            pinned_gen: None,
        })
    }

    /// Stop refreshing, then clear the lease unless another owner took it over.
    ///
    /// The order matters: a refresh landing after the clear would leave a
    /// lease behind. One already in flight when the task stops can still do
    /// that, and it is harmless — the lease it leaves never moves again.
    pub(crate) async fn release(mut self) {
        let terminal = self.state.is_terminal();
        let was_held =
            self.state.status() == LeaseStatus::Held || self.state.status() == LeaseStatus::Fenced;
        self.state.mark_released();
        self.task.abort();
        let _ = (&mut self.task).await;
        if terminal || !was_held {
            return;
        }
        match tokio::time::timeout(CLEAR_TIMEOUT, async {
            let (existing, token) = self.sink.read_lease_guarded(&self.stream).await?;
            let Some(mut mine) = existing else {
                return Ok::<_, CoreError>(false);
            };
            if mine.run != self.run || mine.released {
                return Ok(false);
            }
            mine.counter += 1;
            mine.refreshed_at_epoch = epoch_seconds();
            mine.released = true;
            let written = self
                .sink
                .write_lease_if_unchanged(&mine, token.as_ref())
                .await?;
            Ok(written.is_some())
        })
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => tracing::warn!(target: "pg2osync::lease",
                "the lease was not marked released ({e}); it stops moving, so it blocks nothing"),
            Err(_) => tracing::warn!(target: "pg2osync::lease",
                "the target did not answer the lease release in {}s; it stops moving, so it \
                 blocks nothing", CLEAR_TIMEOUT.as_secs()),
        }
    }
}

/// A dropped `JoinHandle` detaches its task rather than stopping it, so a
/// pipeline that unwinds past [`Holder::release`] — a panic in its source
/// task, which the supervisor survives to keep the other sources running —
/// would leave the refresher raising the counter of a stream nothing runs,
/// and every reindex of it refused until the whole process restarts. The
/// lease itself stays behind, still: clearing it needs the target, and a
/// lease that stops moving is all a reader asks of a halted pipeline.
impl Drop for Holder {
    fn drop(&mut self) {
        self.state.mark_released();
        self.task.abort();
    }
}

async fn sleep_or_wake(duration: Duration, state: &LeaseState) {
    tokio::select! {
        _ = tokio::time::sleep(duration) => {}
        _ = state.wake_refresher.notified() => {}
    }
}

fn is_permanent_lease_error(e: &CoreError) -> bool {
    matches!(
        e,
        CoreError::SinkAuth(_) | CoreError::Sink(_) | CoreError::Halted(_)
    )
}

fn owner_label(lease: &Lease) -> &str {
    if lease.holder.is_empty() {
        "an unnamed process"
    } else {
        lease.holder.as_str()
    }
}

async fn has_stream_state(
    sink: &Arc<dyn Sink>,
    stream: &StreamId,
    probe: &StreamStateProbe,
    attempt: Duration,
) -> Result<bool, Option<CoreError>> {
    match tokio::time::timeout(attempt, sink.read_checkpoint(stream)).await {
        Ok(Ok(Some(_))) => return Ok(true),
        Ok(Ok(None)) => {}
        Ok(Err(e)) => return Err(Some(e)),
        Err(_) => return Err(None),
    }
    for key in &probe.state_keys {
        match tokio::time::timeout(attempt, sink.read_state(key)).await {
            Ok(Ok(Some(_))) => return Ok(true),
            Ok(Ok(None)) => {}
            Ok(Err(e)) => return Err(Some(e)),
            Err(_) => return Err(None),
        }
    }
    let prefixes: Vec<String> = probe
        .state_keys
        .iter()
        .filter(|k| k.starts_with("load-"))
        .map(|k| format!("{k}-g"))
        .collect();
    if !prefixes.is_empty() {
        match tokio::time::timeout(attempt, sink.list_state()).await {
            Ok(Ok(docs)) => {
                if docs
                    .iter()
                    .any(|(id, _)| prefixes.iter().any(|p| id.starts_with(p)))
                {
                    return Ok(true);
                }
            }
            Ok(Err(e)) => return Err(Some(e)),
            Err(_) => return Err(None),
        }
    }
    Ok(false)
}

async fn refresh(
    sink: Arc<dyn Sink>,
    mut lease: Lease,
    every: Duration,
    state: Arc<LeaseState>,
    probe: StreamStateProbe,
    mode: WaitMode,
) {
    let attempt = attempt_timeout(every);
    let mut patience = Patience::new(attempt);
    let retry = retry_delay(every);
    let mut last_warned: Option<Instant> = None;
    let mut token: Option<LeaseToken> = None;
    let mut observed_other: Option<(Lease, Instant)> = None;
    let mut observed_absent: Option<Instant> = None;

    // Acquire with CAS first: never overwrite another active holder's lease.
    while !state.released.load(Ordering::Acquire) {
        let (existing, existing_token) = match patience
            .give(LONGEST_ATTEMPT, sink.read_lease_guarded(&lease.stream))
            .await
        {
            Ok(Ok(pair)) => pair,
            Ok(Err(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                state.mark_auth_failed(format!(
                    "cannot read initial lease for {}: {e}; stopping",
                    state.desc
                ));
                return;
            }
            Ok(Err(e)) if is_permanent_lease_error(&e) => {
                state.mark_failed(format!(
                    "cannot read initial lease for {}: {e}; stopping",
                    state.desc
                ));
                return;
            }
            Ok(Err(e)) => {
                if last_warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                    tracing::warn!(
                        target: "pg2osync::lease",
                        "cannot read initial lease for {}: {e}; retrying",
                        state.desc
                    );
                    last_warned = Some(Instant::now());
                }
                sleep_or_wake(retry, &state).await;
                continue;
            }
            Err(_) => {
                if last_warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                    tracing::warn!(
                        target: "pg2osync::lease",
                        "cannot read initial lease for {}: no answer in {}ms; retrying",
                        state.desc,
                        attempt.as_millis()
                    );
                    last_warned = Some(Instant::now());
                }
                sleep_or_wake(retry, &state).await;
                continue;
            }
        };

        if let Some(other) = &existing
            && other.run != lease.run
            && !other.released
        {
            observed_absent = None;
            let other_interval = Some(Duration::from_millis(other.interval_ms))
                .filter(|d| !d.is_zero())
                .unwrap_or(every)
                .max(every);
            let required_wait = wait_for(other_interval);
            let now = Instant::now();
            match &mut observed_other {
                Some((seen, last_moved))
                    if seen.run == other.run && seen.counter == other.counter =>
                {
                    if now.saturating_duration_since(*last_moved) < required_wait {
                        sleep_or_wake(retry, &state).await;
                        continue;
                    }
                }
                Some((seen, _)) if mode == WaitMode::RefuseIfLive => {
                    let msg = format!(
                        "the lease of {} was refreshed while this was checking (by {}, refresh {}), \
                         so a pipeline is still running this stream. Stop the pipeline and run this \
                         again; a pipeline that was killed stops refreshing and does not hold this up",
                        state.desc,
                        owner_label(other),
                        other.counter
                    );
                    let _ = seen;
                    state.mark_failed(msg);
                    return;
                }
                _ => {
                    let who = owner_label(other);
                    state.set_waiting(Some(who));
                    tracing::warn!(
                        target: "pg2osync::lease",
                        "waiting for lease of {} held by {who} (run {}, refresh {}); \
                         will take over after {}ms without progress",
                        state.desc,
                        other.run,
                        other.counter,
                        required_wait.as_millis()
                    );
                    observed_other = Some((other.clone(), now));
                    sleep_or_wake(retry, &state).await;
                    continue;
                }
            }
        } else if existing.is_none() {
            // Absent lease on an existing stream may mean the lease document
            // was deleted or its metadata index was recreated while another
            // writer is still alive. Wait the fence window before creating it.
            observed_other = None;
            let has_state = match has_stream_state(&sink, &lease.stream, &probe, attempt).await {
                Ok(found) => found,
                Err(Some(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                    state.mark_auth_failed(format!(
                        "cannot check stream state for {}: {e}; stopping",
                        state.desc
                    ));
                    return;
                }
                Err(Some(e)) if is_permanent_lease_error(&e) => {
                    state.mark_failed(format!(
                        "cannot check stream state for {}: {e}; stopping",
                        state.desc
                    ));
                    return;
                }
                Err(_) => {
                    sleep_or_wake(retry, &state).await;
                    continue;
                }
            };
            if has_state {
                let required_wait = wait_for(every);
                let now = Instant::now();
                let since = *observed_absent.get_or_insert(now);
                if now.saturating_duration_since(since) < required_wait {
                    if since == now {
                        state.set_waiting(Some("missing lease on existing stream"));
                        tracing::warn!(
                            target: "pg2osync::lease",
                            "lease document for {} is absent while stream state exists; \
                             waiting {}ms before taking ownership",
                            state.desc,
                            required_wait.as_millis()
                        );
                    }
                    sleep_or_wake(retry, &state).await;
                    continue;
                }
            }
            state.set_waiting(None);
        } else {
            observed_other = None;
            observed_absent = None;
            state.set_waiting(None);
        }

        lease.counter = existing
            .as_ref()
            .map_or(lease.counter, |l| l.counter)
            .max(lease.counter)
            + 1;
        lease.refreshed_at_epoch = epoch_seconds();
        lease.released = false;
        // the lease counts from when it was sent, however long the answer took
        let sent = Instant::now();
        match patience
            .give(
                LONGEST_ATTEMPT,
                sink.write_lease_if_unchanged(&lease, existing_token.as_ref()),
            )
            .await
        {
            Ok(Ok(Some(new_token))) => {
                token = Some(new_token);
                state.clear_auth_failed();
                state.mark_initial_held(sent);
                sleep_or_wake(every, &state).await;
                break;
            }
            Ok(Ok(None)) => {
                // CAS conflict: another writer updated the lease; back off and re-read.
                sleep_or_wake(retry, &state).await;
            }
            Ok(Err(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                state.mark_auth_failed(format!(
                    "cannot establish initial lease for {}: {e}; stopping",
                    state.desc
                ));
                return;
            }
            Ok(Err(e)) if is_permanent_lease_error(&e) => {
                state.mark_failed(format!(
                    "cannot establish initial lease for {}: {e}; stopping",
                    state.desc
                ));
                return;
            }
            Ok(Err(e)) => {
                if last_warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                    tracing::warn!(
                        target: "pg2osync::lease",
                        "cannot establish initial lease for {}: {e}; retrying",
                        state.desc
                    );
                    last_warned = Some(Instant::now());
                }
                sleep_or_wake(retry, &state).await;
            }
            Err(_) => {
                if last_warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                    tracing::warn!(
                        target: "pg2osync::lease",
                        "cannot establish initial lease for {}: no answer in {}ms; retrying",
                        state.desc,
                        attempt.as_millis()
                    );
                    last_warned = Some(Instant::now());
                }
                sleep_or_wake(retry, &state).await;
            }
        }
    }

    loop {
        if state.released.load(Ordering::Acquire) || state.is_terminal() {
            break;
        }
        if state.status() == LeaseStatus::Fenced {
            if let Some(new_token) =
                reclaim(&sink, &mut lease, every, &mut patience, retry, &state).await
            {
                token = Some(new_token);
            }
            if state.status() == LeaseStatus::Held {
                sleep_or_wake(every, &state).await;
            }
            continue;
        }
        let Some(left) = state.remaining() else {
            break;
        };
        if left.is_zero() {
            state.enter_fenced();
            continue;
        }
        lease.counter += 1;
        lease.refreshed_at_epoch = epoch_seconds();
        let sent = Instant::now();
        match patience
            .give(left, sink.write_lease_if_unchanged(&lease, token.as_ref()))
            .await
        {
            Ok(Ok(Some(new_token))) => {
                token = Some(new_token);
                state.clear_auth_failed();
                if state.mark_renewed(sent) {
                    sleep_or_wake(every.saturating_sub(sent.elapsed()), &state).await;
                }
            }
            Ok(Ok(None)) => {
                // CAS conflict during renewal: re-read to distinguish takeover
                // from our own previous timed-out write landing.
                let read = patience
                    .give(left, sink.read_lease_guarded(&lease.stream))
                    .await;
                match read {
                    Ok(Ok((Some(other), _))) if other.run != lease.run => {
                        let who = owner_label(&other);
                        state.mark_taken_over(format!(
                            "lease for {} was taken over by {who} (run {}); stopping this pipeline",
                            state.desc, other.run
                        ));
                        return;
                    }
                    Ok(Ok((existing, fresh_token))) => {
                        token = fresh_token;
                        if let Some(ours) = existing {
                            lease.counter = lease.counter.max(ours.counter);
                        }
                    }
                    Ok(Err(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                        state.mark_auth_failed(format!(
                            "cannot read lease for {} after renewal conflict: {e}; stopping",
                            state.desc
                        ));
                        return;
                    }
                    Ok(Err(e)) if is_permanent_lease_error(&e) => {
                        state.mark_failed(format!(
                            "cannot read lease for {} after renewal conflict: {e}; stopping",
                            state.desc
                        ));
                        return;
                    }
                    Ok(Err(_)) | Err(_) => {}
                }
                if let Some(left_after) = state.remaining() {
                    if left_after.is_zero() {
                        state.enter_fenced();
                    } else {
                        let wait = retry.min(left_after / 2).max(Duration::from_millis(1));
                        sleep_or_wake(wait, &state).await;
                    }
                } else {
                    break;
                }
            }
            Ok(Err(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                state.mark_auth_failed(format!(
                    "cannot renew lease for {}: {e}; stopping",
                    state.desc
                ));
                return;
            }
            Ok(Err(e)) if is_permanent_lease_error(&e) => {
                state.mark_failed(format!(
                    "cannot renew lease for {}: {e}; stopping",
                    state.desc
                ));
                return;
            }
            Ok(Err(_)) | Err(_) => {
                if let Some(left_after) = state.remaining() {
                    if left_after.is_zero() {
                        state.enter_fenced();
                    } else {
                        let wait = retry.min(left_after / 2).max(Duration::from_millis(1));
                        sleep_or_wake(wait, &state).await;
                    }
                } else {
                    break;
                }
            }
        }
    }
}

/// Whether an attempt ended only because the lease was fenced or taken again
/// under it: the target was away, which says nothing about the source.
pub(crate) fn is_lease_interruption(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<CoreError>(),
        Some(CoreError::SinkTransient(why))
            if why.contains("lease fenced for") || why.contains("lease reclaimed for")
    )
}

/// Re-establish ownership conditionally after a fence.
///
/// Loops until the lease is reclaimed (still ours or absent) or another owner
/// is observed, so a target away for minutes or hours recovers automatically.
async fn reclaim(
    sink: &Arc<dyn Sink>,
    lease: &mut Lease,
    every: Duration,
    patience: &mut Patience,
    retry: Duration,
    state: &LeaseState,
) -> Option<LeaseToken> {
    // silence would look like a pipeline that stopped trying
    let mut last_warned: Option<Instant> = None;
    let mut warn = |why: String| {
        if last_warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
            tracing::warn!(target: "pg2osync::lease",
                "cannot reclaim the lease of {}: {why}; retrying", state.desc);
            last_warned = Some(Instant::now());
        }
    };
    let mut absent_since: Option<Instant> = None;
    while !state.released.load(Ordering::Acquire) && state.status() == LeaseStatus::Fenced {
        let read = patience
            .give(LONGEST_ATTEMPT, sink.read_lease_guarded(&lease.stream))
            .await;
        let (existing, token) = match read {
            Ok(Ok(pair)) => pair,
            Ok(Err(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                state.mark_auth_failed(format!(
                    "cannot read lease while reclaiming {}: {e}; stopping",
                    state.desc
                ));
                return None;
            }
            Ok(Err(e)) if is_permanent_lease_error(&e) => {
                state.mark_failed(format!(
                    "cannot read lease while reclaiming {}: {e}; stopping",
                    state.desc
                ));
                return None;
            }
            Ok(Err(e)) => {
                warn(e.to_string());
                sleep_or_wake(every, state).await;
                continue;
            }
            Err(_) => {
                warn("no answer in time".into());
                sleep_or_wake(every, state).await;
                continue;
            }
        };
        if let Some(other) = &existing
            && other.run != lease.run
        {
            let who = owner_label(other);
            state.mark_taken_over(format!(
                "lease for {} was taken over by {who} (run {}); stopping this pipeline",
                state.desc, other.run
            ));
            return None;
        }
        // A lease that is gone is not provably ours any more: another writer
        // may hold this stream without having written it yet, so it gets the
        // wait a fresh start gives it.
        if existing.is_none() {
            let since = *absent_since.get_or_insert_with(Instant::now);
            if since.elapsed() < wait_for(every) {
                sleep_or_wake(retry, state).await;
                continue;
            }
        } else {
            absent_since = None;
        }
        lease.counter = existing
            .as_ref()
            .map_or(lease.counter, |l| l.counter)
            .max(lease.counter)
            + 1;
        lease.refreshed_at_epoch = epoch_seconds();
        let sent = Instant::now();
        match patience
            .give(
                LONGEST_ATTEMPT,
                sink.write_lease_if_unchanged(lease, token.as_ref()),
            )
            .await
        {
            Ok(Ok(Some(new_token))) => {
                state.clear_auth_failed();
                state.mark_reclaimed(sent);
                return Some(new_token);
            }
            // Conflict: back off and re-read to check who changed or created it.
            Ok(Ok(None)) => {
                sleep_or_wake(retry, state).await;
            }
            Ok(Err(e)) if matches!(e, CoreError::SinkAuth(_)) => {
                state.mark_auth_failed(format!(
                    "cannot reclaim lease for {}: {e}; stopping",
                    state.desc
                ));
                return None;
            }
            Ok(Err(e)) if is_permanent_lease_error(&e) => {
                state.mark_failed(format!(
                    "cannot reclaim lease for {}: {e}; stopping",
                    state.desc
                ));
                return None;
            }
            Ok(Err(e)) => {
                warn(e.to_string());
                sleep_or_wake(retry, state).await;
            }
            Err(_) => {
                warn("no answer in time".into());
                sleep_or_wake(retry, state).await;
            }
        }
    }
    None
}

/// Refuse when the lease moved between `earlier` and `later`.
#[cfg(test)]
pub(crate) fn refusal(
    stream: &StreamId,
    earlier: Option<&Lease>,
    later: Option<&Lease>,
    during: &str,
) -> Option<String> {
    if !Lease::moved(earlier, later) {
        return None;
    }
    let lease = later?;
    Some(format!(
        "the lease of {} was refreshed {during} (by {}, refresh {}), so a pipeline is still \
         running this stream. Stop the pipeline and run this again; a pipeline that was killed \
         stops refreshing and does not hold this up",
        describe(stream),
        if lease.holder.is_empty() {
            "an instance that did not name itself"
        } else {
            lease.holder.as_str()
        },
        lease.counter
    ))
}

/// Read the lease, wait for its holder to refresh twice, read it again, and
/// refuse if it moved.
#[cfg(test)]
pub(crate) async fn refuse_a_running_pipeline(sink: &dyn Sink, stream: &StreamId) -> Result<()> {
    let first = sink.read_lease(stream).await?;
    tokio::time::sleep(wait_after(first.as_ref())).await;
    let second = sink.read_lease(stream).await?;
    if let Some(refusal) = refusal(
        stream,
        first.as_ref(),
        second.as_ref(),
        "while this was checking",
    ) {
        bail!(refusal);
    }
    Ok(())
}

/// The stream as an operator would recognise it in their config.
pub(crate) fn describe(stream: &StreamId) -> String {
    match stream.source.as_str() {
        pg2osync_core::checkpoint::SOURCE_MYSQL => {
            format!("the MySQL stream with server_id {}", stream.stream)
        }
        _ => format!("the PostgreSQL stream on slot {}", stream.stream),
    }
}

/// What `status` prints for a stream's lease.
pub(crate) fn status_line(lease: Option<&Lease>) -> String {
    match lease {
        Some(l) if l.released => format!(
            "lease: none (released cleanly by {}, refresh {})",
            if l.holder.is_empty() {
                "an unnamed instance"
            } else {
                l.holder.as_str()
            },
            l.counter
        ),
        Some(l) => format!(
            "lease: held by {}, refresh {} every {}ms, last at epoch {} by its own clock \
             (a pipeline that stopped without clearing it leaves it here unchanged)",
            if l.holder.is_empty() {
                "an unnamed instance"
            } else {
                l.holder.as_str()
            },
            l.counter,
            l.interval_ms,
            l.refreshed_at_epoch
        ),
        None => "lease: none (no pipeline has refreshed it since the last clean stop)".into(),
    }
}

/// Unique to this process and to this pipeline in it, so a restart — which
/// counts from one again — never reads as the same lease.
fn run_token() -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{:x}-{nanos:x}-{seq}", std::process::id())
}

/// Who the lease names: the instance id the deployment sets for the
/// checkpoint, else the host, and the process either way.
fn holder_name() -> String {
    let name = ["PG2OSYNC_INSTANCE_ID", "HOSTNAME"]
        .iter()
        .find_map(|k| std::env::var(k).ok().filter(|v| !v.trim().is_empty()));
    match name {
        Some(name) => format!("{name} pid {}", std::process::id()),
        None => format!("pid {}", std::process::id()),
    }
}

fn epoch_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use pg2osync_core::checkpoint::Checkpoint;
    use pg2osync_core::error::CoreError;
    use pg2osync_core::sink::{Health, IndexSpec, LsnOp, SinkAck};
    use serde_json::Value;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    /// Keeps the lease and nothing else; can be told to fail or to hang.
    #[derive(Default)]
    pub(crate) struct LeaseOnly {
        pub(crate) lease: Mutex<Option<Lease>>,
        failures_left: AtomicU32,
        hang: AtomicBool,
        writes: AtomicU32,
    }

    #[async_trait::async_trait]
    impl Sink for LeaseOnly {
        async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            _: &str,
            _: &[(String, Option<String>)],
        ) -> Result<Vec<Option<Value>>, CoreError> {
            Ok(Vec::new())
        }
        async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
            Ok(SinkAck::written(None))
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
        async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
            Ok(())
        }
        async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
            Ok(None)
        }
        async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.hang.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            let mut left = self.failures_left.load(Ordering::SeqCst);
            while left > 0 {
                match self.failures_left.compare_exchange(
                    left,
                    left - 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => return Err(CoreError::SinkTransient("target unavailable".into())),
                    Err(now) => left = now,
                }
            }
            *self.lease.lock().unwrap() = Some(lease.clone());
            Ok(())
        }
        async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
            Ok(self.lease.lock().unwrap().clone())
        }
        async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
            if self.hang.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            *self.lease.lock().unwrap() = None;
            Ok(())
        }
        async fn health(&self) -> Result<Health, CoreError> {
            Ok(Health::Up)
        }
        async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
            Err(CoreError::Sink("no quarantine".into()))
        }
        async fn list_rejects(
            &self,
            _: usize,
        ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
            Err(CoreError::Sink("no rejects".into()))
        }
        async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
            Err(CoreError::Sink("no rejects".into()))
        }
        async fn read_lease_guarded(
            &self,
            s: &pg2osync_core::checkpoint::StreamId,
        ) -> Result<
            (
                Option<pg2osync_core::checkpoint::Lease>,
                Option<pg2osync_core::sink::LeaseToken>,
            ),
            CoreError,
        > {
            pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
        }
        async fn write_lease_if_unchanged(
            &self,
            l: &pg2osync_core::checkpoint::Lease,
            e: Option<&pg2osync_core::sink::LeaseToken>,
        ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
            pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
        }
        async fn clear_lease_if_owner(
            &self,
            s: &pg2osync_core::checkpoint::StreamId,
            r: &str,
        ) -> Result<bool, CoreError> {
            pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
        }
        fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
        fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
        async fn read_state(
            &self,
            _key: &str,
        ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
            Ok(None)
        }
        async fn write_state(
            &self,
            _key: &str,
            _doc: &serde_json::Value,
        ) -> Result<(), pg2osync_core::error::CoreError> {
            Ok(())
        }
        async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
            Ok(())
        }
        async fn list_state(
            &self,
        ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError> {
            Ok(Vec::new())
        }
        async fn resolve_indices_with_base(
            &self,
            _index: &str,
        ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
            Ok(Vec::new())
        }
        async fn write_index_version_base(
            &self,
            _index: &str,
            _version_base: u64,
        ) -> Result<(), pg2osync_core::error::CoreError> {
            Ok(())
        }
    }

    fn stream() -> StreamId {
        StreamId {
            source: pg2osync_core::checkpoint::SOURCE_MYSQL.into(),
            stream: "990001".into(),
            publication: String::new(),
        }
    }

    const TICK: Duration = Duration::from_millis(50);

    /// Waits for `holds` rather than for a fixed time, so a loaded machine
    /// makes the test slower and never wrong.
    async fn eventually(what: &str, holds: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !holds() {
            assert!(Instant::now() < deadline, "never happened: {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn counter(sink: &LeaseOnly) -> Option<u64> {
        sink.lease.lock().unwrap().as_ref().map(|l| l.counter)
    }

    #[tokio::test]
    async fn the_counter_rises_from_the_first_refresh_on() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), Duration::from_secs(3600));
        // an hour's interval, so only the refresh at once can explain it
        eventually("the first refresh, at once", || counter(&sink) == Some(1)).await;
        holder.release().await;

        let holder = hold(sink.clone(), stream(), TICK);
        eventually("the counter rising", || {
            counter(&sink).is_some_and(|c| c >= 3)
        })
        .await;
        let lease = sink.lease.lock().unwrap().clone().unwrap();
        assert_eq!(lease.interval_ms, 50);
        assert_eq!(lease.stream, stream());
        holder.release().await;
    }

    #[tokio::test]
    async fn a_failed_refresh_is_retried_rather_than_ending_the_lease() {
        let sink = Arc::new(LeaseOnly::default());
        sink.failures_left.store(3, Ordering::SeqCst);
        let holder = hold(sink.clone(), stream(), TICK);
        // the first three were refused, so the fourth attempt is the first
        // that lands, and it carries the counter the failures advanced
        eventually("a refresh after the failures", || counter(&sink).is_some()).await;
        assert!(
            counter(&sink).is_some_and(|c| c >= 4),
            "{:?}",
            counter(&sink)
        );
        holder.release().await;
    }

    #[tokio::test]
    async fn a_hanging_target_costs_one_refresh_not_all_of_them() {
        let sink = Arc::new(LeaseOnly::default());
        sink.hang.store(true, Ordering::SeqCst);
        let holder = hold(sink.clone(), stream(), TICK);
        eventually("attempts after a hung one", || {
            sink.writes.load(Ordering::SeqCst) >= 3
        })
        .await;
        let started = Instant::now();
        holder.release().await;
        assert!(
            started.elapsed() <= CLEAR_TIMEOUT + Duration::from_secs(2),
            "a hung target held the shutdown up for {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_clean_stop_clears_the_lease_and_stops_refreshing() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), TICK);
        eventually("a refresh", || counter(&sink).is_some()).await;
        holder.release().await;
        assert!(
            sink.lease
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|l| l.released)
        );
        let writes = sink.writes.load(Ordering::SeqCst);
        tokio::time::sleep(TICK * 3).await;
        assert_eq!(sink.writes.load(Ordering::SeqCst), writes);
        assert!(
            sink.lease
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|l| l.released)
        );
    }

    #[tokio::test]
    async fn a_running_pipeline_is_refused_and_a_killed_one_is_not() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), TICK);
        eventually("a refresh", || counter(&sink).is_some()).await;
        let refused = refuse_a_running_pipeline(sink.as_ref(), &stream())
            .await
            .expect_err("a refreshing lease is a running pipeline")
            .to_string();
        assert!(refused.contains("server_id 990001"), "{refused}");
        assert!(refused.contains("Stop the pipeline"), "{refused}");
        // what a SIGKILL leaves: the lease, no longer refreshed
        let mut holder = holder;
        holder.task.abort();
        let _ = (&mut holder.task).await;
        assert!(counter(&sink).is_some());
        refuse_a_running_pipeline(sink.as_ref(), &stream())
            .await
            .expect("a lease nobody refreshes is no evidence");
    }

    #[tokio::test]
    async fn a_pipeline_that_panics_stops_refreshing_its_lease() {
        let sink = Arc::new(LeaseOnly::default());
        let held = sink.clone();
        let pipeline = tokio::spawn(async move {
            let _holder = hold(held.clone(), stream(), TICK);
            eventually("a refresh", || counter(&held).is_some()).await;
            panic!("a bug in the source task");
        });
        assert!(pipeline.await.unwrap_err().is_panic());
        // a refresh in flight when the task was aborted may still land
        tokio::time::sleep(TICK * 2).await;
        let writes = sink.writes.load(Ordering::SeqCst);
        tokio::time::sleep(TICK * 4).await;
        assert_eq!(
            sink.writes.load(Ordering::SeqCst),
            writes,
            "the refresher outlived the pipeline that panicked"
        );
        assert!(counter(&sink).is_some(), "a halted pipeline's lease stays");
        refuse_a_running_pipeline(sink.as_ref(), &stream())
            .await
            .expect("the lease of a pipeline that panicked is no evidence");
    }

    #[tokio::test]
    async fn a_reader_waits_for_the_interval_the_holder_recorded() {
        let lease = Lease {
            stream: stream(),
            run: "r".into(),
            counter: 1,
            interval_ms: 1_000,
            holder: String::new(),
            refreshed_at_epoch: 0,
            released: false,
        };
        assert_eq!(wait_after(Some(&lease)), Duration::from_millis(3_600));
        let absurd = Lease {
            interval_ms: u64::MAX,
            ..lease
        };
        assert_eq!(wait_after(Some(&absurd)), LONGEST_WAIT);
        assert_eq!(wait_for(REFRESH), Duration::from_secs(18));
    }

    #[test]
    fn lease_timing_inequalities_hold_across_intervals() {
        for every in [
            Duration::from_millis(50),
            Duration::from_secs(1),
            REFRESH,
            Duration::from_secs(15),
            Duration::from_secs(60),
        ] {
            let attempt = attempt_timeout(every);
            let retry = retry_delay(every);
            let fence = fence_after(every);
            let wait = wait_for(every);
            assert!(attempt < every, "every={every:?} attempt={attempt:?}");
            if every <= Duration::from_secs(15) {
                assert!(
                    every + attempt * 2 + retry < fence,
                    "every={every:?} attempt={attempt:?} retry={retry:?} fence={fence:?}"
                );
            }
            assert!(
                fence < wait,
                "every={every:?} fence={fence:?} wait={wait:?}"
            );
        }
    }

    #[test]
    fn a_refusal_names_the_stream_and_who_holds_it() {
        let held = Lease {
            stream: stream(),
            run: "r".into(),
            counter: 9,
            interval_ms: 5_000,
            holder: "pod-a pid 7".into(),
            refreshed_at_epoch: 0,
            released: false,
        };
        let pg = StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "users_slot".into(),
            publication: "p".into(),
        };
        let text = refusal(&pg, None, Some(&held), "while this was checking").unwrap();
        assert!(text.contains("slot users_slot"), "{text}");
        assert!(text.contains("pod-a pid 7"), "{text}");
        let unnamed = Lease {
            holder: String::new(),
            ..held.clone()
        };
        let text = refusal(&pg, None, Some(&unnamed), "x").unwrap();
        assert!(text.contains("did not name itself"), "{text}");
        assert_eq!(refusal(&pg, Some(&held), Some(&held), "x"), None);
    }

    #[tokio::test]
    async fn writes_stop_when_lease_renewal_fails_past_its_deadline() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), TICK);
        let fenced = holder.wrap(sink.clone());
        eventually("initial lease", || counter(&sink).is_some()).await;
        fenced
            .write(vec![])
            .await
            .expect("writes allowed while lease is valid");

        // Now lease renewals hang until past fence_after (3 * TICK = 150ms).
        sink.hang.store(true, Ordering::SeqCst);
        eventually("lease fenced after renewal outage", || {
            holder.state.status() == LeaseStatus::Fenced
        })
        .await;
        let err = fenced
            .write(vec![])
            .await
            .expect_err("writer must fence itself once lease expires");
        assert!(err.to_string().contains("lease"), "{err}");
        let err = fenced
            .write_checkpoint(&Checkpoint {
                stream: stream(),
                ordering: pg2osync_core::Position::from_bytes([1]),
                position: "1".into(),
                generation: None,
            })
            .await
            .expect_err("checkpoint must not advance while fenced");
        assert!(err.to_string().contains("lease"), "{err}");
    }

    #[tokio::test]
    async fn writes_stop_immediately_after_a_pause_past_the_deadline() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), TICK);
        let fenced = holder.wrap(sink.clone());
        eventually("initial lease", || counter(&sink).is_some()).await;
        // Simulate waking up on the write thread after a pause longer than
        // fence_after without waiting for the refresher task to run first.
        *holder.state.last_ok.lock().unwrap() = Some(Instant::now() - fence_after(TICK) - TICK);
        let err = fenced
            .write(vec![])
            .await
            .expect_err("paused writer must refuse to write upon wake-up");
        assert!(err.to_string().contains("lease"), "{err}");
        assert_eq!(holder.state.status(), LeaseStatus::Fenced);
        holder.release().await;
    }

    #[tokio::test]
    async fn pause_with_same_owner_reclaims_and_discards_old_attempt_generation() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), TICK);
        let handle = holder.handle();
        let attempt_sink = handle.wrap_attempt(sink.clone());
        eventually("initial lease", || counter(&sink).is_some()).await;
        *holder.state.last_ok.lock().unwrap() = Some(Instant::now() - fence_after(TICK) - TICK);
        // Either fenced before reclaim or generation bumped after reclaim:
        // the old attempt must never write again.
        let err = attempt_sink
            .write(vec![])
            .await
            .expect_err("old attempt must not write past pause");
        assert!(err.to_string().contains("lease"), "{err}");
        handle.wait_held_or_lost().await.expect("reclaimed");
        let fresh = handle.wrap_attempt(sink.clone());
        fresh.write(vec![]).await.expect("new attempt can write");
        holder.release().await;
    }

    #[tokio::test]
    async fn pause_with_other_owner_stops_permanently_without_clearing_their_lease() {
        let sink = Arc::new(LeaseOnly::default());
        let holder = hold(sink.clone(), stream(), TICK);
        let handle = holder.handle();
        let fenced = holder.wrap(sink.clone());
        eventually("initial lease", || counter(&sink).is_some()).await;
        // Another pipeline takes the lease while we are paused.
        let mut other = sink.lease.lock().unwrap().clone().unwrap();
        other.run = "other-run".into();
        other.holder = "other-pod".into();
        other.counter += 10;
        *sink.lease.lock().unwrap() = Some(other);
        *holder.state.last_ok.lock().unwrap() = Some(Instant::now() - fence_after(TICK) - TICK);

        let err = fenced
            .write(vec![])
            .await
            .expect_err("must fence on wake-up");
        assert!(err.to_string().contains("lease"), "{err}");
        let lost = handle
            .wait_held_or_lost()
            .await
            .expect_err("must stop when another owner holds the lease");
        assert!(lost.contains("other-pod"), "{lost}");
        assert!(lost.contains("other-run"), "{lost}");
        assert_eq!(holder.state.status(), LeaseStatus::TakenOver);
        holder.release().await;
        assert_eq!(
            sink.lease.lock().unwrap().as_ref().map(|l| l.run.as_str()),
            Some("other-run"),
            "release must not delete another owner's lease"
        );
    }

    #[tokio::test]
    async fn one_slow_renewal_attempt_does_not_fence_the_writer() {
        #[derive(Default)]
        struct SlowOnce {
            inner: LeaseOnly,
            slowed: AtomicBool,
            delay: Mutex<Duration>,
        }
        #[async_trait::async_trait]
        impl Sink for SlowOnce {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                self.inner.write(batch).await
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                if lease.counter >= 2 && !self.slowed.swap(true, Ordering::SeqCst) {
                    let delay = *self.delay.lock().unwrap();
                    tokio::time::sleep(delay).await;
                }
                self.inner.write_lease(lease).await
            }
            async fn read_lease(&self, s: &StreamId) -> Result<Option<Lease>, CoreError> {
                self.inner.read_lease(s).await
            }
            async fn clear_lease(&self, s: &StreamId) -> Result<(), CoreError> {
                self.inner.clear_lease(s).await
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }
        let sink = Arc::new(SlowOnce::default());
        let every = Duration::from_millis(100);
        // Slightly longer than the old 4/5 attempt timeout (80ms), well inside the fence.
        *sink.delay.lock().unwrap() = Duration::from_millis(90);
        let holder = hold(sink.clone(), stream(), every);
        let fenced = holder.wrap(sink.clone());
        eventually("initial lease", || {
            sink.inner.lease.lock().unwrap().is_some()
        })
        .await;
        eventually("slow renewal ran", || sink.slowed.load(Ordering::SeqCst)).await;
        tokio::time::sleep(every * 3).await;
        fenced
            .write(vec![])
            .await
            .expect("one slow attempt must retry and keep the lease healthy");
        holder.release().await;
    }

    #[tokio::test]
    async fn target_outage_past_fence_reclaims_automatically_when_back() {
        let sink = Arc::new(LeaseOnly::default());
        let every = Duration::from_millis(50);
        let holder = hold(sink.clone(), stream(), every);
        let fenced = holder.wrap(sink.clone());
        eventually("initial lease", || counter(&sink).is_some()).await;

        sink.hang.store(true, Ordering::SeqCst);
        tokio::time::sleep(every * 4).await;
        assert!(
            fenced.write(vec![]).await.is_err(),
            "writes must stop while target is away past fence"
        );

        // Target returns with our own lease still in place: must reclaim automatically.
        sink.hang.store(false, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut recovered = false;
        while Instant::now() < deadline {
            if fenced.write(vec![]).await.is_ok() {
                recovered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            recovered,
            "lease did not recover automatically once target returned"
        );
        holder.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn two_holders_do_not_both_become_held_on_cas_sink() {
        #[derive(Default)]
        struct CasState {
            lease: Option<Lease>,
            seq_no: u64,
            primary_term: u64,
            unconditional_writes: u32,
        }
        #[derive(Default)]
        struct CasSink {
            inner: Mutex<CasState>,
        }
        #[async_trait::async_trait]
        impl Sink for CasSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                let mut g = self.inner.lock().unwrap();
                g.unconditional_writes += 1;
                g.seq_no += 1;
                g.primary_term = 1;
                g.lease = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.inner.lock().unwrap().lease.clone())
            }
            async fn read_lease_guarded(
                &self,
                _: &StreamId,
            ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
                let g = self.inner.lock().unwrap();
                let token = g.lease.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.seq_no,
                    primary_term: g.primary_term,
                });
                Ok((g.lease.clone(), token))
            }
            async fn write_lease_if_unchanged(
                &self,
                lease: &Lease,
                expected: Option<&LeaseToken>,
            ) -> Result<Option<LeaseToken>, CoreError> {
                let mut g = self.inner.lock().unwrap();
                let current = g.lease.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.seq_no,
                    primary_term: g.primary_term,
                });
                if current.as_ref() != expected {
                    return Ok(None);
                }
                g.seq_no += 1;
                g.primary_term = 1;
                g.lease = Some(lease.clone());
                Ok(Some(LeaseToken::SeqNo {
                    seq_no: g.seq_no,
                    primary_term: g.primary_term,
                }))
            }
            async fn clear_lease_if_owner(
                &self,
                _: &StreamId,
                run: &str,
            ) -> Result<bool, CoreError> {
                let mut g = self.inner.lock().unwrap();
                match &g.lease {
                    None => Ok(true),
                    Some(cur) if cur.run == run => {
                        g.lease = None;
                        Ok(true)
                    }
                    Some(_) => Ok(false),
                }
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                self.inner.lock().unwrap().lease = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(CasSink::default());
        let every = Duration::from_secs(5);
        let h1 = hold(sink.clone(), stream(), every);
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert_eq!(h1.state.status(), LeaseStatus::Held);

        let h2 = hold(sink.clone(), stream(), every);
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::task::yield_now().await;
        assert_ne!(
            h2.state.status(),
            LeaseStatus::Held,
            "second holder must wait while first holder is refreshing"
        );
        assert_eq!(
            sink.inner.lock().unwrap().unconditional_writes,
            0,
            "lease must use CAS rather than unconditional write_lease"
        );
        h2.release().await;
        assert!(
            sink.inner.lock().unwrap().lease.is_some(),
            "releasing waiting holder must not clear active holder's lease"
        );
        h1.release().await;
        assert!(
            sink.inner
                .lock()
                .unwrap()
                .lease
                .as_ref()
                .is_some_and(|l| l.released),
            "clean release by owner must mark lease released"
        );
        // Clean restart acquires immediately without waiting wait_for().
        let h3 = hold(sink.clone(), stream(), every);
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert_eq!(h3.state.status(), LeaseStatus::Held);
        h3.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn second_holder_waits_for_unconditional_writer_then_takes_over_when_stopped() {
        #[derive(Default)]
        struct State {
            lease: Option<Lease>,
            seq_no: u64,
        }
        #[derive(Default)]
        struct FakeCasSink(Mutex<State>);
        #[async_trait::async_trait]
        impl Sink for FakeCasSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                let mut g = self.0.lock().unwrap();
                g.seq_no += 1;
                g.lease = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.0.lock().unwrap().lease.clone())
            }
            async fn read_lease_guarded(
                &self,
                _: &StreamId,
            ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
                let g = self.0.lock().unwrap();
                let tok = g.lease.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.seq_no,
                    primary_term: 1,
                });
                Ok((g.lease.clone(), tok))
            }
            async fn write_lease_if_unchanged(
                &self,
                lease: &Lease,
                expected: Option<&LeaseToken>,
            ) -> Result<Option<LeaseToken>, CoreError> {
                let mut g = self.0.lock().unwrap();
                let cur = g.lease.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.seq_no,
                    primary_term: 1,
                });
                if cur.as_ref() != expected {
                    return Ok(None);
                }
                g.seq_no += 1;
                g.lease = Some(lease.clone());
                Ok(Some(LeaseToken::SeqNo {
                    seq_no: g.seq_no,
                    primary_term: 1,
                }))
            }
            async fn clear_lease_if_owner(
                &self,
                _: &StreamId,
                run: &str,
            ) -> Result<bool, CoreError> {
                let mut g = self.0.lock().unwrap();
                match &g.lease {
                    None => Ok(true),
                    Some(l) if l.run == run => {
                        g.lease = None;
                        Ok(true)
                    }
                    Some(_) => Ok(false),
                }
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                self.0.lock().unwrap().lease = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(FakeCasSink::default());
        let every = Duration::from_secs(5);
        // Simulate an old 2.0.1 writer updating unconditionally with a skewed clock.
        let mut legacy = Lease {
            stream: stream(),
            run: "legacy-201".into(),
            counter: 1,
            interval_ms: 5_000,
            holder: "old-pod".into(),
            refreshed_at_epoch: 0, // far in the past: must never be trusted
            released: false,
        };
        sink.write_lease(&legacy).await.unwrap();
        let h_new = hold(sink.clone(), stream(), every);
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(4)).await;
            tokio::task::yield_now().await;
            legacy.counter += 1;
            sink.write_lease(&legacy).await.unwrap();
            assert_ne!(
                h_new.state.status(),
                LeaseStatus::Held,
                "new holder must keep waiting while legacy counter moves"
            );
        }
        // Now legacy stops; after wait_for(5s) = 18s without movement, new holder takes over.
        for _ in 0..22 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if h_new.state.status() == LeaseStatus::Held {
                break;
            }
        }
        assert_eq!(h_new.state.status(), LeaseStatus::Held);
        assert_eq!(
            sink.0
                .lock()
                .unwrap()
                .lease
                .as_ref()
                .map(|l| l.run.as_str()),
            Some(h_new.run.as_str())
        );
        h_new.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn held_back_renewal_past_fence_fences_and_detects_takeover_without_manual_clock_edit() {
        struct GatedCasSink {
            lease: Mutex<(Option<Lease>, u64)>,
            blocked_run: Mutex<Option<String>>,
            gate: Notify,
        }
        #[async_trait::async_trait]
        impl Sink for GatedCasSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                let mut g = self.lease.lock().unwrap();
                g.1 += 1;
                g.0 = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.lease.lock().unwrap().0.clone())
            }
            async fn read_lease_guarded(
                &self,
                _: &StreamId,
            ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
                let g = self.lease.lock().unwrap();
                let tok = g.0.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.1,
                    primary_term: 1,
                });
                Ok((g.0.clone(), tok))
            }
            async fn write_lease_if_unchanged(
                &self,
                lease: &Lease,
                expected: Option<&LeaseToken>,
            ) -> Result<Option<LeaseToken>, CoreError> {
                if self.blocked_run.lock().unwrap().as_deref() == Some(lease.run.as_str()) {
                    self.gate.notified().await;
                }
                let mut g = self.lease.lock().unwrap();
                let cur = g.0.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.1,
                    primary_term: 1,
                });
                if cur.as_ref() != expected {
                    return Ok(None);
                }
                g.1 += 1;
                g.0 = Some(lease.clone());
                Ok(Some(LeaseToken::SeqNo {
                    seq_no: g.1,
                    primary_term: 1,
                }))
            }
            async fn clear_lease_if_owner(
                &self,
                _: &StreamId,
                run: &str,
            ) -> Result<bool, CoreError> {
                let mut g = self.lease.lock().unwrap();
                match &g.0 {
                    None => Ok(true),
                    Some(l) if l.run == run => {
                        g.0 = None;
                        Ok(true)
                    }
                    Some(_) => Ok(false),
                }
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                self.lease.lock().unwrap().0 = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(GatedCasSink {
            lease: Mutex::new((None, 0)),
            blocked_run: Mutex::new(None),
            gate: Notify::new(),
        });
        let every = Duration::from_secs(5);
        let h1 = hold(sink.clone(), stream(), every);
        let h1_fenced = h1.wrap(sink.clone());
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert_eq!(h1.state.status(), LeaseStatus::Held);

        // Hold back only h1's renewals so h1 fences at 15s and h2 takes over at 18s.
        *sink.blocked_run.lock().unwrap() = Some(h1.run.clone());
        let h2 = hold(sink.clone(), stream(), every);
        for _ in 0..17 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(h1.state.status(), LeaseStatus::Fenced);
        assert!(h1_fenced.write(vec![]).await.is_err());

        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if h2.state.status() == LeaseStatus::Held {
                break;
            }
        }
        assert_eq!(h2.state.status(), LeaseStatus::Held);

        // Unblock h1: it must detect h2's ownership and become TakenOver.
        *sink.blocked_run.lock().unwrap() = None;
        sink.gate.notify_waiters();
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if h1.state.status() == LeaseStatus::TakenOver {
                break;
            }
        }
        assert_eq!(h1.state.status(), LeaseStatus::TakenOver);
        h1.release().await;
        assert_eq!(
            sink.lease
                .lock()
                .unwrap()
                .0
                .as_ref()
                .map(|l| l.run.as_str()),
            Some(h2.run.as_str()),
            "taken-over holder release must preserve new holder's lease"
        );
        h2.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_auth_error_at_start_fails_immediately_instead_of_looping() {
        struct AuthFailSink(AtomicU32);
        #[async_trait::async_trait]
        impl Sink for AuthFailSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, _: &Lease) -> Result<(), CoreError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(CoreError::SinkAuth("http 401 unauthorized".into()))
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(CoreError::SinkAuth("http 401 unauthorized".into()))
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(AuthFailSink(AtomicU32::new(0)));
        let holder = hold(sink.clone(), stream(), Duration::from_secs(5));
        let handle = holder.handle();
        let err = tokio::time::timeout(Duration::from_secs(2), handle.wait_held_or_lost())
            .await
            .expect("permanent auth error must not hang waiting for initial lease")
            .expect_err("must report failure");
        assert!(err.contains("401"), "{err}");
        assert_eq!(sink.0.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn absent_lease_with_existing_checkpoint_waits_fence_time() {
        struct CheckpointOnlySink {
            lease: Mutex<Option<Lease>>,
        }
        #[async_trait::async_trait]
        impl Sink for CheckpointOnlySink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, s: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(Some(Checkpoint {
                    stream: s.clone(),
                    ordering: pg2osync_core::Position::from_bytes([1]),
                    position: "0/1".into(),
                    generation: None,
                }))
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                *self.lease.lock().unwrap() = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.lease.lock().unwrap().clone())
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                *self.lease.lock().unwrap() = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(CheckpointOnlySink {
            lease: Mutex::new(None),
        });
        let every = Duration::from_secs(5);
        let holder = hold(sink.clone(), stream(), every);
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_ne!(
            holder.state.status(),
            LeaseStatus::Held,
            "absent lease with existing checkpoint must wait wait_for(5s)=18s"
        );
        for _ in 0..12 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if holder.state.status() == LeaseStatus::Held {
                break;
            }
        }
        assert_eq!(holder.state.status(), LeaseStatus::Held);
        holder.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn with_lease_refuses_live_holder_and_takes_stale_or_released() {
        let sink = Arc::new(tests_support::MockLeaseSink::new());
        let every = Duration::from_secs(5);

        // Case 1: live holder actively renewing -> RefuseIfLive must error naming the lease.
        let stream_holder = hold(sink.clone(), stream(), every);
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(stream_holder.state.status(), LeaseStatus::Held);

        let ran = Arc::new(AtomicBool::new(false));
        let ran_flag = ran.clone();
        let switch_task = tokio::spawn({
            let sink = sink.clone();
            async move {
                with_lease(sink.clone(), sink, stream(), every, |_guarded| async move {
                    ran_flag.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
            }
        });

        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if switch_task.is_finished() {
                break;
            }
        }
        let err = switch_task
            .await
            .expect("join switch task")
            .expect_err("one-shot command must refuse an actively renewing lease");
        let msg = err.to_string();
        assert!(
            msg.contains("was refreshed while this was checking")
                && msg.contains("Stop the pipeline"),
            "unexpected refusal message: {msg}"
        );
        assert!(
            !ran.load(Ordering::SeqCst),
            "one-shot command must not run while a stream holds the lease"
        );

        // Case 2: clean release -> immediate acquisition and clean release.
        stream_holder.release().await;
        let ran2 = Arc::new(AtomicBool::new(false));
        let ran2_flag = ran2.clone();
        let task2 = tokio::spawn({
            let sink = sink.clone();
            async move {
                with_lease(sink.clone(), sink, stream(), every, |_guarded| async move {
                    ran2_flag.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
            }
        });
        for _ in 0..4 {
            tokio::time::advance(Duration::from_millis(50)).await;
            tokio::task::yield_now().await;
            if task2.is_finished() {
                break;
            }
        }
        task2
            .await
            .expect("join task2")
            .expect("one-shot acquires cleanly released lease");
        assert!(ran2.load(Ordering::SeqCst));
        assert!(sink.read_lease(&stream()).await.unwrap().unwrap().released);

        // Case 3: stale holder (not renewing, not released) -> waits wait_for(5s)=18s, takes over.
        sink.write_lease(&Lease {
            stream: stream(),
            run: "dead-run".into(),
            counter: 42,
            interval_ms: 5000,
            holder: "dead-pod".into(),
            refreshed_at_epoch: 1_764_000_000,
            released: false,
        })
        .await
        .unwrap();
        let ran3 = Arc::new(AtomicBool::new(false));
        let ran3_flag = ran3.clone();
        let task3 = tokio::spawn({
            let sink = sink.clone();
            async move {
                with_lease(sink.clone(), sink, stream(), every, |_guarded| async move {
                    ran3_flag.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
            }
        });
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert!(
            !ran3.load(Ordering::SeqCst),
            "must wait out stale fence window"
        );
        for _ in 0..12 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if task3.is_finished() {
                break;
            }
        }
        task3
            .await
            .expect("join task3")
            .expect("one-shot takes over stale lease after fence window");
        assert!(ran3.load(Ordering::SeqCst));
        assert!(sink.read_lease(&stream()).await.unwrap().unwrap().released);
    }

    #[tokio::test(start_paused = true)]
    async fn in_flight_versioned_write_after_takeover_keeps_newer_document() {
        struct DelayedVersionedSink {
            docs: Mutex<std::collections::HashMap<String, (u64, Value)>>,
            lease: Mutex<Option<Lease>>,
            release_old_write: tokio::sync::Notify,
            old_started: tokio::sync::Notify,
            hang_lease: AtomicBool,
        }
        #[async_trait::async_trait]
        impl Sink for DelayedVersionedSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                for item in &batch {
                    if let pg2osync_core::sink::DocumentOp::Upsert {
                        id, doc, version, ..
                    } = &item.op
                    {
                        let v = version.expect("versioned target");
                        if v == 10 {
                            self.old_started.notify_one();
                            self.release_old_write.notified().await;
                        }
                        let mut docs = self.docs.lock().unwrap();
                        let accept = docs.get(id).is_none_or(|(cur, _)| v >= *cur);
                        if accept {
                            docs.insert(id.clone(), (v, doc.clone()));
                        }
                    }
                }
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                if self.hang_lease.load(Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                *self.lease.lock().unwrap() = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                if self.hang_lease.load(Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                Ok(self.lease.lock().unwrap().clone())
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                *self.lease.lock().unwrap() = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(DelayedVersionedSink {
            docs: Mutex::new(std::collections::HashMap::new()),
            lease: Mutex::new(None),
            release_old_write: tokio::sync::Notify::new(),
            old_started: tokio::sync::Notify::new(),
            hang_lease: AtomicBool::new(false),
        });
        let every = Duration::from_secs(5);
        let old = hold(sink.clone(), stream(), every);
        let old_sink = old.wrap(sink.clone());
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(old.state.status(), LeaseStatus::Held);

        // Old holder dispatches version 10 and stalls before target applies it.
        let old_task = tokio::spawn({
            let old_sink = old_sink.clone();
            async move {
                old_sink
                    .write(vec![LsnOp {
                        position: None,
                        op: pg2osync_core::sink::DocumentOp::Upsert {
                            index: "orders".into(),
                            id: "1".into(),
                            routing: None,
                            doc: serde_json::json!({"v": "old"}),
                            version: Some(10),
                            pipeline: None,
                            alias: None,
                        },
                    }])
                    .await
            }
        });
        sink.old_started.notified().await;

        // Lease stops answering for the old holder; new holder takes over after fence.
        let mut taken = sink.lease.lock().unwrap().clone().unwrap();
        taken.run = "new-run".into();
        taken.holder = "new-pod".into();
        taken.counter += 1;
        *sink.lease.lock().unwrap() = Some(taken);
        // New holder writes version 20 before the delayed version 10 lands.
        sink.write(vec![LsnOp {
            position: None,
            op: pg2osync_core::sink::DocumentOp::Upsert {
                index: "orders".into(),
                id: "1".into(),
                routing: None,
                doc: serde_json::json!({"v": "new"}),
                version: Some(20),
                pipeline: None,
                alias: None,
            },
        }])
        .await
        .expect("new write succeeds");

        // Now deliver the delayed pre-takeover request.
        sink.release_old_write.notify_one();
        let _ = old_task.await;
        let stored = sink.docs.lock().unwrap().get("1").cloned().unwrap();
        assert_eq!(
            stored,
            (20, serde_json::json!({"v": "new"})),
            "late pre-takeover versioned write must not overwrite the newer document"
        );
        old.release().await;
    }

    #[test]
    fn status_line_reports_released_lease_as_none() {
        let mut l = Lease {
            stream: stream(),
            run: "run-1".into(),
            counter: 12,
            interval_ms: 5000,
            holder: "pod-a pid 1".into(),
            refreshed_at_epoch: 1_764_000_000,
            released: false,
        };
        assert!(
            status_line(Some(&l)).starts_with("lease: held by pod-a pid 1,"),
            "{}",
            status_line(Some(&l))
        );
        l.released = true;
        let released = status_line(Some(&l));
        assert!(
            released.starts_with("lease: none (released cleanly by pod-a pid 1, refresh 12)"),
            "{released}"
        );
        assert!(status_line(None).starts_with("lease: none "));
    }

    #[tokio::test(start_paused = true)]
    async fn absent_lease_waits_for_stream_state_not_user_index() {
        struct ProbeSink {
            lease: Mutex<Option<Lease>>,
            state_key: Option<String>,
            index_count: Option<u64>,
        }
        #[async_trait::async_trait]
        impl Sink for ProbeSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn read_state(&self, key: &str) -> Result<Option<Value>, CoreError> {
                Ok(self
                    .state_key
                    .as_deref()
                    .filter(|expected| *expected == key)
                    .map(|_| serde_json::json!({"in_progress": true})))
            }
            async fn count_documents(&self, index: &str) -> Result<Option<u64>, CoreError> {
                Ok(if index == "users" {
                    self.index_count
                } else {
                    None
                })
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                *self.lease.lock().unwrap() = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.lease.lock().unwrap().clone())
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                *self.lease.lock().unwrap() = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let every = Duration::from_secs(5);
        let probe = StreamStateProbe {
            state_keys: vec!["load-key".into()],
        };
        // Case 1: load progress state document exists -> wait full fence time.
        let state_sink = Arc::new(ProbeSink {
            lease: Mutex::new(None),
            state_key: Some("load-key".into()),
            index_count: None,
        });
        let holder = hold_with_probe(state_sink, stream(), every, None, probe.clone());
        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_ne!(
            holder.state.status(),
            LeaseStatus::Held,
            "absent lease with existing load state must wait wait_for(5s)=18s"
        );
        for _ in 0..12 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            if holder.state.status() == LeaseStatus::Held {
                break;
            }
        }
        assert_eq!(holder.state.status(), LeaseStatus::Held);
        holder.release().await;

        // Case 2: user index exists (even non-empty) with no stream state docs -> start immediately.
        let index_sink = Arc::new(ProbeSink {
            lease: Mutex::new(None),
            state_key: None,
            index_count: Some(42),
        });
        let holder = hold_with_probe(index_sink, stream(), every, None, probe);
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            holder.state.status(),
            LeaseStatus::Held,
            "a pre-existing user index without stream state must not delay first start"
        );
        holder.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn two_holders_starting_together_only_one_holds_on_absent_and_stale_lease() {
        #[derive(Default)]
        struct State {
            lease: Option<Lease>,
            seq: u64,
        }
        #[derive(Default)]
        struct RaceCasSink(Mutex<State>);
        #[async_trait::async_trait]
        impl Sink for RaceCasSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                let mut g = self.0.lock().unwrap();
                g.seq += 1;
                g.lease = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.0.lock().unwrap().lease.clone())
            }
            async fn read_lease_guarded(
                &self,
                _: &StreamId,
            ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
                let g = self.0.lock().unwrap();
                let tok = g.lease.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.seq,
                    primary_term: 1,
                });
                Ok((g.lease.clone(), tok))
            }
            async fn write_lease_if_unchanged(
                &self,
                lease: &Lease,
                expected: Option<&LeaseToken>,
            ) -> Result<Option<LeaseToken>, CoreError> {
                let mut g = self.0.lock().unwrap();
                let cur = g.lease.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.seq,
                    primary_term: 1,
                });
                if cur.as_ref() != expected {
                    return Ok(None);
                }
                g.seq += 1;
                g.lease = Some(lease.clone());
                Ok(Some(LeaseToken::SeqNo {
                    seq_no: g.seq,
                    primary_term: 1,
                }))
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                self.0.lock().unwrap().lease = None;
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let every = Duration::from_secs(5);
        // Case 1: absent lease, started at the exact same instant.
        let sink = Arc::new(RaceCasSink::default());
        let h1 = hold(sink.clone(), stream(), every);
        let h2 = hold(sink.clone(), stream(), every);
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        let held_count = [h1.state.status(), h2.state.status()]
            .into_iter()
            .filter(|s| *s == LeaseStatus::Held)
            .count();
        assert_eq!(
            held_count, 1,
            "exactly one concurrent starter may hold an absent lease"
        );
        h1.release().await;
        h2.release().await;

        // Case 2: stale lease, started at the exact same instant.
        let sink = Arc::new(RaceCasSink(Mutex::new(State {
            lease: Some(Lease {
                stream: stream(),
                run: "dead-run".into(),
                counter: 3,
                interval_ms: 5_000,
                holder: "dead-pod".into(),
                refreshed_at_epoch: 1,
                released: false,
            }),
            seq: 3,
        })));
        let h1 = hold(sink.clone(), stream(), every);
        let h2 = hold(sink.clone(), stream(), every);
        for _ in 0..22 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        let held_count = [h1.state.status(), h2.state.status()]
            .into_iter()
            .filter(|s| *s == LeaseStatus::Held)
            .count();
        assert_eq!(
            held_count, 1,
            "exactly one concurrent starter may take over a stale lease"
        );
        h1.release().await;
        h2.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn late_renewal_answer_after_timeout_does_not_cause_spurious_takeover() {
        struct LateAnswerSink {
            state: Mutex<(Option<Lease>, u64)>,
            slow_counter: Mutex<Option<u64>>,
        }
        #[async_trait::async_trait]
        impl Sink for LateAnswerSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, _: &Lease) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.state.lock().unwrap().0.clone())
            }
            async fn read_lease_guarded(
                &self,
                _: &StreamId,
            ) -> Result<(Option<Lease>, Option<LeaseToken>), CoreError> {
                let g = self.state.lock().unwrap();
                let tok = g.0.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.1,
                    primary_term: 1,
                });
                Ok((g.0.clone(), tok))
            }
            async fn write_lease_if_unchanged(
                &self,
                lease: &Lease,
                expected: Option<&LeaseToken>,
            ) -> Result<Option<LeaseToken>, CoreError> {
                let is_slow = {
                    let mut slow = self.slow_counter.lock().unwrap();
                    if *slow == Some(lease.counter) {
                        *slow = None;
                        let mut g = self.state.lock().unwrap();
                        g.1 += 1;
                        g.0 = Some(lease.clone());
                        true
                    } else {
                        false
                    }
                };
                if is_slow {
                    // Simulate a timed-out HTTP request that actually landed on the target.
                    tokio::time::sleep(Duration::from_secs(4)).await;
                    return Ok(None);
                }
                let mut g = self.state.lock().unwrap();
                let cur = g.0.as_ref().map(|_| LeaseToken::SeqNo {
                    seq_no: g.1,
                    primary_term: 1,
                });
                if cur.as_ref() != expected {
                    return Ok(None);
                }
                g.1 += 1;
                g.0 = Some(lease.clone());
                Ok(Some(LeaseToken::SeqNo {
                    seq_no: g.1,
                    primary_term: 1,
                }))
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let sink = Arc::new(LateAnswerSink {
            state: Mutex::new((None, 0)),
            slow_counter: Mutex::new(Some(2)),
        });
        let every = Duration::from_secs(5);
        let holder = hold(sink.clone(), stream(), every);
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        assert_eq!(holder.state.status(), LeaseStatus::Held);
        for _ in 0..14 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(
            holder.state.status(),
            LeaseStatus::Held,
            "late answer from own timed-out renewal must refresh token and stay Held"
        );
        assert!(sink.state.lock().unwrap().1 >= 3);
        holder.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn renewal_401_fails_immediately_and_sets_auth_failed_metric() {
        struct RenewAuthFailSink {
            lease: Mutex<Option<Lease>>,
            fail_renew: AtomicBool,
        }
        #[async_trait::async_trait]
        impl Sink for RenewAuthFailSink {
            async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
                Ok(())
            }
            async fn get_documents(
                &self,
                _: &str,
                _: &[(String, Option<String>)],
            ) -> Result<Vec<Option<Value>>, CoreError> {
                Ok(vec![])
            }
            async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
                Ok(SinkAck::written(None))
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
            async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
                Ok(())
            }
            async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
                Ok(None)
            }
            async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
                if self.fail_renew.load(Ordering::SeqCst) {
                    return Err(CoreError::SinkAuth("http 401 unauthorized".into()));
                }
                *self.lease.lock().unwrap() = Some(lease.clone());
                Ok(())
            }
            async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
                Ok(self.lease.lock().unwrap().clone())
            }
            async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
                Ok(())
            }
            async fn health(&self) -> Result<Health, CoreError> {
                Ok(Health::Up)
            }
            async fn quarantine(
                &self,
                _: &[pg2osync_core::sink::Rejection],
            ) -> Result<(), CoreError> {
                Err(CoreError::Sink("no quarantine".into()))
            }
            async fn list_rejects(
                &self,
                _: usize,
            ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
                Err(CoreError::Sink("no rejects".into()))
            }
            async fn read_lease_guarded(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
            ) -> Result<
                (
                    Option<pg2osync_core::checkpoint::Lease>,
                    Option<pg2osync_core::sink::LeaseToken>,
                ),
                CoreError,
            > {
                pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
            }
            async fn write_lease_if_unchanged(
                &self,
                l: &pg2osync_core::checkpoint::Lease,
                e: Option<&pg2osync_core::sink::LeaseToken>,
            ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
                pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
            }
            async fn clear_lease_if_owner(
                &self,
                s: &pg2osync_core::checkpoint::StreamId,
                r: &str,
            ) -> Result<bool, CoreError> {
                pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
            }
            fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
            fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
            async fn read_state(
                &self,
                _key: &str,
            ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
                Ok(None)
            }
            async fn write_state(
                &self,
                _key: &str,
                _doc: &serde_json::Value,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
            async fn list_state(
                &self,
            ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError>
            {
                Ok(Vec::new())
            }
            async fn resolve_indices_with_base(
                &self,
                _index: &str,
            ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
                Ok(Vec::new())
            }
            async fn write_index_version_base(
                &self,
                _index: &str,
                _version_base: u64,
            ) -> Result<(), pg2osync_core::error::CoreError> {
                Ok(())
            }
        }

        let metrics = Arc::new(Metrics::default());
        let sink = Arc::new(RenewAuthFailSink {
            lease: Mutex::new(None),
            fail_renew: AtomicBool::new(false),
        });
        let every = Duration::from_secs(5);
        let holder = hold_with_metrics(sink.clone(), stream(), every, Some(metrics.clone()));
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert_eq!(holder.state.status(), LeaseStatus::Held);

        sink.fail_renew.store(true, Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::task::yield_now().await;
        assert_eq!(holder.state.status(), LeaseStatus::Failed);
        assert!(metrics.sink_auth_failed());
        assert_eq!(metrics.sink_auth_errors_total.load(Ordering::Relaxed), 1);
    }
}

#[cfg(test)]
mod outage_tests {
    use super::tests_support::MockLeaseSink;
    use super::*;
    use std::sync::atomic::Ordering;

    const EVERY: Duration = Duration::from_secs(5);

    fn stream() -> StreamId {
        StreamId {
            source: pg2osync_core::checkpoint::SOURCE_POSTGRES.into(),
            stream: "s".into(),
            publication: "p".into(),
        }
    }

    async fn held() -> (Arc<MockLeaseSink>, Holder) {
        let sink = Arc::new(MockLeaseSink::new());
        let holder = hold(sink.clone(), stream(), EVERY);
        holder.handle().wait_held_or_lost().await.expect("lease");
        (sink, holder)
    }

    #[tokio::test(start_paused = true)]
    async fn a_target_that_is_away_is_waited_for_and_nothing_is_written_behind_the_fence() {
        for away in [5, 20, 600] {
            let (sink, holder) = held().await;
            let writer = holder.wrap(sink.clone());
            sink.set_down(true);
            tokio::time::sleep(Duration::from_secs(away)).await;
            // the fence is at three refresh intervals
            if away > 15 {
                let refused = writer.write(Vec::new()).await.expect_err("fenced");
                assert!(is_lease_interruption(&refused.into()), "after {away}s");
                assert_eq!(sink.writes.load(Ordering::SeqCst), 0, "after {away}s");
                assert_eq!(holder.handle().status(), LeaseStatus::Fenced);
            } else {
                assert_eq!(holder.handle().status(), LeaseStatus::Held);
            }
            sink.set_down(false);
            tokio::time::sleep(EVERY * 2).await;
            assert_eq!(holder.handle().status(), LeaseStatus::Held, "after {away}s");
            holder.release().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_taken_by_somebody_else_during_the_outage_ends_this_pipeline() {
        let (sink, holder) = held().await;
        sink.set_down(true);
        tokio::time::sleep(Duration::from_secs(20)).await;
        sink.take_over("other-pod");
        sink.set_down(false);
        tokio::time::sleep(EVERY * 2).await;
        assert_eq!(holder.handle().status(), LeaseStatus::TakenOver);
        holder.release().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_that_is_gone_after_the_outage_is_not_taken_at_once() {
        let (sink, holder) = held().await;
        sink.set_down(true);
        tokio::time::sleep(Duration::from_secs(20)).await;
        sink.forget_lease();
        sink.set_down(false);
        tokio::time::sleep(EVERY * 2).await;
        assert_eq!(holder.handle().status(), LeaseStatus::Fenced);
        tokio::time::sleep(wait_for(EVERY)).await;
        assert_eq!(holder.handle().status(), LeaseStatus::Held);
        holder.release().await;
    }
}

#[cfg(test)]
pub(crate) mod tests_support {
    use super::*;
    use pg2osync_core::checkpoint::Checkpoint;

    #[derive(Default)]
    pub(crate) struct MockLeaseSink {
        lease: Mutex<Option<Lease>>,
        hang: AtomicBool,
        reads: AtomicU64,
        down: AtomicBool,
        pub(crate) writes: AtomicU64,
    }

    impl MockLeaseSink {
        pub(crate) fn new() -> Self {
            Self::default()
        }
        pub(crate) fn set_hang(&self, hang: bool) {
            self.hang.store(hang, Ordering::SeqCst);
        }
        /// Refuse every lease request, as a target that is away does.
        pub(crate) fn set_down(&self, down: bool) {
            self.down.store(down, Ordering::SeqCst);
        }
        pub(crate) fn forget_lease(&self) {
            *self.lease.lock().unwrap() = None;
        }
        fn answer(&self) -> Result<(), CoreError> {
            if self.down.load(Ordering::SeqCst) {
                return Err(CoreError::SinkTransient(
                    "http request failed: connection refused".into(),
                ));
            }
            Ok(())
        }
        pub(crate) fn lease_reads(&self) -> u64 {
            self.reads.load(Ordering::SeqCst)
        }
        pub(crate) fn take_over(&self, holder: &str) {
            let mut slot = self.lease.lock().unwrap();
            let mut lease = slot.clone().expect("lease exists");
            lease.run = format!("{holder}-run");
            lease.holder = holder.into();
            lease.counter += 10;
            *slot = Some(lease);
        }
    }

    #[async_trait::async_trait]
    impl Sink for MockLeaseSink {
        async fn ensure_ready(&self, _: &[IndexSpec]) -> Result<(), CoreError> {
            Ok(())
        }
        async fn get_documents(
            &self,
            _: &str,
            _: &[(String, Option<String>)],
        ) -> Result<Vec<Option<Value>>, CoreError> {
            Ok(vec![])
        }
        async fn write(&self, _: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(SinkAck::written(None))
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
        async fn write_checkpoint(&self, _: &Checkpoint) -> Result<(), CoreError> {
            Ok(())
        }
        async fn read_checkpoint(&self, _: &StreamId) -> Result<Option<Checkpoint>, CoreError> {
            Ok(None)
        }
        async fn write_lease(&self, lease: &Lease) -> Result<(), CoreError> {
            if self.hang.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            self.answer()?;
            *self.lease.lock().unwrap() = Some(lease.clone());
            Ok(())
        }
        async fn read_lease(&self, _: &StreamId) -> Result<Option<Lease>, CoreError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.hang.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            self.answer()?;
            Ok(self.lease.lock().unwrap().clone())
        }
        async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
            *self.lease.lock().unwrap() = None;
            Ok(())
        }
        async fn health(&self) -> Result<Health, CoreError> {
            Ok(Health::Up)
        }
        async fn quarantine(&self, _: &[pg2osync_core::sink::Rejection]) -> Result<(), CoreError> {
            Err(CoreError::Sink("no quarantine".into()))
        }
        async fn list_rejects(
            &self,
            _: usize,
        ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), CoreError> {
            Err(CoreError::Sink("no rejects".into()))
        }
        async fn clear_reject(&self, _: &str) -> Result<(), CoreError> {
            Err(CoreError::Sink("no rejects".into()))
        }
        async fn read_lease_guarded(
            &self,
            s: &pg2osync_core::checkpoint::StreamId,
        ) -> Result<
            (
                Option<pg2osync_core::checkpoint::Lease>,
                Option<pg2osync_core::sink::LeaseToken>,
            ),
            CoreError,
        > {
            pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
        }
        async fn write_lease_if_unchanged(
            &self,
            l: &pg2osync_core::checkpoint::Lease,
            e: Option<&pg2osync_core::sink::LeaseToken>,
        ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
            pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
        }
        async fn clear_lease_if_owner(
            &self,
            s: &pg2osync_core::checkpoint::StreamId,
            r: &str,
        ) -> Result<bool, CoreError> {
            pg2osync_core::sink::clear_lease_if_owner_snapshot(self, s, r).await
        }
        fn set_write_guard(&self, _guard: pg2osync_core::sink::WriteGuard) {}
        fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
        async fn read_state(
            &self,
            _key: &str,
        ) -> Result<Option<serde_json::Value>, pg2osync_core::error::CoreError> {
            Ok(None)
        }
        async fn write_state(
            &self,
            _key: &str,
            _doc: &serde_json::Value,
        ) -> Result<(), pg2osync_core::error::CoreError> {
            Ok(())
        }
        async fn clear_state(&self, _key: &str) -> Result<(), pg2osync_core::error::CoreError> {
            Ok(())
        }
        async fn list_state(
            &self,
        ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError> {
            Ok(Vec::new())
        }
        async fn resolve_indices_with_base(
            &self,
            _index: &str,
        ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
            Ok(Vec::new())
        }
        async fn write_index_version_base(
            &self,
            _index: &str,
            _version_base: u64,
        ) -> Result<(), pg2osync_core::error::CoreError> {
            Ok(())
        }
    }
}
