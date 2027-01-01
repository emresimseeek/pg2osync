//! One pipeline process, put together as `run` puts it together: the lease,
//! the reconnect loop, and attempts that plan recovery, load what has to be
//! loaded and stream.

use super::target::ModelSink;
use super::{INDEX, TABLE, World, pg};
use anyhow::Result;
use pg2osync_core::Position;
use pg2osync_core::checkpoint::{SOURCE_POSTGRES, StreamId};
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use pg2osync_core::load::MarkSequence;
use pg2osync_core::sink::Sink;
use pg2osync_core::stream_state::{
    DecisionConfig, Observation, SlotObservation, SourceIdentity, StreamState, VersionBase,
};
use pg2osync_core::tables::{SharedTables, TableSet};
use pg2osync_engine::mapping::{DurablePosition, IdTemplate, IdTemplates, TableMapping};
use pg2osync_engine::metrics::Metrics;
use pg2osync_engine::{EngineConfig, PipelineCtx, PositionRenderer, RuleSet};
use pg2osync_source::lsn::Lsn;
use pg2osync_source::reconnect::ReconnectPolicy;
use pg2osync_source::runner::{WalSource, WalSourceConfig};
use pg2osync_source::visibility::copy_position;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{Mutex, watch};

use crate::recovery::{PlanOutcome, RecoverySource};
use crate::resnapshot::PageGuard;
use crate::run::{AttemptEnd, StreamingSince};

/// Some runs squeeze a queue, so that a sender waits for room.
fn queue_bytes(world: &World) -> usize {
    if world.rng().percent(30) {
        2048
    } else {
        32 << 20
    }
}

fn stream_id() -> StreamId {
    StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    }
}

/// What outlives an attempt.
#[derive(Clone)]
struct Process {
    world: Arc<World>,
    id: usize,
    sink: Arc<ModelSink>,
    ack_tx: watch::Sender<Option<Position>>,
    durable: DurablePosition,
    shared_state: Arc<Mutex<StreamState>>,
    shutdown: watch::Receiver<bool>,
}

/// What `resnapshot` ends with when only a rebuilt index is certain to be right.
pub(crate) const REBUILD: &str = "rebuild the index";

/// Read the table again into the index, as `resnapshot` and `reindex` do: an
/// engine of its own that is given the copy and no stream.
pub(crate) async fn copy_table(world: Arc<World>, page_limit: Option<Duration>) -> Result<()> {
    // what `resnapshot` puts on its sink when it runs beside a pipeline
    let guard = page_limit.map(PageGuard::new);
    let (_stop, shutdown) = watch::channel(false);
    let sink = Arc::new(ModelSink::lease_free(world.clone()));
    let process = Process {
        world: world.clone(),
        id: 0,
        sink: sink.clone(),
        ack_tx: watch::channel(None).0,
        durable: DurablePosition::default(),
        shared_state: Arc::default(),
        shutdown: shutdown.clone(),
    };
    if let Some(guard) = &guard {
        sink.set_write_guard(guard.write_guard());
    }
    let stream = stream_id();
    let Some(doc) = sink
        .read_state(&pg2osync_core::stream_state::stream_state_key(&stream))
        .await?
    else {
        return Ok(());
    };
    let state = StreamState::from_doc(&doc)?;
    let generation = state.generation;
    // what `resnapshot` compares after its last write
    let emptied_before = world.pg.lock().unwrap().truncations;
    let (events_tx, events_rx) = pg2osync_core::event_channel(1, queue_bytes(&world));
    drop(events_tx);
    let (copy_tx, copy_rx) = pg2osync_core::event_channel(4, queue_bytes(&world));
    let (load_done_tx, load_done_rx) = watch::channel(0u64);
    let engine = crate::run::spawn_engine(
        events_rx,
        copy_rx,
        process.context(sink.clone(), state.generation, load_done_tx),
        stream,
        renderer(),
        renderer(),
        process.durable.clone(),
        shutdown,
    );
    let source = ModelSource {
        world: world.clone(),
        copy_tx,
        load_done: load_done_rx,
        marks: MarkSequence::default(),
        shared_state: process.shared_state.clone(),
    };
    let copied = source
        .copy_rows(state.version_base()?, guard.as_ref())
        .await;
    if copied.is_ok() {
        source.send(ChangeEvent::LoadFinished).await?;
    }
    drop(source);
    engine.await??;
    copied?;
    // as the load of the real commands does: the table is recorded as loaded,
    // which tells a later start that the stream has been at work
    let shared_state = Mutex::new(state);
    crate::recovery::record_table_loaded(
        sink.as_ref(),
        &stream_id(),
        TABLE,
        INDEX,
        generation,
        None,
        &shared_state,
    )
    .await?;
    if guard.is_some() && world.pg.lock().unwrap().truncations != emptied_before {
        anyhow::bail!("{TABLE} was truncated while resnapshot ran: {REBUILD}");
    }
    Ok(())
}

/// Run a process, and start it again when it gave up, as a supervisor would.
pub(crate) async fn process(world: Arc<World>, id: usize, shutdown: watch::Receiver<bool>) {
    loop {
        let sink = Arc::new(ModelSink::new(world.clone(), id));
        let meta = Arc::new(ModelSink::new(world.clone(), id));
        let holder = crate::lease::hold_with_mode(
            meta,
            stream_id(),
            Duration::from_secs(2),
            None,
            Default::default(),
            crate::lease::WaitMode::WaitForever,
        );
        let refused = sink.refused.clone();
        let process = Process {
            world: world.clone(),
            id,
            sink,
            ack_tx: watch::channel(None).0,
            durable: DurablePosition::default(),
            shared_state: Arc::default(),
            shutdown: shutdown.clone(),
        };
        let handle = holder.handle();
        let attempts = handle.clone();
        let result = crate::run::stream_with_reconnect(
            ReconnectPolicy {
                max_attempts: 10,
                base_backoff_ms: 100,
            },
            Arc::new(Metrics::default()),
            &shutdown,
            Some(handle),
            move |since| {
                let (process, handle) = (process.clone(), attempts.clone());
                Box::pin(async move { process.attempt(handle, since).await })
            },
        )
        .await;
        holder.release().await;
        match result {
            Ok(()) => return,
            Err(e) => {
                world.trace(|| format!("the process gave up: {e:#}"));
                world.count("process gave up and was started again");
                let mut target = world.target.lock().unwrap();
                // a holder that was away long enough to lose the lease stops
                let text = format!("{e:#}");
                let expected =
                    text.contains("was taken over by") || text.contains("the lease task stopped");
                if !refused.load(Ordering::Relaxed) && !expected {
                    // no fault of the network or of the server may end it
                    world.violation(format!("the process gave up: {e:#}"));
                } else if !target.repaired {
                    target.repaired = true;
                    drop(target);
                    world.count("halted at a refused row, row repaired");
                }
            }
        }
        if *shutdown.borrow() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

impl Process {
    async fn attempt(
        self,
        lease: crate::lease::LeaseHandle,
        since: StreamingSince,
    ) -> Result<AttemptEnd> {
        let world = self.world.clone();
        // whether a row is refused is judged attempt by attempt
        let refused_before = self.sink.refused.swap(false, Ordering::Relaxed);
        world.count("attempt");
        world.loaded.store(0, Ordering::Relaxed);
        let stream = stream_id();
        let sink = lease.wrap_attempt(self.sink.clone());
        let sink =
            crate::run::attach_writing_sink(&sink, stream.clone(), self.shared_state.clone());
        let configured = vec![(TABLE.to_string(), INDEX.to_string())];
        let stored = crate::run::usable_checkpoint(sink.read_checkpoint(&stream).await?, &stream);
        let checkpoint_lsn = stored
            .as_ref()
            .and_then(|c| Lsn::from_position(&c.ordering))
            .map(|l| l.0);
        let (copy_tx, copy_rx) = pg2osync_core::event_channel(4, queue_bytes(&world));
        let (load_done_tx, load_done_rx) = watch::channel(0u64);
        let source = ModelSource {
            world: world.clone(),
            copy_tx: copy_tx.clone(),
            load_done: load_done_rx,
            marks: MarkSequence::default(),
            shared_state: self.shared_state.clone(),
        };
        let slot = source.slot();
        let (current_lsn, timeline) = {
            let pg = world.pg.lock().unwrap();
            (pg.lsn, pg.timeline)
        };
        let observation = Observation {
            checkpoint_lsn,
            checkpoint_generation: stored.as_ref().and_then(|c| c.generation),
            current_wal_lsn: Some(current_lsn),
            highest_handed_lsn: None,
            identity: Some(SourceIdentity {
                system_identifier: "1".into(),
                timeline_id: timeline as i32,
            }),
            publication_fingerprint: Some("posts".into()),
            slot,
            slot_name: Some("slot".into()),
            configured_tables: configured.clone(),
            resolved_indices: None,
            non_empty_indices: Vec::new(),
            rebuild_command: "reindex".into(),
            now_epoch: world.seconds(),
        };
        let decision = DecisionConfig {
            auto_recover_lost_slot: true,
            allow_recovery: true,
        };
        let (state, load_tables, sweep_due) = match crate::recovery::prepare_attempt(
            sink.as_ref(),
            &source,
            &stream,
            &observation,
            &decision,
        )
        .await?
        {
            PlanOutcome::Ready {
                state,
                tables_to_load,
                sweep_due,
            } => (state, tables_to_load, sweep_due),
            PlanOutcome::Blocked { reason, .. } => anyhow::bail!("recovery blocked: {reason}"),
        };
        let version_base = state.version_base()?;
        if let Ok(ceiling) = version_base.encode(current_lsn) {
            sink.note_source_lsn(ceiling);
        }
        let previous = self.shared_state.lock().await.generation;
        let generation = state.generation;
        crate::run::begin_replay(
            previous,
            generation,
            Some(Lsn(current_lsn)),
            &self.ack_tx,
            &self.durable,
        );
        *self.shared_state.lock().await = state;

        let (events_tx, events_rx) = pg2osync_core::event_channel(8, queue_bytes(&self.world));
        let engine = crate::run::spawn_engine(
            events_rx,
            copy_rx,
            self.context(sink.clone(), generation, load_done_tx),
            stream.clone(),
            renderer(),
            renderer(),
            self.durable.clone(),
            self.shutdown.clone(),
        );
        let load = async {
            let copy_tx = copy_tx.clone();
            if !load_tables.is_empty() || sweep_due {
                world.count("load or sweep started");
            }
            crate::recovery::run_pending_loads_and_sweep(
                sink.as_ref(),
                &source,
                &stream,
                &configured,
                &self.shared_state,
                &load_tables,
                sweep_due,
            )
            .await?;
            copy_tx
                .send(ChangeEvent::LoadFinished)
                .await
                .map_err(|_| anyhow::anyhow!("the engine stopped before the load finished"))?;
            since.mark_load_done();
            world.loaded.store(timeline, Ordering::Relaxed);
            Ok::<(), anyhow::Error>(())
        };
        let mut wal = WalSource::new(self.wal_config(version_base))
            .with_transactions(Arc::new(pg::Server::connect(world.clone())))
            .with_silence_limit(Duration::from_secs(60), !world.scenario.mute_walsender);
        let mut held = None;
        let replicate = async {
            let closed = events_tx.clone();
            // as `run` does: from wherever the slot is
            // `run` compares the timeline when it plans an attempt, not when
            // replication starts. A promotion in between goes unnoticed until
            // the next start, which is not what this simulator looks for.
            if world.pg.lock().unwrap().timeline != timeline {
                world.count("promotion between the plan and the replication start");
                anyhow::bail!("the server was promoted");
            }
            let connection = held.insert(
                pg::Connection::open(world.clone(), self.id, 0)
                    .map_err(|e| pg2osync_source::SourceError::connect("replication failed", e))?,
            );
            since.mark_connected();
            let result = tokio::select! {
                biased;
                result = wal.stream_from(connection, events_tx, self.shutdown.clone(), None) => result,
                _ = closed.closed() => Ok(()),
            };
            since.freeze();
            result?;
            Ok(())
        };
        let result = futures::future::try_join(load, replicate).await.map(|_| ());
        since.freeze();
        drop(source);
        drop(copy_tx);
        // A refusal for good has to end the engine with its halt. Another
        // batch that was on its way may fail first, for a passing reason.
        let refused_now = self.sink.refused.load(Ordering::Relaxed);
        self.sink
            .refused
            .store(refused_before || refused_now, Ordering::Relaxed);
        let refused = refused_now && !*self.shutdown.borrow();
        match engine.await {
            Ok(Ok(())) => {
                if refused && !world.target.lock().unwrap().repaired {
                    world.violation("a refused row did not end the engine".into());
                }
            }
            Ok(Err(e)) => {
                let passing = matches!(e, pg2osync_core::CoreError::SinkTransient(_));
                if refused && !e.is_halt() && !passing {
                    world.violation(format!("a refused row ended the engine with: {e}"));
                }
                world.trace(|| format!("engine stopped: {e}"));
                return Err(anyhow::Error::from(e).context("engine stopped"));
            }
            Err(join) => world.violation(format!("the engine panicked: {join}")),
        }
        // as `run` does
        if let Some(mut connection) = held
            && *self.shutdown.borrow()
            && lease.status() == crate::lease::LeaseStatus::Held
            && result.as_ref().err().is_none_or(|e| {
                matches!(
                    e.downcast_ref::<pg2osync_source::SourceError>(),
                    Some(pg2osync_source::SourceError::ChannelClosed)
                )
            })
        {
            wal.finish(&mut connection, None).await;
        }
        if let Err(e) = result {
            world.trace(|| format!("attempt failed: {e:#}"));
            // as `run` does
            if e.downcast_ref::<pg2osync_source::SourceError>()
                .is_some_and(pg2osync_source::SourceError::is_slot_lost)
            {
                return Ok(AttemptEnd::SlotLost { error: e });
            }
            return Err(e);
        }
        Ok(if *self.shutdown.borrow() {
            AttemptEnd::Shutdown
        } else {
            AttemptEnd::Ended {
                streamed_for: since.elapsed(),
            }
        })
    }

    fn context(
        &self,
        sink: Arc<dyn Sink>,
        generation: u64,
        load_done_tx: watch::Sender<u64>,
    ) -> Arc<PipelineCtx> {
        let table = ("public".to_string(), "posts".to_string());
        let mut rules = RuleSet {
            mapping: TableMapping::from_pairs([(table.clone(), INDEX.to_string())]),
            ..Default::default()
        };
        if self.world.scenario.derived_id {
            rules.id_templates = IdTemplates::from_pairs([(
                table,
                IdTemplate::parse("s{slot}", &["id".into()]).unwrap(),
            )]);
        }
        let mut rng = self.world.rng();
        let cfg = EngineConfig {
            batch_size: 1 + rng.n(20) as usize,
            write_concurrency: 1 + rng.n(4) as usize,
            // some runs with a budget of bytes that a single row can exceed, so
            // that a share which is never given back shows as a hang
            batch_max_bytes: if rng.percent(30) {
                1 + rng.n(200) as usize
            } else {
                EngineConfig::default().batch_max_bytes
            },
            ..EngineConfig::default()
        };
        let (_, settings) = cfg.settings_channel();
        sink.set_halt_on_rejection(true);
        Arc::new(PipelineCtx {
            sink,
            rules: watch::channel(Arc::new(rules)).1,
            cfg,
            settings,
            ack_tx: self.ack_tx.clone(),
            load_done_tx,
            metrics: Arc::new(Metrics::default()),
            project_position: Some(Arc::new(|p: &Position| Lsn::from_position(p).map(|l| l.0))),
            generation: Some(generation),
        })
    }

    fn wal_config(&self, version_base: VersionBase) -> WalSourceConfig {
        let table = ("public".to_string(), "posts".to_string());
        let mut tables = TableSet::default();
        tables.tables.push(table.clone());
        tables.key_columns.insert(table, vec!["id".into()]);
        WalSourceConfig {
            host: String::new(),
            port: 0,
            user: String::new(),
            password: String::new(),
            database: String::new(),
            slot_name: "slot".into(),
            publication: "pub".into(),
            tables: SharedTables::new(tables),
            start_lsn: None,
            admin_url: None,
            tls: pg2osync_source::tls::TlsSettings {
                mode: pg2osync_source::tls::SslMode::Disable,
                root_cert: None,
                client_cert: None,
                client_key: None,
            },
            children: Default::default(),
            aggregates: Default::default(),
            child_parents: Default::default(),
            parent_pk_columns: Default::default(),
            durable: Some(self.durable.subscribe()),
            application_name: None,
            auto_recover_lost_slot: true,
            toast_column_filter: Default::default(),
            toast_readbacks: None,
            waiting_for_commit: None,
            expected_read_server: None,
            version_base,
            on_connected: None,
        }
    }
}

fn renderer() -> PositionRenderer {
    Arc::new(|p: &Position| Lsn::from_position(p).map_or_else(String::new, |l| l.to_string()))
}

/// The SQL side of the source as recovery uses it. The first load is a model
/// of the range loop: rows a few at a time, each range behind a load mark.
struct ModelSource {
    world: Arc<World>,
    copy_tx: pg2osync_core::EventSender,
    load_done: watch::Receiver<u64>,
    marks: MarkSequence,
    shared_state: Arc<Mutex<StreamState>>,
}

impl ModelSource {
    fn slot(&self) -> SlotObservation {
        let pg = self.world.pg.lock().unwrap();
        SlotObservation {
            exists: pg.slot_exists,
            lost: pg.slot_lost,
            reason: None,
            confirmed_flush_lsn: Some(pg.confirmed),
            restart_lsn: Some(pg.confirmed),
            current_lsn: Some(pg.lsn),
        }
    }

    /// The range loop of the first load, which `resnapshot` and `reindex` use
    /// too.
    async fn copy_rows(&self, version_base: VersionBase, guard: Option<&PageGuard>) -> Result<()> {
        self.send(ChangeEvent::LoadStarted).await?;
        let server = pg::Server::connect(self.world.clone());
        let (_never, shutdown) = watch::channel(false);
        // as the range loop takes it: once, before the first range
        let position = tokio::select! {
            position = copy_position(&server, &shutdown, None) => position?.unwrap_or_default(),
            () = self.copy_tx.closed() => anyhow::bail!("engine closed during the load"),
        };
        let version = version_base.encode(position)?;
        self.world.trace(|| format!("copy at {position}"));
        let mut after = 0;
        let mut load_done = self.load_done.clone();
        loop {
            self.world.pause(300).await;
            if let Some(guard) = guard {
                guard.arm_range("range");
            }
            let rows: Vec<(i64, serde_json::Value)> = {
                let pg = self.world.pg.lock().unwrap();
                pg.visible_rows()
                    .range(after + 1..)
                    .take(3)
                    .map(|(id, row)| (*id, pg.row_doc(*id, row)))
                    .collect()
            };
            let Some(last) = rows.last().map(|(id, _)| *id) else {
                break;
            };
            after = last;
            // the rows are read now and may reach the engine much later
            if self.world.fault(5) {
                self.world.count("loaded rows held back past gc_deletes");
                tokio::select! {
                    _ = tokio::time::sleep(super::GC_DELETES + Duration::from_secs(5)) => {}
                    _ = self.copy_tx.closed() => anyhow::bail!("engine closed during the load"),
                }
            }
            for (id, doc) in rows {
                self.send(ChangeEvent::Row(RowChange {
                    schema: "public".into(),
                    table: "posts".into(),
                    kind: RowKind::Insert { pk: json!(id), doc },
                    version: Some(version),
                }))
                .await?;
                self.world.count("row loaded");
            }
            self.send(ChangeEvent::Transaction(TransactionBoundary::Commit {
                position: None,
                commit_ts_micros: 0,
            }))
            .await?;
            let mark = self.marks.next();
            self.send(ChangeEvent::LoadMark(mark)).await?;
            load_done
                .wait_for(|written| *written >= mark)
                .await
                .map_err(|_| anyhow::anyhow!("engine stopped before the range was written"))?;
            if let Some(guard) = guard {
                guard.clear();
            }
        }
        Ok(())
    }

    async fn send(&self, event: ChangeEvent) -> Result<()> {
        self.copy_tx
            .send(event)
            .await
            .map_err(|_| anyhow::anyhow!("engine closed during the load"))
    }
}

#[async_trait::async_trait]
impl RecoverySource for ModelSource {
    async fn ensure_slot(&self, _: bool) -> Result<SlotObservation> {
        self.world.pg.lock().unwrap().ensure_slot();
        Ok(self.slot())
    }

    async fn read_slot(&self) -> Result<SlotObservation> {
        Ok(self.slot())
    }

    async fn refresh_for_sweep(&self, indices: &[String], sink: &dyn Sink) -> Result<()> {
        Ok(sink.refresh(indices).await?)
    }

    async fn load_table(
        &self,
        table: &str,
        generation: u64,
        version_base: VersionBase,
        sink: &dyn Sink,
    ) -> Result<()> {
        self.copy_rows(version_base, None).await?;
        crate::recovery::record_table_loaded(
            sink,
            &stream_id(),
            table,
            INDEX,
            generation,
            None,
            &self.shared_state,
        )
        .await
    }
}
