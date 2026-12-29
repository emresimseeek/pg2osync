//! What the engine says about a batch, without anything collecting it.
//!
//! Kept in its own integration test binary so installing the process-global
//! `tracing` subscriber never races with other tests running concurrently.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pg2osync_core::Position;
use pg2osync_core::checkpoint::{Checkpoint, Lease, SOURCE_POSTGRES, StreamId};
use pg2osync_core::error::CoreError;
use pg2osync_core::event::{ChangeEvent, RowChange, RowKind, TransactionBoundary};
use pg2osync_core::sink::{Health, IndexSpec, LsnOp, Sink, SinkAck};
use pg2osync_engine::mapping::{DurablePosition, TableMapping};
use pg2osync_engine::{
    EngineConfig, PipelineCtx, PositionProjection, PositionRenderer, RuleSet, run,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tracing_subscriber::layer::SubscriberExt;

struct NoopSink;

#[async_trait]
impl Sink for NoopSink {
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

    async fn write(&self, batch: Vec<LsnOp>) -> Result<SinkAck, CoreError> {
        let max_position = batch.iter().filter_map(|op| op.position.clone()).max();
        Ok(SinkAck::written(max_position))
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
        Ok(None)
    }

    async fn clear_lease(&self, _: &StreamId) -> Result<(), CoreError> {
        Ok(())
    }

    async fn health(&self) -> Result<Health, CoreError> {
        Ok(Health::Up)
    }

    fn can_quarantine(&self) -> bool {
        false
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
        s: &StreamId,
    ) -> Result<(Option<Lease>, Option<pg2osync_core::sink::LeaseToken>), CoreError> {
        pg2osync_core::sink::read_lease_guarded_snapshot(self, s).await
    }
    async fn write_lease_if_unchanged(
        &self,
        l: &Lease,
        e: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, CoreError> {
        pg2osync_core::sink::write_lease_if_unchanged_snapshot(self, l, e).await
    }
    async fn clear_lease_if_owner(&self, s: &StreamId, r: &str) -> Result<bool, CoreError> {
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

struct Captured {
    name: &'static str,
    fields: HashMap<String, String>,
}

/// Every span the run opened, and where in that list each *live* id is.
///
/// Two collections rather than one map keyed by id, because the registry
/// hands a closed span's id straight back to the next one: keyed by id,
/// a checkpoint opened after the batch closed would silently replace it.
#[derive(Default)]
struct Capture {
    spans: Vec<Captured>,
    live: HashMap<u64, usize>,
}

struct CaptureLayer {
    capture: Arc<Mutex<Capture>>,
}

struct Fields<'a>(&'a mut HashMap<String, String>);

impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

impl<S> tracing_subscriber::Layer<S> for CaptureLayer
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut span = Captured {
            name: attrs.metadata().name(),
            fields: HashMap::new(),
        };
        attrs.record(&mut Fields(&mut span.fields));
        let mut capture = self.capture.lock().expect("not poisoned");
        capture.spans.push(span);
        let at = capture.spans.len() - 1;
        capture.live.insert(id.into_u64(), at);
    }

    fn on_record(
        &self,
        id: &tracing::Id,
        values: &tracing::span::Record<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut capture = self.capture.lock().expect("not poisoned");
        let Some(at) = capture.live.get(&id.into_u64()).copied() else {
            return;
        };
        values.record(&mut Fields(&mut capture.spans[at].fields));
    }
}

fn at(n: u64) -> Position {
    Position::from_bytes(n.to_be_bytes())
}

fn row(id: i64) -> ChangeEvent {
    ChangeEvent::Row(RowChange {
        schema: "public".into(),
        table: "users".into(),
        kind: RowKind::Insert {
            pk: json!(id),
            doc: json!({"id": id}),
        },
        version: None,
    })
}

fn begin(lsn: u64) -> ChangeEvent {
    ChangeEvent::Transaction(TransactionBoundary::Begin { position: at(lsn) })
}

fn commit(lsn: u64) -> ChangeEvent {
    ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: Some(at(lsn)),
        commit_ts_micros: 0,
    })
}

fn positionless_commit() -> ChangeEvent {
    ChangeEvent::Transaction(TransactionBoundary::Commit {
        position: None,
        commit_ts_micros: 0,
    })
}

async fn run_script(batch_size: usize, script: Vec<ChangeEvent>) {
    let cfg = EngineConfig {
        batch_size,
        checkpoint_interval_ms: 100,
        ..EngineConfig::default()
    };
    let (events_tx, events_rx) = mpsc::channel(1024);
    let (copy_tx, copy_rx) = mpsc::channel(1024);
    drop(copy_tx);
    let (ack_tx, _ack_rx) = watch::channel(None);
    let (load_done_tx, _load_done_rx) = watch::channel(0u64);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_, rules) = watch::channel(Arc::new(RuleSet {
        mapping: TableMapping::from_pairs([(
            ("public".to_string(), "users".to_string()),
            "users".to_string(),
        )]),
        ..Default::default()
    }));
    let (_, settings) = cfg.settings_channel();
    let project_position: Option<PositionProjection> = Some(Arc::new(|position: &Position| {
        let mut bytes = [0u8; 8];
        let src = position.as_bytes();
        let len = src.len().min(8);
        bytes[8 - len..].copy_from_slice(&src[src.len() - len..]);
        Some(u64::from_be_bytes(bytes))
    }));
    let render: PositionRenderer = Arc::new(|position: &Position| {
        let mut bytes = [0u8; 8];
        let src = position.as_bytes();
        let len = src.len().min(8);
        bytes[8 - len..].copy_from_slice(&src[src.len() - len..]);
        let n = u64::from_be_bytes(bytes);
        format!("{}/{:X}", n >> 32, n as u32)
    });
    let ctx = Arc::new(PipelineCtx {
        sink: Arc::new(NoopSink),
        rules,
        settings,
        cfg,
        ack_tx,
        load_done_tx,
        metrics: Arc::new(pg2osync_engine::metrics::Metrics::default()),
        project_position,
        generation: None,
    });
    let stream = StreamId {
        source: SOURCE_POSTGRES.into(),
        stream: "slot".into(),
        publication: "pub".into(),
    };
    for event in script {
        events_tx.send(event).await.expect("channel has room");
    }
    let engine = tokio::spawn(run(
        events_rx,
        copy_rx,
        ctx,
        stream,
        render.clone(),
        render,
        DurablePosition::default(),
        shutdown_rx,
    ));
    // Drive the checkpoint interval on a paused clock instead of sleeping real time.
    tokio::time::advance(std::time::Duration::from_millis(400)).await;
    drop(events_tx);
    engine.await.expect("engine task").expect("engine run");
}

#[tokio::test(start_paused = true)]
async fn a_batch_span_describes_the_batch_and_the_stages_that_built_it() {
    let capture: Arc<Mutex<Capture>> = Arc::default();
    let subscriber = tracing_subscriber::registry().with(CaptureLayer {
        capture: capture.clone(),
    });
    tracing::subscriber::set_global_default(subscriber)
        .expect("the only test in this binary that installs a subscriber");
    tracing::callsite::rebuild_interest_cache();

    run_script(500, vec![begin(0x10), row(1), row(2), commit(0x2A)]).await;
    run_script(500, vec![row(1), row(2), row(3), positionless_commit()]).await;

    let capture = capture.lock().expect("not poisoned");
    let spans = &capture.spans;
    let batch = spans
        .iter()
        .find(|s| s.name == "pg2osync.batch")
        .expect("the batch has a span");
    assert_eq!(
        batch.fields.get("rows").map(String::as_str),
        Some("2"),
        "one operation per row of the transaction"
    );
    assert_eq!(
        batch.fields.get("position").map(String::as_str),
        Some("42"),
        "the commit position the batch carries, which is what an ack rests on"
    );
    assert!(
        batch
            .fields
            .get("bytes")
            .is_some_and(|bytes| bytes != "0" && bytes.parse::<usize>().is_ok()),
        "the size the sink is about to send: {:?}",
        batch.fields.get("bytes")
    );
    for stage in ["decode", "transform"] {
        assert!(
            spans.iter().any(|s| s.name == stage),
            "the batch's {stage} stage has a span of its own"
        );
    }
    let positionless = spans
        .iter()
        .rev()
        .find(|s| s.name == "pg2osync.batch")
        .expect("the positionless batch has a span");
    assert_eq!(
        positionless.fields.get("rows").map(String::as_str),
        Some("3")
    );
    assert_eq!(
        positionless.fields.get("position"),
        None,
        "a batch with no position records none, not a zero a trace reads as the stream's start"
    );
}
