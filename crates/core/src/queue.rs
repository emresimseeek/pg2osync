//! The queue from a source to the engine, bounded by count and by bytes.
//!
//! A count alone bounds nothing: rows differ in size by five orders of magnitude,
//! and a backlog of wide rows held by count is what decides a process's peak
//! memory. A sender waits until its event fits; the receiver gives the room back
//! as it takes the event.

use std::sync::Arc;

use serde_json::Value;
use tokio::sync::{Semaphore, mpsc};

use crate::event::{ChangeEvent, RowKind};

/// The unit of the budget, so a large one fits the semaphore's `u32` counts.
const UNIT: usize = 1024;

/// Bytes a JSON value takes on the wire, about.
pub fn estimate_json(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(_) => 5,
        Value::Number(_) => 8,
        Value::String(s) => s.len() + 2,
        Value::Array(items) => 2 + items.iter().map(estimate_json).sum::<usize>(),
        Value::Object(map) => {
            2 + map
                .iter()
                .map(|(k, v)| k.len() + 4 + estimate_json(v))
                .sum::<usize>()
        }
    }
}

/// What an event costs a queue.
pub fn weight(event: &ChangeEvent) -> usize {
    const OVERHEAD: usize = 64;
    let ChangeEvent::Row(row) = event else {
        return OVERHEAD;
    };
    let values = match &row.kind {
        RowKind::Insert { pk, doc } => estimate_json(pk) + estimate_json(doc),
        RowKind::Update {
            pk, doc, before, ..
        } => estimate_json(pk) + estimate_json(doc) + before.as_ref().map_or(0, estimate_json),
        RowKind::Delete { pk, before } => {
            estimate_json(pk) + before.as_ref().map_or(0, estimate_json)
        }
    };
    OVERHEAD + values
}

/// The engine took no more events.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("channel closed")]
pub struct Closed;

#[derive(Debug)]
struct Budget {
    free: Semaphore,
    units: u32,
}

impl Budget {
    /// An event larger than the whole budget takes all of it, and so goes alone.
    fn units_of(&self, event: &ChangeEvent) -> u32 {
        u32::try_from(weight(event).div_ceil(UNIT))
            .unwrap_or(u32::MAX)
            .clamp(1, self.units)
    }
}

/// A queue of at most `depth` events and about `bytes` bytes.
pub fn event_channel(depth: usize, bytes: usize) -> (EventSender, EventReceiver) {
    let (tx, rx) = mpsc::channel(depth);
    let units = u32::try_from(bytes / UNIT)
        .unwrap_or(u32::MAX)
        .clamp(1, u32::MAX >> 3);
    let budget = Arc::new(Budget {
        free: Semaphore::new(units as usize),
        units,
    });
    (
        EventSender {
            tx,
            budget: budget.clone(),
        },
        EventReceiver { rx, budget },
    )
}

#[derive(Debug, Clone)]
pub struct EventSender {
    tx: mpsc::Sender<ChangeEvent>,
    budget: Arc<Budget>,
}

impl EventSender {
    /// Waits for room. Fails once the receiver is gone.
    /// Cancel-safe: a send that is dropped keeps no room.
    pub async fn send(&self, event: ChangeEvent) -> Result<(), Closed> {
        let units = self.budget.units_of(&event);
        let room = self.budget.free.acquire_many(units).await;
        let room = room.map_err(|_| Closed)?;
        self.tx.send(event).await.map_err(|_| Closed)?;
        room.forget();
        Ok(())
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    pub async fn closed(&self) {
        self.tx.closed().await
    }
}

#[derive(Debug)]
pub struct EventReceiver {
    rx: mpsc::Receiver<ChangeEvent>,
    budget: Arc<Budget>,
}

impl EventReceiver {
    pub async fn recv(&mut self) -> Option<ChangeEvent> {
        let event = self.rx.recv().await?;
        self.took(&event);
        Some(event)
    }

    pub fn try_recv(&mut self) -> Result<ChangeEvent, mpsc::error::TryRecvError> {
        let event = self.rx.try_recv()?;
        self.took(&event);
        Ok(event)
    }

    fn took(&self, event: &ChangeEvent) {
        self.budget
            .free
            .add_permits(self.budget.units_of(event) as usize);
    }
}

/// A sender waiting for room would otherwise wait for a receiver that is gone.
impl Drop for EventReceiver {
    fn drop(&mut self) {
        self.budget.free.close();
    }
}
