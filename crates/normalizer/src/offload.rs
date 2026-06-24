//! Handle types the normalizer uses to emit events on Path A (bus) and Path B
//! (durable writer).
//!
//! The normalizer forwards live cards to a bus handle for in-memory broadcast
//! and durable cards to a bounded writer channel for persistence. This module
//! defines the trait and type aliases that abstract those two sinks.
//!
//! [`LiveCard`] wraps its payload in `Arc<Card>` so the broadcast fan-out shares
//! one allocation across all subscribers (zero-copy on the hot path).

use std::sync::Arc;

use agentspaces_core::{Card, StreamId, TaskId, WriteCmd};
use tokio::sync::mpsc;

/// A bounded channel sender for durable [`WriteCmd`] events.
///
/// The normalizer sends the durable subset of its normalized cards over this
/// channel. The store's single writer receives and assigns the global seq on
/// dequeue. Bounded capacity enforces backpressure back to the normalizer.
pub type WriterHandle = mpsc::Sender<WriteCmd>;

/// A live card emitted on Path A for in-memory broadcast.
///
/// Carries the task, stream, and normalized card behind `Arc` so the bus can
/// fan-out to multiple subscribers without per-subscriber cloning of the raw
/// payload.
#[derive(Clone, Debug)]
pub struct LiveCard {
    /// The task this card belongs to.
    pub task: TaskId,
    /// The stream within the session.
    pub stream_id: StreamId,
    /// The parent stream, when this is a subagent stream.
    pub parent_stream: Option<StreamId>,
    /// The normalized card payload (shared via Arc for zero-copy fan-out).
    pub card: Arc<Card>,
}

/// A sink for live cards on Path A (in-memory broadcast to SSE subscribers).
///
/// The normalizer emits every normalized card here for immediate fan-out,
/// regardless of whether it is also durable. Implementors provide the bus
/// broadcast mechanism.
pub trait BusSink: Send + Sync {
    /// Emits a live card to the broadcast bus.
    ///
    /// # Parameters
    /// - `card`: the live card to broadcast.
    ///
    /// Implementors absorb delivery failures internally (a lagging subscriber is
    /// non-fatal), so this method is infallible.
    fn emit(&self, card: LiveCard);
}

/// A thread-safe handle to the Path-A bus, used by the normalizer.
pub type BusHandle = Box<dyn BusSink>;

#[cfg(test)]
mod tests {
    use super::{BusHandle, BusSink, LiveCard, WriterHandle};
    use agentspaces_core::{Card, CardStatus, EventKind, StreamId, TaskId, WriteCmd};
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc;

    struct CollectingBus {
        cards: Arc<Mutex<Vec<LiveCard>>>,
    }

    impl BusSink for CollectingBus {
        fn emit(&self, card: LiveCard) {
            if let Ok(mut guard) = self.cards.lock() {
                guard.push(card);
            }
        }
    }

    fn sample_card() -> Card {
        Card {
            kind: EventKind::AgentText,
            title: "chunk".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        }
    }

    #[test]
    fn bus_sink_collects_emitted_cards() {
        let cards = Arc::new(Mutex::new(Vec::new()));
        let bus: BusHandle = Box::new(CollectingBus {
            cards: Arc::clone(&cards),
        });
        let live = LiveCard {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            card: Arc::new(sample_card()),
        };

        bus.emit(live.clone());

        let collected = cards.lock().unwrap();
        assert_eq!(collected.len(), 1);
        assert_eq!(collected[0].task, TaskId(1));
    }

    #[tokio::test]
    async fn writer_handle_sends_a_write_cmd() {
        let (tx, mut rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(8);
        let cmd = WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 1_000_000,
            card: sample_card(),
            body: None,
        };

        tx.send(cmd.clone()).await.unwrap();

        let received = rx.recv().await.unwrap();
        assert_eq!(received, cmd);
    }
}
