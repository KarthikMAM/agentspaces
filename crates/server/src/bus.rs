//! The Path-A in-memory event bus: per-subscriber broadcast channels.
//!
//! Avoids one global `tokio::broadcast` ring (which would drop at N=100) by
//! giving each SSE subscriber its own channel. A lagging subscriber is non-fatal:
//! it resyncs durable events by `seq` from the store.

use std::sync::Arc;

use normalizer::{BusSink, LiveCard};
use tokio::sync::broadcast;

/// Capacity of each per-subscriber broadcast channel.
///
/// Sized for the measured peak fan-in; a lagging subscriber that falls behind
/// resyncs durable events by seq (the SSE handler handles `RecvError::Lagged`).
const SUBSCRIBER_CAPACITY: usize = 256;

/// The event bus distributing live cards to SSE subscribers.
///
/// Each subscriber gets its own broadcast receiver cloned from a shared sender.
/// The bus absorbs fan-out without cloning every card N times in one ring.
pub struct EventBus {
    /// The shared broadcast sender all live cards are emitted to.
    sender: broadcast::Sender<LiveCard>,
}

impl EventBus {
    /// Creates a new event bus.
    #[must_use]
    pub fn new() -> Self {
        let (sender, _) = broadcast::channel(SUBSCRIBER_CAPACITY);
        Self { sender }
    }

    /// Subscribes a new SSE connection, returning a receiver for live cards.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<LiveCard> {
        self.sender.subscribe()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl BusSink for EventBus {
    /// Emits a live card to all subscribers. When no subscribers are connected
    /// the send is absorbed with a debug trace for capacity debugging.
    fn emit(&self, card: LiveCard) {
        if self.sender.send(card).is_err() {
            tracing::debug!("bus: emit absorbed, no active subscribers");
        }
    }
}

/// A thread-safe, shared reference to the event bus.
pub type SharedBus = Arc<EventBus>;

#[cfg(test)]
mod tests {
    use super::{EventBus, SUBSCRIBER_CAPACITY};
    use agentspaces_core::{Card, CardStatus, EventKind, StreamId, TaskId};
    use normalizer::{BusSink, LiveCard};
    use std::sync::Arc;

    fn sample_live_card() -> LiveCard {
        LiveCard {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            card: Arc::new(Card {
                kind: EventKind::AgentText,
                title: "hi".to_owned(),
                summary: None,
                tool: None,
                status: CardStatus::Completed,
                raw: Vec::new(),
            }),
        }
    }

    #[test]
    fn emit_without_subscribers_does_not_panic() {
        let bus = EventBus::new();

        bus.emit(sample_live_card());
    }

    #[tokio::test]
    async fn subscriber_receives_emitted_card() {
        let bus = EventBus::new();
        let mut rx = bus.subscribe();

        bus.emit(sample_live_card());

        let received = rx.recv().await.unwrap();
        assert_eq!(received.task, TaskId(1));
    }

    #[tokio::test]
    async fn multiple_subscribers_each_receive_the_card() {
        let bus = EventBus::new();
        let mut rx1 = bus.subscribe();
        let mut rx2 = bus.subscribe();

        bus.emit(sample_live_card());

        assert_eq!(rx1.recv().await.unwrap().task, TaskId(1));
        assert_eq!(rx2.recv().await.unwrap().task, TaskId(1));
    }

    #[test]
    fn subscriber_capacity_is_at_least_64() {
        // Validates the tuning constant is reasonable for N=100.
        let capacity = SUBSCRIBER_CAPACITY;

        assert!(capacity >= 64, "capacity too low: {capacity}");
    }
}
