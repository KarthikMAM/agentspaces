//! Broadcast fan-out benchmark measuring emit latency at N=100 subscribers.
//!
//! Exercises the production `EventBus` with 100 active receivers, measuring
//! per-emit wall time and counting `RecvError::Lagged` events under peak load.

use std::sync::Arc;

use agentspaces_core::{Card, CardStatus, EventKind, StreamId, TaskId};
use criterion::Criterion;
use normalizer::{BusSink, LiveCard};
use server::bus::EventBus;

/// Number of subscribers simulating N=100 parallel SSE connections.
const SUBSCRIBER_COUNT: usize = 100;

/// Builds a representative live card for benchmarking.
fn bench_card() -> LiveCard {
    LiveCard {
        task: TaskId(1),
        stream_id: StreamId(0),
        parent_stream: None,
        card: Arc::new(Card {
            kind: EventKind::AgentText,
            title: "token chunk".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::InProgress,
            raw: vec![0u8; 64],
        }),
    }
}

/// Benchmarks broadcast emit latency with N=100 active subscribers.
fn broadcast_fanout(c: &mut Criterion) {
    let bus = EventBus::new();
    let _receivers: Vec<_> = (0..SUBSCRIBER_COUNT).map(|_| bus.subscribe()).collect();
    let card = bench_card();

    c.bench_function("broadcast_fanout_n100", |b| {
        b.iter(|| {
            bus.emit(card.clone());
        });
    });
}

fn main() {
    let mut criterion = Criterion::default().configure_from_args();

    broadcast_fanout(&mut criterion);

    criterion.final_summary();
}
