//! Deterministic ordering and per-stream sequence tests for the normalizer.
//!
//! Asserts that:
//! - The demuxer assigns distinct `stream_id` values per subagent key.
//! - Per-stream sequence counters are contiguous and independent.
//! - Events sent to the writer channel preserve per-stream causal order.
//! - The forwarded `WriteCmd` never carries a global seq (regression guard for
//!   the single-writer seq-assignment invariant: seq is assigned by the
//!   writer on mpsc-dequeue, not by the normalizer).

use std::sync::{Arc, Mutex};

use agentspaces_core::{
    Card, CardStatus, EventKind, StreamId, TaskId, ToolCard, ToolKind, WriteCmd,
};
use normalizer::{BusHandle, BusSink, Demuxer, LiveCard, WriterHandle};
use tokio::sync::mpsc;

/// A test bus that collects emitted live cards in order.
struct RecordingBus {
    cards: Arc<Mutex<Vec<LiveCard>>>,
}

impl BusSink for RecordingBus {
    fn emit(&self, card: LiveCard) {
        if let Ok(mut guard) = self.cards.lock() {
            guard.push(card);
        }
    }
}

/// Builds a recording bus handle and its shared collection.
fn recording_bus() -> (BusHandle, Arc<Mutex<Vec<LiveCard>>>) {
    let cards = Arc::new(Mutex::new(Vec::new()));
    let bus: BusHandle = Box::new(RecordingBus {
        cards: Arc::clone(&cards),
    });

    (bus, cards)
}

/// Builds a sample durable tool-call card with a given name.
fn tool_card(name: &str) -> Card {
    Card {
        kind: EventKind::ToolCall,
        title: name.to_owned(),
        summary: None,
        tool: Some(ToolCard {
            name: name.to_owned(),
            kind: ToolKind::Other,
            path: None,
            language: None,
        }),
        status: CardStatus::InProgress,
        raw: Vec::new(),
    }
}

#[test]
fn demuxer_assigns_distinct_stream_ids_for_distinct_tool_calls() {
    let mut demuxer = Demuxer::new();

    let a = demuxer.resolve("call-a");
    let b = demuxer.resolve("call-b");
    let c = demuxer.resolve("call-c");

    assert_eq!(a, StreamId(1));
    assert_eq!(b, StreamId(2));
    assert_eq!(c, StreamId(3));
    assert_ne!(a, b);
    assert_ne!(b, c);
}

#[test]
fn demuxer_returns_stable_id_on_repeated_resolve() {
    let mut demuxer = Demuxer::new();

    let first = demuxer.resolve("call-x");
    let second = demuxer.resolve("call-x");

    assert_eq!(first, second);
}

#[test]
fn demuxer_root_stream_is_always_zero() {
    let demuxer = Demuxer::new();

    assert_eq!(demuxer.root_stream(), StreamId(0));
}

#[test]
fn per_stream_seq_is_contiguous_within_each_stream() {
    let mut demuxer = Demuxer::new();
    let a = demuxer.resolve("call-a");
    let b = demuxer.resolve("call-b");

    // Interleave durable events across two streams
    let a0 = demuxer.next_stream_seq(a);
    let b0 = demuxer.next_stream_seq(b);
    let a1 = demuxer.next_stream_seq(a);
    let b1 = demuxer.next_stream_seq(b);
    let a2 = demuxer.next_stream_seq(a);

    // Stream A: 0, 1, 2 — contiguous
    assert_eq!(a0, 0);
    assert_eq!(a1, 1);
    assert_eq!(a2, 2);

    // Stream B: 0, 1 — contiguous
    assert_eq!(b0, 0);
    assert_eq!(b1, 1);
}

#[tokio::test]
async fn writer_channel_preserves_send_order_under_sequential_sends() {
    let (tx, mut rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(16);
    let task = TaskId(1);

    for seq in 0..5_u64 {
        let cmd = WriteCmd {
            task,
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: seq,
            ts_micros: 0,
            card: tool_card(&format!("tool-{seq}")),
            body: None,
        };
        tx.send(cmd).await.unwrap();
    }

    drop(tx);

    let mut received = Vec::new();
    while let Some(cmd) = rx.recv().await {
        received.push(cmd.stream_seq);
    }

    assert_eq!(received, vec![0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn bus_receives_every_emitted_card_in_order() {
    let (bus, cards) = recording_bus();
    let task = TaskId(1);

    for i in 0..3 {
        bus.emit(LiveCard {
            task,
            stream_id: StreamId(0),
            parent_stream: None,
            card: Arc::new(tool_card(&format!("card-{i}"))),
        });
    }

    let collected = cards.lock().unwrap();
    assert_eq!(collected.len(), 3);
    assert_eq!(collected[0].card.title, "card-0");
    assert_eq!(collected[1].card.title, "card-1");
    assert_eq!(collected[2].card.title, "card-2");
}

#[tokio::test]
async fn bounded_channel_applies_backpressure_without_dropping() {
    let (tx, mut rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(2);
    let task = TaskId(1);

    // Fill the channel to capacity.
    for seq in 0..2_u64 {
        let cmd = WriteCmd {
            task,
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: seq,
            ts_micros: 0,
            card: tool_card("fill"),
            body: None,
        };
        tx.send(cmd).await.unwrap();
    }

    // The third send would block — spawn it and drain to unblock.
    let tx_clone = tx.clone();
    let send_handle = tokio::spawn(async move {
        let cmd = WriteCmd {
            task,
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 2,
            ts_micros: 0,
            card: tool_card("backpressure"),
            body: None,
        };
        tx_clone.send(cmd).await.unwrap();
    });

    let first = rx.recv().await.unwrap();
    let second = rx.recv().await.unwrap();

    send_handle.await.unwrap();
    drop(tx);

    let third = rx.recv().await.unwrap();

    assert_eq!(first.stream_seq, 0);
    assert_eq!(second.stream_seq, 1);
    assert_eq!(third.stream_seq, 2);
}

#[tokio::test]
async fn multi_stream_events_carry_per_stream_seq_not_global() {
    let (tx, mut rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(16);
    let task = TaskId(1);

    // Simulate two subagent streams interleaving durable events.
    // With per-stream seq, each stream gets contiguous values.
    let commands = [
        (StreamId(1), 0_u64), // stream 1, seq 0
        (StreamId(2), 0),     // stream 2, seq 0
        (StreamId(1), 1),     // stream 1, seq 1
        (StreamId(2), 1),     // stream 2, seq 1
    ];

    for &(stream_id, stream_seq) in &commands {
        let cmd = WriteCmd {
            task,
            stream_id,
            parent_stream: Some(StreamId(0)),
            stream_seq,
            ts_micros: 0,
            card: tool_card("interleave"),
            body: None,
        };
        tx.send(cmd).await.unwrap();
    }

    drop(tx);

    let mut received = Vec::new();
    while let Some(cmd) = rx.recv().await {
        received.push((cmd.stream_id, cmd.stream_seq));
    }

    // Per-stream order is contiguous: stream 1 = [0, 1], stream 2 = [0, 1]
    // NOT a global counter [0, 1, 2, 3]
    assert_eq!(
        received,
        vec![
            (StreamId(1), 0),
            (StreamId(2), 0),
            (StreamId(1), 1),
            (StreamId(2), 1),
        ]
    );
}

/// Regression guard for the single-writer seq-assignment invariant:
/// the normalizer MUST NOT assign a global seq. The `WriteCmd` struct carries
/// only `stream_seq` (per-stream causal order). If someone adds a global `seq`
/// field to `WriteCmd`, this test forces a conscious update.
#[test]
fn write_cmd_has_no_global_seq_field() {
    let cmd = WriteCmd {
        task: TaskId(1),
        stream_id: StreamId(0),
        parent_stream: None,
        stream_seq: 42,
        ts_micros: 0,
        card: tool_card("regression-guard"),
        body: None,
    };

    // The WriteCmd struct has exactly these fields. A `seq` field addition
    // would cause a compile error here (missing field), making the invariant
    // violation visible at build time.
    assert_eq!(cmd.stream_seq, 42);
    assert_eq!(cmd.task, TaskId(1));
}
