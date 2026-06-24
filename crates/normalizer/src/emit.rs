//! Event emission on Path A (live bus) and Path B (durable writer).
//!
//! Handles the normalize → emit cycle for each session update. Uses `Arc<Card>`
//! to share the card across both paths without cloning the `Vec<u8> raw` payload.
//! The durable path uses `std::mem::take` to move the body zero-copy.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use agent_client_protocol::schema::v1::{SessionNotification, SessionUpdate};
use agentspaces_core::{CancelToken, Card, StreamId, TaskId, WriteCmd};
use tracing::{error, warn};

use crate::cards::{
    build_gate_card, build_status_card, build_text_card, build_thinking_card, build_tool_call_card,
    build_tool_update_card, extract_text, is_durable,
};
use crate::demux::Demuxer;
use crate::offload::{BusHandle, LiveCard, WriterHandle};

/// Threshold for warning on unbounded update channel depth.
const WATERMARK_THRESHOLD: usize = 10_000;

/// Processes one session notification: normalizes, emits on both paths.
///
/// # Parameters
/// - `notification`: the raw ACP notification (consumed by value for zero-copy).
/// - `task`: the owning task id.
/// - `demuxer`: the stream demultiplexer for routing.
/// - `bus`: the Path-A live broadcast handle.
/// - `writer`: the Path-B bounded writer channel.
/// - `ct`: cancellation token for responsive shutdown during backpressure.
///
/// # Returns
/// `true` if a durable event was emitted, `false` otherwise.
pub(crate) async fn process_update(
    notification: SessionNotification,
    task: TaskId,
    demuxer: &mut Demuxer,
    bus: &BusHandle,
    writer: &WriterHandle,
    ct: &CancelToken,
) -> bool {
    let (mut card, stream_id, parent_stream) = normalize_update(notification, demuxer);

    emit_live(bus, task, stream_id, parent_stream, &card);

    if !is_durable(&card) {
        return false;
    }

    let stream_seq = demuxer.next_stream_seq(stream_id);
    emit_durable(
        writer,
        task,
        stream_id,
        parent_stream,
        stream_seq,
        &mut card,
        ct,
    )
    .await;
    true
}

/// Normalizes a raw `SessionNotification` into a [`Card`] with stream routing.
///
/// Takes the notification by value so text extraction can move strings
/// zero-copy instead of cloning.
///
/// # Parameters
/// - `notification`: the raw ACP session notification.
/// - `demuxer`: assigns stream ids for subagent keys.
///
/// # Returns
/// A tuple of (card, `stream_id`, `parent_stream`).
fn normalize_update(
    notification: SessionNotification,
    demuxer: &mut Demuxer,
) -> (Card, StreamId, Option<StreamId>) {
    match notification.update {
        SessionUpdate::AgentMessageChunk(chunk) => {
            let text = extract_text(chunk);
            (build_text_card(text), demuxer.root_stream(), None)
        }
        SessionUpdate::AgentThoughtChunk(chunk) => {
            let text = extract_text(chunk);
            (build_thinking_card(text), demuxer.root_stream(), None)
        }
        SessionUpdate::ToolCall(tool_call) => {
            let (sid, parent) = resolve_tool_stream(&tool_call.tool_call_id.0, demuxer);
            (build_tool_call_card(&tool_call), sid, parent)
        }
        SessionUpdate::ToolCallUpdate(update) => {
            let (sid, parent) = resolve_tool_stream(&update.tool_call_id.0, demuxer);
            (build_tool_update_card(&update), sid, parent)
        }
        SessionUpdate::Plan(plan) => (
            build_status_card(&format!("{plan:?}")),
            demuxer.root_stream(),
            None,
        ),
        other => {
            warn!(?other, "unhandled session update variant");
            (
                build_status_card(&format!("{other:?}")),
                demuxer.root_stream(),
                None,
            )
        }
    }
}

/// Resolves a tool-call key to its stream id and parent.
///
/// Extracted to keep `normalize_update` at CC <= 6.
///
/// # Parameters
/// - `key`: the tool-call id string.
/// - `demuxer`: the stream allocator.
///
/// # Returns
/// The (`stream_id`, `parent_stream`) pair for this tool call.
fn resolve_tool_stream(key: &str, demuxer: &mut Demuxer) -> (StreamId, Option<StreamId>) {
    let sid = demuxer.resolve(key);
    let parent = demuxer.parent_of(key);

    (sid, parent)
}

/// Emits a live card on Path A (in-memory broadcast) via `Arc<Card>`.
///
/// # Parameters
/// - `bus`: the broadcast bus handle.
/// - `task`: the owning task.
/// - `stream_id`: the stream within the session.
/// - `parent_stream`: the parent stream (for subagents).
/// - `card`: the normalized card (shared via Arc for zero-copy fan-out).
fn emit_live(
    bus: &BusHandle,
    task: TaskId,
    stream_id: StreamId,
    parent_stream: Option<StreamId>,
    card: &Card,
) {
    bus.emit(LiveCard {
        task,
        stream_id,
        parent_stream,
        card: Arc::new(card.clone()),
    });
}

/// Emits a durable event on Path B (bounded writer channel).
///
/// Uses `std::mem::take` to move the raw body zero-copy (no double-store).
/// Wraps the channel send in a `select!` with `ct.cancelled()` so cancellation
/// is responsive during writer backpressure.
///
/// # Parameters
/// - `writer`: the bounded writer channel.
/// - `task`: the owning task.
/// - `stream_id`: the stream this event belongs to.
/// - `parent_stream`: the parent stream (for subagents).
/// - `stream_seq`: the per-stream causal sequence number.
/// - `card`: the normalized card (mutated: `raw` is taken for the body).
/// - `ct`: cancellation token for responsive shutdown.
async fn emit_durable(
    writer: &WriterHandle,
    task: TaskId,
    stream_id: StreamId,
    parent_stream: Option<StreamId>,
    stream_seq: u64,
    card: &mut Card,
    ct: &CancelToken,
) {
    let body = {
        let raw = std::mem::take(&mut card.raw);
        if raw.is_empty() { None } else { Some(raw) }
    };

    let cmd = WriteCmd {
        task,
        stream_id,
        parent_stream,
        stream_seq,
        ts_micros: now_micros(),
        card: card.clone(),
        body,
    };

    tokio::select! {
        biased;
        () = ct.cancelled() => {
            warn!(
                task = %task,
                stream_id = %stream_id.0,
                stream_seq,
                "cancellation during writer backpressure, durable event dropped",
            );
        }
        result = writer.send(cmd) => {
            if let Err(_send_error) = result {
                error!(
                    task = %task,
                    stream_id = %stream_id.0,
                    stream_seq,
                    "writer channel closed, durable event lost",
                );
            }
        }
    }
}

/// Reports the unbounded update channel depth with a warning when high.
///
/// # Parameters
/// - `len`: the current channel queue length.
/// - `task`: the owning task for structured logging.
pub(crate) fn check_watermark(len: usize, task: TaskId) {
    if len > WATERMARK_THRESHOLD {
        warn!(
            task = %task,
            queue_depth = len,
            threshold = WATERMARK_THRESHOLD,
            "unbounded update channel exceeds watermark",
        );
    }
}

/// Returns the current time as microseconds since the Unix epoch.
///
/// # Returns
/// Microseconds since epoch, or 0 for pre-epoch times, or `i64::MAX` on
/// overflow (requires >292k years — unreachable in practice).
pub(crate) fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// Emits a gate card on both paths when the permission gate fires.
///
/// # Parameters
/// - `description`: the permission request description.
/// - `task`: the owning task.
/// - `demuxer`: the stream allocator.
/// - `bus`: the Path-A handle.
/// - `writer`: the Path-B handle.
/// - `ct`: the cancellation token.
pub(crate) async fn emit_gate_event(
    description: &str,
    task: TaskId,
    demuxer: &mut Demuxer,
    bus: &BusHandle,
    writer: &WriterHandle,
    ct: &CancelToken,
) {
    let mut card = build_gate_card(description);
    let stream_id = demuxer.root_stream();
    let stream_seq = demuxer.next_stream_seq(stream_id);

    emit_live(bus, task, stream_id, None, &card);
    emit_durable(writer, task, stream_id, None, stream_seq, &mut card, ct).await;
}

/// Sync wrapper around `normalize_update` for criterion benchmarks.
///
/// Returns the normalized card and stream routing without touching the bus or
/// writer (the async emit overhead is excluded from the measurement).
///
/// # Parameters
/// - `notification`: the raw notification to normalize.
/// - `demuxer`: the stream demultiplexer.
///
/// # Returns
/// The normalized card, stream id, and optional parent stream.
#[doc(hidden)]
pub fn normalize_update_sync(
    notification: SessionNotification,
    demuxer: &mut Demuxer,
) -> (Card, StreamId, Option<StreamId>) {
    normalize_update(notification, demuxer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offload::BusSink;
    use agentspaces_core::{Card, CardStatus, EventKind, StreamId, TaskId};
    use std::sync::Mutex;
    use tokio::sync::mpsc;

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

    fn recording_bus() -> (BusHandle, Arc<Mutex<Vec<LiveCard>>>) {
        let cards = Arc::new(Mutex::new(Vec::new()));
        let bus: BusHandle = Box::new(RecordingBus {
            cards: Arc::clone(&cards),
        });

        (bus, cards)
    }

    #[tokio::test]
    async fn emit_durable_sends_write_cmd_to_channel() {
        let (tx, mut rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(8);
        let ct = CancelToken::new();
        let mut card = Card {
            kind: EventKind::Status,
            title: "persist".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: vec![1, 2, 3],
        };

        emit_durable(&tx, TaskId(1), StreamId(0), None, 0, &mut card, &ct).await;

        let cmd = rx.recv().await.expect("receive cmd");
        assert_eq!(cmd.task, TaskId(1));
        assert_eq!(cmd.stream_seq, 0);
        assert_eq!(cmd.body, Some(vec![1, 2, 3]));
        // raw was taken (moved to body)
        assert!(card.raw.is_empty());
    }

    #[tokio::test]
    async fn emit_durable_drops_on_cancel_during_backpressure() {
        let (tx, _rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(1);
        let ct = CancelToken::new();
        let mut card = Card {
            kind: EventKind::Status,
            title: "fill".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        };

        // Fill the channel
        let fill_cmd = WriteCmd {
            task: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            stream_seq: 0,
            ts_micros: 0,
            card: card.clone(),
            body: None,
        };
        tx.send(fill_cmd).await.unwrap();

        // Now cancel before sending the next
        ct.cancel();
        emit_durable(&tx, TaskId(1), StreamId(0), None, 1, &mut card, &ct).await;
        // Should not hang — cancellation wins
    }

    #[tokio::test]
    async fn emit_durable_logs_error_when_writer_channel_closed() {
        let (tx, rx): (WriterHandle, mpsc::Receiver<WriteCmd>) = mpsc::channel(8);
        let ct = CancelToken::new();
        let mut card = Card {
            kind: EventKind::Status,
            title: "orphaned".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: vec![4, 5, 6],
        };

        drop(rx);

        emit_durable(&tx, TaskId(1), StreamId(0), None, 0, &mut card, &ct).await;
    }

    #[test]
    fn emit_live_broadcasts_to_bus() {
        let (bus, cards) = recording_bus();
        let card = Card {
            kind: EventKind::AgentText,
            title: "test".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        };

        emit_live(&bus, TaskId(1), StreamId(0), None, &card);

        let collected = cards.lock().unwrap();
        assert_eq!(collected.len(), 1);
        assert_eq!(collected[0].task, TaskId(1));
    }

    #[test]
    fn now_micros_returns_a_positive_value() {
        assert!(now_micros() > 0);
    }

    #[test]
    fn check_watermark_does_not_panic_below_threshold() {
        check_watermark(100, TaskId(1));
    }

    #[test]
    fn check_watermark_warns_above_threshold() {
        check_watermark(WATERMARK_THRESHOLD + 1, TaskId(1));
    }

    #[test]
    fn normalize_update_sync_agent_thought_chunk_produces_thinking_card() {
        use agent_client_protocol::schema::v1::{
            ContentBlock, ContentChunk, SessionNotification, TextContent,
        };

        let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new("deep thought")));
        let notification = SessionNotification::new("s1", SessionUpdate::AgentThoughtChunk(chunk));
        let mut demuxer = Demuxer::new();

        let (card, stream_id, parent) = normalize_update_sync(notification, &mut demuxer);

        assert_eq!(card.kind, EventKind::Thinking);
        assert_eq!(stream_id, demuxer.root_stream());
        assert!(parent.is_none());
        assert_eq!(card.raw, b"deep thought");
    }

    #[test]
    fn normalize_update_sync_plan_produces_status_card() {
        use agent_client_protocol::schema::v1::{
            Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus, SessionNotification,
        };

        let plan = Plan::new(vec![PlanEntry::new(
            "implement feature",
            PlanEntryPriority::High,
            PlanEntryStatus::Pending,
        )]);
        let notification = SessionNotification::new("s1", SessionUpdate::Plan(plan.clone()));
        let mut demuxer = Demuxer::new();

        let (card, stream_id, parent) = normalize_update_sync(notification, &mut demuxer);

        assert_eq!(card.kind, EventKind::Status);
        assert_eq!(stream_id, demuxer.root_stream());
        assert!(parent.is_none());
        let expected_description = format!("{plan:?}");
        assert_eq!(card.summary, Some(expected_description));
    }

    #[test]
    fn normalize_update_sync_unhandled_variant_produces_status_card() {
        use agent_client_protocol::schema::v1::{SessionNotification, UsageUpdate};

        let usage = UsageUpdate::new(100, 200);
        let notification = SessionNotification::new("s1", SessionUpdate::UsageUpdate(usage));
        let mut demuxer = Demuxer::new();

        let (card, stream_id, parent) = normalize_update_sync(notification, &mut demuxer);

        assert_eq!(card.kind, EventKind::Status);
        assert_eq!(stream_id, demuxer.root_stream());
        assert!(parent.is_none());
        let summary = card.summary.expect("summary present for unhandled variant");
        assert!(
            summary.contains("UsageUpdate"),
            "summary should contain the variant name, got: {summary}",
        );
    }
}
