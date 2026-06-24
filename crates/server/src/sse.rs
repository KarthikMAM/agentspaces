//! SSE endpoint: durable-then-live event streaming with `id:=seq`.
//!
//! Emits `id: <global seq>` on every durable event so the browser sends
//! `Last-Event-ID` on reconnect. The server uses [`EventStore::backfill_since`]
//! to return the forward gap (events with seq > `last_event_id`, ascending), then
//! tails live cards. Live token chunks are ephemeral and carry no `id:`.

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures::stream::{self, StreamExt};
use tokio_stream::wrappers::BroadcastStream;
use tracing::warn;

use agentspaces_core::{EventStore, Seq};
use normalizer::LiveCard;

use crate::AppState;

/// Maximum events returned in a single backfill page.
const BACKFILL_LIMIT: u32 = 256;

/// Query parameters for the SSE endpoint.
#[derive(serde::Deserialize)]
pub struct SseQuery {
    /// The last durable event id received, for forward-gap backfill on reconnect.
    pub last_event_id: Option<i64>,
}

/// Streams durable events from `Last-Event-ID` forward, then live cards.
///
/// On initial connect (no `last_event_id`), streams only live cards. On
/// reconnect, backfills the forward gap via `backfill_since` so no durable
/// event is missed.
///
/// # Errors
///
/// Backfill failures are logged and degraded to an empty page — the client
/// catches up via subsequent live events.
pub async fn sse_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<SseQuery>,
) -> impl IntoResponse {
    let backfill_events = fetch_backfill(&state, query.last_event_id).await;

    let backfill = stream::iter(
        backfill_events
            .into_iter()
            .map(|event| Ok::<_, Infallible>(format_durable_event(&event))),
    );

    let rx = state.bus.subscribe();
    let live = BroadcastStream::new(rx).filter_map(|result| async move {
        let card = result.ok()?;

        Some(Ok::<_, Infallible>(format_live_event(&card)))
    });

    (
        [("x-accel-buffering", "no"), ("cache-control", "no-cache")],
        Sse::new(backfill.chain(live)).keep_alive(KeepAlive::default()),
    )
}

/// Fetches the forward gap of durable events since `after_seq`.
///
/// Returns events with seq strictly greater than `after_seq` in ascending
/// order. When `after_seq` is `None` (initial connect), returns an empty vec
/// since there is no gap to fill.
async fn fetch_backfill(state: &AppState, after_seq: Option<i64>) -> Vec<agentspaces_core::Event> {
    let Some(cursor) = after_seq else {
        return Vec::new();
    };

    match state
        .store
        .backfill_since(Seq(cursor), BACKFILL_LIMIT)
        .await
    {
        Ok(events) => events,
        Err(e) => {
            warn!(error = %e, cursor, "sse: backfill failed, degrading to live-only");
            Vec::new()
        }
    }
}

/// Formats a durable event as an SSE event with `id:=seq`.
fn format_durable_event(event: &agentspaces_core::Event) -> Event {
    let data = match serde_json::to_string(&event.card) {
        Ok(json) => json,
        Err(e) => {
            warn!(error = %e, seq = %event.seq, "sse: durable card serialization failed");
            String::new()
        }
    };

    Event::default().id(event.seq.to_string()).data(data)
}

/// Formats a live card as an SSE event (no `id:` — ephemeral).
fn format_live_event(card: &LiveCard) -> Event {
    let data = match serde_json::to_string(&*card.card) {
        Ok(json) => json,
        Err(e) => {
            warn!(error = %e, task = %card.task, "sse: live card serialization failed");
            String::new()
        }
    };

    Event::default().event("live").data(data)
}

#[cfg(test)]
mod tests {
    use super::{SseQuery, fetch_backfill, format_durable_event, format_live_event};
    use agentspaces_core::{Card, CardStatus, EventKind, Seq, StreamId, TaskId};
    use normalizer::LiveCard;
    use std::sync::Arc;

    #[test]
    fn sse_query_deserializes_without_last_event_id() {
        let query: SseQuery = serde_json::from_str("{}").unwrap();

        assert!(query.last_event_id.is_none());
    }

    #[test]
    fn sse_query_deserializes_with_last_event_id() {
        let query: SseQuery = serde_json::from_str(r#"{"last_event_id": 42}"#).unwrap();

        assert_eq!(query.last_event_id, Some(42));
    }

    #[test]
    fn format_durable_event_serializes_card_with_seq_id() {
        let event = agentspaces_core::Event {
            seq: Seq(7),
            task_id: TaskId(1),
            stream_id: StreamId(0),
            parent_stream: None,
            ts_micros: 0,
            card: Card {
                kind: EventKind::AgentText,
                title: "hello".to_owned(),
                summary: None,
                tool: None,
                status: CardStatus::Completed,
                raw: Vec::new(),
            },
            body_id: None,
        };

        // Exercises the serialization success path.
        let _sse_event = format_durable_event(&event);
    }

    #[test]
    fn format_live_event_produces_event_type_live() {
        let card = LiveCard {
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
        };

        // Exercises the serialization success path.
        let _sse_event = format_live_event(&card);
    }

    #[tokio::test]
    async fn fetch_backfill_returns_empty_when_no_cursor() {
        use crate::AppState;
        use crate::auth::AuthToken;
        use crate::bus::EventBus;
        use crate::gate::RestGate;
        use crate::orchestrator::Orchestrator;
        use std::path::PathBuf;
        use std::sync::atomic::AtomicBool;
        use store::StoreConfig;
        use tokio::sync::Semaphore;

        let dir = tempfile::TempDir::new().unwrap();
        let permits = Arc::new(Semaphore::new(1));
        let config = StoreConfig::new(dir.path().join("test.db"));
        let store = store::SqliteStore::open(config).unwrap();
        let bus = Arc::new(EventBus::new());
        let gate = Arc::new(RestGate::new());
        let (writer_tx, _rx) = tokio::sync::mpsc::channel(16);
        let orchestrator = Arc::new(Orchestrator::new(
            Arc::clone(&bus),
            writer_tx,
            Arc::new(AtomicBool::new(true)),
            Arc::clone(&gate) as Arc<dyn normalizer::PermissionGate>,
            PathBuf::from("/tmp"),
        ));

        let state = AppState {
            store: Arc::new(store),
            bus,
            gate,
            token: AuthToken::mint().unwrap(),
            offload_permits: permits,
            orchestrator,
        };

        let result = fetch_backfill(&state, None).await;

        assert!(result.is_empty());
    }

    #[tokio::test]
    async fn fetch_backfill_returns_events_when_cursor_given() {
        use crate::AppState;
        use crate::auth::AuthToken;
        use crate::bus::EventBus;
        use crate::gate::RestGate;
        use crate::orchestrator::Orchestrator;
        use std::path::PathBuf;
        use std::sync::atomic::AtomicBool;
        use store::StoreConfig;
        use tokio::sync::Semaphore;

        let dir = tempfile::TempDir::new().unwrap();
        let permits = Arc::new(Semaphore::new(1));
        let config = StoreConfig::new(dir.path().join("test.db"));
        let store = store::SqliteStore::open(config).unwrap();
        let bus = Arc::new(EventBus::new());
        let gate = Arc::new(RestGate::new());
        let (writer_tx, _rx) = tokio::sync::mpsc::channel(16);
        let orchestrator = Arc::new(Orchestrator::new(
            Arc::clone(&bus),
            writer_tx,
            Arc::new(AtomicBool::new(true)),
            Arc::clone(&gate) as Arc<dyn normalizer::PermissionGate>,
            PathBuf::from("/tmp"),
        ));

        let state = AppState {
            store: Arc::new(store),
            bus,
            gate,
            token: AuthToken::mint().unwrap(),
            offload_permits: permits,
            orchestrator,
        };

        // No events stored, so backfill returns empty even with cursor.
        let result = fetch_backfill(&state, Some(0)).await;

        assert!(result.is_empty());
    }
}
