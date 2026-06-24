//! The normalized event and card schema — the one UI-facing event vocabulary.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::session::StreamId;
use crate::task::TaskId;

/// The one normalized card schema — the unit the UI feed renders.
///
/// Every provider `session/update` is normalized into a `Card` before it leaves
/// the normalizer. `title` is fed to the store's `events_fts` title column at
/// INSERT; `raw` carries the original payload bytes and uses `serde_bytes` to
/// avoid the ~50% msgpack overhead a plain `Vec<u8>` would incur.
///
/// # Invariants
/// `tool` is `Some` only when `kind == EventKind::ToolCall`. `status` defaults to
/// [`CardStatus::Pending`] and `raw` defaults to empty when absent from a
/// deserialized payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Card {
    /// The [`EventKind`] this card represents, determining how the normalizer
    /// classified the original provider update.
    pub kind: EventKind,
    /// The short title for this card, indexed into `events_fts.title` at INSERT
    /// to power full-text search.
    pub title: String,
    /// An optional one-line summary shown on the collapsed card in the feed UI.
    pub summary: Option<String>,
    /// Tool-call metadata, present only when `kind` is
    /// [`EventKind::ToolCall`].
    pub tool: Option<ToolCard>,
    /// The lifecycle status of this card; defaults to [`CardStatus::Pending`]
    /// when absent from a deserialized payload.
    #[serde(default)]
    pub status: CardStatus,
    /// The original normalized payload bytes; defaults to empty when absent from
    /// a deserialized payload. Uses `serde_bytes` to avoid the ~50% msgpack
    /// overhead a plain `Vec<u8>` would incur.
    #[serde(with = "serde_bytes", default)]
    pub raw: Vec<u8>,
}

/// One durable event in a task's append-only log.
///
/// The persisted spine of the system: `seq` is the global monotonic sequence,
/// `stream_id`/`parent_stream` demultiplex parallel subagent streams, and
/// `body_id` references the (optional) zstd-compressed body in the store's
/// `bodies` table.
///
/// # Invariants
/// `seq` is unique and monotonic per database; `parent_stream` is `Some` only for
/// a subagent stream spawned by another stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// The global monotonic sequence number assigned by the single writer,
    /// unique across the entire database.
    pub seq: Seq,
    /// The [`TaskId`] that owns this event, correlating it with the task's feed.
    pub task_id: TaskId,
    /// The [`StreamId`] this event belongs to, identifying which provider
    /// session produced it.
    pub stream_id: StreamId,
    /// The parent stream that spawned this stream, or `None` for a top-level
    /// stream. Present only for events belonging to a subagent stream.
    pub parent_stream: Option<StreamId>,
    /// The event timestamp expressed as microseconds since the Unix epoch.
    pub ts_micros: i64,
    /// The normalized [`Card`] payload containing the event's UI-facing content.
    pub card: Card,
    /// The id of the event's compressed body in the store's `bodies` table, or
    /// `None` when the event carries no body.
    pub body_id: Option<i64>,
}

/// The kind of normalized event a [`Card`] represents.
///
/// The closed set the normalizer maps every provider `session/update` into. It
/// is not `#[non_exhaustive]`: adding a kind is an intentional schema change
/// every consumer must handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EventKind {
    /// A sealed human or agent comment.
    Comment,
    /// A tool invocation (its diff/code/output metadata lives in [`Card::tool`]).
    ToolCall,
    /// A chunk of agent-authored prose.
    AgentText,
    /// A chunk of agent reasoning/thinking.
    Thinking,
    /// A permission/decision gate awaiting the operator.
    Gate,
    /// A workflow checkpoint marking a state transition.
    Checkpoint,
    /// A status update (e.g. running, completed).
    Status,
}

/// The lifecycle status of a [`Card`].
///
/// Defaults to [`CardStatus::Pending`]; [`CardStatus::Failed`] is the sentinel
/// the store sets on the fail-forward path when an event's body offload cannot
/// be recovered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CardStatus {
    /// Not yet started — the default for a freshly normalized card.
    #[default]
    Pending,
    /// Currently in progress.
    InProgress,
    /// Completed successfully.
    Completed,
    /// Failed — the errored-event sentinel.
    Failed,
    /// Cancelled before completion.
    Cancelled,
}

/// Metadata for a tool-call card body.
///
/// Present on a [`Card`] only when `kind == EventKind::ToolCall`. The heavy raw
/// payload itself lives in [`Card::raw`]; this struct carries only the metadata
/// the UI needs to choose and parameterize a renderer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCard {
    /// The tool name as reported by the provider (e.g. `"fs_write"`,
    /// `"execute_bash"`).
    pub name: String,
    /// The [`ToolKind`] category that determines which renderer the UI selects
    /// for the card body.
    pub kind: ToolKind,
    /// The file path that a diff or edit card targets, or `None` for tools that
    /// do not operate on a file.
    pub path: Option<String>,
    /// The syntax-highlight language for a code card, or `None` when no
    /// language-specific highlighting applies.
    pub language: Option<String>,
}

/// The category of content a tool-call card renders.
///
/// Drives which renderer the UI selects for the card body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ToolKind {
    /// A file-edit diff, rendered by the diff viewer.
    Diff,
    /// A syntax-highlighted code block.
    Code,
    /// Tool output text, truncated/folded when large.
    Output,
    /// Any other tool content with no specialized renderer.
    Other,
}

/// The single global, monotonic event sequence number (the `events.seq` rowid).
///
/// A newtype over `i64` rather than a bare alias, so a sequence number can never
/// be silently swapped for a [`TaskId`], a [`StreamId`], or a raw row count at a
/// call site. Assigned by the store's single writer in causal order, it backs
/// keyset feed pagination and the SSE `Last-Event-ID` reconnect cursor, and it is
/// one global counter, never a per-stream counter. `Ord` reflects that
/// monotonicity: a larger `Seq` is a strictly later event, so the keyset cursor
/// can compare directly. The inner value is public for direct construction from a
/// store rowid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Seq(pub i64);

impl From<i64> for Seq {
    fn from(value: i64) -> Self {
        Self(value)
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{Card, CardStatus, Event, EventKind, Seq, ToolCard, ToolKind};
    use crate::session::StreamId;
    use crate::task::TaskId;
    use crate::test_support::{assert_encodes_as_msgpack_bin8, assert_msgpack_round_trip};
    use serde::Serialize;
    use std::collections::HashSet;

    const ALL_KINDS: [EventKind; 7] = [
        EventKind::Comment,
        EventKind::ToolCall,
        EventKind::AgentText,
        EventKind::Thinking,
        EventKind::Gate,
        EventKind::Checkpoint,
        EventKind::Status,
    ];

    const ALL_STATUSES: [CardStatus; 5] = [
        CardStatus::Pending,
        CardStatus::InProgress,
        CardStatus::Completed,
        CardStatus::Failed,
        CardStatus::Cancelled,
    ];

    const ALL_TOOL_KINDS: [ToolKind; 4] = [
        ToolKind::Diff,
        ToolKind::Code,
        ToolKind::Output,
        ToolKind::Other,
    ];

    /// Builds a representative `fs_write` diff [`ToolCard`] with every optional
    /// field populated, so a round-trip covers `path`/`language` rather than only
    /// their `None` case.
    fn tool_card() -> ToolCard {
        ToolCard {
            name: "fs_write".to_owned(),
            kind: ToolKind::Diff,
            path: Some("src/lib.rs".to_owned()),
            language: Some("rust".to_owned()),
        }
    }

    /// Builds a representative tool-call [`Card`] wrapping [`tool_card`], with a
    /// present `tool` and non-empty `raw`, so a round-trip exercises the tool
    /// metadata and the `serde_bytes` body.
    fn tool_call_card() -> Card {
        Card {
            kind: EventKind::ToolCall,
            title: "edit lib.rs".to_owned(),
            summary: Some("apply a patch".to_owned()),
            tool: Some(tool_card()),
            status: CardStatus::InProgress,
            raw: vec![0x01, 0x02, 0x03, 0xff],
        }
    }

    #[test]
    fn card_round_trips_through_msgpack() {
        let card = tool_call_card();

        assert_msgpack_round_trip(&card);
    }

    #[test]
    fn card_preserves_equality_on_clone() {
        let card = tool_call_card();

        assert_eq!(card.clone(), card);
    }

    #[test]
    fn card_raw_encodes_as_compact_msgpack_bin_not_array_of_int() {
        let raw = vec![0xff_u8; 64];
        let card = Card {
            kind: EventKind::AgentText,
            title: "raw".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: raw.clone(),
        };

        let encoded = rmp_serde::to_vec_named(&card).expect("encode card");

        assert_encodes_as_msgpack_bin8(&encoded, &raw).expect("raw encodes as a bin8 frame");
    }

    /// A card payload missing the defaulted `status`/`raw` fields, used to drive
    /// the `#[serde(default)]` deserialization path on [`Card`].
    #[derive(Serialize)]
    struct PartialCardPayload {
        kind: EventKind,
        title: String,
        summary: Option<String>,
        tool: Option<ToolCard>,
    }

    #[test]
    fn card_applies_defaults_when_status_and_raw_are_absent() {
        let payload = PartialCardPayload {
            kind: EventKind::Comment,
            title: "hi".to_owned(),
            summary: None,
            tool: None,
        };
        let bytes = rmp_serde::to_vec_named(&payload).expect("encode partial card payload");

        let decoded: Card = rmp_serde::from_slice(&bytes).expect("decode into Card");

        assert_eq!(decoded.status, CardStatus::Pending);
        assert!(decoded.raw.is_empty());
    }

    #[test]
    fn event_round_trips_through_msgpack() {
        let event = Event {
            seq: Seq(7),
            task_id: TaskId(42),
            stream_id: StreamId(1),
            parent_stream: Some(StreamId(0)),
            ts_micros: 1_700_000_000_000_000,
            card: tool_call_card(),
            body_id: Some(99),
        };

        assert_msgpack_round_trip(&event);
    }

    #[test]
    fn event_preserves_equality_on_clone() {
        let event = Event {
            seq: Seq(7),
            task_id: TaskId(42),
            stream_id: StreamId(1),
            parent_stream: Some(StreamId(0)),
            ts_micros: 1_700_000_000_000_000,
            card: tool_call_card(),
            body_id: Some(99),
        };

        assert_eq!(event.clone(), event);
    }

    #[test]
    fn every_event_kind_round_trips_through_msgpack() {
        for kind in ALL_KINDS {
            assert_msgpack_round_trip(&kind);
        }
    }

    #[test]
    fn event_kind_is_usable_as_a_set_key() {
        let mut kinds = HashSet::new();
        kinds.insert(EventKind::ToolCall);

        assert!(kinds.contains(&EventKind::ToolCall));
        assert!(!kinds.contains(&EventKind::Comment));
    }

    #[test]
    fn every_card_status_round_trips_through_msgpack() {
        for status in ALL_STATUSES {
            assert_msgpack_round_trip(&status);
        }
    }

    #[test]
    fn card_status_defaults_to_pending() {
        assert_eq!(CardStatus::default(), CardStatus::Pending);
    }

    #[test]
    fn card_status_is_usable_as_a_set_key() {
        let mut statuses = HashSet::new();
        statuses.insert(CardStatus::Failed);

        assert!(statuses.contains(&CardStatus::Failed));
        assert!(!statuses.contains(&CardStatus::Pending));
    }

    #[test]
    fn every_tool_kind_round_trips_through_msgpack() {
        for kind in ALL_TOOL_KINDS {
            assert_msgpack_round_trip(&kind);
        }
    }

    #[test]
    fn tool_kind_is_usable_as_a_set_key() {
        let mut kinds = HashSet::new();
        kinds.insert(ToolKind::Code);

        assert!(kinds.contains(&ToolKind::Code));
        assert!(!kinds.contains(&ToolKind::Diff));
    }

    #[test]
    fn tool_card_round_trips_through_msgpack() {
        let card = tool_card();

        assert_msgpack_round_trip(&card);
    }

    #[test]
    fn tool_card_preserves_equality_on_clone() {
        let card = tool_card();

        assert_eq!(card.clone(), card);
    }

    #[test]
    fn seq_converts_from_i64() {
        let seq: Seq = 7_i64.into();

        assert_eq!(seq, Seq(7));
    }

    #[test]
    fn seq_displays_its_inner_value() {
        assert_eq!(Seq(42).to_string(), "42");
    }

    #[test]
    fn seq_orders_by_its_inner_value() {
        assert!(Seq(1) < Seq(2));
        assert_eq!(Seq(5).max(Seq(3)), Seq(5));
    }

    #[test]
    fn seq_is_usable_as_a_set_key() {
        let mut seqs = HashSet::new();
        seqs.insert(Seq(1));

        assert!(seqs.contains(&Seq(1)));
        assert!(!seqs.contains(&Seq(2)));
    }

    #[test]
    fn seq_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&Seq(99));
    }
}
