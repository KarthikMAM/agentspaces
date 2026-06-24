//! Card construction, text extraction, and durability classification.
//!
//! Normalizes raw ACP `SessionUpdate` variants into the unified [`Card`] schema.
//! Each builder produces one card kind; [`is_durable`] classifies whether a card
//! enters Path B (the single-writer store) or stays ephemeral on Path A only.

use agent_client_protocol::schema::v1::{ContentBlock, ContentChunk, ToolCall, ToolCallUpdate};
use agentspaces_core::{Card, CardStatus, EventKind, ToolCard, ToolKind};

/// Maximum title length in bytes before truncation.
const MAX_TITLE: usize = 80;

/// Builds a [`Card`] for an agent text chunk (Path A ephemeral).
///
/// # Parameters
/// - `text`: the extracted text content (owned, zero-copy from notification).
///
/// # Returns
/// A card with `EventKind::AgentText` carrying the text as raw bytes.
pub(crate) fn build_text_card(text: String) -> Card {
    let title = truncate_title(&text);

    Card {
        kind: EventKind::AgentText,
        title,
        summary: None,
        tool: None,
        status: CardStatus::Completed,
        raw: text.into_bytes(),
    }
}

/// Builds a [`Card`] for an agent thinking chunk (Path A ephemeral).
///
/// # Parameters
/// - `text`: the extracted thinking content (owned, zero-copy from notification).
///
/// # Returns
/// A card with `EventKind::Thinking` carrying the text as raw bytes.
pub(crate) fn build_thinking_card(text: String) -> Card {
    let title = truncate_title(&text);

    Card {
        kind: EventKind::Thinking,
        title,
        summary: None,
        tool: None,
        status: CardStatus::Completed,
        raw: text.into_bytes(),
    }
}

/// Builds a [`Card`] for a tool-call initiation (durable).
///
/// # Parameters
/// - `tool_call`: the ACP tool-call payload.
///
/// # Returns
/// A card with `EventKind::ToolCall` and `CardStatus::InProgress`.
pub(crate) fn build_tool_call_card(tool_call: &ToolCall) -> Card {
    Card {
        kind: EventKind::ToolCall,
        title: tool_call.title.clone(),
        summary: None,
        tool: Some(ToolCard {
            name: tool_call.title.clone(),
            kind: ToolKind::Other,
            path: None,
            language: None,
        }),
        status: CardStatus::InProgress,
        raw: Vec::new(),
    }
}

/// Builds a [`Card`] for a tool-call progress update (durable).
///
/// # Parameters
/// - `update`: the ACP tool-call update payload.
///
/// # Returns
/// A card with `EventKind::ToolCall` and `ToolKind::Output`.
pub(crate) fn build_tool_update_card(update: &ToolCallUpdate) -> Card {
    let name = update.fields.title.clone().unwrap_or_default();

    Card {
        kind: EventKind::ToolCall,
        title: name.clone(),
        summary: None,
        tool: Some(ToolCard {
            name,
            kind: ToolKind::Output,
            path: None,
            language: None,
        }),
        status: CardStatus::InProgress,
        raw: Vec::new(),
    }
}

/// Builds a status [`Card`] for plan updates or unknown variants (durable).
///
/// # Parameters
/// - `description`: a human-readable description of the status event.
///
/// # Returns
/// A card with `EventKind::Status`.
pub(crate) fn build_status_card(description: &str) -> Card {
    Card {
        kind: EventKind::Status,
        title: truncate_title(description),
        summary: Some(description.to_owned()),
        tool: None,
        status: CardStatus::Completed,
        raw: Vec::new(),
    }
}

/// Builds a gate [`Card`] emitted when autopilot=false and a permission request
/// arrives (durable, rendered as a decision surface in the UI).
///
/// # Parameters
/// - `description`: the permission request description shown to the operator.
///
/// # Returns
/// A card with `EventKind::Gate` and `CardStatus::Pending`.
pub(crate) fn build_gate_card(description: &str) -> Card {
    Card {
        kind: EventKind::Gate,
        title: truncate_title(description),
        summary: Some(description.to_owned()),
        tool: None,
        status: CardStatus::Pending,
        raw: Vec::new(),
    }
}

/// Extracts the text content from a [`ContentChunk`], consuming it by value.
///
/// # Parameters
/// - `chunk`: the content chunk to extract text from.
///
/// # Returns
/// The text string if the chunk contains text, or an empty string otherwise.
pub(crate) fn extract_text(chunk: ContentChunk) -> String {
    match chunk.content {
        ContentBlock::Text(text) => text.text,
        _ => String::new(),
    }
}

/// Truncates text to a short title (max 80 bytes) on a char boundary.
///
/// # Parameters
/// - `text`: the source text to truncate.
///
/// # Returns
/// The text unchanged if it fits, or a truncated version with an ellipsis.
#[must_use]
pub fn truncate_title(text: &str) -> String {
    if text.len() <= MAX_TITLE {
        return text.to_owned();
    }

    let end = text.floor_char_boundary(MAX_TITLE);

    format!("{}…", &text[..end])
}

/// Reports whether a card represents a durable event (persisted to the store).
///
/// Token-level text chunks and thinking are ephemeral (Path A only); sealed
/// comments, tool calls, gates, checkpoints, and status changes are durable.
///
/// # Parameters
/// - `card`: the card to classify.
///
/// # Returns
/// `true` if the card enters Path B (the durable writer channel).
#[must_use]
pub fn is_durable(card: &Card) -> bool {
    matches!(
        card.kind,
        EventKind::Comment
            | EventKind::ToolCall
            | EventKind::Gate
            | EventKind::Checkpoint
            | EventKind::Status
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::v1::{TextContent, ToolCallUpdateFields};

    #[test]
    fn truncate_title_leaves_short_text_unchanged() {
        let short = "hello world";

        assert_eq!(truncate_title(short), short);
    }

    #[test]
    fn truncate_title_truncates_long_text_with_ellipsis() {
        let long = "a".repeat(100);

        let truncated = truncate_title(&long);

        assert!(truncated.len() <= 83);
        assert!(truncated.ends_with('…'));
    }

    #[test]
    fn truncate_title_handles_multibyte_boundary() {
        // 'é' is 2 bytes; 50 of them = 100 bytes > MAX_TITLE (80)
        let text = "é".repeat(50);

        let truncated = truncate_title(&text);

        assert!(truncated.ends_with('…'));
        assert!(truncated.is_char_boundary(truncated.len()));
    }

    #[test]
    fn build_text_card_produces_agent_text_kind_with_raw_bytes() {
        let card = build_text_card("hello".to_owned());

        assert_eq!(card.kind, EventKind::AgentText);
        assert_eq!(card.title, "hello");
        assert_eq!(card.raw, b"hello");
    }

    #[test]
    fn build_thinking_card_produces_thinking_kind() {
        let card = build_thinking_card("reasoning step".to_owned());

        assert_eq!(card.kind, EventKind::Thinking);
        assert_eq!(card.raw, b"reasoning step");
    }

    #[test]
    fn build_tool_call_card_uses_title_from_tool_call() {
        let tc = ToolCall::new("tc-1", "fs_write");

        let card = build_tool_call_card(&tc);

        assert_eq!(card.kind, EventKind::ToolCall);
        assert_eq!(card.title, "fs_write");
        assert_eq!(card.tool.as_ref().map(|t| t.kind), Some(ToolKind::Other));
    }

    #[test]
    fn build_tool_update_card_uses_title_from_fields() {
        let mut fields = ToolCallUpdateFields::default();
        fields.title = Some("reading file".to_owned());
        let update = ToolCallUpdate::new("tc-1", fields);

        let card = build_tool_update_card(&update);

        assert_eq!(card.title, "reading file");
        assert_eq!(card.tool.as_ref().map(|t| t.kind), Some(ToolKind::Output));
    }

    #[test]
    fn build_tool_update_card_defaults_to_empty_when_no_title() {
        let update = ToolCallUpdate::new("tc-1", ToolCallUpdateFields::default());

        let card = build_tool_update_card(&update);

        assert_eq!(card.title, "");
    }

    #[test]
    fn build_status_card_produces_status_kind_with_summary() {
        let card = build_status_card("plan updated");

        assert_eq!(card.kind, EventKind::Status);
        assert_eq!(card.summary, Some("plan updated".to_owned()));
    }

    #[test]
    fn build_gate_card_produces_gate_kind_with_pending_status() {
        let card = build_gate_card("write /etc/passwd");

        assert_eq!(card.kind, EventKind::Gate);
        assert_eq!(card.status, CardStatus::Pending);
        assert_eq!(card.summary, Some("write /etc/passwd".to_owned()));
    }

    #[test]
    fn extract_text_returns_text_from_text_content_block() {
        let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new("hello world")));

        let text = extract_text(chunk);

        assert_eq!(text, "hello world");
    }

    #[test]
    fn extract_text_returns_empty_for_non_text_content_block() {
        use agent_client_protocol::schema::v1::ImageContent;

        let chunk = ContentChunk::new(ContentBlock::Image(ImageContent::new("data", "image/png")));

        let text = extract_text(chunk);

        assert_eq!(text, "");
    }

    #[test]
    fn is_durable_true_for_tool_calls_and_status() {
        let tool = Card {
            kind: EventKind::ToolCall,
            title: "x".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        };

        assert!(is_durable(&tool));
        assert!(is_durable(&build_status_card("x")));
    }

    #[test]
    fn is_durable_true_for_gate_and_checkpoint() {
        let gate = build_gate_card("x");
        let checkpoint = Card {
            kind: EventKind::Checkpoint,
            title: "x".to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        };

        assert!(is_durable(&gate));
        assert!(is_durable(&checkpoint));
    }

    #[test]
    fn is_durable_false_for_ephemeral_kinds() {
        let text = build_text_card("x".to_owned());
        let thinking = build_thinking_card("x".to_owned());

        assert!(!is_durable(&text));
        assert!(!is_durable(&thinking));
    }
}
