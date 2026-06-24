//! Shared fixture builders for the store integration tests.
//!
//! The concurrency and staging-liveness suites both seed tasks and write events;
//! consolidating the `NewTask` / `WriteCmd` builders here keeps one definition of
//! each fixture, so a schema change touches one place instead of every suite.
//!
//! The builders are `pub(crate)`: each suite is its own integration-test crate
//! that includes this module via `mod common;`, so crate-visibility (not `pub`)
//! is the correct surface and keeps the `unreachable_pub` lint satisfied.

use agentspaces_core::{Card, CardStatus, EventKind, StreamId, TaskId, WriteCmd};
use store::NewTask;

/// Builds a `NewTask` for the given workflow and state — one `api` tag,
/// autopilot off, and an epoch-zero last-activity so any idle window archives it.
pub(crate) fn new_task(workflow: &str, state: &str) -> NewTask {
    NewTask {
        title: workflow.to_owned(),
        tags: vec!["api".to_owned()],
        autopilot: false,
        workflow: workflow.to_owned(),
        state: state.to_owned(),
        updated_micros: 0,
    }
}

/// Builds a completed `AgentText` `WriteCmd` on stream 0 of task 1, with `title`
/// indexed into `events_fts` and an optional raw `body` the writer addresses.
pub(crate) fn write_cmd(title: &str, body: Option<Vec<u8>>) -> WriteCmd {
    WriteCmd {
        task: TaskId(1),
        stream_id: StreamId(0),
        parent_stream: None,
        stream_seq: 0,
        ts_micros: 0,
        card: Card {
            kind: EventKind::AgentText,
            title: title.to_owned(),
            summary: None,
            tool: None,
            status: CardStatus::Completed,
            raw: Vec::new(),
        },
        body,
    }
}
