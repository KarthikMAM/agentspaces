//! Session domain types: the live-session handle and the stream identifier.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::role::RoleId;
use crate::task::TaskId;

/// A handle to one live ACP provider session owned by a normalizer task.
///
/// Correlates the provider-assigned session id back to the `(task, role)` the
/// normalizer is driving end-to-end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionHandle {
    /// The provider-assigned ACP session identifier, stable for the lifetime of
    /// the session. A raw `String` (not a newtype) because it mirrors the
    /// stable `Session::session_id() -> &str` seam contract `crates/acp`
    /// implements — the provider, not this domain, owns the identifier's shape.
    pub session_id: String,
    /// The [`TaskId`] of the task this session belongs to, correlating events
    /// back to their owning task.
    pub task: TaskId,
    /// The [`RoleId`] of the role being run in this session, identifying which
    /// persona is active.
    pub role: RoleId,
}

/// Identifies one event stream within a `(task, role)` session.
///
/// A newtype over `i64` rather than a bare alias, so a stream id can never be
/// silently swapped for a [`crate::Seq`], a [`TaskId`], or a raw row count at a
/// call site. A single session can fan out into parallel subagent streams; each
/// is demultiplexed by its own `StreamId`, correlated from the spawning
/// `toolCallId`, and per-stream ordering is recovered from the store's
/// `events(task_id, stream_id, seq)` index. The inner value is public for direct
/// construction from a store column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StreamId(pub i64);

impl From<i64> for StreamId {
    fn from(value: i64) -> Self {
        Self(value)
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{SessionHandle, StreamId};
    use crate::role::RoleId;
    use crate::task::TaskId;
    use crate::test_support::assert_msgpack_round_trip;
    use std::collections::HashSet;

    /// Builds a representative [`SessionHandle`] with a non-empty session id and
    /// distinct task/role, so a dropped field surfaces in a round-trip or debug
    /// assertion.
    fn sample_handle() -> SessionHandle {
        SessionHandle {
            session_id: "sess-abc".to_owned(),
            task: TaskId(3),
            role: RoleId::from("dev"),
        }
    }

    #[test]
    fn session_handle_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&sample_handle());
    }

    #[test]
    fn session_handle_preserves_equality_on_clone() {
        let handle = sample_handle();

        assert_eq!(handle.clone(), handle);
    }

    #[test]
    fn session_handle_debug_contains_session_id() {
        let handle = sample_handle();

        assert!(format!("{handle:?}").contains("sess-abc"));
    }

    #[test]
    fn stream_id_converts_from_i64() {
        let id: StreamId = 7_i64.into();

        assert_eq!(id, StreamId(7));
    }

    #[test]
    fn stream_id_displays_its_inner_value() {
        assert_eq!(StreamId(7).to_string(), "7");
    }

    #[test]
    fn stream_id_is_usable_as_a_set_key() {
        let mut ids = HashSet::new();
        ids.insert(StreamId(1));

        assert!(ids.contains(&StreamId(1)));
        assert!(!ids.contains(&StreamId(2)));
    }

    #[test]
    fn stream_id_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&StreamId(99));
    }
}
