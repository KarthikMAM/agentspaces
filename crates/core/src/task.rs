//! Task domain types: the unit of work a workflow runs over.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::workflow::{StateId, WorkflowId};

/// A single unit of work that runs one workflow to completion.
///
/// A task carries the filter facets the attention-queue UI ranks and groups by —
/// workflow, current state, and tags — plus the autopilot flag that decides
/// whether a provider permission request auto-approves or raises a gate card. It
/// holds no event history: the durable event log is the display source of truth,
/// queried separately through the [`crate::Store`] seam.
///
/// # Invariants
/// `workflow` is the [`crate::Workflow`] id this task runs, and `state` is the id
/// of the [`crate::WfState`] it currently occupies within that workflow.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    /// The task's stable [`TaskId`] identifier, unique across the store.
    pub id: TaskId,
    /// The human-readable title for this task, indexed for ⌘K task-by-title
    /// search.
    pub title: String,
    /// Free-form filter facets that the attention queue groups by. Tags are
    /// open-vocabulary user labels, not domain identifiers, so they stay raw
    /// `String`s rather than a newtype.
    pub tags: Vec<String>,
    /// When `true`, provider permission requests auto-approve without operator
    /// intervention; when `false`, they raise a gate card for the operator to
    /// answer.
    pub autopilot: bool,
    /// The [`WorkflowId`] of the workflow this task runs, referencing a
    /// [`crate::Workflow`] definition.
    pub workflow: WorkflowId,
    /// The [`StateId`] of the workflow state this task currently occupies within
    /// its workflow.
    pub state: StateId,
}

/// A stable, monotonic task identifier — the `tasks.task_id` rowid in the store.
///
/// A newtype over `i64` rather than a bare alias, so a task id can never be
/// silently swapped for a [`crate::StreamId`], a [`crate::Seq`], or a raw row
/// count at a call site. The inner value is public for direct construction from a
/// store rowid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TaskId(pub i64);

impl From<i64> for TaskId {
    fn from(value: i64) -> Self {
        Self(value)
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{Task, TaskId};
    use crate::test_support::assert_msgpack_round_trip;
    use crate::workflow::{StateId, WorkflowId};
    use std::collections::HashSet;

    /// Builds a representative [`Task`] with a non-default value in every field, so
    /// a dropped or transposed field surfaces in a round-trip or debug assertion
    /// rather than silently matching a default.
    fn sample_task() -> Task {
        Task {
            id: TaskId(42),
            title: "Add pagination".to_owned(),
            tags: vec!["backend".to_owned(), "api".to_owned()],
            autopilot: true,
            workflow: WorkflowId::from("dev"),
            state: StateId::from("design"),
        }
    }

    #[test]
    fn task_id_converts_from_i64() {
        let id: TaskId = 7_i64.into();

        assert_eq!(id, TaskId(7));
    }

    #[test]
    fn task_id_displays_its_inner_value() {
        assert_eq!(TaskId(7).to_string(), "7");
    }

    #[test]
    fn task_id_is_usable_as_a_set_key() {
        let mut ids = HashSet::new();
        ids.insert(TaskId(1));

        assert!(ids.contains(&TaskId(1)));
        assert!(!ids.contains(&TaskId(2)));
    }

    #[test]
    fn task_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&sample_task());
    }

    #[test]
    fn task_preserves_equality_on_clone() {
        let task = sample_task();

        assert_eq!(task.clone(), task);
    }

    #[test]
    fn task_debug_contains_title() {
        let task = sample_task();

        assert!(format!("{task:?}").contains("Add pagination"));
    }

    #[test]
    fn task_id_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&TaskId(99));
    }
}
