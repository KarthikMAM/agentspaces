//! Workflow domain types: the SCXML-style state machine a task runs.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::role::RoleId;

/// A workflow: an SCXML-style finite state machine a task runs to completion.
///
/// A first-class organizing primitive and a filter facet — never a board. The
/// `crates/server` engine validates a workflow with `petgraph` before running
/// it (reachability, no non-terminal dead-ends, only the sanctioned
/// `needs_rework` cycle), and `max_steps` is the only runtime termination
/// guarantee for that cycle.
///
/// # Invariants
/// `states` SHOULD contain exactly one [`WfState`] with `initial == true`; every
/// [`WfEdge::from`] and [`WfEdge::to`] SHOULD reference a state id present in
/// `states`. These invariants are enforced by the server-side validator, not by
/// this pure type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workflow {
    /// The workflow's stable [`WorkflowId`] (e.g. `"dev"`).
    pub id: WorkflowId,
    /// The states this workflow is composed of, each mapping to one [`RoleId`].
    pub states: Vec<WfState>,
    /// The legal transitions between states, each triggered by a
    /// [`crate::RunOutcome::outcome`] label.
    pub edges: Vec<WfEdge>,
    /// The maximum number of state transitions a run may take before it is
    /// force-terminated — the only runtime termination guarantee for a cyclic
    /// workflow.
    pub max_steps: u32,
}

/// One state in a workflow — a role the task occupies until it routes onward.
///
/// Each state maps to exactly one role. `initial` marks the single entry state
/// and `terminal` marks a state that legitimately ends the run; the distinction
/// lets the `crates/server` petgraph validator tell an intended terminal apart
/// from a non-terminal dead-end.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WfState {
    /// The state's [`StateId`], unique within its workflow (e.g. `"design"`).
    pub id: StateId,
    /// The [`RoleId`] of the role that runs while the task occupies this state.
    pub role: RoleId,
    /// Whether this is the workflow's single entry state, where every new task
    /// begins execution.
    pub initial: bool,
    /// Whether reaching this state legitimately ends the run, distinguishing an
    /// intended terminal from a non-terminal dead-end.
    pub terminal: bool,
}

/// One legal transition between two workflow states.
///
/// Edges are the legal routes a task may take; the orchestrator picks an edge by
/// matching a completed role's outcome label against `on` (e.g. `"done"` /
/// `"needs_rework"`); see [`crate::RunOutcome::outcome`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WfEdge {
    /// The [`StateId`] of the source state this edge departs from.
    pub from: StateId,
    /// The [`StateId`] of the destination state this edge leads to.
    pub to: StateId,
    /// The outcome label that triggers this transition.
    ///
    /// Deliberately a raw `String`, NOT an id newtype, even though `from`/`to`
    /// are [`StateId`]s: this label is matched for equality against
    /// [`crate::RunOutcome::outcome`], which lives in the stability-confined
    /// `RoleRunner` seam (`crates/mcp`/`crates/acp` consume it). The routing
    /// invariant `run_outcome.outcome == edge.on` requires both ends to share
    /// one type, so the outcome/route label is the single domain identifier left
    /// a raw `String` by design — every other workflow/state id is a newtype.
    pub on: String,
}

/// A stable workflow identifier (e.g. `"dev"`).
///
/// A newtype over `String` so a workflow id cannot be confused with an arbitrary
/// string — or with a [`StateId`] — at a call site. The inner value is public
/// for direct construction and comparison.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkflowId(pub String);

impl WorkflowId {
    /// Borrows the identifier as a string slice for comparison and lookup; never
    /// empty for a well-formed workflow.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for WorkflowId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for WorkflowId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Display for WorkflowId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A stable workflow-state identifier (e.g. `"design"`).
///
/// A newtype over `String` so a state id cannot be confused with an arbitrary
/// string — or with a [`WorkflowId`] — at a call site. The inner value is public
/// for direct construction and comparison.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StateId(pub String);

impl StateId {
    /// Borrows the identifier as a string slice for comparison and lookup; never
    /// empty for a well-formed state.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for StateId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for StateId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Display for StateId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{StateId, WfEdge, WfState, Workflow, WorkflowId};
    use crate::role::RoleId;
    use crate::test_support::assert_msgpack_round_trip;
    use std::collections::HashSet;

    /// Builds the canonical two-state `dev` workflow (`design → ship` on `done`)
    /// with one initial state, one terminal state, and one edge, so a round-trip
    /// or debug assertion covers the nested state and edge vectors.
    fn dev_workflow() -> Workflow {
        Workflow {
            id: WorkflowId::from("dev"),
            states: vec![
                WfState {
                    id: StateId::from("design"),
                    role: RoleId::from("design"),
                    initial: true,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("ship"),
                    role: RoleId::from("ship"),
                    initial: false,
                    terminal: true,
                },
            ],
            edges: vec![WfEdge {
                from: StateId::from("design"),
                to: StateId::from("ship"),
                on: "done".to_owned(),
            }],
            max_steps: 16,
        }
    }

    #[test]
    fn workflow_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&dev_workflow());
    }

    #[test]
    fn workflow_preserves_equality_on_clone() {
        let workflow = dev_workflow();

        assert_eq!(workflow.clone(), workflow);
    }

    #[test]
    fn workflow_debug_contains_id() {
        let workflow = dev_workflow();

        assert!(format!("{workflow:?}").contains("dev"));
    }

    #[test]
    fn wf_state_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&WfState {
            id: StateId::from("review"),
            role: RoleId::from("review"),
            initial: false,
            terminal: false,
        });
    }

    #[test]
    fn wf_edge_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&WfEdge {
            from: StateId::from("review"),
            to: StateId::from("design"),
            on: "needs_rework".to_owned(),
        });
    }

    #[test]
    fn workflow_id_converts_from_owned_and_borrowed_strings() {
        let from_owned: WorkflowId = "dev".to_owned().into();
        let from_borrowed: WorkflowId = "dev".into();

        assert_eq!(from_owned, from_borrowed);
    }

    #[test]
    fn workflow_id_exposes_its_text_and_displays_it() {
        let id = WorkflowId::from("dev");

        assert_eq!(id.as_str(), "dev");
        assert_eq!(id.to_string(), "dev");
    }

    #[test]
    fn workflow_id_is_usable_as_a_set_key() {
        let mut ids = HashSet::new();
        ids.insert(WorkflowId::from("dev"));

        assert!(ids.contains(&WorkflowId::from("dev")));
        assert!(!ids.contains(&WorkflowId::from("ship")));
    }

    #[test]
    fn workflow_id_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&WorkflowId::from("dev"));
    }

    #[test]
    fn workflow_id_preserves_equality_on_clone() {
        let id = WorkflowId::from("dev");

        assert_eq!(id.clone(), id);
    }

    #[test]
    fn workflow_id_debug_contains_value() {
        let id = WorkflowId::from("dev");

        assert!(format!("{id:?}").contains("dev"));
    }

    #[test]
    fn state_id_converts_from_owned_and_borrowed_strings() {
        let from_owned: StateId = "design".to_owned().into();
        let from_borrowed: StateId = "design".into();

        assert_eq!(from_owned, from_borrowed);
    }

    #[test]
    fn state_id_exposes_its_text_and_displays_it() {
        let id = StateId::from("design");

        assert_eq!(id.as_str(), "design");
        assert_eq!(id.to_string(), "design");
    }

    #[test]
    fn state_id_is_usable_as_a_set_key() {
        let mut ids = HashSet::new();
        ids.insert(StateId::from("design"));

        assert!(ids.contains(&StateId::from("design")));
        assert!(!ids.contains(&StateId::from("ship")));
    }

    #[test]
    fn state_id_round_trips_through_msgpack() {
        assert_msgpack_round_trip(&StateId::from("design"));
    }

    #[test]
    fn state_id_preserves_equality_on_clone() {
        let id = StateId::from("design");

        assert_eq!(id.clone(), id);
    }

    #[test]
    fn state_id_debug_contains_value() {
        let id = StateId::from("design");

        assert!(format!("{id:?}").contains("design"));
    }
}
