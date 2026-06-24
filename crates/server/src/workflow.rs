//! Petgraph workflow validation: reachability, dead-ends, and cycle classification.
//!
//! Validates a [`Workflow`] JSON before it can run. Uses `has_path_connecting`
//! for reachability, `externals(Outgoing)` + self-loop check for dead-ends, and
//! `tarjan_scc` for cycle classification (allow only sanctioned SCCs). Never
//! uses `toposort` (which errors on intentional cycles). `max_steps` is the only
//! runtime termination guarantee.

use petgraph::Direction;
use petgraph::algo::{has_path_connecting, tarjan_scc};
use petgraph::graph::{DiGraph, NodeIndex};

use agentspaces_core::{CoreError, StateId, Workflow};

/// Validates a workflow's structural integrity before it can run.
///
/// Checks the workflow for an initial state, unreachable states, non-terminal
/// dead-ends, and unsanctioned cycles using petgraph algorithms.
///
/// # Errors
///
/// Returns [`CoreError::Workflow`] describing the first structural defect found.
pub fn validate(workflow: &Workflow) -> Result<(), CoreError> {
    let (graph, indices) = build_graph(workflow);

    let initial = find_initial(workflow)?;
    let initial_idx = indices[initial];

    check_reachability(&graph, initial_idx, workflow, &indices)?;
    check_dead_ends(&graph, workflow, &indices)?;
    check_cycles(&graph, workflow, &indices)?;

    Ok(())
}

/// Builds a directed graph from the workflow's states and edges.
fn build_graph(workflow: &Workflow) -> (DiGraph<(), ()>, Vec<NodeIndex>) {
    let mut graph = DiGraph::new();
    let indices: Vec<NodeIndex> = workflow.states.iter().map(|_| graph.add_node(())).collect();

    for edge in &workflow.edges {
        let from = state_index(workflow, &edge.from);
        let to = state_index(workflow, &edge.to);

        if let (Some(f), Some(t)) = (from, to) {
            graph.add_edge(indices[f], indices[t], ());
        }
    }

    (graph, indices)
}

/// Finds the index of the initial state in the workflow's state list.
fn find_initial(workflow: &Workflow) -> Result<usize, CoreError> {
    workflow
        .states
        .iter()
        .position(|s| s.initial)
        .ok_or_else(|| CoreError::Workflow("no initial state".to_owned()))
}

/// Checks that every state is reachable from the initial state.
fn check_reachability(
    graph: &DiGraph<(), ()>,
    initial_idx: NodeIndex,
    workflow: &Workflow,
    indices: &[NodeIndex],
) -> Result<(), CoreError> {
    for (i, state) in workflow.states.iter().enumerate() {
        if !has_path_connecting(graph, initial_idx, indices[i], None) {
            return Err(CoreError::Workflow(format!(
                "state '{}' is unreachable from initial",
                state.id,
            )));
        }
    }

    Ok(())
}

/// Checks for non-terminal dead-ends (states with no outgoing edges and not
/// marked terminal, or states whose only outgoing edge is a self-loop).
fn check_dead_ends(
    graph: &DiGraph<(), ()>,
    workflow: &Workflow,
    indices: &[NodeIndex],
) -> Result<(), CoreError> {
    for (i, state) in workflow.states.iter().enumerate() {
        if state.terminal {
            continue;
        }

        let idx = indices[i];
        let has_outgoing = graph
            .neighbors_directed(idx, Direction::Outgoing)
            .any(|neighbor| neighbor != idx);

        if !has_outgoing {
            return Err(CoreError::Workflow(format!(
                "state '{}' is a non-terminal dead-end",
                state.id,
            )));
        }
    }

    Ok(())
}

/// Checks for unsanctioned cycles using Tarjan's SCC algorithm.
///
/// An SCC of size > 1 that is not entirely composed of states where at least one
/// carries an edge labeled with a sanctioned cycle keyword is rejected.
fn check_cycles(
    graph: &DiGraph<(), ()>,
    workflow: &Workflow,
    indices: &[NodeIndex],
) -> Result<(), CoreError> {
    let sccs = tarjan_scc(graph);

    for scc in &sccs {
        if scc.len() <= 1 {
            continue;
        }

        let scc_state_ids: Vec<&StateId> = scc
            .iter()
            .filter_map(|idx| {
                indices
                    .iter()
                    .position(|ni| ni == idx)
                    .map(|pos| &workflow.states[pos].id)
            })
            .collect();

        let sanctioned = is_sanctioned_cycle(workflow, &scc_state_ids);

        if !sanctioned {
            let names: Vec<&str> = scc_state_ids.iter().map(|id| id.as_str()).collect();
            return Err(CoreError::Workflow(format!(
                "unsanctioned cycle among states: {}",
                names.join(", "),
            )));
        }
    }

    Ok(())
}

/// Determines whether a cycle is sanctioned (contains a `needs_rework` edge).
fn is_sanctioned_cycle(workflow: &Workflow, scc_ids: &[&StateId]) -> bool {
    workflow.edges.iter().any(|edge| {
        scc_ids.contains(&&edge.from) && scc_ids.contains(&&edge.to) && edge.on == "needs_rework"
    })
}

/// Returns the index of a state id within the workflow's state list.
fn state_index(workflow: &Workflow, id: &StateId) -> Option<usize> {
    workflow.states.iter().position(|s| s.id == *id)
}

#[cfg(test)]
mod tests {
    use super::validate;
    use agentspaces_core::{CoreError, StateId, WfEdge, WfState, Workflow, WorkflowId};

    fn role(name: &str) -> agentspaces_core::RoleId {
        agentspaces_core::RoleId::from(name)
    }

    fn dev_workflow() -> Workflow {
        Workflow {
            id: WorkflowId::from("dev"),
            states: vec![
                WfState {
                    id: StateId::from("intake"),
                    role: role("intake"),
                    initial: true,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("design"),
                    role: role("design"),
                    initial: false,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("dev"),
                    role: role("dev"),
                    initial: false,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("review"),
                    role: role("review"),
                    initial: false,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("ship"),
                    role: role("ship"),
                    initial: false,
                    terminal: true,
                },
            ],
            edges: vec![
                WfEdge {
                    from: StateId::from("intake"),
                    to: StateId::from("design"),
                    on: "done".to_owned(),
                },
                WfEdge {
                    from: StateId::from("design"),
                    to: StateId::from("dev"),
                    on: "done".to_owned(),
                },
                WfEdge {
                    from: StateId::from("dev"),
                    to: StateId::from("review"),
                    on: "done".to_owned(),
                },
                WfEdge {
                    from: StateId::from("review"),
                    to: StateId::from("ship"),
                    on: "done".to_owned(),
                },
                WfEdge {
                    from: StateId::from("review"),
                    to: StateId::from("dev"),
                    on: "needs_rework".to_owned(),
                },
            ],
            max_steps: 32,
        }
    }

    #[test]
    fn valid_dev_workflow_passes() {
        let result = validate(&dev_workflow());

        assert!(result.is_ok());
    }

    #[test]
    fn rejects_workflow_with_no_initial_state() {
        let workflow = Workflow {
            id: WorkflowId::from("bad"),
            states: vec![WfState {
                id: StateId::from("a"),
                role: role("a"),
                initial: false,
                terminal: true,
            }],
            edges: Vec::new(),
            max_steps: 8,
        };

        let result = validate(&workflow);

        assert!(matches!(result, Err(CoreError::Workflow(msg)) if msg.contains("no initial")));
    }

    #[test]
    fn rejects_unreachable_state() {
        let workflow = Workflow {
            id: WorkflowId::from("bad"),
            states: vec![
                WfState {
                    id: StateId::from("start"),
                    role: role("s"),
                    initial: true,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("end"),
                    role: role("e"),
                    initial: false,
                    terminal: true,
                },
                WfState {
                    id: StateId::from("island"),
                    role: role("i"),
                    initial: false,
                    terminal: true,
                },
            ],
            edges: vec![WfEdge {
                from: StateId::from("start"),
                to: StateId::from("end"),
                on: "done".to_owned(),
            }],
            max_steps: 8,
        };

        let result = validate(&workflow);

        assert!(matches!(result, Err(CoreError::Workflow(msg)) if msg.contains("unreachable")));
    }

    #[test]
    fn rejects_non_terminal_dead_end() {
        let workflow = Workflow {
            id: WorkflowId::from("bad"),
            states: vec![
                WfState {
                    id: StateId::from("start"),
                    role: role("s"),
                    initial: true,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("stuck"),
                    role: role("x"),
                    initial: false,
                    terminal: false,
                },
            ],
            edges: vec![WfEdge {
                from: StateId::from("start"),
                to: StateId::from("stuck"),
                on: "done".to_owned(),
            }],
            max_steps: 8,
        };

        let result = validate(&workflow);

        assert!(matches!(result, Err(CoreError::Workflow(msg)) if msg.contains("dead-end")));
    }

    #[test]
    fn rejects_unsanctioned_cycle() {
        let workflow = Workflow {
            id: WorkflowId::from("bad"),
            states: vec![
                WfState {
                    id: StateId::from("a"),
                    role: role("a"),
                    initial: true,
                    terminal: false,
                },
                WfState {
                    id: StateId::from("b"),
                    role: role("b"),
                    initial: false,
                    terminal: false,
                },
            ],
            edges: vec![
                WfEdge {
                    from: StateId::from("a"),
                    to: StateId::from("b"),
                    on: "done".to_owned(),
                },
                WfEdge {
                    from: StateId::from("b"),
                    to: StateId::from("a"),
                    on: "retry".to_owned(),
                },
            ],
            max_steps: 8,
        };

        let result = validate(&workflow);

        assert!(matches!(result, Err(CoreError::Workflow(msg)) if msg.contains("unsanctioned")));
    }

    #[test]
    fn allows_sanctioned_needs_rework_cycle() {
        let result = validate(&dev_workflow());

        assert!(result.is_ok());
    }
}
