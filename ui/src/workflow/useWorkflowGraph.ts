/**
 * Hook that builds the workflow graph nodes and edges for @xyflow/react.
 *
 * Converts the built-in dev workflow (JSON SCXML-style FSM) into nodes and
 * edges for the ReactFlow renderer. The workflow definition comes from the
 * server; a hardcoded default is used until the server provides one.
 */

import { useMemo } from "react";
import type { Node, Edge } from "@xyflow/react";

/** A workflow state definition. */
interface WorkflowState {
  readonly id: string;
  readonly label: string;
}

/** A workflow edge definition (transition). */
interface WorkflowEdge {
  readonly from: string;
  readonly to: string;
  readonly label?: string;
}

/** The return type of the useWorkflowGraph hook. */
interface WorkflowGraph {
  readonly nodes: Node[];
  readonly edges: Edge[];
}

/** The built-in dev workflow — states and transitions. */
const DEFAULT_STATES: WorkflowState[] = [
  { id: "intake", label: "Intake" },
  { id: "design", label: "Design" },
  { id: "dev", label: "Dev" },
  { id: "review", label: "Review" },
  { id: "ship", label: "Ship" },
];

/** Default workflow transitions matching the petgraph-validated dev workflow. */
const DEFAULT_EDGES: WorkflowEdge[] = [
  { from: "intake", to: "design" },
  { from: "design", to: "dev" },
  { from: "dev", to: "review" },
  { from: "review", to: "ship", label: "done" },
  { from: "review", to: "dev", label: "needs_rework" },
];

/**
 * Builds the workflow graph data for the ReactFlow renderer.
 *
 * Positions states in a horizontal flow layout. Returns stable references
 * via useMemo for render efficiency.
 *
 * @returns The nodes and edges arrays for ReactFlow.
 */
export function useWorkflowGraph(): WorkflowGraph {
  return useMemo(() => {
    const nodes: Node[] = DEFAULT_STATES.map((state, index) => ({
      id: state.id,
      position: { x: index * 160, y: 50 },
      data: { label: state.label },
      type: "default",
    }));

    const edges: Edge[] = DEFAULT_EDGES.map((edge, index) => ({
      id: `e-${index}`,
      source: edge.from,
      target: edge.to,
      label: edge.label,
      type: "default",
    }));

    return { nodes, edges };
  }, []);
}
