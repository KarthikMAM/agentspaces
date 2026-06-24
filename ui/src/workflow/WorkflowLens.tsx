/**
 * Workflow-as-Lens view — renders the workflow graph as a filter facet.
 *
 * Renders workflow states as nodes and edges using @xyflow/react. Clicking a
 * state node sets the workflow filter facet. The workflow is a LENS over the
 * data, NOT a board.
 */

import { useCallback, useMemo, memo } from "react";
import { ReactFlow, type Node, type Edge } from "@xyflow/react";
import { useFilterStore } from "@/store/filter";
import { useWorkflowGraph } from "@/workflow/useWorkflowGraph";

import "@xyflow/react/dist/style.css";

/**
 * The workflow lens component.
 *
 * Renders the workflow graph and provides click-to-filter on state nodes.
 * The active filter state is highlighted.
 *
 * @returns The rendered workflow graph view.
 */
export const WorkflowLens = memo(function WorkflowLens(): React.JSX.Element {
  const { nodes, edges } = useWorkflowGraph();
  const activeState = useFilterStore((s) => s.filter.state);
  const setState = useFilterStore((s) => s.setState);

  const handleNodeClick = useCallback(
    (_event: React.MouseEvent, node: Node): void => {
      const clickedState = node.id;
      const nextState =
        clickedState === activeState ? undefined : clickedState;

      setState(nextState);
    },
    [activeState, setState],
  );

  const styledNodes = useMemo((): Node[] => {
    return nodes.map((node) => ({
      ...node,
      className: node.id === activeState
        ? "rounded-md border-2 border-[var(--primary)] bg-[var(--primary)]"
          + " text-[var(--primary-foreground)] px-3 py-2 text-xs"
        : "rounded-md border border-[var(--border)] bg-[var(--card)]"
          + " text-[var(--card-foreground)] px-3 py-2 text-xs",
    }));
  }, [nodes, activeState]);

  const styledEdges = useMemo((): Edge[] => {
    return edges.map((edge) => ({
      ...edge,
      className: "stroke-[var(--muted-foreground)]",
    }));
  }, [edges]);

  return (
    <div className="h-64 w-full rounded border border-border bg-card">
      <ReactFlow
        nodes={styledNodes}
        edges={styledEdges}
        onNodeClick={handleNodeClick}
        fitView
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        proOptions={{ hideAttribution: true }}
      />
    </div>
  );
});
