/**
 * Tests for workflow lens, notifications, and trust gradient modules.
 *
 * Verifies the workflow graph hook, notification store semantics, and trust
 * gradient mode selection. Mocks @xyflow/react to avoid DOM complexity.
 */

import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, fireEvent, act } from "@testing-library/react";
import { useWorkflowGraph } from "@/workflow/useWorkflowGraph";
import { Notifications } from "@/notify/Notifications";
import { TrustGradient } from "@/trust/TrustGradient";
import { useUiPrefsStore } from "@/store/uiPrefs";

// Mock @xyflow/react to avoid the heavy canvas rendering
vi.mock("@xyflow/react", () => ({
  ReactFlow: ({ nodes, onNodeClick }: {
    nodes: { id: string }[];
    onNodeClick?: (e: unknown, n: { id: string }) => void;
  }) => (
    <div data-testid="reactflow">
      {nodes.map((n: { id: string }) => (
        <div key={n.id} data-testid={`node-${n.id}`} onClick={(e) => onNodeClick?.(e, n)}>
          {n.id}
        </div>
      ))}
    </div>
  ),
}));

vi.mock("@xyflow/react/dist/style.css", () => ({}));

describe("useWorkflowGraph", () => {
  it("returns nodes for the default dev workflow", () => {
    let result: ReturnType<typeof useWorkflowGraph> | undefined;

    function TestComponent(): React.JSX.Element {
      result = useWorkflowGraph();

      return <></>;
    }

    render(<TestComponent />);

    expect(result?.nodes).toHaveLength(5);
    expect(result?.nodes.map((n) => n.id)).toEqual(["intake", "design", "dev", "review", "ship"]);
  });

  it("returns edges for the dev workflow transitions", () => {
    let result: ReturnType<typeof useWorkflowGraph> | undefined;

    function TestComponent(): React.JSX.Element {
      result = useWorkflowGraph();

      return <></>;
    }

    render(<TestComponent />);

    expect(result?.edges).toHaveLength(5);
    expect(result?.edges.some((e) => e.source === "review" && e.target === "dev")).toBe(true);
  });
});

describe("Notifications", () => {
  it("renders nothing when there are no notifications", () => {
    const { container } = render(<Notifications />);

    expect(container.innerHTML).toBe("");
  });
});

describe("TrustGradient", () => {
  beforeEach(() => {
    useUiPrefsStore.setState({
      theme: "primer-dark",
      density: "comfortable",
      trustMode: "supervising",
    });
  });

  it("renders three trust mode buttons", () => {
    render(<TrustGradient />);

    expect(screen.getByText("Watching")).toBeInTheDocument();
    expect(screen.getByText("Supervising")).toBeInTheDocument();
    expect(screen.getByText("Hands-off")).toBeInTheDocument();
  });

  it("highlights the current trust mode", () => {
    render(<TrustGradient />);

    const activeBtn = screen.getByText("Supervising");

    expect(activeBtn.getAttribute("aria-pressed")).toBe("true");
  });

  it("changes trust mode on click", () => {
    render(<TrustGradient />);

    act(() => {
      fireEvent.click(screen.getByText("Hands-off"));
    });

    expect(useUiPrefsStore.getState().trustMode).toBe("hands-off");
  });

  it("persists mode change to the store", () => {
    render(<TrustGradient />);

    act(() => {
      fireEvent.click(screen.getByText("Watching"));
    });

    expect(useUiPrefsStore.getState().trustMode).toBe("watching");
  });
});
