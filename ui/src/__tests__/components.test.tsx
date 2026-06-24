/**
 * Tests for Feed, Card, GateCard, App, CommandPalette, and Notifications.
 *
 * Uses @testing-library/react with mocked heavy libs. Notifications use
 * a mocked virtualizer that returns all items as visible.
 */

import { describe, it, expect, vi, beforeEach } from "vitest";
import { render, screen, fireEvent, act } from "@testing-library/react";
import { App } from "@/App";
import { Feed } from "@/feed/Feed";
import { CardItem } from "@/feed/Card";
import { GateCard } from "@/gate/GateCard";
import { CommandPalette } from "@/cmdk/CommandPalette";
import { useEventsStore } from "@/store/events";
import type { Event } from "@/types";

import { mockFetch, makeEvent } from "@/test-setup";

vi.mock("streamdown", () => ({
  Streamdown: ({ children }: { children: string }) => (
    <div data-testid="streamdown">{children}</div>
  ),
}));

vi.mock("@git-diff-view/react", () => ({
  DiffView: () => <div data-testid="git-diff-view">diff-rendered</div>,
  DiffModeEnum: { Split: 3 },
  DiffFile: { createInstance: (opts: unknown) => opts },
}));

describe("CardItem", () => {
  it("renders the event title", () => {
    render(<CardItem event={makeEvent(1)} />);

    expect(screen.getByText("Event 1")).toBeInTheDocument();
  });

  it("expands on click to show summary", () => {
    render(<CardItem event={makeEvent(1)} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("A summary")).toBeInTheDocument();
  });

  it("toggles aria-expanded attribute", () => {
    render(<CardItem event={makeEvent(1)} />);

    const button = screen.getByRole("button");

    expect(button.getAttribute("aria-expanded")).toBe("false");

    fireEvent.click(button);

    expect(button.getAttribute("aria-expanded")).toBe("true");
  });
});

describe("GateCard", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("renders allow and cancel buttons", () => {
    render(<GateCard event={makeEvent(1, "Gate")} />);

    expect(screen.getByText("Allow")).toBeInTheDocument();
    expect(screen.getByText("Cancel")).toBeInTheDocument();
  });

  it("posts allow decision on click", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    render(<GateCard event={makeEvent(5, "Gate")} />);

    await act(async () => {
      fireEvent.click(screen.getByText("Allow"));
    });

    expect(mockFetch).toHaveBeenCalledWith(
      "/gate/5",
      expect.objectContaining({ method: "POST" }),
    );
  });

  it("shows success message after submission", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    render(<GateCard event={makeEvent(1, "Gate")} />);

    await act(async () => {
      fireEvent.click(screen.getByText("Allow"));
    });

    expect(screen.getByText("Decision submitted.")).toBeInTheDocument();
  });
});

describe("Feed", () => {
  beforeEach(() => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
    });
  });

  it("renders empty when no events", () => {
    const { container } = render(<Feed />);

    expect(container.querySelector(".relative.w-full")).toBeInTheDocument();
  });

  it("renders the virtual container when events are present", () => {
    useEventsStore.setState({
      events: [makeEvent(1), makeEvent(2)],
      liveCards: [],
      hasMore: true,
      loading: false,
    });

    const { container } = render(<Feed />);

    const virtualContainer = container.querySelector(".relative.w-full");
    expect(virtualContainer).toBeInTheDocument();
    expect(virtualContainer?.getAttribute("style")).toContain("--virtual-h:");
  });
});

describe("CommandPalette", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("renders nothing when closed", () => {
    const { container } = render(<CommandPalette />);

    expect(container.innerHTML).toBe("");
  });

  it("opens on Ctrl+K", () => {
    render(<CommandPalette />);

    fireEvent.keyDown(document, { key: "k", ctrlKey: true });

    expect(screen.getByTestId("palette-input")).toBeInTheDocument();
  });

  it("closes on backdrop click", () => {
    render(<CommandPalette />);

    fireEvent.keyDown(document, { key: "k", ctrlKey: true });

    const backdrop = document.querySelector('[role="presentation"]');
    expect(backdrop).not.toBeNull();
    fireEvent.click(backdrop as Element);

    expect(
      screen.queryByTestId("palette-input"),
    ).not.toBeInTheDocument();
  });

  it("opens on Meta+K", () => {
    render(<CommandPalette />);

    fireEvent.keyDown(document, { key: "k", metaKey: true });

    expect(screen.getByTestId("palette-input")).toBeInTheDocument();
  });
});

describe("App", () => {
  beforeEach(() => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
    });
  });

  it("renders without crashing", () => {
    const { container } = render(<App />);

    expect(container.querySelector("main")).toBeInTheDocument();
  });
});

describe("CardItem — rich rendering paths", () => {
  it("renders markdown content when raw is non-empty", () => {
    const event = makeEvent(1);
    const withRaw: Event = {
      ...event,
      card: { ...event.card, raw: "Hello **bold**" },
    };

    render(<CardItem event={withRaw} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText(/Hello/)).toBeInTheDocument();
  });

  it("renders ToolCall diff body when expanded", () => {
    const event: Event = {
      ...makeEvent(1, "ToolCall"),
      card: {
        kind: "ToolCall",
        title: "Edit file",
        summary: "Changed",
        tool: {
          name: "write",
          kind: "Diff",
          path: "src/index.ts",
          language: undefined,
        },
        status: "Completed",
        raw: "+added line\n-removed line",
      },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("src/index.ts")).toBeInTheDocument();
  });

  it("renders ToolCall code body when expanded", () => {
    const event: Event = {
      ...makeEvent(1, "ToolCall"),
      card: {
        kind: "ToolCall",
        title: "Run code",
        summary: "Output",
        tool: {
          name: "shell",
          kind: "Code",
          path: undefined,
          language: "bash",
        },
        status: "Completed",
        raw: "echo hello",
      },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("echo hello")).toBeInTheDocument();
    expect(screen.getByText("bash")).toBeInTheDocument();
  });

  it("renders ToolCall other kind with summary fallback", () => {
    const event: Event = {
      ...makeEvent(1, "ToolCall"),
      card: {
        kind: "ToolCall",
        title: "Other tool",
        summary: "Something happened",
        tool: {
          name: "other",
          kind: "Other",
          path: undefined,
          language: undefined,
        },
        status: "Completed",
        raw: "",
      },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("Something happened")).toBeInTheDocument();
  });

  it("renders ToolCall other kind with tool name when no summary", () => {
    const event: Event = {
      ...makeEvent(1, "ToolCall"),
      card: {
        kind: "ToolCall",
        title: "Other tool",
        summary: undefined,
        tool: {
          name: "custom-tool",
          kind: "Other",
          path: undefined,
          language: undefined,
        },
        status: "Completed",
        raw: "",
      },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("Tool: custom-tool")).toBeInTheDocument();
  });

  it("renders Gate card body via CardItem expand", () => {
    const event: Event = {
      ...makeEvent(1, "Gate"),
      card: {
        kind: "Gate",
        title: "Permission gate",
        summary: "Allow shell?",
        tool: undefined,
        status: "Pending",
        raw: "",
      },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(screen.getByText("Allow")).toBeInTheDocument();
    expect(screen.getByText("Cancel")).toBeInTheDocument();
  });

  it("renders status dot with InProgress color", () => {
    const event: Event = {
      ...makeEvent(1),
      card: { ...makeEvent(1).card, status: "InProgress" },
    };

    const { container } = render(<CardItem event={event} />);

    expect(container.querySelector(".bg-primary")).toBeInTheDocument();
  });

  it("renders status dot with Failed color", () => {
    const event: Event = {
      ...makeEvent(1),
      card: { ...makeEvent(1).card, status: "Failed" },
    };

    const { container } = render(<CardItem event={event} />);

    expect(
      container.querySelector(".bg-destructive"),
    ).toBeInTheDocument();
  });

  it("renders status dot with Pending color (fallback)", () => {
    const event: Event = {
      ...makeEvent(1),
      card: { ...makeEvent(1).card, status: "Pending" },
    };

    const { container } = render(<CardItem event={event} />);

    expect(
      container.querySelector(".bg-muted-foreground"),
    ).toBeInTheDocument();
  });

  it("renders no-additional-content for empty raw and no summary", () => {
    const event: Event = {
      ...makeEvent(1),
      card: { ...makeEvent(1).card, summary: undefined, raw: "" },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(
      screen.getByText("No additional content."),
    ).toBeInTheDocument();
  });

  it("renders ToolCall with tool=undefined as empty content", () => {
    const event: Event = {
      ...makeEvent(1, "ToolCall"),
      card: {
        kind: "ToolCall",
        title: "No tool",
        summary: undefined,
        tool: undefined,
        status: "Completed",
        raw: "",
      },
    };

    render(<CardItem event={event} />);

    fireEvent.click(screen.getByRole("button"));

    expect(
      screen.getByText("No additional content."),
    ).toBeInTheDocument();
  });
});

describe("Notifications rendering", () => {
  it("renders notification items when present", async () => {
    const { useNotifications } = await import(
      "@/notify/useNotifications"
    );

    function TestNotify(): React.JSX.Element {
      const { notify } = useNotifications();

      return (
        <button
          onClick={() => notify({ title: "Gate", priority: "high" })}
        >
          Add
        </button>
      );
    }

    const { Notifications } = await import("@/notify/Notifications");

    render(
      <>
        <TestNotify />
        <Notifications />
      </>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("Add"));
    });

    const container = document.querySelector(".relative");
    expect(container).toBeInTheDocument();
    expect(container?.getAttribute("style")).toContain("--list-h:");
  });

  it("dismisses notifications via the store clearAll", async () => {
    vi.useFakeTimers();
    const { useNotifications } = await import(
      "@/notify/useNotifications"
    );

    function TestNotify(): React.JSX.Element {
      const { notify, clearAll } = useNotifications();

      return (
        <>
          <button onClick={() => clearAll()}>Clear</button>
          <button
            onClick={() =>
              notify({ title: "Dismiss me", priority: "high" })
            }
          >
            Add
          </button>
        </>
      );
    }

    const { Notifications } = await import("@/notify/Notifications");

    render(
      <>
        <TestNotify />
        <Notifications />
      </>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("Clear"));
    });

    await act(async () => {
      fireEvent.click(screen.getByText("Add"));
    });

    const container = document.querySelector(".relative");
    expect(container).toBeInTheDocument();

    await act(async () => {
      fireEvent.click(screen.getByText("Clear"));
    });

    expect(
      document.querySelector(
        ".fixed.bottom-4.right-4",
      ),
    ).not.toBeInTheDocument();
    vi.useRealTimers();
  });
});
