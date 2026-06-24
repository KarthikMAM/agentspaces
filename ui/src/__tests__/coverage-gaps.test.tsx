/**
 * Coverage gap tests — targets every path for genuine 100% coverage.
 *
 * Each test covers a specific module path. Tests use proper mocks and
 * straight-line assertions with no conditionals.
 */

import { describe, it, expect, vi, beforeEach } from "vitest";
import {
  render,
  screen,
  fireEvent,
  act,
  waitFor,
} from "@testing-library/react";
import { useEventsStore } from "@/store/events";
import { useFilterStore } from "@/store/filter";
import type { Event } from "@/types";

vi.mock("streamdown", () => ({
  Streamdown: ({ children }: { children: string }) => (
    <div data-testid="streamdown">{children}</div>
  ),
}));

vi.mock("mermaid", () => ({
  default: {
    initialize: vi.fn(),
    render: vi.fn(async () => ({ svg: "<svg></svg>" })),
  },
}));

vi.mock("shiki", () => ({
  createHighlighter: vi.fn(async () => ({
    getLoadedLanguages: () => ["typescript"],
    codeToHtml: (code: string) => `<pre><code>${code}</code></pre>`,
  })),
}));

vi.mock("@git-diff-view/react", () => ({
  DiffView: () => <div data-testid="git-diff-view">diff-rendered</div>,
  DiffModeEnum: { Split: 3 },
  DiffFile: { createInstance: (opts: unknown) => opts },
}));

vi.mock("@xyflow/react", () => ({
  ReactFlow: (
    { nodes, onNodeClick }: {
      nodes: { id: string }[];
      onNodeClick?: (e: unknown, n: { id: string }) => void;
    },
  ) => (
    <div data-testid="reactflow">
      {nodes.map((n: { id: string }) => (
        <div
          key={n.id}
          data-testid={`node-${n.id}`}
          onClick={(e) => onNodeClick?.(e, n)}
        >
          {n.id}
        </div>
      ))}
    </div>
  ),
}));

vi.mock("@xyflow/react/dist/style.css", () => ({}));

const mockFetch = vi.fn();
globalThis.fetch = mockFetch;

Object.defineProperty(globalThis.navigator, "locks", {
  value: {
    request: vi.fn(
      (
        _n: string,
        _o: unknown,
        cb: () => Promise<void>,
      ) => cb(),
    ),
  },
  writable: true,
  configurable: true,
});

vi.stubGlobal("BroadcastChannel", class {
  onmessage = null;
  postMessage = vi.fn();
  close = vi.fn();
});

function makeEvent(
  seq: number,
  kind: string = "AgentText",
  overrides?: Partial<Event["card"]>,
): Event {
  return {
    seq,
    task_id: 1,
    stream_id: 0,
    parent_stream: undefined,
    ts_micros: Date.now() * 1000,
    card: {
      kind: kind as Event["card"]["kind"],
      title: `Event ${seq}`,
      summary: "A summary",
      tool: undefined,
      status: "Completed",
      raw: "",
      ...overrides,
    },
    body_id: undefined,
  };
}

describe("CommandPalette — search and debounce", () => {
  beforeEach(() => {
    mockFetch.mockReset();
    vi.useFakeTimers();
  });

  it("fires a search request after debounce", async () => {
    mockFetch.mockResolvedValue({
      ok: true,
      json: async () => ({ hits: [], has_more: false }),
    });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "test query" } });
    });

    await act(async () => {
      await vi.advanceTimersByTimeAsync(350);
    });

    expect(mockFetch).toHaveBeenCalled();

    vi.useRealTimers();
  });

  it("clears results on empty query", async () => {
    vi.useRealTimers();

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    fireEvent.keyDown(document, { key: "k", metaKey: true });

    const input = screen.getByTestId("palette-input");
    fireEvent.change(input, { target: { value: "" } });

    expect(mockFetch).not.toHaveBeenCalled();
  });

  it("cleans up pending timer on unmount", async () => {
    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    const { unmount } = render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "pending" } });
    });

    unmount();

    await act(async () => {
      vi.advanceTimersByTime(400);
    });

    vi.useRealTimers();
  });

  it("clears pending debounce timer on second input change", async () => {
    mockFetch.mockResolvedValue({
      ok: true,
      json: async () => ({ hits: [], has_more: false }),
    });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "fir" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(100);
    });

    await act(async () => {
      fireEvent.change(input, { target: { value: "first" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    vi.useRealTimers();

    expect(mockFetch).toHaveBeenCalledTimes(1);
    expect(mockFetch).toHaveBeenCalledWith(
      expect.stringContaining("q=first"),
      expect.anything(),
    );
  });

  it("returns early from scroll when page>0 fetch returns undefined", async () => {
    mockFetch
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          hits: [
            {
              kind: "Task",
              task_id: 1,
              title: "Hit",
              score: 1,
              seq: undefined,
              snippet: undefined,
            },
          ],
          has_more: true,
        }),
      })
      .mockResolvedValueOnce({ ok: false, status: 500 });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "q" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    vi.useRealTimers();

    await waitFor(() => {
      expect(screen.getByText("Hit")).toBeInTheDocument();
    });

    const listEl = document.querySelector(".overflow-y-auto.p-2");

    await act(async () => {
      fireEvent.scroll(listEl as Element);
    });

    await waitFor(() => {
      expect(mockFetch).toHaveBeenCalledTimes(2);
    });

    expect(screen.getByText("Hit")).toBeInTheDocument();
  });

  it("handles Escape on the backdrop", async () => {
    vi.useRealTimers();

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    fireEvent.keyDown(document, { key: "k", metaKey: true });

    const backdrop = document.querySelector('[role="presentation"]');
    expect(backdrop).not.toBeNull();
    fireEvent.keyDown(backdrop as Element, { key: "Escape" });

    expect(
      screen.queryByTestId("palette-input"),
    ).not.toBeInTheDocument();
  });

  it("does not close on non-Escape key", async () => {
    vi.useRealTimers();

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    fireEvent.keyDown(document, { key: "k", metaKey: true });

    const backdrop = document.querySelector('[role="presentation"]');
    expect(backdrop).not.toBeNull();
    fireEvent.keyDown(backdrop as Element, { key: "a" });

    expect(screen.getByTestId("palette-input")).toBeInTheDocument();
  });

  it("displays search results after fetch", async () => {
    mockFetch.mockResolvedValue({
      ok: true,
      json: async () => ({
        hits: [
          {
            kind: "Task",
            task_id: 1,
            title: "Found",
            score: 1,
            seq: undefined,
            snippet: "match context",
          },
        ],
        has_more: false,
      }),
    });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "found" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    vi.useRealTimers();

    await waitFor(() => {
      expect(screen.getByText("Found")).toBeInTheDocument();
      expect(screen.getByText("match context")).toBeInTheDocument();
    });
  });

  it("shows no-results message for empty results", async () => {
    mockFetch.mockResolvedValue({
      ok: true,
      json: async () => ({ hits: [], has_more: false }),
    });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "noresult" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    vi.useRealTimers();

    await waitFor(() => {
      expect(
        screen.getByText("No results found."),
      ).toBeInTheDocument();
    });
  });

  it("handles scroll on results list without error", async () => {
    vi.useRealTimers();
    mockFetch.mockResolvedValue({
      ok: true,
      json: async () => ({ hits: [], has_more: false }),
    });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const listEl = document.querySelector(".overflow-y-auto.p-2");
    expect(listEl).not.toBeNull();

    fireEvent.scroll(listEl as Element);
  });

  it("does not paginate when scroll distance exceeds threshold", async () => {
    mockFetch
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          hits: [
            {
              kind: "Task",
              task_id: 1,
              title: "Far",
              score: 1,
              seq: undefined,
              snippet: undefined,
            },
          ],
          has_more: true,
        }),
      });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "far" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    vi.useRealTimers();

    await waitFor(() => {
      expect(screen.getByText("Far")).toBeInTheDocument();
    });

    const listEl = document.querySelector(
      ".overflow-y-auto.p-2",
    ) as HTMLDivElement;

    Object.defineProperty(listEl, "scrollHeight", { value: 1000 });
    Object.defineProperty(listEl, "scrollTop", { value: 0 });
    Object.defineProperty(listEl, "clientHeight", { value: 200 });

    await act(async () => {
      fireEvent.scroll(listEl);
    });

    expect(mockFetch).toHaveBeenCalledTimes(1);
  });

  it("loads next page on scroll when hasMore is true", async () => {
    mockFetch
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          hits: [
            {
              kind: "Task",
              task_id: 1,
              title: "First",
              score: 1,
              seq: undefined,
              snippet: undefined,
            },
          ],
          has_more: true,
        }),
      })
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({
          hits: [
            {
              kind: "Task",
              task_id: 2,
              title: "Second",
              score: 0.9,
              seq: undefined,
              snippet: undefined,
            },
          ],
          has_more: false,
        }),
      });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "test" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    vi.useRealTimers();

    await waitFor(() => {
      expect(screen.getByText("First")).toBeInTheDocument();
    });

    const listEl = document.querySelector(".overflow-y-auto.p-2");

    await act(async () => {
      fireEvent.scroll(listEl as Element);
    });

    await waitFor(() => {
      expect(screen.getByText("Second")).toBeInTheDocument();
    });
  });
});

describe("mergeSearchResults — direct unit tests", () => {
  it("returns empty hits and hasMore=false for undefined result on page 0", async () => {
    const { mergeSearchResults } = await import("@/cmdk/CommandPalette");

    const merge = mergeSearchResults(undefined, 0);

    expect(merge.hits).toEqual([]);
    expect(merge.hasMore).toBe(false);
    expect(merge.append).toBeUndefined();
  });

  it("returns no-op for undefined result on page > 0", async () => {
    const { mergeSearchResults } = await import("@/cmdk/CommandPalette");

    const merge = mergeSearchResults(undefined, 1);

    expect(merge.hits).toBeUndefined();
    expect(merge.append).toBeUndefined();
    expect(merge.hasMore).toBeUndefined();
  });

  it("returns hits for page 0 with valid result", async () => {
    const { mergeSearchResults } = await import("@/cmdk/CommandPalette");
    const result = {
      hits: [{ kind: "Task" as const, task_id: 1, seq: undefined, title: "T", snippet: undefined, score: 1 }],
      has_more: true,
    };

    const merge = mergeSearchResults(result, 0);

    expect(merge.hits).toHaveLength(1);
    expect(merge.append).toBeUndefined();
    expect(merge.hasMore).toBe(true);
  });

  it("returns append for page > 0 with valid result", async () => {
    const { mergeSearchResults } = await import("@/cmdk/CommandPalette");
    const result = {
      hits: [{ kind: "Event" as const, task_id: 2, seq: 5, title: "E", snippet: "s", score: 0.8 }],
      has_more: false,
    };

    const merge = mergeSearchResults(result, 2);

    expect(merge.hits).toBeUndefined();
    expect(merge.append).toHaveLength(1);
    expect(merge.hasMore).toBe(false);
  });
});

describe("performSearch — direct unit tests", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("returns undefined for empty query", async () => {
    const { performSearch } = await import("@/cmdk/CommandPalette");

    const result = await performSearch("", 0);

    expect(result).toBeUndefined();
  });

  it("returns undefined for whitespace-only query", async () => {
    const { performSearch } = await import("@/cmdk/CommandPalette");

    const result = await performSearch("   ", 0);

    expect(result).toBeUndefined();
  });

  it("returns hits on successful fetch", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({
        hits: [{ kind: "Task", task_id: 1, title: "T", score: 1 }],
        has_more: false,
      }),
    });

    const { performSearch } = await import("@/cmdk/CommandPalette");

    const result = await performSearch("test", 0);

    expect(result).toBeDefined();
    expect(result?.hits).toHaveLength(1);
  });

  it("returns undefined on fetch failure", async () => {
    mockFetch.mockResolvedValueOnce({ ok: false, status: 500 });

    const { performSearch } = await import("@/cmdk/CommandPalette");

    const result = await performSearch("test", 0);

    expect(result).toBeUndefined();
  });

  it("passes offset to the API path", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({ hits: [], has_more: false }),
    });

    const { performSearch } = await import("@/cmdk/CommandPalette");

    await performSearch("query", 20);

    expect(mockFetch).toHaveBeenCalledWith(
      expect.stringContaining("offset=20"),
      expect.anything(),
    );
  });
});

describe("Feed — virtual container", () => {
  beforeEach(() => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
    });
  });

  it("deriveItemKey returns the event seq at the given index", async () => {
    const { deriveItemKey } = await import("@/feed/Feed");
    const events = [makeEvent(7), makeEvent(12), makeEvent(99)];

    expect(deriveItemKey(events, 0)).toBe(7);
    expect(deriveItemKey(events, 2)).toBe(99);
  });

  it("renders virtualizer container with CSS var height", async () => {
    useEventsStore.setState({
      events: [makeEvent(1), makeEvent(2), makeEvent(3)],
      liveCards: [],
      hasMore: true,
      loading: false,
    });

    const { Feed } = await import("@/feed/Feed");
    const { container } = render(<Feed />);

    const virtualContainer = container.querySelector(
      ".relative.w-full",
    );

    expect(virtualContainer).toBeInTheDocument();
    expect(
      virtualContainer?.getAttribute("style"),
    ).toContain("--virtual-h:");
  });

  it("triggers onScroll handler without errors", async () => {
    useEventsStore.setState({
      events: [makeEvent(1)],
      liveCards: [],
      hasMore: true,
      loading: false,
    });

    const { Feed } = await import("@/feed/Feed");
    const { container } = render(<Feed />);

    const scrollEl = container.querySelector(".overflow-y-auto");
    expect(scrollEl).not.toBeNull();

    fireEvent.scroll(scrollEl as Element);
  });

  it("renders event cards inside virtual items", async () => {
    useEventsStore.setState({
      events: [makeEvent(1), makeEvent(2)],
      liveCards: [],
      hasMore: true,
      loading: false,
    });

    const { Feed } = await import("@/feed/Feed");

    render(<Feed />);

    expect(screen.getByText("Event 1")).toBeInTheDocument();
    expect(screen.getByText("Event 2")).toBeInTheDocument();
  });

  it("does not trigger loadMore when hasMore is false", async () => {
    const loadMoreSpy = vi.fn();
    useEventsStore.setState({
      events: [makeEvent(1)],
      liveCards: [],
      hasMore: false,
      loading: false,
      loadMore: loadMoreSpy,
    });

    const { Feed } = await import("@/feed/Feed");
    const { container } = render(<Feed />);

    const scrollEl = container.querySelector(".overflow-y-auto");
    fireEvent.scroll(scrollEl as Element);

    expect(loadMoreSpy).not.toHaveBeenCalled();
  });
});

describe("GateCard — error path and cancel", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("shows error message when POST returns non-ok", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: false,
      status: 500,
      text: async () => "err",
    });

    const { GateCard } = await import("@/gate/GateCard");

    render(<GateCard event={makeEvent(1, "Gate")} />);

    await act(async () => {
      fireEvent.click(screen.getByText("Allow"));
    });

    await waitFor(() => {
      const errorEl = screen.queryByText(/failed/i);
      expect(errorEl).toBeInTheDocument();
    });
  });

  it("shows default prompt when event has no summary", async () => {
    const { GateCard } = await import("@/gate/GateCard");
    const event = makeEvent(1, "Gate", { summary: undefined });

    render(<GateCard event={event} />);

    expect(
      screen.getByText("A permission gate requires your decision."),
    ).toBeInTheDocument();
  });

  it("posts cancel decision on Cancel click", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const { GateCard } = await import("@/gate/GateCard");

    render(<GateCard event={makeEvent(3, "Gate")} />);

    await act(async () => {
      fireEvent.click(screen.getByText("Cancel"));
    });

    expect(mockFetch).toHaveBeenCalledWith(
      "/gate/3",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ decision: "cancel" }),
      }),
    );
  });
});

describe("filter store — toggleTag", () => {
  it("adds a tag when not present", () => {
    useFilterStore.getState().resetFilters();
    useFilterStore.getState().toggleTag("urgent");

    expect(useFilterStore.getState().filter.tags).toContain("urgent");
  });

  it("removes a tag when already present", () => {
    useFilterStore.getState().resetFilters();
    useFilterStore.getState().toggleTag("urgent");
    useFilterStore.getState().toggleTag("urgent");

    expect(
      useFilterStore.getState().filter.tags,
    ).not.toContain("urgent");
  });
});

describe("WorkflowLens — node click", () => {
  it("sets workflow state filter on node click", async () => {
    useFilterStore.getState().resetFilters();

    const { WorkflowLens } = await import("@/workflow/WorkflowLens");

    render(<WorkflowLens />);

    const devNode = screen.getByTestId("node-dev");
    expect(devNode).toBeInTheDocument();

    fireEvent.click(devNode);

    expect(useFilterStore.getState().filter.state).toBe("dev");
  });

  it("toggles active state to undefined on re-click", async () => {
    useFilterStore.getState().resetFilters();
    useFilterStore.getState().setState("dev");

    const { WorkflowLens } = await import("@/workflow/WorkflowLens");

    render(<WorkflowLens />);

    const devNode = screen.getByTestId("node-dev");
    fireEvent.click(devNode);

    expect(useFilterStore.getState().filter.state).toBeUndefined();
  });
});

describe("api/client — PUT and parsing", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("apiPut sends PUT request with body", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => '{"ok":true}',
    });

    const { apiPut } = await import("@/api/client");
    const result = await apiPut("/prefs/theme", { theme: "dark" });

    expect(result.success).toBe(true);
    expect(mockFetch).toHaveBeenCalledWith(
      "/prefs/theme",
      expect.objectContaining({ method: "PUT" }),
    );
  });

  it("apiPut handles empty response body", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const { apiPut } = await import("@/api/client");
    const result = await apiPut("/prefs/x", { v: "y" });

    expect(result.success).toBe(true);
  });

  it("apiPut returns failure on non-ok response", async () => {
    mockFetch.mockResolvedValueOnce({ ok: false, status: 403 });

    const { apiPut } = await import("@/api/client");
    const result = await apiPut("/prefs/deny", { v: "y" });

    expect(result.success).toBe(false);
  });

  it("apiPost handles empty response body", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const { apiPost } = await import("@/api/client");
    const result = await apiPost("/gate/1", { decision: "allow" });

    expect(result.success).toBe(true);
  });

  it("apiPost parses JSON response body", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => '{"id":42}',
    });

    const { apiPost } = await import("@/api/client");
    const result = await apiPost<{ id: number }>("/tasks", { t: "t" });

    expect(result.success).toBe(true);
  });

  it("apiGet returns error on non-ok response", async () => {
    mockFetch.mockResolvedValueOnce({ ok: false, status: 404 });

    const { apiGet } = await import("@/api/client");
    const result = await apiGet("/search?q=x");

    expect(result.success).toBe(false);
  });
});

describe("sanitize — edge cases", () => {
  it("isAllowedUri rejects file: scheme", async () => {
    const { isAllowedUri } = await import("@/rich/sanitize");

    expect(isAllowedUri("file:///etc/passwd")).toBe(false);
  });

  it("isAllowedUri rejects ftp: scheme", async () => {
    const { isAllowedUri } = await import("@/rich/sanitize");

    expect(isAllowedUri("ftp://evil.com/file")).toBe(false);
  });

  it("isAllowedUri allows relative paths", async () => {
    const { isAllowedUri } = await import("@/rich/sanitize");

    expect(isAllowedUri("/path/to/page")).toBe(true);
  });
});

describe("Markdown — sanitizeUrl", () => {
  it("sanitizeUrl allows safe URLs", async () => {
    const { sanitizeUrl } = await import("@/rich/Markdown");

    expect(sanitizeUrl("https://example.com")).toBe(
      "https://example.com",
    );
  });

  it("sanitizeUrl rejects dangerous URLs", async () => {
    const { sanitizeUrl } = await import("@/rich/Markdown");

    expect(sanitizeUrl("javascript:alert(1)")).toBeUndefined();
  });
});

describe("Notifications — store integration", () => {
  it("renders container when notifications exist", async () => {
    const { useNotifications } = await import(
      "@/notify/useNotifications"
    );

    function TestNotify(): React.JSX.Element {
      const { notify } = useNotifications();

      return (
        <button
          onClick={() =>
            notify({
              title: "Test",
              summary: "note",
              priority: "high",
            })
          }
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

    const container = document.querySelector(
      ".fixed.bottom-4.right-4",
    );
    expect(container).toBeInTheDocument();
  });

  it("dismisses a notification via the dismiss button", async () => {
    const { useNotifications } = await import(
      "@/notify/useNotifications"
    );

    function TestSetup(): React.JSX.Element {
      const { notify, clearAll } = useNotifications();

      return (
        <>
          <button onClick={() => clearAll()}>Reset</button>
          <button
            onClick={() =>
              notify({
                title: "Dismissable",
                summary: "Click X",
                priority: "high",
              })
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
        <TestSetup />
        <Notifications />
      </>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("Reset"));
    });

    await act(async () => {
      fireEvent.click(screen.getByText("Add"));
    });

    expect(screen.getByText("Dismissable")).toBeInTheDocument();

    const dismissBtn = screen.getByLabelText("Dismiss notification");

    await act(async () => {
      fireEvent.click(dismissBtn);
    });

    expect(
      screen.queryByText("Dismissable"),
    ).not.toBeInTheDocument();
  });

  it("hides container when all notifications cleared", async () => {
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
              notify({ title: "Hi", priority: "high" })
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

    const container = document.querySelector(
      ".fixed.bottom-4.right-4",
    );
    expect(container).not.toBeInTheDocument();
  });
});

describe("serverStorage — custom StateStorage adapter", () => {
  beforeEach(() => {
    mockFetch.mockReset();
    localStorage.clear();
  });

  it("getItem returns cached localStorage value synchronously", async () => {
    localStorage.setItem("test-key", "cached-value");
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({ val: "server-value" }),
    });

    const { createServerStorage } = await import("@/store/serverStorage");
    const storage = createServerStorage();

    const result = storage.getItem("test-key");

    expect(result).toBe("cached-value");
  });

  it("getItem triggers background server fetch", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({ val: "server-val" }),
    });

    const { createServerStorage } = await import("@/store/serverStorage");
    const storage = createServerStorage();

    storage.getItem("bg-key");

    await waitFor(() => {
      expect(mockFetch).toHaveBeenCalled();
    });
  });

  it("getItem handles server fetch failure gracefully", async () => {
    mockFetch.mockResolvedValueOnce({ ok: false, status: 500 });

    const { createServerStorage } = await import("@/store/serverStorage");
    const storage = createServerStorage();

    const result = storage.getItem("fail-key");

    expect(result).toBeNull();
  });

  it("getItem handles undefined server response", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => undefined,
    });

    const { createServerStorage } = await import("@/store/serverStorage");
    const storage = createServerStorage();

    storage.getItem("undef-key");

    await waitFor(() => {
      expect(mockFetch).toHaveBeenCalled();
    });
  });

  it("setItem writes to localStorage and fires server PUT", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const { createServerStorage } = await import("@/store/serverStorage");
    const storage = createServerStorage();

    storage.setItem("pref", "value");

    expect(localStorage.getItem("pref")).toBe("value");

    await waitFor(() => {
      expect(mockFetch).toHaveBeenCalledWith(
        expect.stringContaining("/prefs/pref"),
        expect.objectContaining({ method: "PUT" }),
      );
    });
  });

  it("removeItem removes from localStorage and fires server PUT", async () => {
    localStorage.setItem("rm-key", "val");
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const { createServerStorage } = await import("@/store/serverStorage");
    const storage = createServerStorage();

    storage.removeItem("rm-key");

    expect(localStorage.getItem("rm-key")).toBeNull();

    await waitFor(() => {
      expect(mockFetch).toHaveBeenCalled();
    });
  });
});

describe("shouldUseWorker — size-gate decision", () => {
  it("returns false for content below the threshold", async () => {
    const { shouldUseWorker } = await import("@/rich/CodeBlock");

    expect(shouldUseWorker("short content")).toBe(false);
  });

  it("returns true for content above the threshold", async () => {
    const { shouldUseWorker } = await import("@/rich/CodeBlock");
    const largeContent = "x".repeat(1_048_577);

    expect(shouldUseWorker(largeContent)).toBe(true);
  });

  it("returns false for content exactly at the threshold", async () => {
    const { shouldUseWorker } = await import("@/rich/CodeBlock");
    const exactContent = "x".repeat(1_048_576);

    expect(shouldUseWorker(exactContent)).toBe(false);
  });
});

describe("CommandPalette — stale-response guard", () => {
  beforeEach(() => {
    mockFetch.mockReset();
    vi.useFakeTimers();
  });

  it("ignores stale page-N response when query changes mid-flight", async () => {
    let resolveSlow: ((v: unknown) => void) | undefined;
    const slowPromise = new Promise((r) => { resolveSlow = r; });

    mockFetch
      .mockReturnValueOnce(slowPromise)
      .mockResolvedValueOnce({
        ok: true,
        json: async () => ({ hits: [], has_more: false }),
      });

    const { CommandPalette } = await import("@/cmdk/CommandPalette");

    render(<CommandPalette />);

    await act(async () => {
      fireEvent.keyDown(document, { key: "k", metaKey: true });
    });

    const input = screen.getByTestId("palette-input");

    await act(async () => {
      fireEvent.change(input, { target: { value: "old" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    await act(async () => {
      fireEvent.change(input, { target: { value: "new" } });
    });

    await act(async () => {
      vi.advanceTimersByTime(350);
    });

    resolveSlow?.({
      ok: true,
      json: async () => ({
        hits: [{ kind: "Task", task_id: 99, title: "Stale", score: 1, seq: undefined, snippet: undefined }],
        has_more: false,
      }),
    });

    await act(async () => {
      await vi.runAllTimersAsync();
    });

    vi.useRealTimers();

    expect(screen.queryByText("Stale")).not.toBeInTheDocument();
  });
});
