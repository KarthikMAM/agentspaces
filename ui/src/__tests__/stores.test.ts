/**
 * Tests for the zustand event store and filter store.
 *
 * Verifies append semantics, deduplication, loadMore, and filter operations.
 */

import { describe, it, expect, beforeEach, vi } from "vitest";
import { useEventsStore } from "@/store/events";
import { useFilterStore } from "@/store/filter";
import { mockFetch, makeEvent, makeCard } from "@/test-setup";

describe("useEventsStore", () => {
  beforeEach(() => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
      requestId: 0,
    });
    mockFetch.mockReset();
  });

  it("appends a durable event in seq order", () => {
    useEventsStore.getState().appendDurable(makeEvent(1));
    useEventsStore.getState().appendDurable(makeEvent(2));

    expect(useEventsStore.getState().events).toHaveLength(2);
    expect(useEventsStore.getState().events[0].seq).toBe(1);
  });

  it("deduplicates events with the same or lower seq", () => {
    useEventsStore.getState().appendDurable(makeEvent(5));
    useEventsStore.getState().appendDurable(makeEvent(5));
    useEventsStore.getState().appendDurable(makeEvent(3));

    expect(useEventsStore.getState().events).toHaveLength(1);
  });

  it("appends live cards", () => {
    useEventsStore.getState().appendLive(makeCard());

    expect(useEventsStore.getState().liveCards).toHaveLength(1);
  });

  it("clears live cards", () => {
    useEventsStore.getState().appendLive(makeCard());
    useEventsStore.getState().clearLive();

    expect(useEventsStore.getState().liveCards).toHaveLength(0);
  });

  it("loadMore fetches the next page of events", async () => {
    useEventsStore.setState({
      events: [makeEvent(1)],
      liveCards: [],
      hasMore: true,
      loading: false,
    });

    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => [makeEvent(2), makeEvent(3)],
    });

    useEventsStore.getState().loadMore();

    await vi.waitFor(() => {
      expect(useEventsStore.getState().loading).toBe(false);
    });

    expect(useEventsStore.getState().events).toHaveLength(3);
  });

  it("loadMore sets hasMore=false when page is less than PAGE_SIZE", async () => {
    useEventsStore.setState({
      events: [makeEvent(1)],
      liveCards: [],
      hasMore: true,
      loading: false,
    });

    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => [makeEvent(2)],
    });

    useEventsStore.getState().loadMore();

    await vi.waitFor(() => {
      expect(useEventsStore.getState().loading).toBe(false);
    });

    expect(useEventsStore.getState().hasMore).toBe(false);
  });

  it("loadMore does nothing when already loading", () => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: true,
    });

    useEventsStore.getState().loadMore();

    expect(mockFetch).not.toHaveBeenCalled();
  });

  it("loadMore handles fetch failure gracefully", async () => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
      requestId: 0,
    });

    mockFetch.mockResolvedValueOnce({ ok: false, status: 500 });

    useEventsStore.getState().loadMore();

    await vi.waitFor(() => {
      expect(useEventsStore.getState().loading).toBe(false);
    });

    expect(useEventsStore.getState().events).toHaveLength(0);
  });

  it("appendLive evicts oldest items beyond MAX_LIVE_CARDS cap", () => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
      requestId: 0,
    });

    const cards = Array.from({ length: 210 }, () => makeCard());

    for (const card of cards) {
      useEventsStore.getState().appendLive(card);
    }

    expect(useEventsStore.getState().liveCards).toHaveLength(200);
  });

  it("loadMore ignores stale responses when requestId changes", async () => {
    useEventsStore.setState({
      events: [makeEvent(1)],
      liveCards: [],
      hasMore: true,
      loading: false,
      requestId: 0,
    });

    let resolveFirst: ((v: unknown) => void) | undefined;
    const firstPromise = new Promise((r) => { resolveFirst = r; });

    mockFetch
      .mockReturnValueOnce(firstPromise)
      .mockResolvedValueOnce({
        ok: true,
        json: async () => [makeEvent(10)],
      });

    useEventsStore.getState().loadMore();

    useEventsStore.setState({ loading: false, requestId: 5 });

    resolveFirst?.({
      ok: true,
      json: async () => [makeEvent(99)],
    });

    await vi.waitFor(() => {
      expect(mockFetch).toHaveBeenCalledTimes(1);
    });

    expect(
      useEventsStore.getState().events.find((e) => e.seq === 99),
    ).toBeUndefined();
  });

  it("loadMore does nothing when hasMore is false", () => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: false,
      loading: false,
      requestId: 0,
    });

    useEventsStore.getState().loadMore();

    expect(mockFetch).not.toHaveBeenCalled();
  });
});

describe("useFilterStore", () => {
  beforeEach(() => {
    useFilterStore.getState().resetFilters();
  });

  it("starts with no constraints", () => {
    const { filter } = useFilterStore.getState();

    expect(filter.workflow).toBeUndefined();
    expect(filter.state).toBeUndefined();
    expect(filter.tags).toHaveLength(0);
  });

  it("sets the workflow facet", () => {
    useFilterStore.getState().setWorkflow("dev");

    expect(useFilterStore.getState().filter.workflow).toBe("dev");
  });

  it("toggles a tag on and off", () => {
    useFilterStore.getState().toggleTag("api");

    expect(useFilterStore.getState().filter.tags).toContain("api");

    useFilterStore.getState().toggleTag("api");

    expect(useFilterStore.getState().filter.tags).not.toContain("api");
  });

  it("resets all filters", () => {
    useFilterStore.getState().setWorkflow("dev");
    useFilterStore.getState().toggleTag("api");
    useFilterStore.getState().resetFilters();

    const { filter } = useFilterStore.getState();

    expect(filter.workflow).toBeUndefined();
    expect(filter.tags).toHaveLength(0);
  });
});
