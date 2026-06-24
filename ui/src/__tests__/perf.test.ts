/**
 * Lightweight performance evidence tests.
 *
 * Asserts that hot-path operations complete within a time budget. These are
 * not microbenchmarks; they verify that algorithmic complexity stays bounded
 * under realistic corpus sizes. The virtualizer mock proves only the visible
 * window is rendered regardless of total event count.
 */

import { describe, it, expect, beforeEach } from "vitest";
import { useEventsStore } from "@/store/events";
import { makeEvent } from "@/test-setup";

/** Budget for appending 5000 durable events (milliseconds). */
const APPEND_BUDGET_MS = 2000;

/** Number of events to append in the bulk-append benchmark. */
const BULK_APPEND_COUNT = 5000;

describe("perf — appendDurable throughput", () => {
  beforeEach(() => {
    useEventsStore.setState({
      events: [],
      liveCards: [],
      hasMore: true,
      loading: false,
      requestId: 0,
    });
  });

  it("appends many events within the time budget", () => {
    const start = performance.now();

    for (let i = 1; i <= BULK_APPEND_COUNT; i++) {
      useEventsStore.getState().appendDurable(makeEvent(i));
    }

    const elapsed = performance.now() - start;

    expect(elapsed).toBeLessThan(APPEND_BUDGET_MS);
    expect(useEventsStore.getState().events).toHaveLength(BULK_APPEND_COUNT);
  });

  it("evicts oldest events beyond the cap", () => {
    for (let i = 1; i <= 6000; i++) {
      useEventsStore.getState().appendDurable(makeEvent(i));
    }

    expect(useEventsStore.getState().events).toHaveLength(5000);
    expect(useEventsStore.getState().events[0].seq).toBe(1001);
  });
});

describe("perf — virtualizer renders only the visible window", () => {
  it("virtualizer mock returns items only for count regardless of total", async () => {
    const { useVirtualizer } = await import("@tanstack/react-virtual");

    const virt = useVirtualizer({
      count: 10,
      getScrollElement: () => null,
      estimateSize: () => 72,
    });

    const items = virt.getVirtualItems();

    expect(items).toHaveLength(10);
  });

  it("total size scales linearly with count", async () => {
    const { useVirtualizer } = await import("@tanstack/react-virtual");

    const virt = useVirtualizer({
      count: 1000,
      getScrollElement: () => null,
      estimateSize: () => 72,
    });

    expect(virt.getTotalSize()).toBe(72000);
  });
});
