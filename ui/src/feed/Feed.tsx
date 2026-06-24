/**
 * Virtualized event feed using TanStack Virtual with infinite scroll.
 *
 * Renders a virtualized list of event cards. Keyset pagination on global seq
 * drives the data; the virtualizer handles the visible window with overscan.
 * Triggers loadMore when the last visible item nears the end of the list.
 */

import { useRef, useEffect, useCallback } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { useEventsStore } from "@/store/events";
import { CardItem } from "@/feed/Card";
import type { Event } from "@/types";

/** Height estimate for uniform card items in pixels. */
const ESTIMATED_CARD_HEIGHT = 72;

/** Overscan count for smooth scrolling. */
const OVERSCAN_COUNT = 10;

/** Number of items from the end that triggers the next page load. */
const LOAD_MORE_THRESHOLD = 5;

/**
 * Derives a stable virtualizer key from the event at a given index.
 *
 * @param events - The event array.
 * @param index - The index to derive the key for.
 * @returns The global seq as the stable key.
 */
export function deriveItemKey(events: readonly Event[], index: number): number {
  return events[index].seq;
}

/**
 * The main virtualized feed component.
 *
 * Uses TanStack Virtual to render only visible items. The store handles
 * infinite scroll loading via keyset pagination on the global seq.
 * Automatically loads more events when scrolling near the bottom.
 *
 * @returns The rendered virtualized feed.
 */
export function Feed(): React.JSX.Element {
  const eventCount = useEventsStore((s) => s.events.length);
  const hasMore = useEventsStore((s) => s.hasMore);
  const loading = useEventsStore((s) => s.loading);
  const loadMore = useEventsStore((s) => s.loadMore);
  const scrollRef = useRef<HTMLDivElement>(null);

  const virtualizer = useVirtualizer({
    count: eventCount,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ESTIMATED_CARD_HEIGHT,
    getItemKey: (index) => useEventsStore.getState().events[index].seq,
    overscan: OVERSCAN_COUNT,
  });

  const virtualItems = virtualizer.getVirtualItems();

  const checkLoadMore = useCallback((): void => {
    if (loading || !hasMore) {
      return;
    }

    const lastVisible = virtualItems[virtualItems.length - 1];

    if (lastVisible === undefined) {
      return;
    }

    if (lastVisible.index >= eventCount - LOAD_MORE_THRESHOLD) {
      loadMore();
    }
  }, [loading, hasMore, virtualItems, eventCount, loadMore]);

  useEffect(() => {
    checkLoadMore();
  }, [checkLoadMore]);

  return (
    <div ref={scrollRef} className="flex-1 overflow-y-auto">
      <div
        className="relative w-full h-[var(--virtual-h)]"
        style={{ "--virtual-h": `${virtualizer.getTotalSize()}px` } as React.CSSProperties}
      >
        {virtualItems.map((virtualItem) => {
          const event = useEventsStore.getState().events[virtualItem.index];
          const vars = {
            "--item-h": `${virtualItem.size}px`,
            "--item-y": `${virtualItem.start}px`,
          } as React.CSSProperties;

          return (
            <div
              key={virtualItem.key}
              className="absolute left-0 top-0 w-full h-[var(--item-h)] translate-y-[var(--item-y)]"
              style={vars}
            >
              <CardItem event={event} />
            </div>
          );
        })}
      </div>
    </div>
  );
}
