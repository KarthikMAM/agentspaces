/**
 * Zustand store for the event feed — owns the in-memory event list.
 *
 * Events arrive from the shared EventSource and are appended in seq order.
 * The store is the single source of truth for what the feed renders.
 * Supports infinite scroll via keyset pagination with stale-response guard.
 */

import { create } from "zustand";
import type { Card, Event } from "@/types";
import { apiGet } from "@/api/client";

/** Maximum live cards retained before oldest are evicted (FIFO). */
const MAX_LIVE_CARDS = 200;

/** Maximum durable events retained in memory before oldest are evicted (FIFO). */
const MAX_DURABLE_EVENTS = 5000;

/** Page size for keyset pagination requests. */
const PAGE_SIZE = 50;

/** The shape of the events store. */
interface EventsState {
  /** Durable events in ascending seq order. */
  readonly events: Event[];
  /** Live (ephemeral) cards not yet durable — capped at MAX_LIVE_CARDS. */
  readonly liveCards: Card[];
  /** Whether the server has more events to paginate. */
  readonly hasMore: boolean;
  /** Whether a loadMore request is in flight. */
  readonly loading: boolean;
  /** Monotonic request counter for stale-response rejection. */
  readonly requestId: number;
  /** Appends a durable event. Naturally idempotent on duplicate seq. */
  readonly appendDurable: (event: Event) => void;
  /** Appends a live card for streaming display — evicts oldest beyond cap. */
  readonly appendLive: (card: Card) => void;
  /** Clears all live cards (e.g. on reconnect when they become durable). */
  readonly clearLive: () => void;
  /** Loads the next page of events via keyset pagination. */
  readonly loadMore: () => void;
}

/**
 * Creates the zustand events store.
 *
 * Events are kept in a flat array sorted by seq. The feed virtualizer reads
 * from this array. Duplicate seq values are dropped (idempotent on replay).
 * Infinite scroll uses keyset pagination on the last seq. Live cards are
 * capped at MAX_LIVE_CARDS with FIFO eviction to prevent unbounded growth.
 */
export const useEventsStore = create<EventsState>((set, get) => ({
  events: [],
  liveCards: [],
  hasMore: true,
  loading: false,
  requestId: 0,
  appendDurable: (event: Event): void => {
    set((state) => {
      const last = state.events[state.events.length - 1];

      if (last && last.seq >= event.seq) {
        return state;
      }

      const next = state.events.slice();
      next.push(event);

      if (next.length > MAX_DURABLE_EVENTS) {
        return { events: next.slice(next.length - MAX_DURABLE_EVENTS) };
      }

      return { events: next };
    });
  },
  appendLive: (card: Card): void => {
    set((state) => {
      const next = state.liveCards.slice();
      next.push(card);

      if (next.length > MAX_LIVE_CARDS) {
        return { liveCards: next.slice(next.length - MAX_LIVE_CARDS) };
      }

      return { liveCards: next };
    });
  },
  clearLive: (): void => {
    set({ liveCards: [] });
  },
  loadMore: (): void => {
    const state = get();

    if (state.loading || !state.hasMore) {
      return;
    }

    const nextRequestId = state.requestId + 1;
    set({ loading: true, requestId: nextRequestId });

    const lastSeq = state.events[state.events.length - 1]?.seq ?? 0;
    const path = `/events/page?after=${lastSeq}&limit=${PAGE_SIZE}`;

    void apiGet<Event[]>(path).then((result) => {
      const current = get();

      if (current.requestId !== nextRequestId) {
        return;
      }

      if (!result.success) {
        set({ loading: false });
        return;
      }

      const newEvents = result.result;

      set((prev) => ({
        events: [...prev.events, ...newEvents],
        hasMore: newEvents.length >= PAGE_SIZE,
        loading: false,
      }));
    });
  },
}));
