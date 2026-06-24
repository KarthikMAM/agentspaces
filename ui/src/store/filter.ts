/**
 * Zustand filter store — manages the attention-queue filter facets.
 *
 * Workflow is one more facet, never a board axis. The filter state drives both
 * the feed query and the ⌘K search scope.
 */

import { create } from "zustand";
import type { FeedFilter } from "@/types";

/** The shape of the filter store. */
interface FilterState {
  readonly filter: FeedFilter;
  /** Sets the workflow facet filter. */
  readonly setWorkflow: (workflow: string | undefined) => void;
  /** Sets the workflow state facet filter. */
  readonly setState: (state: string | undefined) => void;
  /** Toggles a tag in the active filter set. */
  readonly toggleTag: (tag: string) => void;
  /** Resets all filters to their default (no constraint). */
  readonly resetFilters: () => void;
}

/** The default filter with no constraints applied. */
const DEFAULT_FILTER: FeedFilter = {
  workflow: undefined,
  state: undefined,
  tags: [],
  autopilot: undefined,
};

/**
 * Creates the filter store.
 *
 * Each setter produces a new filter object (immutable updates). The filter is
 * consumed by the feed and search hooks to scope their queries.
 */
export const useFilterStore = create<FilterState>((set) => ({
  filter: DEFAULT_FILTER,
  setWorkflow: (workflow): void => {
    set((s) => ({ filter: { ...s.filter, workflow } }));
  },
  setState: (state): void => {
    set((s) => ({ filter: { ...s.filter, state } }));
  },
  toggleTag: (tag): void => {
    set((s) => {
      const tags = s.filter.tags.includes(tag)
        ? s.filter.tags.filter((t) => t !== tag)
        : [...s.filter.tags, tag];

      return { filter: { ...s.filter, tags } };
    });
  },
  resetFilters: (): void => {
    set({ filter: DEFAULT_FILTER });
  },
}));
