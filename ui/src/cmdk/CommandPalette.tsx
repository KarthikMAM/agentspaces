/**
 * Cmd+K command palette with virtualized results and infinite scroll.
 *
 * Uses a standard controlled input with debounced search. Results rendered
 * via TanStack Virtual for performance with large result sets. Scroll-based
 * pagination fires only when near the bottom and not already loading.
 */

import { useState, useEffect, useCallback, useRef } from "react";
import { Command } from "cmdk";
import { useVirtualizer } from "@tanstack/react-virtual";
import { apiGet } from "@/api/client";
import type { SearchHits, SearchHit } from "@/types";

/** The state update shape returned by mergeSearchResults. */
export interface SearchMergeResult {
  readonly hits: readonly SearchHit[] | undefined;
  readonly append: readonly SearchHit[] | undefined;
  readonly hasMore: boolean | undefined;
}

/**
 * Determines the state update for a search page result.
 *
 * When the result is undefined and page > 0, returns no-op. When page is 0,
 * replaces hits. When page > 0, appends hits.
 *
 * @param result - The search result or undefined on failure.
 * @param page - The page number (0-based).
 * @returns The state update instructions.
 */
export function mergeSearchResults(
  result: SearchHits | undefined,
  page: number,
): SearchMergeResult {
  if (result === undefined) {
    if (page === 0) {
      return { hits: [], append: undefined, hasMore: false };
    }

    return { hits: undefined, append: undefined, hasMore: undefined };
  }

  if (page === 0) {
    return { hits: result.hits, append: undefined, hasMore: result.has_more };
  }

  return { hits: undefined, append: result.hits, hasMore: result.has_more };
}

/** Debounce delay before sending the search query (milliseconds). */
const DEBOUNCE_MS = 300;

/** Height estimate for each result item (pixels). */
const RESULT_ITEM_HEIGHT = 40;

/** Scroll distance from bottom that triggers the next page load (pixels). */
const SCROLL_THRESHOLD = 100;

/**
 * Performs a search API call and returns the hits.
 *
 * @param text - The query string.
 * @param offset - The pagination offset.
 * @returns The search hits or undefined on failure/empty.
 */
export async function performSearch(
  text: string,
  offset: number,
): Promise<SearchHits | undefined> {
  if (text.trim().length === 0) {
    return undefined;
  }

  const path =
    `/search?q=${encodeURIComponent(text)}&limit=20&offset=${offset}`;
  const result = await apiGet<SearchHits>(path);

  if (!result.success) {
    return undefined;
  }

  return result.result;
}

/**
 * The primary command palette component.
 *
 * Opens on Cmd+K, searches via the server with debounce, displays
 * virtualized results with infinite scroll. Scroll pagination fires only
 * when near the bottom, guarded by a loading flag to prevent concurrent
 * page fetches.
 *
 * @returns The rendered command palette (hidden when closed).
 */
export function CommandPalette(): React.JSX.Element {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [hits, setHits] = useState<readonly SearchHit[]>([]);
  const [hasMore, setHasMore] = useState(false);
  const [searchLoading, setSearchLoading] = useState(false);
  const timerRef = useRef<ReturnType<typeof setTimeout> | undefined>(
    undefined,
  );
  const listRef = useRef<HTMLDivElement>(null);
  const pageRef = useRef(0);
  const requestIdRef = useRef(0);

  useEffect(() => {
    const handleKeyDown = (e: KeyboardEvent): void => {
      if (e.key === "k" && (e.metaKey || e.ctrlKey)) {
        e.preventDefault();
        setOpen((prev) => !prev);
      }
    };

    document.addEventListener("keydown", handleKeyDown);

    return (): void => {
      document.removeEventListener("keydown", handleKeyDown);
    };
  }, []);

  const executeSearch = useCallback(
    async (text: string, page: number): Promise<void> => {
      requestIdRef.current += 1;
      const capturedId = requestIdRef.current;

      setSearchLoading(true);
      const result = await performSearch(text, page * 20);

      if (requestIdRef.current !== capturedId) {
        return;
      }

      setSearchLoading(false);

      const merge = mergeSearchResults(result, page);

      if (merge.hits !== undefined) {
        setHits(merge.hits);
      }

      if (merge.append !== undefined) {
        const items = merge.append;
        setHits((prev) => [...prev, ...items]);
      }

      if (merge.hasMore !== undefined) {
        setHasMore(merge.hasMore);
      }
    },
    [],
  );

  const handleInputChange = useCallback(
    (e: React.ChangeEvent<HTMLInputElement>): void => {
      const value = e.target.value;
      setQuery(value);
      pageRef.current = 0;

      if (timerRef.current !== undefined) {
        clearTimeout(timerRef.current);
      }

      timerRef.current = setTimeout(() => {
        void executeSearch(value, 0);
      }, DEBOUNCE_MS);
    },
    [executeSearch],
  );

  useEffect(() => {
    return (): void => {
      if (timerRef.current !== undefined) {
        clearTimeout(timerRef.current);
      }
    };
  }, []);

  const virtualizer = useVirtualizer({
    count: hits.length,
    getScrollElement: () => listRef.current,
    estimateSize: () => RESULT_ITEM_HEIGHT,
    overscan: 5,
  });

  const handleListScroll = useCallback((): void => {
    if (!hasMore || searchLoading || listRef.current === null) {
      return;
    }

    const distanceFromBottom =
      listRef.current.scrollHeight
      - listRef.current.scrollTop
      - listRef.current.clientHeight;

    if (distanceFromBottom > SCROLL_THRESHOLD) {
      return;
    }

    pageRef.current += 1;
    void executeSearch(query, pageRef.current);
  }, [hasMore, searchLoading, query, executeSearch]);

  if (!open) {
    return <></>;
  }

  return (
    <div className="fixed inset-0 z-50 flex items-start justify-center pt-[20vh]">
      <div
        className="fixed inset-0 bg-background/80"
        onClick={() => setOpen(false)}
        onKeyDown={(e) => {
          if (e.key === "Escape") {
            setOpen(false);
          }
        }}
        role="presentation"
      />
      <Command
        shouldFilter={false}
        className="relative w-full max-w-lg rounded-lg border border-border bg-card shadow-lg"
      >
        <input
          value={query}
          onChange={handleInputChange}
          placeholder="Search tasks and events..."
          className="w-full border-b border-border bg-transparent px-4 py-3 text-sm outline-none"
          data-testid="palette-input"
        />
        <div
          ref={listRef}
          className="max-h-80 overflow-y-auto p-2"
          onScroll={handleListScroll}
        >
          {hits.length === 0 && query.length > 0 && (
            <p className="px-4 py-2 text-sm text-muted-foreground">
              No results found.
            </p>
          )}

          {hits.length > 0 && (
            <div
              className="relative h-[var(--list-h)]"
              style={{ "--list-h": `${virtualizer.getTotalSize()}px` } as React.CSSProperties}
            >
              {virtualizer.getVirtualItems().map((vItem) => {
                const hit = hits[vItem.index];
                const vars = {
                  "--item-top": `${vItem.start}px`,
                  "--item-h": `${vItem.size}px`,
                } as React.CSSProperties;

                return (
                  <div
                    key={`${hit.kind}-${hit.task_id}-${hit.seq ?? "t"}`}
                    className={
                      "absolute left-0 w-full cursor-pointer rounded px-3 py-2 text-sm"
                      + " top-[var(--item-top)] h-[var(--item-h)]"
                    }
                    style={vars}
                    data-testid="search-result"
                  >
                    <span className="font-medium">{hit.title}</span>
                    {hit.snippet !== undefined && (
                      <span className="ml-2 text-muted-foreground">
                        {hit.snippet}
                      </span>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </Command>
    </div>
  );
}
