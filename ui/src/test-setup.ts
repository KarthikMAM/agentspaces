import "@testing-library/jest-dom/vitest";
import { vi } from "vitest";
import type { Event, Card } from "@/types";

/**
 * Global test polyfills for jsdom.
 *
 * Provides controllable mocks for Web APIs unavailable in jsdom,
 * centralized module mocks for heavy dependencies, and a virtualizer
 * mock that renders all items (jsdom has no layout engine).
 */

globalThis.ResizeObserver = class ResizeObserver {
  observe(): void { /* noop */ }
  unobserve(): void { /* noop */ }
  disconnect(): void { /* noop */ }
};

if (typeof globalThis.requestAnimationFrame === "undefined") {
  globalThis.requestAnimationFrame = (cb: FrameRequestCallback): number => {
    return setTimeout(() => { cb(Date.now()); }, 0) as unknown as number;
  };
}

if (typeof globalThis.cancelAnimationFrame === "undefined") {
  globalThis.cancelAnimationFrame = (id: number): void => {
    clearTimeout(id);
  };
}

/** Centralized mock fetch — reset in each test's beforeEach. */
export const mockFetch = vi.fn();
globalThis.fetch = mockFetch;

/**
 * Mock @tanstack/react-virtual to return all items as visible.
 *
 * The mock stores latest options in a module-level ref so repeated
 * calls (re-renders) see the current count/estimateSize.
 */
let latestOpts: {
  count: number;
  estimateSize: () => number;
  getItemKey?: (i: number) => number | string;
} = { count: 0, estimateSize: () => 72 };

vi.mock("@tanstack/react-virtual", () => ({
  useVirtualizer: (opts: {
    count: number;
    estimateSize: () => number;
    getItemKey?: (i: number) => number | string;
    getScrollElement?: () => unknown;
    overscan?: number;
  }) => {
    latestOpts = opts;

    if (opts.getScrollElement) {
      opts.getScrollElement();
    }

    return {
      getVirtualItems: () => {
        const size = latestOpts.estimateSize();

        return Array.from({ length: latestOpts.count }, (_, i) => ({
          index: i,
          key: latestOpts.getItemKey
            ? latestOpts.getItemKey(i)
            : i,
          start: i * size,
          end: (i + 1) * size,
          size,
        }));
      },
      getTotalSize: () => latestOpts.count * latestOpts.estimateSize(),
    };
  },
}));

/** Centralized shiki/core mock. */
vi.mock("shiki/core", () => ({
  createHighlighterCore: vi.fn(async () => ({
    getLoadedLanguages: () => [
      "typescript", "javascript", "rust", "json", "bash",
    ],
    codeToHtml: (code: string, opts: { lang: string; theme: string }) =>
      `<pre class="shiki" data-lang="${opts.lang}"><code>${code}</code></pre>`,
  })),
}));

/** Centralized shiki/engine/javascript mock. */
vi.mock("shiki/engine/javascript", () => ({
  createJavaScriptRegexEngine: vi.fn(() => ({})),
}));

/** Centralized shiki theme mocks. */
vi.mock("shiki/themes/github-dark.mjs", () => ({ default: {} }));
vi.mock("shiki/themes/github-light.mjs", () => ({ default: {} }));

/** Centralized shiki language mocks. */
vi.mock("shiki/langs/typescript.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/javascript.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/rust.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/json.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/bash.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/python.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/html.mjs", () => ({ default: {} }));
vi.mock("shiki/langs/css.mjs", () => ({ default: {} }));

/** Centralized mermaid mock. */
vi.mock("mermaid", () => ({
  default: {
    initialize: vi.fn(),
    render: vi.fn(async (_id: string, code: string) => ({
      svg: `<svg data-testid="mermaid-svg">${code}</svg>`,
    })),
  },
}));

/** Centralized @xyflow/react mock — component rendering handled per .tsx test file. */
vi.mock("@xyflow/react", () => ({
  ReactFlow: vi.fn(),
}));

vi.mock("@xyflow/react/dist/style.css", () => ({}));

/** Centralized BroadcastChannel mock. */
vi.stubGlobal("BroadcastChannel", class MockBroadcastChannel {
  onmessage: ((msg: unknown) => void) | null = null;
  postMessage = vi.fn();
  close = vi.fn();
});

/** Centralized EventSource mock. */
vi.stubGlobal("EventSource", class MockEventSource {
  onmessage: ((msg: unknown) => void) | null = null;
  onerror: (() => void) | null = null;
  close = vi.fn();
  addEventListener = vi.fn();
});

/** Centralized navigator.locks mock. */
Object.defineProperty(globalThis.navigator, "locks", {
  value: {
    request: vi.fn(
      (
        _name: string,
        _opts: unknown,
        cb: () => Promise<void>,
      ) => cb(),
    ),
  },
  writable: true,
  configurable: true,
});

/**
 * Creates a test event with the given seq and optional overrides.
 *
 * @param seq - The event sequence number.
 * @param kind - The event kind (defaults to "AgentText").
 * @param overrides - Optional partial card overrides.
 * @returns A fully-formed test Event.
 */
export function makeEvent(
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

/**
 * Creates a test live card.
 *
 * @returns A fully-formed test Card.
 */
export function makeCard(): Card {
  return {
    kind: "AgentText",
    title: "live chunk",
    summary: undefined,
    tool: undefined,
    status: "InProgress",
    raw: "",
  };
}
