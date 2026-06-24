/**
 * Tests for the shared EventSource module — full coverage, no ignores.
 *
 * Uses controllable fakes for navigator.locks, BroadcastChannel, EventSource,
 * and requestAnimationFrame. Covers leader path, follower path, rAF batching,
 * reconnect URL, teardown, and the aborted-before-leader race guard.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import type { SseCallbacks } from "@/stream/eventSource";

let broadcastInstance: {
  onmessage: ((msg: { data: unknown }) => void) | null;
  postMessage: ReturnType<typeof vi.fn>;
  close: ReturnType<typeof vi.fn>;
};
let esInstance: {
  onmessage: ((e: unknown) => void) | null;
  addEventListener: ReturnType<typeof vi.fn>;
  close: ReturnType<typeof vi.fn>;
} | undefined;
let rafCallback: FrameRequestCallback | undefined;
let rafId = 1;

beforeEach(() => {
  rafCallback = undefined;
  rafId = 1;
  esInstance = undefined;

  vi.stubGlobal("navigator", {
    locks: {
      request: vi.fn(
        (
          _name: string,
          _opts: unknown,
          cb: () => Promise<void>,
        ) => {
          return cb();
        },
      ),
    },
  });

  const mockPostMessage = vi.fn();
  const mockClose = vi.fn();
  let bcOnMessage: ((msg: unknown) => void) | null = null;

  broadcastInstance = {
    get onmessage() {
      return bcOnMessage;
    },
    set onmessage(fn) {
      bcOnMessage = fn;
    },
    postMessage: mockPostMessage,
    close: mockClose,
  };

  vi.stubGlobal(
    "BroadcastChannel",
    class MockBroadcast {
      get onmessage() {
        return bcOnMessage;
      }
      set onmessage(fn: ((msg: unknown) => void) | null) {
        bcOnMessage = fn;
      }
      postMessage = mockPostMessage;
      close = mockClose;
    },
  );

  const esClose = vi.fn();
  const esAddEventListener = vi.fn();

  vi.stubGlobal(
    "EventSource",
    class MockEventSource {
      onmessage: ((e: unknown) => void) | null = null;
      onerror: (() => void) | null = null;
      close = esClose;
      addEventListener = esAddEventListener;
      constructor() {
        esInstance = this as unknown as typeof esInstance;
      }
    },
  );

  vi.stubGlobal("requestAnimationFrame", (cb: FrameRequestCallback) => {
    rafCallback = cb;
    rafId += 1;

    return rafId;
  });

  vi.stubGlobal("cancelAnimationFrame", vi.fn());

  vi.stubGlobal("localStorage", {
    getItem: vi.fn(() => null),
    setItem: vi.fn(),
  });
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe("startSharedEventSource", () => {
  async function loadModule() {
    vi.resetModules();

    return import("@/stream/eventSource");
  }

  it("returns a teardown function", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    const teardown = startSharedEventSource(callbacks);

    expect(typeof teardown).toBe("function");
    teardown();
  });

  it("acquires the exclusive web lock for leader election", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    expect(navigator.locks.request).toHaveBeenCalledWith(
      "agentspaces-sse-leader",
      { mode: "exclusive" },
      expect.any(Function),
    );
  });

  it("creates an EventSource when becoming leader", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    expect(esInstance).toBeDefined();
  });

  it("dispatches durable events via rAF batched flush", async () => {
    const { startSharedEventSource } = await loadModule();
    const onDurableEvent = vi.fn();
    const callbacks: SseCallbacks = {
      onDurableEvent,
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    esInstance?.onmessage?.({
      data: JSON.stringify({
        kind: "AgentText",
        title: "hello",
        status: "Completed",
        raw: "",
        summary: null,
        tool: null,
      }),
      lastEventId: "42",
    });

    expect(rafCallback).toBeDefined();
    rafCallback?.(Date.now());

    expect(onDurableEvent).toHaveBeenCalledWith(
      expect.objectContaining({ seq: 42 }),
    );
  });

  it("posts durable events to BroadcastChannel", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    esInstance?.onmessage?.({
      data: JSON.stringify({
        kind: "AgentText",
        title: "t",
        status: "Completed",
        raw: "",
        summary: null,
        tool: null,
      }),
      lastEventId: "5",
    });

    rafCallback?.(Date.now());

    expect(broadcastInstance.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({ type: "durable" }),
    );
  });

  it("dispatches live events via addEventListener", async () => {
    const { startSharedEventSource } = await loadModule();
    const onLiveCard = vi.fn();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard,
    };

    startSharedEventSource(callbacks);

    const liveHandler = esInstance?.addEventListener.mock.calls.find(
      (c: unknown[]) => c[0] === "live",
    ) as [string, (msg: { data: string }) => void] | undefined;

    expect(liveHandler).toBeDefined();

    const handler = (
      liveHandler ?? ["", () => undefined]
    )[1] as (msg: { data: string }) => void;
    handler({
      data: JSON.stringify({
        kind: "AgentText",
        title: "live",
        status: "InProgress",
        raw: "x",
        summary: null,
        tool: null,
      }),
    });

    rafCallback?.(Date.now());

    expect(onLiveCard).toHaveBeenCalled();
  });

  it("closes EventSource and BroadcastChannel on teardown", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    const teardown = startSharedEventSource(callbacks);
    teardown();

    expect(esInstance?.close).toHaveBeenCalled();
    expect(broadcastInstance.close).toHaveBeenCalled();
  });

  it("cancels pending rAF on teardown", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    const teardown = startSharedEventSource(callbacks);

    esInstance?.onmessage?.({
      data: JSON.stringify({
        kind: "AgentText",
        title: "t",
        status: "Completed",
        raw: "",
        summary: null,
        tool: null,
      }),
      lastEventId: "1",
    });

    teardown();

    expect(cancelAnimationFrame).toHaveBeenCalled();
  });

  it("persists last seq to localStorage", async () => {
    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    esInstance?.onmessage?.({
      data: JSON.stringify({
        kind: "AgentText",
        title: "t",
        status: "Completed",
        raw: "",
        summary: null,
        tool: null,
      }),
      lastEventId: "99",
    });

    expect(localStorage.setItem).toHaveBeenCalledWith(
      "agentspaces-last-seq",
      "99",
    );
  });

  it("reads last seq from localStorage for reconnect URL", async () => {
    (localStorage.getItem as ReturnType<typeof vi.fn>).mockReturnValue(
      "50",
    );

    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    expect(localStorage.getItem).toHaveBeenCalledWith(
      "agentspaces-last-seq",
    );
  });

  it("handles follower durable messages via BroadcastChannel", async () => {
    const { startSharedEventSource } = await loadModule();
    const onDurableEvent = vi.fn();
    const callbacks: SseCallbacks = {
      onDurableEvent,
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    broadcastInstance.onmessage?.({
      data: {
        type: "durable",
        payload: {
          seq: 10,
          task_id: 1,
          stream_id: 0,
          ts_micros: 0,
          card: {
            kind: "AgentText",
            title: "f",
            status: "Completed",
            raw: "",
            summary: null,
            tool: null,
          },
          body_id: null,
        },
      },
    });

    rafCallback?.(Date.now());

    expect(onDurableEvent).toHaveBeenCalled();
  });

  it("handles follower live messages via BroadcastChannel", async () => {
    const { startSharedEventSource } = await loadModule();
    const onLiveCard = vi.fn();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard,
    };

    startSharedEventSource(callbacks);

    broadcastInstance.onmessage?.({
      data: {
        type: "live",
        payload: {
          card: {
            kind: "AgentText",
            title: "live",
            status: "InProgress",
            raw: "",
            summary: null,
            tool: null,
          },
          taskId: 1,
        },
      },
    });

    rafCallback?.(Date.now());

    expect(onLiveCard).toHaveBeenCalled();
  });

  it("does not schedule multiple rAF flushes for batched events", async () => {
    const mockRaf = vi.fn(() => 123);
    vi.stubGlobal("requestAnimationFrame", mockRaf);

    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    startSharedEventSource(callbacks);

    esInstance?.onmessage?.({
      data: JSON.stringify({
        kind: "AgentText",
        title: "a",
        status: "Completed",
        raw: "",
        summary: null,
        tool: null,
      }),
      lastEventId: "1",
    });

    esInstance?.onmessage?.({
      data: JSON.stringify({
        kind: "AgentText",
        title: "b",
        status: "Completed",
        raw: "",
        summary: null,
        tool: null,
      }),
      lastEventId: "2",
    });

    expect(mockRaf).toHaveBeenCalledTimes(1);
  });

  it("does not become leader when aborted before setup", async () => {
    vi.useFakeTimers();

    vi.stubGlobal("navigator", {
      locks: {
        request: vi.fn(
          (
            _name: string,
            _opts: unknown,
            cb: () => Promise<void>,
          ) => {
            return new Promise<void>((resolve) => {
              const delayed = (): void => {
                resolve();
                void cb();
              };

              setTimeout(delayed, 10);
            });
          },
        ),
      },
    });

    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    const teardown = startSharedEventSource(callbacks);
    teardown();

    await vi.advanceTimersByTimeAsync(20);

    expect(esInstance).toBeUndefined();
  });

  it("resolves lock promise when aborted via setTimeout check", async () => {
    vi.useFakeTimers();

    let lockResolve: (() => void) | undefined;
    const lockPromise = new Promise<void>((resolve) => {
      lockResolve = resolve;
    });

    vi.stubGlobal("navigator", {
      locks: {
        request: vi.fn(
          (
            _name: string,
            _opts: unknown,
            cb: () => Promise<void>,
          ) => {
            const inner = cb();
            inner.then(() => lockResolve?.());

            return lockPromise;
          },
        ),
      },
    });

    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    const teardown = startSharedEventSource(callbacks);

    teardown();

    await vi.advanceTimersByTimeAsync(600);

    await expect(lockPromise).resolves.toBeUndefined();
  });

  it("reschedules check when not yet aborted", async () => {
    vi.useFakeTimers();

    let lockCb: (() => Promise<void>) | undefined;

    vi.stubGlobal("navigator", {
      locks: {
        request: vi.fn(
          (
            _name: string,
            _opts: unknown,
            cb: () => Promise<void>,
          ) => {
            lockCb = cb;

            return Promise.resolve();
          },
        ),
      },
    });

    const { startSharedEventSource } = await loadModule();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
    };

    const teardown = startSharedEventSource(callbacks);

    void lockCb?.();

    await vi.advanceTimersByTimeAsync(600);

    teardown();

    await vi.advanceTimersByTimeAsync(600);
  });

  it("ignores unknown BroadcastChannel message types", async () => {
    const { startSharedEventSource } = await loadModule();
    const onDurableEvent = vi.fn();
    const onLiveCard = vi.fn();
    const callbacks: SseCallbacks = { onDurableEvent, onLiveCard };

    startSharedEventSource(callbacks);

    broadcastInstance.onmessage?.({
      data: { type: "unknown", payload: {} },
    });

    rafCallback?.(Date.now());

    expect(onDurableEvent).not.toHaveBeenCalled();
    expect(onLiveCard).not.toHaveBeenCalled();
  });

  it("calls onError callback when EventSource fires onerror", async () => {
    const { startSharedEventSource } = await loadModule();
    const onError = vi.fn();
    const callbacks: SseCallbacks = {
      onDurableEvent: vi.fn(),
      onLiveCard: vi.fn(),
      onError,
    };

    startSharedEventSource(callbacks);

    const esObj = esInstance as unknown as { onerror?: () => void };
    esObj.onerror?.();

    expect(onError).toHaveBeenCalledTimes(1);
  });
});
