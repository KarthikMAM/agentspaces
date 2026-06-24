/**
 * Shared EventSource client using Web Locks leader election + BroadcastChannel.
 *
 * Only ONE tab holds the SSE connection. The leader applies events locally AND
 * posts them to followers via BroadcastChannel. On leader unload, the lock
 * auto-fails-over to a queued follower. Events batch on a requestAnimationFrame
 * flush (~16ms at 60Hz). Includes structured onerror handling for reconnection
 * visibility.
 */

import type { Card, Event } from "@/types";

/** The lock name for leader election across tabs. */
const LOCK_NAME = "agentspaces-sse-leader";

/** The channel name for cross-tab event broadcast. */
const CHANNEL_NAME = "agentspaces-sse";

/** Callback types for SSE consumers. */
export interface SseCallbacks {
  /** Called for each durable event (carries a global seq). */
  readonly onDurableEvent: (event: Event) => void;
  /** Called for each ephemeral live card (token chunks). */
  readonly onLiveCard: (card: Card, taskId: number) => void;
  /** Called when the SSE connection encounters an error. */
  readonly onError?: () => void;
}

/** Pending events buffered for the next animation frame flush. */
interface PendingFlush {
  readonly durable: Event[];
  readonly live: { card: Card; taskId: number }[];
}

/**
 * Starts the shared EventSource client.
 *
 * Acquires the Web Lock for leader election. The leader opens the EventSource;
 * followers listen on BroadcastChannel. Returns a teardown function.
 * Uses a never-resolving lock promise so the spec auto-fails-over on tab unload.
 *
 * @param callbacks - The event handlers for durable and live events.
 * @returns A cleanup function that closes the connection and releases resources.
 */
export function startSharedEventSource(callbacks: SseCallbacks): () => void {
  const channel = new BroadcastChannel(CHANNEL_NAME);
  let aborted = false;
  let eventSource: EventSource | undefined;
  let frameId = 0;
  const pending: PendingFlush = { durable: [], live: [] };

  const flush = (): void => {
    for (const event of pending.durable) {
      callbacks.onDurableEvent(event);
    }

    for (const item of pending.live) {
      callbacks.onLiveCard(item.card, item.taskId);
    }

    pending.durable.length = 0;
    pending.live.length = 0;
    frameId = 0;
  };

  const scheduleFlush = (): void => {
    if (frameId !== 0) {
      return;
    }

    frameId = requestAnimationFrame(flush);
  };

  const handleDurable = (event: Event): void => {
    pending.durable.push(event);
    scheduleFlush();
  };

  const handleLive = (card: Card, taskId: number): void => {
    pending.live.push({ card, taskId });
    scheduleFlush();
  };

  channel.onmessage = (msg: MessageEvent): void => {
    const data = msg.data as { type: string; payload: unknown };

    if (data.type === "durable") {
      handleDurable(data.payload as Event);
      return;
    }

    if (data.type === "live") {
      const p = data.payload as { card: Card; taskId: number };
      handleLive(p.card, p.taskId);
    }
  };

  const becomeLeader = (): void => {
    if (aborted) {
      return;
    }

    const lastSeq = localStorage.getItem("agentspaces-last-seq") ?? "";
    const url = lastSeq
      ? `/events?last_event_id=${lastSeq}`
      : "/events";

    eventSource = new EventSource(url);

    eventSource.onerror = (): void => {
      callbacks.onError?.();
    };

    eventSource.onmessage = (msg): void => {
      const parsed = JSON.parse(msg.data as string) as Card;
      const seq = Number(msg.lastEventId);
      const event: Event = {
        seq,
        task_id: 0,
        stream_id: 0,
        parent_stream: undefined,
        ts_micros: Date.now() * 1000,
        card: parsed,
        body_id: undefined,
      };

      localStorage.setItem("agentspaces-last-seq", String(seq));
      handleDurable(event);
      channel.postMessage({ type: "durable", payload: event });
    };

    eventSource.addEventListener("live", (msg) => {
      const parsed = JSON.parse(
        (msg).data as string,
      ) as Card;

      handleLive(parsed, 0);
      channel.postMessage({
        type: "live",
        payload: { card: parsed, taskId: 0 },
      });
    });
  };

  void navigator.locks.request(
    LOCK_NAME,
    { mode: "exclusive" },
    () => {
      becomeLeader();

      return new Promise<void>((resolve) => {
        const check = (): void => {
          if (aborted) {
            resolve();
            return;
          }

          setTimeout(check, 0);
        };

        check();
      });
    },
  );

  return (): void => {
    aborted = true;

    if (frameId !== 0) {
      cancelAnimationFrame(frameId);
    }

    eventSource?.close();
    channel.close();
  };
}
