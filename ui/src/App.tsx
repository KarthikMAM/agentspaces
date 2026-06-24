/**
 * Root application shell — wires the shared EventSource and renders the layout.
 *
 * Owns the SSE connection lifecycle outside React's reconciliation cycle, and
 * provides the top-level layout (sidebar + main content area). The stream is
 * owned here (outside component render) and events flow into the zustand store.
 */

import { useEffect } from "react";
import { startSharedEventSource } from "@/stream/eventSource";
import { useEventsStore } from "@/store/events";
import { Feed } from "@/feed/Feed";
import { CommandPalette } from "@/cmdk/CommandPalette";
import { WorkflowLens } from "@/workflow/WorkflowLens";
import { Notifications } from "@/notify/Notifications";
import { TrustGradient } from "@/trust/TrustGradient";

/**
 * The root App component.
 *
 * Sets up the shared EventSource on mount and tears it down on unmount. The
 * SSE callbacks push events into the zustand store, which the Feed reads.
 * Integrates the workflow lens, notifications, and trust gradient.
 *
 * @returns The rendered application shell.
 */
export function App(): React.JSX.Element {
  const appendDurable = useEventsStore((s) => s.appendDurable);
  const appendLive = useEventsStore((s) => s.appendLive);

  useEffect(() => {
    const teardown = startSharedEventSource({
      onDurableEvent: appendDurable,
      onLiveCard: appendLive,
    });

    return teardown;
  }, [appendDurable, appendLive]);

  return (
    <div className="flex h-screen w-screen overflow-hidden bg-background text-foreground">
      <aside className="flex w-72 flex-col gap-4 overflow-y-auto border-r border-border p-4">
        <TrustGradient />
        <WorkflowLens />
      </aside>

      <main className="flex flex-1 flex-col overflow-hidden">
        <Feed />
      </main>

      <CommandPalette />
      <Notifications />
    </div>
  );
}
