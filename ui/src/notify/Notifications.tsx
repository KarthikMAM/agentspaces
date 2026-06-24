/**
 * Virtualized in-app notification surface.
 *
 * Gates/blocks notify immediately; "task finished" notifications batch.
 * The notification list is virtualized via TanStack Virtual for performance
 * with large notification counts.
 */

import { memo, useRef } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { useNotifications } from "@/notify/useNotifications";

/** Height estimate for each notification item (pixels). */
const NOTIFICATION_HEIGHT = 72;

/**
 * The notification panel component.
 *
 * Renders a virtualized list of active notifications sorted by priority.
 * Each notification is dismissible.
 *
 * @returns The rendered notification panel.
 */
export const Notifications = memo(
  function Notifications(): React.JSX.Element {
    const { notifications, dismiss } = useNotifications();
    const scrollRef = useRef<HTMLDivElement>(null);

    const virtualizer = useVirtualizer({
      count: notifications.length,
      getScrollElement: () => scrollRef.current,
      estimateSize: () => NOTIFICATION_HEIGHT,
      overscan: 3,
    });

    if (notifications.length === 0) {
      return <></>;
    }

    return (
      <div
        ref={scrollRef}
        className="fixed bottom-4 right-4 z-40 flex max-h-96 w-80 flex-col overflow-y-auto"
      >
        <div
          className="relative h-[var(--list-h)]"
          style={{ "--list-h": `${virtualizer.getTotalSize()}px` } as React.CSSProperties}
        >
          {virtualizer.getVirtualItems().map((vItem) => {
            const notif = notifications[vItem.index];
            const vars = {
              "--item-top": `${vItem.start}px`,
              "--item-h": `${vItem.size}px`,
            } as React.CSSProperties;

            return (
              <div
                key={notif.id}
                className="absolute left-0 w-full p-1 top-[var(--item-top)] h-[var(--item-h)]"
                style={vars}
              >
                <div
                  className="rounded-lg border border-border bg-card p-3 shadow-lg"
                  role="alert"
                >
                  <div className="flex items-start justify-between gap-2">
                    <div className="flex-1">
                      <p className="text-sm font-medium">
                        {notif.title}
                      </p>
                      {notif.summary !== undefined && (
                        <p className="mt-1 text-xs text-muted-foreground">
                          {notif.summary}
                        </p>
                      )}
                    </div>

                    <button
                      type="button"
                      onClick={() => dismiss(notif.id)}
                      className="text-muted-foreground hover:text-foreground"
                      aria-label="Dismiss notification"
                    >
                      ×
                    </button>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    );
  },
);
