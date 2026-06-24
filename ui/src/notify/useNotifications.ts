/**
 * Notification state management hook.
 *
 * Manages the in-app notification queue with batching and ranking. Gate/block
 * notifications are immediate (priority high); "finished" notifications batch
 * on a timer. Never one ping per tool call. Supports three-tier priority
 * ranking: high > normal > low.
 */

import { create } from "zustand";

/** Priority levels for notification ranking. */
type NotificationPriority = "high" | "normal" | "low";

/** Priority weights for three-tier sort ordering. */
const PRIORITY_WEIGHT: Record<NotificationPriority, number> = {
  high: 0,
  normal: 1,
  low: 2,
};

/** A single in-app notification. */
export interface Notification {
  readonly id: string;
  readonly title: string;
  readonly summary?: string;
  readonly priority: NotificationPriority;
  readonly timestamp: number;
  readonly taskId?: number;
}

/** The named return interface for the useNotifications hook. */
export interface UseNotificationsResult {
  readonly notifications: Notification[];
  readonly notify: NotificationState["notify"];
  readonly dismiss: NotificationState["dismiss"];
  readonly clearAll: NotificationState["clearAll"];
}

/** The shape of the notification store. */
interface NotificationState {
  readonly notifications: Notification[];
  /** Adds a notification. High-priority items appear immediately. */
  readonly notify: (notif: Omit<Notification, "id" | "timestamp">) => void;
  /** Dismisses a notification by id. Naturally idempotent. */
  readonly dismiss: (id: string) => void;
  /** Clears all notifications. */
  readonly clearAll: () => void;
}

/** Counter for generating unique notification ids. */
let nextId = 1;

/** Batch interval for normal/low-priority notifications (milliseconds). */
const BATCH_INTERVAL_MS = 500;

/** Pending normal/low-priority notifications awaiting batch flush. */
let pendingBatch: Omit<Notification, "id" | "timestamp">[] = [];

/** Timer handle for the batch flush. */
let batchTimer: ReturnType<typeof setTimeout> | undefined;

/**
 * Generates a unique notification id.
 *
 * @returns A string id unique within this session.
 */
function generateId(): string {
  const id = `notif-${nextId}`;
  nextId++;

  return id;
}

/**
 * Compares two notifications for priority sorting.
 *
 * Uses a three-tier priority weight (high=0, normal=1, low=2). Within the
 * same priority tier, newer notifications (higher timestamp) sort first.
 *
 * @param a - First notification to compare.
 * @param b - Second notification to compare.
 * @returns A negative number if a sorts before b, positive if after, zero if equal.
 */
export function compareNotifications(a: Notification, b: Notification): number {
  const weightDiff = PRIORITY_WEIGHT[a.priority] - PRIORITY_WEIGHT[b.priority];

  if (weightDiff !== 0) {
    return weightDiff;
  }

  return b.timestamp - a.timestamp;
}

/** The zustand notification store. */
const useNotificationStore = create<NotificationState>((set) => ({
  notifications: [],
  notify: (notif): void => {
    if (notif.priority === "high") {
      const entry: Notification = {
        ...notif,
        id: generateId(),
        timestamp: Date.now(),
      };

      set((state) => {
        const updated = [...state.notifications, entry]
          .sort(compareNotifications);

        return { notifications: updated };
      });
      return;
    }

    pendingBatch.push(notif);

    if (batchTimer !== undefined) {
      return;
    }

    batchTimer = setTimeout(() => {
      const batch = pendingBatch;
      pendingBatch = [];
      batchTimer = undefined;

      const entries: Notification[] = batch.map((n) => ({
        ...n,
        id: generateId(),
        timestamp: Date.now(),
      }));

      set((state) => {
        const updated = [...state.notifications, ...entries]
          .sort(compareNotifications);

        return { notifications: updated };
      });
    }, BATCH_INTERVAL_MS);
  },
  dismiss: (id): void => {
    set((state) => ({
      notifications: state.notifications.filter((n) => n.id !== id),
    }));
  },
  clearAll: (): void => {
    set({ notifications: [] });
  },
}));

/**
 * Hook providing access to the notification surface state and actions.
 *
 * @returns The current notifications list and action functions as a named interface.
 */
export function useNotifications(): UseNotificationsResult {
  const notifications = useNotificationStore((s) => s.notifications);
  const notify = useNotificationStore((s) => s.notify);
  const dismiss = useNotificationStore((s) => s.dismiss);
  const clearAll = useNotificationStore((s) => s.clearAll);

  return { notifications, notify, dismiss, clearAll };
}
