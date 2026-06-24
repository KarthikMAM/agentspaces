/**
 * Tests for the useNotifications hook.
 *
 * Verifies notification adding, dismissal, priority sorting, and clearing.
 */

import { describe, it, expect, beforeEach, vi } from "vitest";
import { render, act } from "@testing-library/react";
import { useNotifications, compareNotifications } from "@/notify/useNotifications";
import type { Notification } from "@/notify/useNotifications";

/** Test helper that renders the hook and captures its return value. */
function renderHook(): { current: ReturnType<typeof useNotifications> } {
  const ref = { current: {} as ReturnType<typeof useNotifications> };

  function TestComponent(): React.JSX.Element {
    ref.current = useNotifications();

    return <></>;
  }

  render(<TestComponent />);

  return ref;
}

describe("useNotifications", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    const hook = renderHook();

    act(() => {
      hook.current.clearAll();
    });
  });

  it("starts with an empty notification list", () => {
    const hook = renderHook();

    expect(hook.current.notifications).toHaveLength(0);
  });

  it("adds a high-priority notification immediately", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "High", priority: "high" });
    });

    expect(hook.current.notifications).toHaveLength(1);
    expect(hook.current.notifications[0].title).toBe("High");
  });

  it("batches normal-priority notifications on a timer", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "Normal1", priority: "normal" });
      hook.current.notify({ title: "Normal2", priority: "normal" });
    });

    expect(hook.current.notifications).toHaveLength(0);

    act(() => {
      vi.advanceTimersByTime(500);
    });

    expect(hook.current.notifications).toHaveLength(2);
  });

  it("batches low-priority notifications on a timer", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "Low", priority: "low" });
    });

    expect(hook.current.notifications).toHaveLength(0);

    act(() => {
      vi.advanceTimersByTime(500);
    });

    expect(hook.current.notifications).toHaveLength(1);
  });

  it("sorts high-priority notifications first", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "Normal", priority: "normal" });
    });

    act(() => {
      vi.advanceTimersByTime(500);
    });

    act(() => {
      hook.current.notify({ title: "High", priority: "high" });
    });

    expect(hook.current.notifications[0].title).toBe("High");
  });

  it("dismisses a notification by id", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "Dismiss me", priority: "high" });
    });

    const id = hook.current.notifications[0].id;

    act(() => {
      hook.current.dismiss(id);
    });

    expect(hook.current.notifications).toHaveLength(0);
  });

  it("clears all notifications", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "One", priority: "high" });
      hook.current.notify({ title: "Two", priority: "high" });
    });

    act(() => {
      hook.current.clearAll();
    });

    expect(hook.current.notifications).toHaveLength(0);
  });

  it("generates unique ids for each notification", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "A", priority: "high" });
      hook.current.notify({ title: "B", priority: "high" });
    });

    const ids = hook.current.notifications.map((n) => n.id);

    expect(ids[0]).not.toBe(ids[1]);
  });

  it("sorts same-priority notifications by timestamp descending", () => {
    const hook = renderHook();

    vi.setSystemTime(new Date("2026-01-01T00:00:00Z"));

    act(() => {
      hook.current.notify({ title: "Earlier", priority: "high" });
    });

    vi.setSystemTime(new Date("2026-01-01T00:01:00Z"));

    act(() => {
      hook.current.notify({ title: "Later", priority: "high" });
    });

    expect(hook.current.notifications[0].title).toBe("Later");
    expect(hook.current.notifications[1].title).toBe("Earlier");
  });

  it("sorts low-priority below normal-priority", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "Low", priority: "low" });
      hook.current.notify({ title: "Normal", priority: "normal" });
    });

    act(() => {
      vi.advanceTimersByTime(500);
    });

    expect(hook.current.notifications[0].title).toBe("Normal");
    expect(hook.current.notifications[1].title).toBe("Low");
  });

  it("does not schedule a second timer while one is pending", () => {
    const hook = renderHook();

    act(() => {
      hook.current.notify({ title: "A", priority: "normal" });
    });

    act(() => {
      hook.current.notify({ title: "B", priority: "normal" });
    });

    act(() => {
      vi.advanceTimersByTime(500);
    });

    expect(hook.current.notifications).toHaveLength(2);
    vi.useRealTimers();
  });
});

describe("compareNotifications", () => {
  const base: Notification = {
    id: "1",
    title: "t",
    priority: "normal",
    timestamp: 1000,
  };

  it("sorts high-priority before non-high", () => {
    const high: Notification = { ...base, priority: "high" };
    const normal: Notification = { ...base, priority: "normal" };

    expect(compareNotifications(high, normal)).toBe(-1);
  });

  it("sorts non-high after high-priority", () => {
    const high: Notification = { ...base, priority: "high" };
    const normal: Notification = { ...base, priority: "normal" };

    expect(compareNotifications(normal, high)).toBe(1);
  });

  it("sorts same-priority by timestamp descending", () => {
    const earlier: Notification = { ...base, timestamp: 1000 };
    const later: Notification = { ...base, id: "2", timestamp: 2000 };

    expect(compareNotifications(earlier, later)).toBeGreaterThan(0);
  });

  it("returns zero for identical timestamps and priority", () => {
    const a: Notification = { ...base, timestamp: 1000 };
    const b: Notification = { ...base, id: "2", timestamp: 1000 };

    expect(compareNotifications(a, b)).toBe(0);
  });
});
