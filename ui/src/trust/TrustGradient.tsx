/**
 * Trust gradient UI — Watching / Supervising / Hands-off mode selector.
 *
 * Tunes the home default, notification volume, and where the task view lands.
 * Persisted via the zustand UI prefs store.
 */

import { useCallback, memo } from "react";
import { useUiPrefsStore } from "@/store/uiPrefs";
import type { TrustMode } from "@/types";

/** Configuration for each trust mode. */
interface TrustModeConfig {
  readonly id: TrustMode;
  readonly label: string;
  readonly description: string;
}

/** The three trust gradient modes with their descriptions. */
const TRUST_MODES: TrustModeConfig[] = [
  {
    id: "watching",
    label: "Watching",
    description: "Full notification volume. Land on live feed.",
  },
  {
    id: "supervising",
    label: "Supervising",
    description: "Gate notifications only. Land on attention queue.",
  },
  {
    id: "hands-off",
    label: "Hands-off",
    description: "Minimal notifications. Auto-resolve where safe.",
  },
];

/**
 * The trust gradient selector component.
 *
 * Renders three mode buttons. The active mode is visually highlighted.
 * Selecting a mode updates the persisted UI prefs store.
 *
 * @returns The rendered trust gradient selector.
 */
export const TrustGradient = memo(function TrustGradient(): React.JSX.Element {
  const currentMode = useUiPrefsStore((s) => s.trustMode);
  const setTrustMode = useUiPrefsStore((s) => s.setTrustMode);

  const handleSelect = useCallback(
    (mode: TrustMode): void => {
      setTrustMode(mode);
    },
    [setTrustMode],
  );

  return (
    <div className="flex gap-1 rounded-lg border border-border bg-card p-1">
      {TRUST_MODES.map((mode) => (
        <button
          key={mode.id}
          type="button"
          onClick={() => handleSelect(mode.id)}
          title={mode.description}
          className={`rounded px-3 py-1.5 text-xs font-medium transition-colors ${
            currentMode === mode.id
              ? "bg-primary text-primary-foreground"
              : "text-muted-foreground hover:text-foreground"
          }`}
          aria-pressed={currentMode === mode.id}
        >
          {mode.label}
        </button>
      ))}
    </div>
  );
});
