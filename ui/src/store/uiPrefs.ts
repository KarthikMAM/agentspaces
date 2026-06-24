/**
 * Zustand UI preferences store with persist middleware.
 *
 * Persists theme, density, and trust mode to localStorage (default) with a
 * custom StateStorage adapter that syncs to the server prefs table for
 * cross-device consistency.
 */

import { create } from "zustand";
import { persist, createJSONStorage } from "zustand/middleware";
import type { Density, ThemeId, TrustMode, UiPrefs } from "@/types";
import { createServerStorage } from "@/store/serverStorage";

/** The shape of the UI preferences store. */
interface UiPrefsState extends UiPrefs {
  /** Sets the active theme and updates the document attribute. */
  readonly setTheme: (theme: ThemeId) => void;
  /** Sets the density mode. */
  readonly setDensity: (density: Density) => void;
  /** Sets the trust gradient mode. */
  readonly setTrustMode: (mode: TrustMode) => void;
}

/**
 * Applies the theme to the document element before React paint.
 *
 * @param theme - The theme identifier to apply.
 */
function applyThemeToDocument(theme: ThemeId): void {
  document.documentElement.setAttribute("data-theme", theme);
}

/**
 * Creates the UI preferences store with localStorage persistence.
 *
 * The persist middleware partializes to only store theme/density/trustMode,
 * excluding action functions.
 */
export const useUiPrefsStore = create<UiPrefsState>()(
  persist(
    (set) => ({
      theme: "primer-dark",
      density: "comfortable",
      trustMode: "supervising",
      setTheme: (theme: ThemeId): void => {
        applyThemeToDocument(theme);
        set({ theme });
      },
      setDensity: (density: Density): void => {
        set({ density });
      },
      setTrustMode: (mode: TrustMode): void => {
        set({ trustMode: mode });
      },
    }),
    {
      name: "agentspaces-ui-prefs",
      storage: createJSONStorage(createServerStorage),
      partialize: (state) => ({
        theme: state.theme,
        density: state.density,
        trustMode: state.trustMode,
      }),
    },
  ),
);
