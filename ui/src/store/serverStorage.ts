/**
 * Custom zustand StateStorage adapter backed by the server prefs table.
 *
 * Reads and writes preferences via the server's /prefs/{key} endpoints for
 * cross-device sync. localStorage serves as the synchronous cache and offline
 * fallback. Writes propagate to the server asynchronously; reads prefer the
 * server value but fall back to localStorage when offline or on error.
 */

import { apiGet, apiPut } from "@/api/client";
import type { StateStorage } from "zustand/middleware";

/**
 * Creates a server-backed StateStorage adapter.
 *
 * On getItem: returns the localStorage value synchronously (the zustand persist
 * middleware calls getItem synchronously for hydration). A background fetch to
 * the server updates localStorage for the next session.
 *
 * On setItem: writes to localStorage immediately, then fires a non-blocking
 * PUT to the server for cross-device sync.
 *
 * On removeItem: removes from localStorage and fires a non-blocking PUT with
 * an empty value to the server.
 *
 * @returns A StateStorage-compatible adapter with server sync.
 */
export function createServerStorage(): StateStorage {
  return {
    getItem: (name: string): string | null => {
      const cached = localStorage.getItem(name);

      void apiGet<{ val: string }>(`/prefs/${encodeURIComponent(name)}`)
        .then((result) => {
          if (!result.success) {
            return;
          }

          if (result.result === undefined) {
            return;
          }

          localStorage.setItem(name, result.result.val);
        });

      return cached;
    },
    setItem: (name: string, value: string): void => {
      localStorage.setItem(name, value);

      void apiPut(`/prefs/${encodeURIComponent(name)}`, { val: value });
    },
    removeItem: (name: string): void => {
      localStorage.removeItem(name);

      void apiPut(`/prefs/${encodeURIComponent(name)}`, { val: "" });
    },
  };
}
