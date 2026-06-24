/**
 * Tests for the UI preferences store.
 *
 * Verifies theme switching applies to the document and state updates.
 */

import { describe, it, expect, beforeEach } from "vitest";
import { useUiPrefsStore } from "@/store/uiPrefs";

describe("useUiPrefsStore", () => {
  beforeEach(() => {
    useUiPrefsStore.setState({
      theme: "primer-dark",
      density: "comfortable",
      trustMode: "supervising",
    });
  });

  it("defaults to primer-dark theme", () => {
    expect(useUiPrefsStore.getState().theme).toBe("primer-dark");
  });

  it("sets theme and updates state", () => {
    useUiPrefsStore.getState().setTheme("primer-light");

    expect(useUiPrefsStore.getState().theme).toBe("primer-light");
  });

  it("applies theme to document element", () => {
    useUiPrefsStore.getState().setTheme("high-contrast");

    expect(document.documentElement.getAttribute("data-theme")).toBe(
      "high-contrast",
    );
  });

  it("sets density mode", () => {
    useUiPrefsStore.getState().setDensity("compact");

    expect(useUiPrefsStore.getState().density).toBe("compact");
  });

  it("sets trust mode", () => {
    useUiPrefsStore.getState().setTrustMode("hands-off");

    expect(useUiPrefsStore.getState().trustMode).toBe("hands-off");
  });
});
