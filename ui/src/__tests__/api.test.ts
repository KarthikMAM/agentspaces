/**
 * Tests for the API client module.
 *
 * Mocks fetch at the global level to verify auth headers, error handling,
 * and JSON parsing at the boundary.
 */

import { describe, it, expect, beforeEach, vi } from "vitest";
import { apiGet, apiPost, apiPut } from "@/api/client";

const mockFetch = vi.fn();
globalThis.fetch = mockFetch;

describe("apiGet", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("reads token from meta tag when present", async () => {
    const meta = document.createElement("meta");
    meta.name = "auth-token";
    meta.content = "test-token-value";
    document.head.appendChild(meta);

    vi.resetModules();
    const { apiGet: apiGetFresh } = await import("@/api/client");

    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({}),
    });

    await apiGetFresh("/test");

    const call = mockFetch.mock.calls[0];
    expect(call[1].headers.Authorization).toBe("Bearer test-token-value");

    document.head.removeChild(meta);
  });

  it("returns success with parsed JSON on 200", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({ hits: [], has_more: false }),
    });

    const result = await apiGet<{ hits: []; has_more: boolean }>("/search?q=x");

    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.result.has_more).toBe(false);
    }
  });

  it("returns failure on non-ok response", async () => {
    mockFetch.mockResolvedValueOnce({ ok: false, status: 401 });

    const result = await apiGet("/search?q=x");

    expect(result.success).toBe(false);
  });

  it("includes Authorization header", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({}),
    });

    await apiGet("/search?q=x");

    const call = mockFetch.mock.calls[0];
    expect(call[1].headers.Authorization).toContain("Bearer");
  });
});

describe("apiPost", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("sends JSON body and returns success on 200", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const result = await apiPost("/gate/1", { decision: "allow" });

    expect(result.success).toBe(true);
  });

  it("returns failure on non-ok response", async () => {
    mockFetch.mockResolvedValueOnce({ ok: false, status: 404 });

    const result = await apiPost("/gate/999", { decision: "allow" });

    expect(result.success).toBe(false);
  });
});

describe("apiPut", () => {
  beforeEach(() => {
    mockFetch.mockReset();
  });

  it("sends JSON body with PUT method", async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      text: async () => "",
    });

    const result = await apiPut("/prefs/theme", { value: "primer-dark" });

    expect(result.success).toBe(true);

    const call = mockFetch.mock.calls[0];
    expect(call[1].method).toBe("PUT");
  });
});
