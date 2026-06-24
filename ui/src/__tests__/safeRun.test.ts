/**
 * Tests for the safeRun boundary utility.
 *
 * Verifies both sync and async variants handle success and error paths,
 * wrapping non-Error throws into proper Error instances.
 */

import { describe, it, expect } from "vitest";
import { safeRun, safeRunAsync } from "@/lib/safeRun";

describe("safeRun", () => {
  it("returns success result on a successful block", () => {
    const result = safeRun(() => 42);

    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.result).toBe(42);
    }
  });

  it("returns failure result when block throws an Error", () => {
    const result = safeRun(() => {
      throw new Error("boom");
    });

    expect(result.success).toBe(false);
    if (!result.success) {
      expect(result.error.message).toBe("boom");
    }
  });

  it("wraps non-Error throws into an Error with cause", () => {
    const result = safeRun(() => {
      throw "string error";
    });

    expect(result.success).toBe(false);
    if (!result.success) {
      expect(result.error.message).toBe("string error");
      expect(result.error.cause).toBe("string error");
    }
  });
});

describe("safeRunAsync", () => {
  it("returns success result on a resolved promise", async () => {
    const result = await safeRunAsync(async () => "ok");

    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.result).toBe("ok");
    }
  });

  it("returns failure result on a rejected promise", async () => {
    const result = await safeRunAsync(async () => {
      throw new Error("async boom");
    });

    expect(result.success).toBe(false);
    if (!result.success) {
      expect(result.error.message).toBe("async boom");
    }
  });

  it("wraps non-Error async throws into an Error", async () => {
    const result = await safeRunAsync(async () => {
      throw 404;
    });

    expect(result.success).toBe(false);
    if (!result.success) {
      expect(result.error.message).toBe("404");
    }
  });
});
