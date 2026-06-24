/**
 * Boundary error-handling utility — the one sanctioned try/catch site.
 *
 * Every trust boundary (fetch, EventSource, IPC) wraps its fallible operation
 * through safeRun or safeRunAsync. Business logic branches on the returned
 * SafeResult without raw try/catch.
 */

import type { SafeResult } from "@/types";

/**
 * Runs a synchronous block at a trust boundary.
 *
 * @param block - The synchronous operation to execute.
 * @returns A discriminated SafeResult carrying success or the caught error.
 */
export function safeRun<T>(block: () => T): SafeResult<T> {
  try {
    return { success: true, result: block() };
  } catch (caught: unknown) {
    if (caught instanceof Error) {
      return { success: false, error: caught };
    }

    return { success: false, error: new Error(String(caught), { cause: caught }) };
  }
}

/**
 * Runs an async block at a trust boundary, awaiting the promise internally.
 *
 * @param block - The async operation to execute.
 * @returns A discriminated SafeResult carrying success or the caught error.
 */
export async function safeRunAsync<T>(block: () => Promise<T>): Promise<SafeResult<T>> {
  try {
    return { success: true, result: await block() };
  } catch (caught: unknown) {
    if (caught instanceof Error) {
      return { success: false, error: caught };
    }

    return { success: false, error: new Error(String(caught), { cause: caught }) };
  }
}
