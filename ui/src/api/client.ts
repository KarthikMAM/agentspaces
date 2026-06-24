/**
 * HTTP client for the loopback server API.
 *
 * Reads the auth token from the injected meta tag and includes it as a Bearer
 * token on every request. All fetch calls go through safeRunAsync at the
 * boundary with an AbortController timeout for resilience.
 */

import { safeRunAsync } from "@/lib/safeRun";
import type { SafeResult } from "@/types";

/** Default request timeout in milliseconds (30 seconds). */
const REQUEST_TIMEOUT_MS = 30_000;

/**
 * Reads the loopback auth token from the document meta tag.
 *
 * @returns The token string or empty string if not found.
 */
function readToken(): string {
  const meta = document.querySelector<HTMLMetaElement>(
    'meta[name="auth-token"]',
  );

  return meta?.content ?? "";
}

/** Cached token read once at module load. */
const TOKEN = readToken();

/**
 * Creates an AbortController with a timeout that aborts after the deadline.
 *
 * @returns An object with the signal and a cleanup function.
 */
function createTimeoutSignal(): { signal: AbortSignal; clear: () => void } {
  const controller = new AbortController();
  const timer = setTimeout(
    () => controller.abort(),
    REQUEST_TIMEOUT_MS,
  );

  return {
    signal: controller.signal,
    clear: (): void => { clearTimeout(timer); },
  };
}

/**
 * Parses a response body as JSON or returns undefined for empty bodies.
 *
 * @param response - The fetch Response to parse.
 * @returns The parsed JSON value or undefined for empty bodies.
 */
async function parseResponseBody<T>(response: Response): Promise<T> {
  const text = await response.text();

  if (text.length === 0) {
    return undefined as T;
  }

  return JSON.parse(text) as T;
}

/**
 * Performs an authenticated GET request to the server API.
 *
 * @param path - The relative API path (e.g. "/search?q=foo").
 * @returns A SafeResult wrapping the parsed JSON response.
 *
 * Naturally idempotent: a GET with the same path returns the same result
 * on an unchanged store.
 */
export async function apiGet<T>(path: string): Promise<SafeResult<T>> {
  return safeRunAsync(async () => {
    const { signal, clear } = createTimeoutSignal();

    const response = await fetch(path, {
      headers: { Authorization: `Bearer ${TOKEN}` },
      signal,
    });

    clear();

    if (!response.ok) {
      throw new Error(`GET ${path} failed: ${response.status}`);
    }

    return response.json() as Promise<T>;
  });
}

/**
 * Performs an authenticated POST request to the server API.
 *
 * @param path - The relative API path (e.g. "/gate/42").
 * @param body - The JSON-serializable request body.
 * @returns A SafeResult wrapping the parsed JSON response or void.
 *
 * Non-idempotent: each call may mutate server state.
 */
export async function apiPost<T>(
  path: string,
  body: unknown,
): Promise<SafeResult<T>> {
  return safeRunAsync(async () => {
    const { signal, clear } = createTimeoutSignal();

    const response = await fetch(path, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${TOKEN}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
      signal,
    });

    clear();

    if (!response.ok) {
      throw new Error(`POST ${path} failed: ${response.status}`);
    }

    return parseResponseBody<T>(response);
  });
}

/**
 * Performs an authenticated PUT request to the server API.
 *
 * @param path - The relative API path (e.g. "/prefs/theme").
 * @param body - The JSON-serializable request body.
 * @returns A SafeResult wrapping the response.
 *
 * Naturally idempotent: writing the same (key, val) twice leaves the
 * store in the same state.
 */
export async function apiPut<T>(
  path: string,
  body: unknown,
): Promise<SafeResult<T>> {
  return safeRunAsync(async () => {
    const { signal, clear } = createTimeoutSignal();

    const response = await fetch(path, {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${TOKEN}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
      signal,
    });

    clear();

    if (!response.ok) {
      throw new Error(`PUT ${path} failed: ${response.status}`);
    }

    return parseResponseBody<T>(response);
  });
}
