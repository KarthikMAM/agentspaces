/**
 * XSS-hardening policy for rendered markdown content.
 *
 * Provider/file-derived markdown is UNTRUSTED at the render boundary.
 * This module enforces an allowlist: only GFM elements, no raw HTML
 * passthrough, no event handlers, and scheme-restricted URIs.
 */

/** Allowed HTML element tag names for GFM rendering. */
const ALLOWED_TAGS = new Set([
  "p", "h1", "h2", "h3", "h4", "h5", "h6",
  "ul", "ol", "li", "blockquote",
  "code", "pre", "em", "strong",
  "a", "img",
  "table", "thead", "tbody", "tr", "th", "td",
  "hr", "br", "del", "sup", "sub",
]);

/** Allowed URI schemes for href/src attributes. */
const ALLOWED_SCHEMES = new Set(["http:", "https:", "mailto:"]);

/** Maximum text size for mermaid diagrams (characters). */
export const MERMAID_MAX_TEXT_SIZE = 50_000;

/** Maximum edge count for mermaid diagrams. */
export const MERMAID_MAX_EDGES = 500;

/**
 * Checks whether an HTML tag name is in the safe allowlist.
 *
 * @param tag - The lowercase tag name to validate.
 * @returns True when the tag is safe for rendering.
 */
export function isAllowedTag(tag: string): boolean {
  return ALLOWED_TAGS.has(tag.toLowerCase());
}

/**
 * Checks whether a URI is safe for href/src attributes.
 *
 * Rejects javascript:, vbscript:, data:, and non-allowlisted schemes.
 *
 * @param uri - The URI string to validate.
 * @returns True when the URI scheme is in the allowlist.
 */
export function isAllowedUri(uri: string): boolean {
  const trimmed = uri.trim().toLowerCase();

  if (trimmed.startsWith("javascript:")) {
    return false;
  }

  if (trimmed.startsWith("vbscript:")) {
    return false;
  }

  if (trimmed.startsWith("data:")) {
    return false;
  }

  const parsed = new URL(uri, "https://placeholder.local");

  return ALLOWED_SCHEMES.has(parsed.protocol);
}

/**
 * Strips all on* event handler attributes from an attributes map.
 *
 * @param attrs - Record of attribute name to value.
 * @returns A new record with event handlers removed.
 */
export function stripEventHandlers(
  attrs: Record<string, string>,
): Record<string, string> {
  const cleaned: Record<string, string> = {};

  for (const [key, value] of Object.entries(attrs)) {
    if (key.toLowerCase().startsWith("on")) {
      continue;
    }

    cleaned[key] = value;
  }

  return cleaned;
}

/**
 * Validates mermaid diagram source against size guards.
 *
 * @param source - The raw mermaid diagram text.
 * @returns True when the diagram is within safe rendering limits.
 */
export function isMermaidSafe(source: string): boolean {
  if (source.length > MERMAID_MAX_TEXT_SIZE) {
    return false;
  }

  const arrowCount = (source.match(/-->/g) ?? []).length;
  const dashCount = (source.match(/---/g) ?? []).length;
  const labelCount = (source.match(/--\|/g) ?? []).length;
  const edgeCount = arrowCount + dashCount + labelCount;

  return edgeCount <= MERMAID_MAX_EDGES;
}
