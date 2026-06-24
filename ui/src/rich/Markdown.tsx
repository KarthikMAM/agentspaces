/**
 * GFM markdown renderer using Streamdown with real mermaid integration.
 *
 * Renders message/agent-text bodies via the Streamdown React component with
 * parseIncompleteMarkdown for streaming healing, the mermaid prop for native
 * mermaid SVG rendering, and shikiTheme for syntax highlighting integration.
 * XSS-hardened via the sanitize policy.
 */

import { memo } from "react";
import { Streamdown } from "streamdown";
import type { MermaidOptions, ThemeInput } from "streamdown";
import { isAllowedUri } from "@/rich/sanitize";

/** Props for the Markdown renderer. */
interface MarkdownProps {
  /** The raw markdown content to render. */
  readonly content: string;
  /** Whether the content is still streaming (incomplete). */
  readonly streaming?: boolean;
}

/** Mermaid configuration passed to Streamdown for native diagram rendering. */
const MERMAID_CONFIG: MermaidOptions = {
  config: {
    startOnLoad: false,
    securityLevel: "strict",
    theme: "dark",
  },
};

/** Shiki theme pair for light/dark code highlighting within Streamdown. */
const SHIKI_THEME: [ThemeInput, ThemeInput] = ["github-dark", "github-light"];

/** Allowed HTML elements for XSS-hardened rendering. */
const ALLOWED_ELEMENTS = [
  "p", "h1", "h2", "h3", "h4", "h5", "h6",
  "ul", "ol", "li", "blockquote",
  "code", "pre", "em", "strong",
  "a", "img",
  "table", "thead", "tbody", "tr", "th", "td",
  "hr", "br", "del", "sup", "sub",
  "span", "div",
] as const;

/**
 * Sanitizes a URL for safe rendering in markdown links.
 *
 * @param url - The URL to validate.
 * @returns The URL unchanged if safe, or undefined if dangerous.
 */
export function sanitizeUrl(url: string): string | undefined {
  if (isAllowedUri(url)) {
    return url;
  }

  return undefined;
}

/**
 * Renders sanitized GFM markdown with Streamdown + native mermaid.
 *
 * Uses Streamdown in streaming mode during active streaming, switching to
 * static on completion. Mermaid fences render as real SVG diagrams via the
 * mermaid prop. parseIncompleteMarkdown heals broken streaming markdown.
 *
 * @param props - The markdown content and streaming state.
 * @returns The rendered markdown tree with mermaid SVG diagrams.
 */
export const MarkdownRenderer = memo(function MarkdownRenderer(
  { content, streaming }: MarkdownProps,
): React.JSX.Element {
  const mode = streaming === true ? "streaming" : "static";

  return (
    <div
      className="prose prose-sm max-w-none text-foreground"
      data-streaming={streaming}
    >
      <Streamdown
        mode={mode}
        parseIncompleteMarkdown={streaming === true}
        mermaid={MERMAID_CONFIG}
        shikiTheme={SHIKI_THEME}
        urlTransform={sanitizeUrl}
        allowedElements={[...ALLOWED_ELEMENTS]}
        skipHtml
      >
        {content}
      </Streamdown>
    </div>
  );
});
