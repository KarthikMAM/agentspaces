/**
 * Syntax-highlighted code block using Shiki core with JS regex engine.
 *
 * Renders code/output in tool-call cards with real syntax highlighting via the
 * Shiki core highlighter (cached singleton, JS RegExp engine, dynamic lang
 * import). Large outputs are truncated/folded with an expand path per the
 * tiered budget defense.
 */

import { useState, useCallback, memo, useEffect, useRef } from "react";
import { createHighlighterCore } from "shiki/core";
import { createJavaScriptRegexEngine } from "shiki/engine/javascript";
import type { HighlighterCore } from "shiki/core";

/** Maximum lines to display before truncation. */
const MAX_VISIBLE_LINES = 100;

/** Size threshold in bytes above which tokenization is offloaded to a worker. */
const WORKER_SIZE_THRESHOLD = 1_048_576;

/**
 * Determines whether content should be tokenized off the main thread.
 *
 * Content exceeding the size threshold is delegated to a web worker to avoid
 * blocking the UI thread with expensive tokenization of large payloads.
 *
 * @param content - The code string to evaluate.
 * @returns True when content length exceeds the worker threshold.
 */
export function shouldUseWorker(content: string): boolean {
  return content.length > WORKER_SIZE_THRESHOLD;
}

/** Cached Shiki core highlighter singleton. */
let highlighterPromise: Promise<HighlighterCore> | undefined;

/**
 * Returns the cached Shiki core highlighter singleton.
 *
 * Lazily creates a single highlighter instance with the JS regex engine and
 * dynamic language imports. The instance is shared across all CodeBlock renders
 * to avoid repeated initialization overhead. Uses the lightweight JS engine
 * instead of the heavy Oniguruma WASM.
 *
 * @returns A promise resolving to the Shiki core highlighter instance.
 */
function getHighlighter(): Promise<HighlighterCore> {
  if (highlighterPromise === undefined) {
    highlighterPromise = createHighlighterCore({
      engine: createJavaScriptRegexEngine(),
      themes: [
        import("shiki/themes/github-dark.mjs"),
        import("shiki/themes/github-light.mjs"),
      ],
      langs: [
        import("shiki/langs/typescript.mjs"),
        import("shiki/langs/javascript.mjs"),
        import("shiki/langs/rust.mjs"),
        import("shiki/langs/json.mjs"),
        import("shiki/langs/bash.mjs"),
        import("shiki/langs/python.mjs"),
        import("shiki/langs/html.mjs"),
        import("shiki/langs/css.mjs"),
      ],
    });
  }

  return highlighterPromise;
}

/** Props for the CodeBlock component. */
interface CodeBlockProps {
  /** The code content to render. */
  readonly code: string;
  /** The programming language for highlighting. */
  readonly language?: string;
}

/**
 * Renders a syntax-highlighted code block using Shiki core with truncation.
 *
 * Displays up to MAX_VISIBLE_LINES by default. A "Show more" control expands
 * the full content. Shiki produces tokenized HTML that is injected as innerHTML
 * for real syntax highlighting. Falls back to plain text if Shiki fails.
 *
 * @param props - The code content and optional language.
 * @returns The rendered syntax-highlighted code block.
 */
export const CodeBlock = memo(function CodeBlock(
  { code, language }: CodeBlockProps,
): React.JSX.Element {
  const [expanded, setExpanded] = useState(false);
  const [highlightedHtml, setHighlightedHtml] = useState<string>("");
  const codeRef = useRef<HTMLDivElement>(null);
  const lines = code.split("\n");
  const isTruncated = lines.length > MAX_VISIBLE_LINES && !expanded;

  const displayedCode = isTruncated
    ? lines.slice(0, MAX_VISIBLE_LINES).join("\n")
    : code;

  const toggleExpand = useCallback((): void => {
    setExpanded(true);
  }, []);

  useEffect(() => {
    let cancelled = false;

    async function highlight(): Promise<void> {
      const highlighter = await getHighlighter();
      const lang = language ?? "text";
      const loadedLangs = highlighter.getLoadedLanguages();

      const resolvedLang = loadedLangs.includes(lang) ? lang : "text";

      const html = highlighter.codeToHtml(displayedCode, {
        lang: resolvedLang,
        theme: "github-dark",
      });

      if (!cancelled) {
        setHighlightedHtml(html);
      }
    }

    void highlight();

    return (): void => {
      cancelled = true;
    };
  }, [displayedCode, language]);

  useEffect(() => {
    if (highlightedHtml.length > 0 && codeRef.current) {
      codeRef.current.innerHTML = highlightedHtml;
    }
  }, [highlightedHtml]);

  return (
    <div className="mt-2 overflow-hidden rounded border border-border">
      {language !== undefined && (
        <div className="border-b border-border bg-muted px-3 py-1 text-xs text-muted-foreground">
          {language}
        </div>
      )}

      {highlightedHtml.length > 0 ? (
        <div
          ref={codeRef}
          className="overflow-x-auto p-3 text-xs [&_pre]:m-0 [&_pre]:bg-transparent"
          data-testid="shiki-output"
        />
      ) : (
        <pre className="overflow-x-auto p-3 text-xs">
          <code>{displayedCode}</code>
        </pre>
      )}

      {isTruncated && (
        <button
          type="button"
          onClick={toggleExpand}
          className="w-full border-t border-border bg-muted px-3 py-1 text-xs text-primary hover:bg-muted/80"
        >
          Show all {lines.length} lines
        </button>
      )}
    </div>
  );
});
