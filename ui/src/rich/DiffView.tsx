/**
 * Performant diff view using @git-diff-view/react.
 *
 * Renders unified diffs in tool-call cards. Truncation is applied for large
 * diffs via a line-count gate before passing to the renderer.
 */

import { useState, useCallback, memo, useMemo } from "react";
import {
  DiffView as GitDiffView,
  DiffModeEnum,
  DiffFile,
} from "@git-diff-view/react";

/** Maximum diff lines before truncation applies. */
const MAX_VISIBLE_LINES = 200;

/** Props for the DiffView component. */
interface DiffViewProps {
  /** The raw unified diff content. */
  readonly diff: string;
  /** The file path being diffed. */
  readonly path?: string;
}

/**
 * Creates a DiffFile instance from a raw unified diff string.
 *
 * @param diff - The raw unified diff content.
 * @returns A DiffFile instance for the @git-diff-view renderer.
 */
function createDiffFileInstance(
  diff: string,
): InstanceType<typeof DiffFile> {
  return DiffFile.createInstance({
    newFile: { content: "", fileName: "" },
    oldFile: { content: "", fileName: "" },
    hunks: [diff],
  });
}

/**
 * Renders a file-edit diff using @git-diff-view/react.
 *
 * Displays the diff in split mode. Large diffs are truncated with a
 * "Show full diff" expand control.
 *
 * @param props - The diff content and optional file path.
 * @returns The rendered diff view.
 */
export const DiffViewComponent = memo(function DiffViewComponent(
  { diff, path }: DiffViewProps,
): React.JSX.Element {
  const [expanded, setExpanded] = useState(false);
  const lineCount = diff.split("\n").length;
  const isTruncated = lineCount > MAX_VISIBLE_LINES && !expanded;

  const displayedDiff = isTruncated
    ? diff.split("\n").slice(0, MAX_VISIBLE_LINES).join("\n")
    : diff;

  const toggleExpand = useCallback((): void => {
    setExpanded(true);
  }, []);

  const diffFile = useMemo(
    () => createDiffFileInstance(displayedDiff),
    [displayedDiff],
  );

  return (
    <div className="mt-2 overflow-hidden rounded border border-border">
      {path !== undefined && (
        <div className="border-b border-border bg-muted px-3 py-1 text-xs">
          {path}
        </div>
      )}

      <div
        className="overflow-x-auto text-xs"
        data-testid="diff-view-container"
      >
        <GitDiffView
          diffFile={diffFile}
          diffViewMode={DiffModeEnum.Split}
          diffViewHighlight
        />
      </div>

      {isTruncated && (
        <button
          type="button"
          onClick={toggleExpand}
          className="w-full border-t border-border bg-muted px-3 py-1 text-xs"
        >
          Show all {lineCount} lines
        </button>
      )}
    </div>
  );
});
