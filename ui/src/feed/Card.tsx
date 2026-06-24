/**
 * A single event card in the feed — collapsed by default, expand on click.
 *
 * Follows the W3C-APG Disclosure pattern: the caret is a button with
 * aria-expanded, toggled by Enter/Space. Heavy body content renders only on
 * expand (tiered budget defense).
 */

import { useState, useCallback } from "react";
import type { Event } from "@/types";
import { GateCard } from "@/gate/GateCard";
import { MarkdownRenderer } from "@/rich/Markdown";
import { CodeBlock } from "@/rich/CodeBlock";
import { DiffViewComponent } from "@/rich/DiffView";

/** Props for the CardItem component. */
interface CardItemProps {
  readonly event: Event;
}

/**
 * Renders one event card with disclosure semantics.
 *
 * Shows the card title and status in collapsed state. On expand, renders the
 * appropriate body (gate card, markdown, code, diff) based on event kind.
 *
 * @param props - The event to render.
 * @returns The rendered card element.
 */
export function CardItem({ event }: CardItemProps): React.JSX.Element {
  const [expanded, setExpanded] = useState(false);

  const toggleExpand = useCallback((): void => {
    setExpanded((prev) => !prev);
  }, []);

  const statusColor = resolveStatusColor(event.card.status);

  return (
    <div className="border-b border-border px-4 py-3">
      <button
        type="button"
        aria-expanded={expanded}
        onClick={toggleExpand}
        className="flex w-full items-center gap-2 text-left"
      >
        <span className={`h-2 w-2 rounded-full ${statusColor}`} />
        <span className="flex-1 truncate text-sm font-medium">
          {event.card.title}
        </span>
        <span className="text-xs text-muted-foreground">
          {event.card.kind}
        </span>
      </button>

      {expanded && <CardBody event={event} />}
    </div>
  );
}

/**
 * Renders the expanded card body based on event kind and tool type.
 *
 * Gate events render the approve/deny UI. ToolCall events route to the
 * appropriate rich renderer (diff, code, output). Message events render
 * sanitized GFM markdown. All heavy bodies load only on expand.
 *
 * @param props - The event whose body to render.
 * @returns The rendered body element.
 */
function CardBody({ event }: CardItemProps): React.JSX.Element {
  if (event.card.kind === "Gate") {
    return <GateCard event={event} />;
  }

  if (event.card.kind === "ToolCall" && event.card.tool !== undefined) {
    return (
      <ToolCardBody
        tool={event.card.tool}
        raw={event.card.raw}
        summary={event.card.summary}
      />
    );
  }

  if (event.card.raw.length > 0) {
    return (
      <div className="mt-2">
        <MarkdownRenderer content={event.card.raw} />
      </div>
    );
  }

  return (
    <div className="mt-2 text-sm text-muted-foreground">
      {event.card.summary ?? "No additional content."}
    </div>
  );
}

/**
 * Renders a tool-call card body with the appropriate renderer.
 *
 * Routes Diff kind to DiffView, Code/Output to CodeBlock, and Other to
 * summary text.
 *
 * @param props - The tool-call event to render.
 * @returns The rendered tool card body.
 */
/** Props for the ToolCardBody component. */
interface ToolCardBodyProps {
  readonly tool: NonNullable<Event["card"]["tool"]>;
  readonly raw: string;
  readonly summary: string | undefined;
}

/**
 * Renders a tool-call card body with the appropriate renderer.
 *
 * Routes Diff kind to DiffView, Code/Output to CodeBlock, and Other to
 * summary text.
 *
 * @param props - The tool, raw content, and summary.
 * @returns The rendered tool card body.
 */
function ToolCardBody({ tool, raw, summary }: ToolCardBodyProps): React.JSX.Element {
  if (tool.kind === "Diff") {
    return (
      <DiffViewComponent diff={raw} path={tool.path} />
    );
  }

  if (tool.kind === "Code" || tool.kind === "Output") {
    return <CodeBlock code={raw} language={tool.language} />;
  }

  return (
    <div className="mt-2 text-sm text-muted-foreground">
      {summary ?? `Tool: ${tool.name}`}
    </div>
  );
}

/**
 * Maps a card status to a Tailwind background color class.
 *
 * @param status - The card status value.
 * @returns The corresponding Tailwind class for the status indicator dot.
 */
function resolveStatusColor(status: string): string {
  if (status === "Completed") {
    return "bg-success";
  }

  if (status === "Failed") {
    return "bg-destructive";
  }

  if (status === "InProgress") {
    return "bg-primary";
  }

  return "bg-muted-foreground";
}
