/**
 * Centralized domain types mirroring the server's core schema.
 *
 * Every type the UI consumes from the server API is defined here. Inline types
 * in component signatures are prohibited (Q4.2).
 */

/** The kind of normalized event a card represents. */
export type EventKind =
  | "Comment"
  | "ToolCall"
  | "AgentText"
  | "Thinking"
  | "Gate"
  | "Checkpoint"
  | "Status";

/** The lifecycle status of a card. */
export type CardStatus =
  | "Pending"
  | "InProgress"
  | "Completed"
  | "Failed"
  | "Cancelled";

/** The category of content a tool-call card renders. */
export type ToolKind = "Diff" | "Code" | "Output" | "Other";

/** Metadata for a tool-call card body. */
export interface ToolCard {
  readonly name: string;
  readonly kind: ToolKind;
  readonly path: string | undefined;
  readonly language: string | undefined;
}

/** The one normalized card schema the UI feed renders. */
export interface Card {
  readonly kind: EventKind;
  readonly title: string;
  readonly summary: string | undefined;
  readonly tool: ToolCard | undefined;
  readonly status: CardStatus;
  readonly raw: string;
}

/** One durable event in the task's append-only log. */
export interface Event {
  readonly seq: number;
  readonly task_id: number;
  readonly stream_id: number;
  readonly parent_stream: number | undefined;
  readonly ts_micros: number;
  readonly card: Card;
  readonly body_id: number | undefined;
}

/** Which kind of entity a search hit refers to. */
export type SearchKind = "Task" | "Event";

/** One ranked search hit from the server. */
export interface SearchHit {
  readonly kind: SearchKind;
  readonly task_id: number;
  readonly seq: number | undefined;
  readonly title: string;
  readonly snippet: string | undefined;
  readonly score: number;
}

/** A page of ranked search hits. */
export interface SearchHits {
  readonly hits: readonly SearchHit[];
  readonly has_more: boolean;
}

/** The operator's gate decision. */
export type GateDecision = "allow" | "cancel";

/** The trust gradient mode that tunes UI density and notifications. */
export type TrustMode = "watching" | "supervising" | "hands-off";

/** A theme identifier. */
export type ThemeId = "primer-dark" | "primer-light" | "high-contrast";

/** UI density setting. */
export type Density = "comfortable" | "compact";

/** Persisted UI preferences synced to the server. */
export interface UiPrefs {
  readonly theme: ThemeId;
  readonly density: Density;
  readonly trustMode: TrustMode;
}

/** Feed filter facets — workflow is one more facet, never a board. */
export interface FeedFilter {
  readonly workflow: string | undefined;
  readonly state: string | undefined;
  readonly tags: readonly string[];
  readonly autopilot: boolean | undefined;
}

/** A discriminated result type for boundary error handling. */
export type SafeResult<T> =
  | { readonly success: true; readonly result: T }
  | { readonly success: false; readonly error: Error };
