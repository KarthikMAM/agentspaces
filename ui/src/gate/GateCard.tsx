/**
 * Gate card component — renders the approve/deny UI for permission gates.
 *
 * Posts the operator's decision to POST /gate/{id} with the auth token.
 * Answerable in place (the notification is the decision card).
 */

import { useState, useCallback } from "react";
import { apiPost } from "@/api/client";
import type { Event, GateDecision } from "@/types";

/** Props for the GateCard component. */
interface GateCardProps {
  readonly event: Event;
}

/**
 * Renders an in-place gate decision card with Allow/Cancel buttons.
 *
 * Disables buttons after submission to prevent double-posting. Shows the
 * submission result (success or error) inline.
 *
 * @param props - The gate event to render a decision UI for.
 * @returns The rendered gate card.
 */
export function GateCard({ event }: GateCardProps): React.JSX.Element {
  const [submitted, setSubmitted] = useState(false);
  const [error, setError] = useState<string | undefined>(undefined);

  const handleDecision = useCallback(
    async (decision: GateDecision): Promise<void> => {
      setSubmitted(true);

      const result = await apiPost(`/gate/${event.seq}`, { decision });

      if (!result.success) {
        setError(result.error.message);
        setSubmitted(false);
      }
    },
    [event.seq],
  );

  const handleAllow = useCallback((): void => {
    void handleDecision("allow");
  }, [handleDecision]);

  const handleCancel = useCallback((): void => {
    void handleDecision("cancel");
  }, [handleDecision]);

  if (submitted && error === undefined) {
    return <p className="mt-2 text-sm text-success">Decision submitted.</p>;
  }

  return (
    <div className="mt-2 flex flex-col gap-2">
      <p className="text-sm text-muted-foreground">
        {event.card.summary ?? "A permission gate requires your decision."}
      </p>

      <div className="flex gap-2">
        <button
          type="button"
          disabled={submitted}
          onClick={handleAllow}
          className="rounded bg-success px-3 py-1 text-sm font-medium text-primary-foreground"
        >
          Allow
        </button>
        <button
          type="button"
          disabled={submitted}
          onClick={handleCancel}
          className="rounded bg-destructive px-3 py-1 text-sm font-medium text-primary-foreground"
        >
          Cancel
        </button>
      </div>

      {error !== undefined && (
        <p className="text-sm text-destructive">{error}</p>
      )}
    </div>
  );
}
