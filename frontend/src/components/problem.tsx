import { ApiError } from "@/lib/client";
import { messageFor } from "@/lib/messages";

/** A failed request: a sentence for the visitor and the Problem Details behind it. */
export function ProblemView({ error }: { error: ApiError }) {
  return (
    <div className="problem" role="alert">
      <strong>{messageFor(error.slug)}</strong>
      <div className="muted small">
        {error.status > 0 && `${error.status} · `}
        {error.title}
        {error.detail && `. ${error.detail}`}
        {error.requestId && ` · запит ${error.requestId}`}
      </div>
    </div>
  );
}
