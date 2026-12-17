import { useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { FileQuestion, MousePointerClick } from "lucide-react";
import { ErrorPanel } from "../components/ErrorPanel";

/** Shown at /ui before a namespace is picked. */
export function HomePage() {
  return (
    <div className="page-center" data-testid="home">
      <div className="empty-state">
        <MousePointerClick size={28} />
        <h1>Pick a namespace</h1>
        <p>Choose a namespace on the left to search its traces. Each one shows how many spans it holds and when it was last written to.</p>
      </div>
    </div>
  );
}

/** A URL inside /ui that is not a page. */
export function NotFoundPage() {
  return (
    <div className="page-center" data-testid="not-found">
      <div className="empty-state">
        <FileQuestion size={28} />
        <h1>There is no page at this address</h1>
        <p>The link may be cut off or mistyped.</p>
        <Link to="/" className="button primary">
          Go to the start page
        </Link>
      </div>
    </div>
  );
}

/**
 * Shown when a page fails while it is being drawn. Retry loads the page's
 * data afresh before drawing again: the data may be what tripped it up.
 */
export function RouteError({ error, reset }: { error: unknown; reset: () => void }) {
  const queryClient = useQueryClient();
  const retry = () => {
    void queryClient.resetQueries().finally(reset);
  };
  return (
    <div className="page-center">
      <ErrorPanel error={error} what="This page" onRetry={retry} />
    </div>
  );
}
