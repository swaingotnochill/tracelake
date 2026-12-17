import { Component, type ErrorInfo, type ReactNode } from "react";
import { ErrorPanel } from "./ErrorPanel";

interface Props {
  children: ReactNode;
  /** Called on Retry before drawing again, e.g. to load the data afresh. */
  onRetry?: () => void;
  /** Where the message is drawn: in the page area (the default) or in the sidebar's place. */
  place?: "page" | "sidebar";
}

interface State {
  error: unknown;
}

/** Last line of defence: a bug while drawing shows a message, not a blank page. */
export class ErrorBoundary extends Component<Props, State> {
  override state: State = { error: null };

  static getDerivedStateFromError(error: unknown): State {
    return { error };
  }

  override componentDidCatch(error: unknown, info: ErrorInfo): void {
    console.error("TraceLake viewer failed to draw", error, info.componentStack);
  }

  override render(): ReactNode {
    if (this.state.error === null) return this.props.children;
    const retry = () => {
      this.props.onRetry?.();
      this.setState({ error: null });
    };
    if (this.props.place === "sidebar") {
      return (
        <nav className="sidebar" aria-label="Tenants and namespaces" data-testid="sidebar">
          <ErrorPanel compact error={this.state.error} what="The list of namespaces" onRetry={retry} />
        </nav>
      );
    }
    return (
      <div className="page-center">
        <ErrorPanel error={this.state.error} what="This page" onRetry={retry} />
      </div>
    );
  }
}
