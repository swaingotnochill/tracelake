import { useQueryClient } from "@tanstack/react-query";
import { Link, Outlet, useRouterState } from "@tanstack/react-router";
import { KeyRound } from "lucide-react";
import type React from "react";
import { useSyncExternalStore } from "react";
import { getToken, subscribeToken } from "../api/client";
import { authStore } from "../lib/authStore";
import { usePaneSize } from "../lib/panes";
import { useWindowSize } from "../lib/hooks";
import { ErrorBoundary } from "./ErrorBoundary";
import { Sidebar } from "./Sidebar";
import { Splitter } from "./Splitter";
import { ThemeToggle } from "./ThemeToggle";
import { TokenDialog } from "./TokenDialog";

/** The frame every page lives in: top bar, sidebar, the page, and the token dialog. */
export function Shell() {
  const hasToken = useSyncExternalStore(subscribeToken, () => getToken() !== null);
  const refused = useSyncExternalStore(authStore.subscribe, () => authStore.getSnapshot().refused);
  const path = useRouterState({ select: (state) => state.location.pathname });
  const queryClient = useQueryClient();
  const timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone;
  const [sidebarWidth] = usePaneSize("sidebar", useWindowSize().width);
  return (
    <div className="app">
      <header className="topbar">
        <Link to="/" className="brand" data-testid="brand">
          <img src="/ui/favicon.svg" alt="" width={20} height={20} /> TraceLake
        </Link>
        <span className="spacer" />
        <ThemeToggle />
        <span className="topbar-note" title="Dates and times on every page are shown in this time zone, the one this browser is set to" data-testid="time-zone">
          Times in {timeZone}
        </span>
        <button type="button" className="button subtle" onClick={() => authStore.show()} data-testid="token-button" title="Set or change the server token">
          <KeyRound size={14} />{" "}
          <span className={hasToken && refused ? "status-error" : undefined} data-testid="token-state">
            {hasToken ? (refused ? "Token refused" : "Token saved") : "Token"}
          </span>
        </button>
      </header>
      <div className="frame" style={{ "--sidebar-width": `${sidebarWidth}px` } as React.CSSProperties}>
        <ErrorBoundary place="sidebar" onRetry={() => void queryClient.resetQueries()}>
          <Sidebar />
        </ErrorBoundary>
        <Splitter pane="sidebar" side="left" label="Width of the namespace list" />
        <main className="main">
          <ErrorBoundary key={path} onRetry={() => void queryClient.resetQueries()}>
            <Outlet />
          </ErrorBoundary>
        </main>
      </div>
      <TokenDialog />
    </div>
  );
}
