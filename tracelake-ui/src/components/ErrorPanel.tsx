import { CircleAlert, FileQuestion, Hourglass, KeyRound, Lock, RefreshCw, ServerCrash, Timer, WifiOff } from "lucide-react";
import type { ReactNode } from "react";
import { type ErrorKind, getToken, isApiError } from "../api/client";
import { authStore } from "../lib/authStore";

interface Explanation {
  icon: ReactNode;
  title: string;
  text: string;
}

function explain(kind: ErrorKind | "unknown", status: number | null, what: string): Explanation {
  const size = 22;
  switch (kind) {
    case "offline":
      return { icon: <WifiOff size={size} />, title: "Cannot reach the server", text: `The TraceLake server did not answer, so ${what} could not be loaded. It may be stopped or restarting.` };
    case "unauthorized":
      return getToken() === null
        ? { icon: <KeyRound size={size} />, title: "A token is needed (401)", text: `This server only answers requests that carry a valid token. Enter one to load ${what}.` }
        : { icon: <KeyRound size={size} />, title: "The token was not accepted (401)", text: `The server refused the token saved in this browser, so ${what} could not be loaded. Enter a valid one.` };
    case "forbidden":
      return { icon: <Lock size={size} />, title: "Not allowed (403)", text: `The token you are using does not give access to ${what}. Use a token for this tenant, or an admin token.` };
    case "not_found":
      return { icon: <FileQuestion size={size} />, title: "Not found (404)", text: `The server could not find ${what}. It may have been deleted, or the link is wrong.` };
    case "rate_limited":
      return { icon: <Hourglass size={size} />, title: "Too many requests (429)", text: "The server is limiting requests for this tenant right now. Wait a moment, then retry." };
    case "timeout":
      return { icon: <Timer size={size} />, title: "The query timed out (504)", text: "The server gave up after its time limit. Narrow the filters or the time range, or retry." };
    case "no_answer":
      return { icon: <Hourglass size={size} />, title: "No answer from the server", text: `The server took the request for ${what} but sent nothing back for a minute. It may be overloaded or stuck; retry, or check its log.` };
    case "server":
      return { icon: <ServerCrash size={size} />, title: `Server error (${status ?? "5xx"})`, text: `The server failed while loading ${what}. Its log has the details.` };
    case "bad_request":
      return { icon: <CircleAlert size={size} />, title: `The server rejected the request (${status ?? "4xx"})`, text: `The request for ${what} was not accepted.` };
    case "invalid":
      return { icon: <CircleAlert size={size} />, title: "Unexpected answer", text: `The server's answer for ${what} could not be read. Is this address really a TraceLake server?` };
    default:
      return { icon: <CircleAlert size={size} />, title: "Something went wrong", text: `${what} could not be shown.` };
  }
}

interface Props {
  error: unknown;
  /** What was being loaded, to finish the sentence "... could not be loaded". */
  what: string;
  onRetry: () => void;
  /** Smaller layout for the sidebar. */
  compact?: boolean;
  retrying?: boolean;
}

/** Explains a failure in plain words and always offers a way forward. */
export function ErrorPanel({ error, what, onRetry, compact = false, retrying = false }: Props) {
  const kind = isApiError(error) ? error.kind : "unknown";
  const status = isApiError(error) ? error.status : null;
  const detail = isApiError(error) ? error.detail : error instanceof Error ? error.message : null;
  const { icon, title, text } = explain(kind, status, what);
  const wantsToken = kind === "unauthorized" || kind === "forbidden";
  return (
    <div className={compact ? "error-panel compact" : "error-panel"} role="alert" data-testid="error-panel" data-kind={kind}>
      <div className="error-icon">{icon}</div>
      <div className="error-body">
        <h2>{title}</h2>
        <p>{text}</p>
        {detail && kind !== "offline" ? (
          <p className="error-detail">
            {isApiError(error) && kind !== "invalid" ? "Server said" : "Details"}: {detail}
          </p>
        ) : null}
        <div className="error-actions">
          <button type="button" className="button primary" onClick={onRetry} disabled={retrying} data-testid="retry">
            <RefreshCw size={14} className={retrying ? "spin" : undefined} /> {retrying ? "Retrying…" : "Retry"}
          </button>
          {wantsToken ? (
            <button type="button" className="button" onClick={() => authStore.show()} data-testid="change-token">
              <KeyRound size={14} /> {kind === "unauthorized" ? "Enter token" : "Change token"}
            </button>
          ) : null}
        </div>
      </div>
    </div>
  );
}
