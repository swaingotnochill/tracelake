// One place for talking to the server: adds the token, turns every failure
// into an ApiError with a kind the UI can explain, and remembers the token.

export type ErrorKind =
  | "offline" // no answer at all: server down, connection refused, DNS
  | "unauthorized" // 401: a token is needed or the one we sent is wrong
  | "forbidden" // 403: the token may not do this
  | "not_found" // 404
  | "rate_limited" // 429
  | "timeout" // 504
  | "no_answer" // the server accepted the connection but sent nothing for a long time
  | "server" // any other 5xx
  | "bad_request" // 400 and other 4xx
  | "invalid"; // the answer was not the JSON we expected

export class ApiError extends Error {
  readonly kind: ErrorKind;
  readonly status: number | null;
  /** The server's own words, when it sent any. */
  readonly detail: string | null;

  constructor(kind: ErrorKind, status: number | null, detail: string | null) {
    super(detail ?? kind);
    this.name = "ApiError";
    this.kind = kind;
    this.status = status;
    this.detail = detail;
  }
}

const TOKEN_KEY = "tracelake.token";
const listeners = new Set<() => void>();

/** The token is kept in this browser's local storage, never in the URL. */
export function getToken(): string | null {
  try {
    return window.localStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

export function setToken(token: string | null): void {
  try {
    if (token) window.localStorage.setItem(TOKEN_KEY, token);
    else window.localStorage.removeItem(TOKEN_KEY);
  } catch {
    // Storage can be unavailable (private mode); the token then lasts until reload.
  }
  listeners.forEach((listener) => listener());
}

export function subscribeToken(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

function kindForStatus(status: number): ErrorKind {
  if (status === 401) return "unauthorized";
  if (status === 403) return "forbidden";
  if (status === 404) return "not_found";
  if (status === 429) return "rate_limited";
  if (status === 504) return "timeout";
  if (status >= 500) return "server";
  return "bad_request";
}

async function errorDetail(response: Response): Promise<string | null> {
  try {
    const text = await response.text();
    if (!text) return null;
    try {
      const body: unknown = JSON.parse(text);
      if (body && typeof body === "object" && "error" in body && typeof body.error === "string") {
        return body.error;
      }
    } catch {
      // Not JSON: fall through to the raw text.
    }
    return text.slice(0, 300);
  } catch {
    return null;
  }
}

export interface RequestOptions<T> {
  method?: "GET" | "POST" | "DELETE";
  body?: unknown;
  signal?: AbortSignal;
  /** Says whether the parsed answer has the expected shape. */
  accept: (body: unknown) => body is T;
}

/**
 * How long to wait for an answer before giving up. Well above the server's
 * own limit for a query (it answers 504 after 30 seconds by default), so this
 * only ends the wait when nothing is coming at all.
 */
export const REQUEST_TIMEOUT_MS = 60_000;

/** Calls the API and returns the parsed JSON body, or throws an ApiError. */
export async function request<T>(path: string, options: RequestOptions<T>): Promise<T> {
  const headers: Record<string, string> = { accept: "application/json" };
  const token = getToken();
  if (token) headers.authorization = `Bearer ${token}`;
  if (options.body !== undefined) headers["content-type"] = "application/json";

  // One signal for both ways a request ends early: the page no longer wants
  // the answer (not a failure), or the wait got too long (a failure to show).
  const controller = new AbortController();
  let gaveUp = false;
  const timer = setTimeout(() => {
    gaveUp = true;
    controller.abort();
  }, REQUEST_TIMEOUT_MS);
  const onCallerAbort = () => controller.abort();
  if (options.signal?.aborted) controller.abort();
  options.signal?.addEventListener("abort", onCallerAbort);

  try {
    let response: Response;
    try {
      response = await fetch(path, {
        method: options.method ?? "GET",
        headers,
        body: options.body === undefined ? undefined : JSON.stringify(options.body),
        signal: controller.signal,
      });
    } catch (error) {
      if (gaveUp) throw new ApiError("no_answer", null, null);
      // An aborted request is not a failure; let the caller's abort logic see it.
      if (error instanceof DOMException && error.name === "AbortError") throw error;
      throw new ApiError("offline", null, null);
    }

    if (!response.ok) {
      throw new ApiError(kindForStatus(response.status), response.status, await errorDetail(response));
    }
    let body: unknown;
    try {
      body = await response.json();
    } catch (error) {
      if (gaveUp) throw new ApiError("no_answer", null, null);
      if (error instanceof DOMException && error.name === "AbortError") throw error;
      throw new ApiError("invalid", response.status, "The server's answer was not valid JSON.");
    }
    if (!options.accept(body)) {
      throw new ApiError("invalid", response.status, "The answer was JSON, but not in the form this viewer expects.");
    }
    return body;
  } finally {
    clearTimeout(timer);
    options.signal?.removeEventListener("abort", onCallerAbort);
  }
}

export function isApiError(error: unknown): error is ApiError {
  return error instanceof ApiError;
}
