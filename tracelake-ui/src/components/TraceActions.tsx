import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate, useRouter } from "@tanstack/react-router";
import { GitCompareArrows, Loader, Lock, Trash2 } from "lucide-react";
import { type FormEvent, type ReactNode, type SyntheticEvent, useEffect, useMemo, useRef, useState } from "react";
import { getToken, isApiError } from "../api/client";
import { deleteTrace, forgetTrace, schemaQuery, searchQuery, whoamiQuery } from "../api/queries";
import type { TraceRow } from "../api/types";
import { authStore } from "../lib/authStore";
import { fitToTypes, searchRequest } from "../lib/filters";
import { duration, exactCount, timestamp } from "../lib/format";
import { traceField } from "../lib/paths";
import { deletePermission } from "../lib/permissions";
import { type ResultsSearch, filtersOf, parseSort } from "../lib/search";
import { StatusIcon } from "./icons";

/**
 * A modal dialog that opens as it appears and gives the focus back as it goes.
 * Escape and the browser's own close are the same as `onClose`.
 */
function Modal({ labelledBy, onClose, testId, wide = false, children }: { labelledBy: string; onClose: () => void; testId: string; wide?: boolean; children: ReactNode }) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const opener = document.activeElement;
    const element = dialog.current;
    if (element && !element.open) element.showModal();
    return () => {
      element?.close();
      if (opener instanceof HTMLElement && opener.isConnected) opener.focus();
    };
  }, []);
  const cancel = (event: SyntheticEvent) => {
    event.preventDefault();
    onClose();
  };
  return (
    <dialog ref={dialog} className={wide ? "modal wide" : "modal"} aria-labelledby={labelledBy} onCancel={cancel} data-testid={testId}>
      {children}
    </dialog>
  );
}

interface TraceRef {
  tenant: string;
  namespace: string;
  traceId: string;
}

interface DeleteProps extends TraceRef {
  /** How many spans the trace has; undefined while it has not loaded (still loading, not found, an error). */
  spans: number | undefined;
  /** The results the page goes back to. */
  results: ResultsSearch;
}

/**
 * "Delete trace": only for a token that may write to this tenant (or a server
 * without tokens). Otherwise the button is disabled and says why.
 */
export function DeleteTrace({ tenant, namespace, traceId, spans, results }: DeleteProps) {
  const whoami = useQuery(whoamiQuery());
  const failure = whoami.data ? undefined : whoami.error ? (isApiError(whoami.error) ? whoami.error.kind : "unknown") : undefined;
  const permission = deletePermission(whoami.data, failure, tenant);
  const [open, setOpen] = useState(false);
  // Only a trace that is on screen can be deleted: deleting an id the server does not have (yet)
  // would hide the trace for good if its spans arrive later.
  const loaded = spans !== undefined;
  const reason = permission.allowed && !loaded ? "Only a trace that has loaded can be deleted" : permission.reason;
  return (
    <>
      {permission.note ? (
        <span className="action-note" title={permission.reason} data-testid="delete-note">
          <Lock size={12} /> {permission.note}
        </span>
      ) : null}
      <button type="button" className="button danger" onClick={() => setOpen(true)} disabled={!permission.allowed || !loaded} title={reason} aria-label="Delete trace" aria-description={reason} data-testid="delete-trace">
        <Trash2 size={14} /> <span className="wide-only">Delete trace</span>
      </button>
      {open && loaded ? <DeleteDialog tenant={tenant} namespace={namespace} traceId={traceId} spans={spans} results={results} onClose={() => setOpen(false)} /> : null}
    </>
  );
}

function DeleteDialog({ tenant, namespace, traceId, spans, results, onClose }: DeleteProps & { onClose: () => void }) {
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);

  const leave = async () => {
    // Every cached search of the namespace goes first, so the list the page returns to is read afresh;
    // the trace itself only once its page is gone, or that page would ask for it again.
    queryClient.removeQueries({ queryKey: ["search", tenant, namespace] });
    await navigate({ to: "/t/$tenant/$namespace", params: { tenant, namespace }, search: results });
    forgetTrace(queryClient, tenant, namespace, traceId);
  };
  const confirm = async (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    setProblem(null);
    try {
      await deleteTrace(tenant, namespace, traceId);
      await leave();
    } catch (error) {
      if (isApiError(error) && error.kind === "not_found") {
        // Someone else deleted it meanwhile: the result is the one that was asked for.
        await leave();
        return;
      }
      setBusy(false);
      if (!isApiError(error)) setProblem("The trace could not be deleted.");
      else if (error.kind === "forbidden") setProblem(`The server refused (403): the token in use may not delete traces of ${tenant}. It takes a write token for this tenant, or the admin token.`);
      else if (error.kind === "unauthorized") {
        setProblem("The server refused (401): it needs a valid token.");
        authStore.demand(getToken() !== null);
      } else if (error.kind === "offline") setProblem("The server did not answer. The trace was not deleted.");
      else setProblem(`The trace was not deleted${error.status ? ` (${error.status})` : ""}${error.detail ? `: ${error.detail}` : "."}`);
    }
  };

  return (
    <Modal labelledBy="delete-title" onClose={busy ? () => undefined : onClose} testId="delete-dialog">
      <form onSubmit={(event) => void confirm(event)}>
        <h2 id="delete-title">
          <Trash2 size={18} /> Delete this trace?
        </h2>
        <p>
          <code className="wrap-anywhere">{traceId}</code> in {tenant} / {namespace}
          {spans === undefined ? "" : `, ${exactCount(spans)} ${spans === 1 ? "span" : "spans"}`}.
        </p>
        <p>The trace is removed from the server for everyone, and from every search. This cannot be undone.</p>
        {problem ? (
          <p className="modal-warning" role="alert" data-testid="delete-problem">
            {problem}
          </p>
        ) : null}
        <div className="modal-actions">
          <span className="spacer" />
          <button type="button" className="button" onClick={onClose} disabled={busy} data-testid="delete-cancel">
            Cancel
          </button>
          <button type="submit" className="button danger solid" disabled={busy} data-testid="delete-confirm">
            {busy ? <Loader size={14} className="spin" /> : <Trash2 size={14} />} {busy ? "Deleting…" : "Delete trace"}
          </button>
        </div>
      </form>
    </Modal>
  );
}

interface CompareProps extends TraceRef {
  /** False while the trace has not loaded (still loading, not found, an error): there is nothing to compare then. */
  loaded: boolean;
  /** The results this trace was opened from: their traces are offered in the picker. */
  results: ResultsSearch;
}

/** "Compare with…": pick a second trace, by id or from the current results, and open the comparison of the two. */
export function CompareWith(props: CompareProps) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <button type="button" className="button" onClick={() => setOpen(true)} disabled={!props.loaded} title={props.loaded ? "Compare this trace with another one, span by span" : "Only a trace that has loaded can be compared"} aria-label="Compare with…" data-testid="compare-with">
        <GitCompareArrows size={14} /> <span className="wide-only">Compare with…</span>
      </button>
      {open && props.loaded ? <ComparePicker {...props} onClose={() => setOpen(false)} /> : null}
    </>
  );
}

/** How many of the loaded results the picker lists at once; typing narrows them. */
const MAX_PICKS = 100;

/**
 * The address of the comparison of two traces: this one as A, the picked one
 * as B. The results the trace was opened from go along (filters, sort,
 * position, ticks), so the comparison's "Results" leads back to them.
 */
export function compareHref(basepath: string, stringify: (search: Record<string, unknown>) => string, tenant: string, namespace: string, a: string, b: string, results: ResultsSearch = {}): string {
  const base = basepath === "/" ? "" : basepath.replace(/\/$/, "");
  return `${base}/t/${encodeURIComponent(tenant)}/${encodeURIComponent(namespace)}/compare${stringify({ ...results, a, b })}`;
}

function ComparePicker({ tenant, namespace, traceId, results, onClose }: CompareProps & { onClose: () => void }) {
  const router = useRouter();
  const [typed, setTyped] = useState("");
  const picks = useCurrentResults(tenant, namespace, results);
  const wanted = typed.trim();
  const needle = wanted.toLowerCase();
  const matching = useMemo(
    () => picks.rows.filter((row) => row.trace_id !== traceId && (needle === "" || row.trace_id.toLowerCase().includes(needle) || row.root.name.toLowerCase().includes(needle))),
    [picks.rows, traceId, needle],
  );
  const shown = matching.slice(0, MAX_PICKS);
  const same = wanted === traceId;

  const go = (other: string) => {
    onClose();
    router.history.push(compareHref(router.basepath, router.options.stringifySearch, tenant, namespace, traceId, other, results));
  };
  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (wanted !== "" && !same) go(wanted);
  };

  return (
    <Modal labelledBy="compare-title" onClose={onClose} testId="compare-picker" wide>
      <form onSubmit={submit}>
        <h2 id="compare-title">
          <GitCompareArrows size={18} /> Compare with…
        </h2>
        <p>
          <code className="wrap-anywhere">{traceId}</code> is compared, span by span, with the trace you pick. Paste or type a trace id of {tenant} / {namespace}, or pick one of the current results.
        </p>
        <label htmlFor="compare-input">Trace id, or text to narrow the list</label>
        <div className="picker-row">
          <input id="compare-input" type="text" autoComplete="off" spellCheck={false} autoFocus value={typed} onChange={(event) => setTyped(event.target.value)} placeholder="Paste a trace id" data-testid="compare-input" />
          <button type="submit" className="button primary" disabled={wanted === "" || same} data-testid="compare-go">
            Compare
          </button>
        </div>
        {same ? (
          <p className="modal-warning" data-testid="compare-same">
            That is this trace itself. Pick another one.
          </p>
        ) : null}
        <div className="picker-list" data-testid="compare-list">
          {picks.state === "loading" ? (
            <p className="muted picker-note">
              <Loader size={13} className="spin" /> Loading the current results…
            </p>
          ) : picks.state === "failed" ? (
            <p className="muted picker-note" data-testid="compare-list-failed">
              The current results could not be loaded; a pasted trace id still works.
            </p>
          ) : shown.length === 0 ? (
            <p className="muted picker-note" data-testid="compare-list-empty">
              {needle === "" ? "The current results hold no other trace." : `None of the ${exactCount(picks.rows.length)} loaded results has “${wanted}” in its id or root name. If it is a trace id, press Compare.`}
            </p>
          ) : (
            shown.map((row) => <Pick key={row.trace_id} row={row} onPick={go} />)
          )}
        </div>
        <p className="muted picker-foot" data-testid="compare-list-count">
          {picks.state === "loaded" ? `${exactCount(shown.length)} of ${exactCount(matching.length)} shown, from the ${exactCount(picks.rows.length)} results loaded so far${picks.total > picks.rows.length ? ` (of ${exactCount(picks.total)}${picks.capped ? "+" : ""})` : ""}.` : ""}
        </p>
        <div className="modal-actions">
          <span className="spacer" />
          <button type="button" className="button" onClick={onClose} data-testid="compare-cancel">
            Cancel
          </button>
        </div>
      </form>
    </Modal>
  );
}

function Pick({ row, onPick }: { row: TraceRow; onPick: (traceId: string) => void }) {
  return (
    <button type="button" className="picker-item" onClick={() => onPick(row.trace_id)} data-testid="compare-pick" data-trace-id={row.trace_id}>
      <span className={`status-${row.status}`}>
        <StatusIcon status={row.status} />
      </span>
      <span className="picker-name">{row.root.name || "(no name)"}</span>
      <span className="mono picker-id">{row.trace_id}</span>
      <span className="muted picker-when">{timestamp(row.start_time)}</span>
      <span className="mono number">{duration(row.duration_ms)}</span>
    </button>
  );
}

/**
 * The results the trace was opened from (the filters and sort its link
 * carries), as the results page has them: the same request, so what that page
 * already loaded is used as it is, and a pasted trace link loads the first page.
 */
function useCurrentResults(tenant: string, namespace: string, results: ResultsSearch): { rows: TraceRow[]; total: number; capped: boolean; state: "loading" | "loaded" | "failed" } {
  const schema = useQuery(schemaQuery(tenant, namespace));
  const body = useMemo(() => {
    const typeOf = (path: string) => traceField(path)?.fieldType ?? schema.data?.paths[path]?.field_type;
    return searchRequest(tenant, namespace, fitToTypes(filtersOf(results), typeOf).filters, parseSort(results as Record<string, unknown>));
  }, [tenant, namespace, results, schema.data]);
  const needsSchema = schema.isPending && (filtersOf(results).where ?? []).some((filter) => !filter.path.startsWith("trace."));
  const query = useInfiniteQuery({ ...searchQuery(body), enabled: !needsSchema });
  const pages = query.data?.pages;
  const rows = useMemo(() => (pages ?? []).flatMap((answer) => answer.page.traces), [pages]);
  const first = pages?.[0]?.page;
  return { rows, total: first?.total ?? 0, capped: first?.total_capped ?? false, state: pages ? "loaded" : query.error ? "failed" : "loading" };
}
