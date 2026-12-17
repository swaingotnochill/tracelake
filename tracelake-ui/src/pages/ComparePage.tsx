import { useQuery } from "@tanstack/react-query";
import { Link, getRouteApi } from "@tanstack/react-router";
import { ArrowLeft, ArrowLeftRight, ChevronDown, ChevronUp, ExternalLink, Flag, Loader, MousePointerClick, Pencil } from "lucide-react";
import type React from "react";
import { type FormEvent, useMemo, useState } from "react";
import { traceQuery } from "../api/queries";
import { CompareRows, signed } from "../components/CompareRows";
import { ErrorPanel } from "../components/ErrorPanel";
import { PairDetail } from "../components/PairDetail";
import { Splitter } from "../components/Splitter";
import { type Comparison, type PairRow, compareTrees, differenceRows, findRow, rowId } from "../lib/compare";
import { cost, duration, exactCount } from "../lib/format";
import { useTitle, useWindowSize } from "../lib/hooks";
import { focusPanel, useKeys } from "../lib/keys";
import { KeysHint } from "../components/KeysHint";
import { usePaneSize } from "../lib/panes";
import { type CompareSearch, type CompareTab, parseCompareSearch, parseResultsSearch } from "../lib/search";
import { type TraceTree, buildTree } from "../lib/tree";

const route = getRouteApi("/t/$tenant/$namespace/compare");

/** Two traces of one namespace, span by span. */
export function ComparePage() {
  const { tenant, namespace } = route.useParams();
  // The router hands back whatever is in the address; only well-formed values are used.
  const rawSearch = route.useSearch();
  const search = useMemo(() => parseCompareSearch(rawSearch), [rawSearch]);
  const navigate = route.useNavigate();
  useTitle(search.a && search.b ? `Compare ${search.a} with ${search.b}` : "Compare");

  // Changes inside the page replace the history entry, so Back leaves the comparison; choosing other traces is a step of its own.
  const setSearch = (change: Partial<CompareSearch>, step = false) => void navigate({ search: (previous) => parseCompareSearch({ ...previous, ...change }), replace: !step });
  const ready = search.a !== undefined && search.b !== undefined;
  // Keys: Enter moves into the selected pair's details, Esc goes back to the results (as the "Results" link); the list's own ↑ ↓ (CompareRows).
  useKeys({
    Enter: () => focusPanel(document.querySelector<HTMLElement>("[data-testid='pair-detail']")),
    Escape: () => void navigate({ to: "/t/$tenant/$namespace", params: { tenant, namespace }, search: parseResultsSearch(search as Record<string, unknown>) }),
  });

  return (
    <div className="page compare-page" data-testid="compare-page">
      <div className="page-header">
        <Link to="/t/$tenant/$namespace" params={{ tenant, namespace }} search={parseResultsSearch(search as Record<string, unknown>)} className="button subtle" data-testid="back-to-results">
          <ArrowLeft size={14} /> Results
        </Link>
        <h1>
          <span className="crumb">{tenant}</span>
          <span className="crumb-separator">/</span>
          <span className="crumb">{namespace}</span>
          <span className="crumb-separator">/</span>
          <span data-testid="compare-title">Compare two traces</span>
        </h1>
        <span className="spacer" />
        {ready ? (
          <button type="button" className="button subtle" onClick={() => setSearch({ a: search.b, b: search.a, row: undefined, scroll: undefined }, true)} title="Make trace B trace A, and trace A trace B" data-testid="compare-swap">
            <ArrowLeftRight size={14} /> Swap A and B
          </button>
        ) : null}
      </div>
      {search.a !== undefined && search.b !== undefined ? (
        <Loaded tenant={tenant} namespace={namespace} a={search.a} b={search.b} search={search} setSearch={setSearch} />
      ) : (
        <PickTraces key={`${search.a ?? ""}|${search.b ?? ""}`} a={search.a} b={search.b} onPick={(a, b) => setSearch({ a, b, row: undefined, scroll: undefined }, true)} />
      )}
    </div>
  );
}

/** Asks for the trace ids that are not in the address yet. */
function PickTraces({ a, b, onPick }: { a: string | undefined; b: string | undefined; onPick: (a: string, b: string) => void }) {
  const [draftA, setDraftA] = useState(a ?? "");
  const [draftB, setDraftB] = useState(b ?? "");
  const complete = draftA.trim() !== "" && draftB.trim() !== "";
  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (complete) onPick(draftA.trim(), draftB.trim());
  };
  return (
    <form className="compare-pick" onSubmit={submit} data-testid="compare-pick">
      <h2>{a === undefined && b === undefined ? "Which two traces?" : `Which trace to compare ${a ?? b} with?`}</h2>
      <p className="muted">Paste the id of a trace of this namespace. In the results you can also tick two traces and press Compare.</p>
      <label className="field">
        <span>
          <span className="side-badge a">A</span> Trace A
        </span>
        <input type="text" className="mono" value={draftA} onChange={(event) => setDraftA(event.target.value)} placeholder="Trace id" autoFocus={a === undefined} spellCheck={false} data-testid="pick-a" />
      </label>
      <label className="field">
        <span>
          <span className="side-badge b">B</span> Trace B
        </span>
        <input type="text" className="mono" value={draftB} onChange={(event) => setDraftB(event.target.value)} placeholder="Trace id" autoFocus={a !== undefined && b === undefined} spellCheck={false} data-testid="pick-b" />
      </label>
      <div>
        <button type="submit" className="button primary" disabled={!complete} data-testid="pick-go">
          Compare
        </button>
      </div>
    </form>
  );
}

interface LoadedProps {
  tenant: string;
  namespace: string;
  a: string;
  b: string;
  search: CompareSearch;
  setSearch: (change: Partial<CompareSearch>, step?: boolean) => void;
}

function Loaded({ tenant, namespace, a, b, search, setSearch }: LoadedProps) {
  const traceA = useQuery(traceQuery(tenant, namespace, a));
  const traceB = useQuery(traceQuery(tenant, namespace, b));
  const comparison = useMemo(() => (traceA.data && traceB.data ? compareTrees(buildTree(traceA.data.spans), buildTree(traceB.data.spans)) : null), [traceA.data, traceB.data]);
  const failed = [
    { side: "A", id: a, query: traceA },
    { side: "B", id: b, query: traceB },
  ].filter(({ query }) => query.error && !query.isFetching);
  if (failed.length > 0) {
    return (
      <div className="compare-errors">
        {failed.map(({ side, id, query }) => (
          <div key={side} data-testid={`compare-error-${side.toLowerCase()}`}>
            <ErrorPanel error={query.error} what={`trace ${side} (${id})`} onRetry={() => void query.refetch()} />
            <p className="compare-error-note">
              <button type="button" className="link-button" onClick={() => setSearch(side === "A" ? { a: undefined } : { b: undefined }, true)} data-testid={`compare-change-${side.toLowerCase()}`}>
                Choose another trace {side}
              </button>
            </p>
          </div>
        ))}
      </div>
    );
  }
  if (!comparison) {
    return (
      <div className="loading" data-testid="compare-loading">
        <Loader size={18} className="spin" /> Loading both traces…
      </div>
    );
  }
  return <CompareBody tenant={tenant} namespace={namespace} a={a} b={b} comparison={comparison} search={search} setSearch={setSearch} />;
}

interface BodyProps extends LoadedProps {
  comparison: Comparison;
}

function CompareBody({ tenant, namespace, a, b, comparison, search, setSearch }: BodyProps) {
  const { rows, first, counts } = comparison;
  const onlyDifferences = search.show === "diff";
  const all = useMemo(() => rows.map((_, index) => index), [rows]);
  const differing = useMemo(() => differenceRows(rows), [rows]);
  const shown = onlyDifferences ? differing : all;
  const selected = useMemo(() => findRow(rows, search.row), [rows, search.row]);
  const [reveal, setReveal] = useState({ row: -1, count: 0 });
  const windowSize = useWindowSize();
  const [detailHeight] = usePaneSize("compare-detail", windowSize.height);
  const firstRow = rows[first];

  const select = (row: PairRow) => setSearch({ row: rowId(row) });
  /** Selects a row and brings it into view, also when it is selected already. */
  const goTo = (index: number) => {
    const row = rows[index];
    if (!row) return;
    setSearch({ row: rowId(row) });
    setReveal((previous) => ({ row: index, count: previous.count + 1 }));
  };
  // The next or previous row that differs, from the selected row (or from the top).
  const step = (direction: 1 | -1) => {
    const differingRows = shown.filter((index) => rows[index]?.kind !== "same");
    const next = direction > 0 ? differingRows.find((index) => index > selected) : [...differingRows].reverse().find((index) => index < selected || selected < 0);
    if (next !== undefined) goTo(next);
  };
  const differences = counts.different + counts.onlyA + counts.onlyB;

  return (
    <>
      <SidesSummary tenant={tenant} namespace={namespace} a={a} b={b} comparison={comparison} search={search} setSearch={setSearch} />
      <div className="toolbar" data-testid="compare-toolbar">
        <div className="segmented" role="group" aria-label="Rows">
          <button type="button" className={onlyDifferences ? "" : "active"} onClick={() => setSearch({ show: undefined, scroll: undefined })} aria-pressed={!onlyDifferences} data-testid="show-all">
            All spans
          </button>
          <button type="button" className={onlyDifferences ? "active" : ""} onClick={() => setSearch({ show: "diff", scroll: undefined })} aria-pressed={onlyDifferences} data-testid="show-diff">
            Only differences
          </button>
        </div>
        <span className="compare-counts" data-testid="compare-counts">
          <span className="kind-chip kind-different decisive" data-testid="count-different" data-count={counts.different}>
            {exactCount(counts.different)} differ
          </span>
          <span className="kind-chip kind-onlyA" data-testid="count-only-a" data-count={counts.onlyA}>
            {exactCount(counts.onlyA)} only in A
          </span>
          <span className="kind-chip kind-onlyB" data-testid="count-only-b" data-count={counts.onlyB}>
            {exactCount(counts.onlyB)} only in B
          </span>
          <span className="kind-chip kind-same" data-testid="count-same" data-count={counts.same}>
            {exactCount(counts.same)} same
          </span>
        </span>
        <span className="spacer" />
        {firstRow ? (
          <button type="button" className="button first-button" onClick={() => goTo(first)} title="The earliest difference by time in status, error, model, input or output, or a span only one trace has. Differences only in attributes, run time, tokens or cost do not count." data-testid="first-difference">
            <Flag size={14} /> First difference: <strong>{firstRow.name || "(no name)"}</strong>
            {firstRow.time === null ? null : <span className="muted">at {duration(firstRow.time)}</span>}
          </button>
        ) : (
          <span className="muted" data-testid="no-first-difference">
            {differences === 0 ? "The two traces are the same, span for span." : "No difference in status, error, model, input or output."}
          </span>
        )}
        <button type="button" className="button" onClick={() => step(-1)} disabled={differences === 0} title="Select the previous row that differs" data-testid="previous-difference">
          <ChevronUp size={14} /> Previous
        </button>
        <button type="button" className="button" onClick={() => step(1)} disabled={differences === 0} title="Select the next row that differs" data-testid="next-difference">
          <ChevronDown size={14} /> Next
        </button>
        <KeysHint keys={COMPARE_KEYS} note="Enter and Esc work while no text box has the focus and this list is closed; the arrow keys, in the list of spans." />
      </div>
      <div className="compare-split" style={{ "--compare-detail-height": `${detailHeight}px` } as React.CSSProperties}>
        {shown.length === 0 ? (
          <div className="empty-state small grow" data-testid="compare-no-differences">
            <h2>{rows.length === 0 ? "Neither trace has spans" : "No differences"}</h2>
            {rows.length === 0 ? null : <p>Every span of A has a partner in B with the same status, model, input, output, tokens, cost and attributes. “All spans” shows them.</p>}
          </div>
        ) : (
          <CompareRows key={onlyDifferences ? "diff" : "all"} comparison={comparison} shown={shown} selected={selected} onSelect={select} scroll={search.scroll} onScroll={(index) => setSearch({ scroll: index })} reveal={reveal} />
        )}
        <Splitter pane="compare-detail" side="bottom" label="Size of the details of the selected pair" />
        {selected >= 0 ? (
          <PairDetail
            comparison={comparison}
            index={selected}
            tab={search.tab ?? "fields"}
            onTab={(tab: CompareTab) => setSearch({ tab })}
            onClose={() => setSearch({ row: undefined, tab: undefined, lines: undefined })}
            allLines={search.lines === "all"}
            onAllLines={(every) => setSearch({ lines: every ? "all" : undefined })}
            openSpan={(side, spanId) => (
              <Link to="/t/$tenant/$namespace/trace/$traceId" params={{ tenant, namespace, traceId: side === "a" ? a : b }} search={{ ...parseResultsSearch(search as Record<string, unknown>), span: spanId }} className="open-span" title={`Open this span in trace ${side.toUpperCase()}`} data-testid={`open-span-${side}`}>
                <ExternalLink size={12} /> open in trace {side.toUpperCase()}
              </Link>
            )}
          />
        ) : (
          <aside className="compare-detail placeholder" data-testid="pair-placeholder">
            <MousePointerClick size={20} />
            <p>{search.row ? `The selected span (${search.row.slice(2)}) is not in trace ${search.row.startsWith("a:") ? "A" : "B"}.` : "Select a row to compare the two spans: status, run time, cost, tokens, and a line-by-line difference of their input and output."}</p>
          </aside>
        )}
      </div>
    </>
  );
}

/** The keys of the comparison, for its "Keys" list. */
const COMPARE_KEYS: [string, string][] = [
  ["↑ ↓", "previous, next row (in the list)"],
  ["Enter", "into the selected pair's details"],
  ["Esc", "back to the results"],
];

/** Both traces' totals, and B compared with A. */
function SidesSummary({ tenant, namespace, a, b, comparison, search, setSearch }: BodyProps) {
  const results = parseResultsSearch(search as Record<string, unknown>);
  const side = (label: "A" | "B", id: string, tree: TraceTree) => {
    const root = tree.roots.find((node) => !node.orphan) ?? tree.roots[0];
    return (
      <tr data-testid={`summary-${label.toLowerCase()}`}>
        <th scope="row">
          <span className={`side-badge ${label.toLowerCase()}`}>{label}</span>
        </th>
        <td className="summary-trace">
          <Link to="/t/$tenant/$namespace/trace/$traceId" params={{ tenant, namespace, traceId: id }} search={results} className="mono" title={`Open trace ${label} on its own`} data-testid={`open-${label.toLowerCase()}`}>
            {id}
          </Link>
          <span className="muted summary-root">{root?.span.name ?? ""}</span>
          <button type="button" className="icon-button" onClick={() => setSearch(label === "A" ? { a: undefined, row: undefined, scroll: undefined } : { b: undefined, row: undefined, scroll: undefined }, true)} aria-label={`Choose another trace ${label}`} title={`Choose another trace ${label}`} data-testid={`change-${label.toLowerCase()}`}>
            <Pencil size={13} />
          </button>
        </td>
        <td className="number" data-testid="summary-spans">
          {exactCount(tree.stats.spans)}
        </td>
        <td className="number" data-testid="summary-time">
          {duration(tree.endMs - tree.startMs)}
        </td>
        <td className="number" data-testid="summary-cost">
          {cost(tree.stats.totalCostUsd)}
        </td>
        <td className="number" data-testid="summary-tokens">
          {exactCount(tree.stats.totalTokens)}
        </td>
        <td className={tree.stats.errors > 0 ? "number status-error" : "number"} data-testid="summary-errors">
          {exactCount(tree.stats.errors)}
        </td>
        <td className={tree.stats.timeouts > 0 ? "number status-timeout" : "number"}>{exactCount(tree.stats.timeouts)}</td>
      </tr>
    );
  };
  const left = comparison.a;
  const right = comparison.b;
  return (
    <div className="compare-summary-box">
    <table className="compare-summary" data-testid="compare-summary">
      <thead>
        <tr>
          <th />
          <th>Trace</th>
          <th className="number">Spans</th>
          <th className="number">Run time</th>
          <th className="number">Cost</th>
          <th className="number">Tokens</th>
          <th className="number">Errors</th>
          <th className="number">Timeouts</th>
        </tr>
      </thead>
      <tbody>
        {side("A", a, left)}
        {side("B", b, right)}
        <tr className="summary-delta" data-testid="summary-delta">
          <th scope="row" />
          <td className="muted">{a === b ? "A and B are the same trace" : "B compared with A"}</td>
          <td className="number mono">{signed(right.stats.spans - left.stats.spans, exactCount)}</td>
          <td className="number mono">{signed(right.endMs - right.startMs - (left.endMs - left.startMs), duration)}</td>
          <td className="number mono">{signed(right.stats.totalCostUsd - left.stats.totalCostUsd, cost)}</td>
          <td className="number mono">{signed(right.stats.totalTokens - left.stats.totalTokens, exactCount)}</td>
          <td className="number mono">{signed(right.stats.errors - left.stats.errors, exactCount)}</td>
          <td className="number mono">{signed(right.stats.timeouts - left.stats.timeouts, exactCount)}</td>
        </tr>
      </tbody>
    </table>
    </div>
  );
}
