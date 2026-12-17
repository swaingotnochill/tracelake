import { useQuery } from "@tanstack/react-query";
import { Link, getRouteApi } from "@tanstack/react-router";
import { ArrowDown, ArrowLeft, ArrowUp, ChartGantt, ChevronDown, ChevronRight, ChevronsDownUp, ChevronsUpDown, CircleDollarSign, ListTree, Loader, MousePointerClick, RefreshCw, Route, Timer } from "lucide-react";
import type React from "react";
import { useMemo, useRef } from "react";
import { traceQuery } from "../api/queries";
import { ErrorPanel } from "../components/ErrorPanel";
import { SpanDetail } from "../components/SpanDetail";
import { SpanRows } from "../components/SpanRows";
import { KeysHint } from "../components/KeysHint";
import { CompareWith, DeleteTrace } from "../components/TraceActions";
import { criticalPath } from "../lib/criticalPath";
import { cost, duration, exactCount, timestamp } from "../lib/format";
import { useDebouncedText, useMediaQuery, useTitle, useWindowSize } from "../lib/hooks";
import { focusPanel, useKeys } from "../lib/keys";
import { usePaneSize } from "../lib/panes";
import { Splitter } from "../components/Splitter";
import { type DetailTab, type TraceSearch, type TraceView, parseTraceSearch, resultsOf, toggleJsonKey } from "../lib/search";
import { type ModelSummary, costliestSpan, failedPlace, inOrder, longestSpan, modelBreakdown, stepFailed } from "../lib/summary";
import { type TraceTree, ancestorIds, buildTree, isCollapsed, toggleException, visibleRows } from "../lib/tree";
import { type Zoom, formatZoom, parseZoom, visibleStretch } from "../lib/zoom";

const route = getRouteApi("/t/$tenant/$namespace/trace/$traceId");
const TYPING_PAUSE_MS = 200;
/** What is typed ends up in the address, which has to stay well under what browsers and servers accept. */
const MAX_FIND_CHARS = 2000;

/** One trace: its span tree or waterfall, and the selected span's details. */
export function TracePage() {
  const { tenant, namespace, traceId } = route.useParams();
  // The router hands back whatever is in the address; only well-formed values are used.
  const rawSearch = route.useSearch();
  const search = useMemo(() => parseTraceSearch(rawSearch), [rawSearch]);
  const navigate = route.useNavigate();
  const trace = useQuery(traceQuery(tenant, namespace, traceId));
  const tree = useMemo(() => (trace.data ? buildTree(trace.data.spans) : null), [trace.data]);
  useTitle(traceId);
  const results = useMemo(() => resultsOf(search), [search]);

  // In-page state changes replace the history entry, so Back returns to the results; a zoom is a step of its own, which Back undoes.
  const setSearch = (change: Partial<TraceSearch>, step = false) =>
    void navigate({ search: (previous) => tidy({ ...previous, ...change }), replace: !step });
  // Esc: the same as the "Results" link.
  const back = () => void navigate({ to: "/t/$tenant/$namespace", params: { tenant, namespace }, search: results });

  return (
    <div className="page trace-page" data-testid="trace-page">
      <div className="page-header">
        <Link to="/t/$tenant/$namespace" params={{ tenant, namespace }} search={results} className="button subtle" data-testid="back-to-results">
          <ArrowLeft size={14} /> Results
        </Link>
        <h1>
          <span className="crumb">{tenant}</span>
          <span className="crumb-separator">/</span>
          <span className="crumb">{namespace}</span>
          <span className="crumb-separator">/</span>
          <span className="mono" data-testid="trace-title">
            {traceId}
          </span>
        </h1>
        <span className="spacer" />
        <CompareWith tenant={tenant} namespace={namespace} traceId={traceId} results={results} loaded={trace.data !== undefined && !trace.error} />
        <DeleteTrace tenant={tenant} namespace={namespace} traceId={traceId} spans={trace.error ? undefined : trace.data?.spans.length} results={results} />
        <button type="button" className="button subtle" onClick={() => void trace.refetch()} disabled={trace.isFetching} title="Load this trace again, with any spans written since" aria-label="Refresh" data-testid="trace-refresh">
          <RefreshCw size={14} className={trace.isFetching ? "spin" : undefined} /> <span className="wide-only">Refresh</span>
        </button>
      </div>
      {trace.error && !trace.isFetching ? (
        <ErrorPanel error={trace.error} what={`trace ${traceId}`} onRetry={() => void trace.refetch()} />
      ) : !tree ? (
        <div className="loading" data-testid="trace-loading">
          <Loader size={18} className="spin" /> Loading the trace…
        </div>
      ) : (
        <TraceBody tree={tree} search={search} setSearch={setSearch} back={back} />
      )}
    </div>
  );
}

/** Drops defaults and empty values, in one fixed order, so links stay short and equal views have equal links. */
function tidy(search: TraceSearch): TraceSearch {
  return parseTraceSearch({ ...search });
}

interface BodyProps {
  tree: TraceTree;
  search: TraceSearch;
  setSearch: (change: Partial<TraceSearch>, step?: boolean) => void;
  /** Back to the results the trace was opened from. */
  back: () => void;
}

function TraceBody({ tree, search, setSearch, back }: BodyProps) {
  const view: TraceView = search.view ?? "tree";
  // Below 1100 px the detail panel sits under the span list (styles.css); its size is then a height.
  const stacked = useMediaQuery("(max-width: 1100px)");
  const windowSize = useWindowSize();
  const [detailWidth] = usePaneSize("detail", windowSize.width);
  const [detailHeight] = usePaneSize("detail-stacked", windowSize.height);
  const splitStyle = { "--detail-width": `${detailWidth}px`, "--detail-height": `${detailHeight}px` } as React.CSSProperties;
  const fold = search.fold ?? "none";
  const exceptions = useMemo(() => new Set(search.x ?? []), [search.x]);
  const find = search.find ?? "";
  const [findDraft, setFindDraft] = useDebouncedText(find, (value) => setSearch({ find: value.trim() || undefined }), TYPING_PAUSE_MS);
  const rows = useMemo(() => visibleRows(tree, (id) => isCollapsed(fold, exceptions, id), find), [tree, fold, exceptions, find]);
  const selected = search.span === undefined ? undefined : tree.byId.get(search.span);
  const matches = find ? rows.filter((row) => row.match).length : 0;
  // Every span in the order of the list with nothing folded; under a "find" text, the spans that text leaves.
  const order = useMemo(() => (find ? rows.map((row) => row.node) : inOrder(tree)), [find, rows, tree]);
  const longest = useMemo(() => longestSpan(order), [order]);
  const costliest = useMemo(() => costliestSpan(order), [order]);
  const place = useMemo(() => failedPlace(order, search.span), [order, search.span]);
  const models = useMemo(() => modelBreakdown(inOrder(tree)), [tree]);
  const jsonToggled = useMemo(() => new Set(search.j ?? []), [search.j]);
  const findBox = useRef<HTMLInputElement>(null);
  const split = useRef<HTMLDivElement>(null);
  // The critical path is worked out once per trace; "critical=off" only hides it.
  const path = useMemo(() => criticalPath(tree), [tree]);
  const showPath = search.critical !== "off" && path.spans.length > 0;
  const runMs = tree.endMs - tree.startMs;
  // The waterfall's zoom: the part of the address's stretch that lies inside the trace.
  const zoom = useMemo(() => visibleStretch(parseZoom(search.zoom), runMs), [search.zoom, runMs]);
  const zoomed = view === "waterfall" && zoom !== undefined;
  /** Zooms (or, with undefined, zooms out); false, touching nothing, when the stretch would be the whole trace. */
  const setZoom = (next: Zoom | undefined): boolean => {
    if (next && visibleStretch(next, runMs) === undefined) return false;
    const written = next ? formatZoom(next) : undefined;
    if (written !== search.zoom) setSearch({ zoom: written }, true);
    return true;
  };

  const select = (spanId: string) => {
    // Selecting a span hidden under collapsed parents (via the parent link) opens them.
    const hidden = ancestorIds(tree, spanId).filter((id) => isCollapsed(fold, exceptions, id));
    const x = hidden.reduce((list, id) => toggleException(list, id), search.x ?? []);
    // "Show all" belongs to the span it was pressed on.
    setSearch(spanId === search.span ? { x } : { span: spanId, x, full: undefined, j: undefined });
  };
  /** To the next (1) or previous (-1) span that failed, going round at the ends. */
  const stepError = (direction: 1 | -1) => {
    const step = stepFailed(order, search.span, direction);
    if (step) select(step.node.span.span_id);
  };
  /** To the row below (1) or above (-1) the selected one; the first row when none is selected. */
  const stepRow = (direction: 1 | -1) => {
    const index = rows.findIndex((row) => row.node.span.span_id === search.span);
    const next = rows[index < 0 ? 0 : Math.min(rows.length - 1, Math.max(0, index + direction))];
    if (next) select(next.node.span.span_id);
  };
  useKeys({
    j: () => stepRow(1),
    k: () => stepRow(-1),
    e: (shift) => stepError(shift ? -1 : 1),
    s: () => longest && select(longest.span.span_id),
    "0": () => zoomed && setZoom(undefined),
    // Enter: into the selected span's details; Esc: back to the results.
    Enter: () => selected && focusPanel(split.current?.querySelector<HTMLElement>("[data-testid='span-detail']") ?? null),
    Escape: back,
    "/": () => {
      findBox.current?.focus();
      findBox.current?.select();
    },
  });
  const toggle = (spanId: string) => setSearch({ x: toggleException(search.x ?? [], spanId) });

  if (tree.stats.spans === 0) {
    return (
      <div className="empty-state small" data-testid="trace-empty">
        <h2>This trace has no spans</h2>
      </div>
    );
  }
  return (
    <>
      <TraceStatsBar tree={tree} models={models} roomy={!stacked && windowSize.height >= ROOMY_HEIGHT_PX} shown={search.bymodel} onShown={(bymodel) => setSearch({ bymodel })} onSelect={select} />
      <div className="toolbar" data-testid="trace-toolbar">
        <div className="segmented" role="group" aria-label="View">
          <button type="button" className={view === "tree" ? "active" : ""} onClick={() => setSearch({ view: "tree" })} aria-pressed={view === "tree"} data-testid="view-tree">
            <ListTree size={14} /> Tree
          </button>
          <button type="button" className={view === "waterfall" ? "active" : ""} onClick={() => setSearch({ view: "waterfall" })} aria-pressed={view === "waterfall"} data-testid="view-waterfall">
            <ChartGantt size={14} /> Waterfall
          </button>
        </div>
        <button type="button" className="button" onClick={() => setSearch({ fold: "none", x: [] })} data-testid="expand-all">
          <ChevronsUpDown size={14} /> Expand all
        </button>
        <button type="button" className="button" onClick={() => setSearch({ fold: "all", x: [] })} data-testid="collapse-all">
          <ChevronsDownUp size={14} /> Collapse all
        </button>
        <button
          type="button"
          className={showPath ? "button toggle active" : "button toggle"}
          onClick={() => setSearch({ critical: search.critical === "off" ? undefined : "off" })}
          disabled={path.spans.length === 0}
          aria-pressed={showPath}
          title={path.spans.length === 0 ? "No top-level span has finished, so there is no critical path" : CRITICAL_PATH_MEANS}
          data-testid="critical-toggle"
        >
          <Route size={14} /> Critical path
        </button>
        <label className="field inline grow">
          <span>Find in trace</span>
          <input type="search" value={findDraft} maxLength={MAX_FIND_CHARS} onChange={(event) => setFindDraft(event.target.value)} onKeyDown={(event) => {
              // Escape hands the keys back to the page, and keeps the text.
              if (event.key === "Escape") {
                // (Left to itself, Escape would also empty a search box.)
                event.preventDefault();
                event.currentTarget.blur();
              }
            }}
            ref={findBox}
            placeholder="Span name, id, type, status, model, or error text"
            data-testid="find-input"
          />
        </label>
        <span className="muted" data-testid="row-count">
          {find ? `${exactCount(matches)} of ${exactCount(tree.stats.spans)} spans match` : `${exactCount(rows.length)} of ${exactCount(tree.stats.spans)} spans shown`}
        </span>
      </div>
      <div className="toolbar jump-bar" data-testid="jump-bar">
        <span className="muted wide-only">Jump to</span>
        <div className="segmented" role="group" aria-label="Errors">
          <button type="button" onClick={() => stepError(-1)} disabled={place.of === 0} title="Previous span with status error or timeout, in the order of the list (Shift+E)" aria-label="Previous error" data-testid="prev-error">
            <ArrowUp size={14} />
          </button>
          <button type="button" onClick={() => stepError(1)} disabled={place.of === 0} title="Next span with status error or timeout, in the order of the list; after the last one, the first again (E)" data-testid="next-error">
            <ArrowDown size={14} /> Next error
          </button>
        </div>
        <span className={place.of > 0 ? "status-error" : "muted"} data-testid="error-position" data-position={place.position} data-of={place.of}>
          {place.of === 0 ? (find ? "no failed span matches" : "no errors or timeouts") : place.position > 0 ? `${exactCount(place.position)} of ${exactCount(place.of)}` : `${exactCount(place.of)} failed ${place.of === 1 ? "span" : "spans"}`}
        </span>
        <button
          type="button"
          className="button"
          onClick={() => longest && select(longest.span.span_id)}
          disabled={!longest}
          title={longest ? `${longest.span.name || "(no name)"}: the slowest span, the one that ran longest of the spans that have no children. (A parent lasts at least as long as its children, so the longest span of all would nearly always be the root.) Of equals, the first in the list. Key: s` : "No finished span to measure"}
          data-testid="jump-longest"
          data-span-id={longest?.span.span_id}
        >
          <Timer size={14} /> Slowest<span className="wide-only"> span</span>
          {longest ? <span className="mono muted wide-only">{duration((longest.endMs ?? longest.startMs) - longest.startMs)}</span> : null}
        </button>
        <button
          type="button"
          className="button"
          onClick={() => costliest && select(costliest.span.span_id)}
          disabled={!costliest}
          title={costliest ? `${costliest.span.name || "(no name)"}: the span with the largest cost of its own; of equals, the first in the list` : "No span of this trace has a cost"}
          data-testid="jump-costliest"
          data-span-id={costliest?.span.span_id}
        >
          <CircleDollarSign size={14} /> Most costly<span className="wide-only"> span</span>
          {costliest ? <span className="mono muted wide-only">{cost(costliest.span.cost_usd)}</span> : null}
        </button>
        {showPath ? (
          <span className="critical-summary" title={`${exactCount(path.spans.length)} spans on the critical path cover ${duration(path.coveredMs)} of the ${duration(runMs)} run time; the parents' own time between their children on it is ${duration(path.ownMs)}. ${CRITICAL_PATH_MEANS}`} data-testid="critical-summary" data-spans={path.spans.length} data-covered-ms={path.coveredMs}>
            <span className="critical-swatch" aria-hidden="true" />
            Critical path: {exactCount(path.spans.length)} {path.spans.length === 1 ? "span" : "spans"}, {duration(path.coveredMs)}
            {runMs > 0 ? `, ${percent(path.coveredMs / runMs)} of the run time` : ""}
            {path.ownMs > 0 ? <span className="muted">; parents' own time {duration(path.ownMs)}</span> : null}
          </span>
        ) : (
          <span className="spacer" />
        )}
        <KeysHint keys={KEYS} note={KEYS_NOTE} />
      </div>
      <div className="trace-split" style={splitStyle} ref={split}>
        {rows.length === 0 ? (
          <div className="empty-state small grow" data-testid="find-empty">
            <h2>No span matches “{find}”</h2>
            <p>Clear the “Find in trace” box to see every span.</p>
          </div>
        ) : (
          <SpanRows tree={tree} rows={rows} view={view} selectedId={search.span} onSelect={select} onToggle={toggle} scroll={search.scroll ?? 0} onScroll={(index) => setSearch({ scroll: index })} path={showPath ? path : undefined} zoom={view === "waterfall" ? zoom : undefined} onZoom={setZoom} />
        )}
        <Splitter pane={stacked ? "detail-stacked" : "detail"} side={stacked ? "bottom" : "right"} label="Size of the span details" />
        {selected ? (
          <SpanDetail
            node={selected}
            tab={search.tab ?? "overview"}
            onTab={(tab: DetailTab) => setSearch({ tab })}
            onSelect={select}
            onClose={() => setSearch({ span: undefined, tab: undefined, full: undefined, j: undefined })}
            attributeFilter={search.attr ?? ""}
            onAttributeFilter={(attr) => setSearch({ attr })}
            jsonToggled={jsonToggled}
            onJsonToggle={(key) => setSearch({ j: toggleJsonKey(search.j ?? [], key) })}
            full={search.full === true}
            onFull={() => setSearch({ full: true })}
            parentKnown={selected.span.parent_span_id !== null && tree.byId.has(selected.span.parent_span_id)}
          />
        ) : (
          <aside className="detail placeholder" data-testid="detail-placeholder">
            <MousePointerClick size={22} />
            <p>{search.span ? `Span ${search.span} is not in this trace.` : "Select a span to see its details: error, model, tokens, cost, input and output."}</p>
          </aside>
        )}
      </div>
    </>
  );
}

const KEYS: [string, string][] = [
  ["j", "next span"],
  ["k", "previous span"],
  ["e", "next error or timeout"],
  ["Shift+E", "previous error or timeout"],
  ["s", "slowest span"],
  ["Enter", "open the selected span's details"],
  ["Esc", "back to the results"],
  ["/", "find in trace"],
  ["↑ ↓", "move in the span list"],
  ["← →", "fold, unfold"],
  ["0", "zoom out (waterfall)"],
  ["drag", "zoom in (waterfall); double-click: out"],
];
/** What the critical path is, for its button and its line. */
const CRITICAL_PATH_MEANS =
  "The critical path: the chain of spans that make up the trace's run time. From the end of the trace, going back in time: the top-level span that ended last (the one the end waited for), inside it the child that ended last, and so on; then, from that span's start, the one that ended last before it. Time no child covers is the parent's own. A child whose clock puts it before its parent's start or after its end counts only within its parent's time. Of spans that end together, the one that started first. Spans that have not finished are left out.";

/** A share as a whole percentage; under 1% and over 99% with one decimal, rounded down there, so 99.96% is not shown as 100%. */
function percent(share: number): string {
  const value = share * 100;
  if (value > 99 && value < 100) return `${(Math.floor(value * 10) / 10).toFixed(1)}%`;
  return `${value.toFixed(value > 0 && value < 1 ? 1 : 0)}%`;
}

const KEYS_NOTE = "The keys work while no text box has the focus and this list is closed; Esc first leaves the find box or closes this list.";

/** Below this window height (and wherever the details sit under the span list) the per-model table starts hidden: the span list needs the room. */
const ROOMY_HEIGHT_PX = 820;

interface StatsProps {
  tree: TraceTree;
  models: ModelSummary[];
  /** The window has room for the per-model table above the span list. */
  roomy: boolean;
  /** The per-model table: shown or hidden by hand; undefined shows it when a span of the trace failed and the window has room. */
  shown: "show" | "hide" | undefined;
  onShown: (shown: "show" | "hide" | undefined) => void;
  onSelect: (spanId: string) => void;
}

/** The trace in figures: run time, cost, tokens, errors, spans; and the same per model, with each model's error texts. */
function TraceStatsBar({ tree, models, roomy, shown, onShown, onSelect }: StatsProps) {
  const { stats } = tree;
  const named = models.filter((entry) => entry.model !== null);
  const failedModels = named.filter((entry) => entry.errors + entry.timeouts > 0).length;
  // A trace with a failure shows the table from the start: it says which model (or which spans without one) failed, and with what.
  // In a small window it waits to be asked for; the button says that there are errors.
  const byDefault = stats.errors + stats.timeouts > 0 && roomy;
  const open = shown === undefined ? byDefault : shown === "show";
  const toggle = () => onShown(!open === byDefault ? undefined : open ? "hide" : "show");
  return (
    <div className="summary" data-testid="trace-summary">
      <div className="stats" data-testid="trace-stats">
        <span title="From the earliest start to the latest end of its spans">
          <strong data-testid="stat-duration">{duration(tree.endMs - tree.startMs)}</strong> run time, from {timestamp(new Date(tree.startMs).toISOString())}
        </span>
        <span title="The sum of the spans' own costs">
          <strong data-testid="stat-cost">{cost(stats.totalCostUsd)}</strong> cost
        </span>
        <span>
          <strong data-testid="stat-tokens">{exactCount(stats.totalTokens)}</strong> tokens
        </span>
        <span className={stats.errors > 0 ? "status-error" : undefined}>
          <strong data-testid="stat-errors">{exactCount(stats.errors)}</strong> {stats.errors === 1 ? "error" : "errors"}
        </span>
        <span className={stats.timeouts > 0 ? "status-timeout" : undefined}>
          <strong data-testid="stat-timeouts">{exactCount(stats.timeouts)}</strong> {stats.timeouts === 1 ? "timeout" : "timeouts"}
        </span>
        <span>
          <strong data-testid="stat-spans">{exactCount(stats.spans)}</strong> {stats.spans === 1 ? "span" : "spans"}
        </span>
        <span className="chips">
          {stats.models.map((model) => (
            <span key={model} className="chip">
              {model}
            </span>
          ))}
        </span>
        <button type="button" className="button small by-model-toggle" onClick={toggle} aria-expanded={open} data-testid="by-model-toggle">
          {open ? <ChevronDown size={13} /> : <ChevronRight size={13} />} By model
          {failedModels > 0 ? <span className="status-error">({failedModels} with errors)</span> : null}
        </button>
      </div>
      {open ? <ModelTable models={models} onSelect={onSelect} /> : null}
    </div>
  );
}

/** How many different error texts one model's row lists; the most frequent come first. */
const MAX_MESSAGES = 20;

/** Calls, errors, timeouts, tokens and cost per model; a model's distinct error texts jump to the first span that has them. */
function ModelTable({ models, onSelect }: { models: ModelSummary[]; onSelect: (spanId: string) => void }) {
  return (
    <div className="model-table-box" data-testid="model-table">
      <table className="model-table">
        <thead>
          <tr>
            <th>Model</th>
            <th className="number">Calls</th>
            <th className="number">Errors</th>
            <th className="number">Timeouts</th>
            <th className="number">Tokens</th>
            <th className="number">Cost</th>
            <th title="The distinct error texts of the model's failed spans, with how often each occurred; a click goes to the first span that has it">Error messages</th>
          </tr>
        </thead>
        <tbody>
          {models.map((entry) => (
            <tr key={entry.model ?? " none"} data-testid="model-row" data-model={entry.model ?? ""}>
              <td className={entry.model === null ? "muted" : "model-name"} title={entry.model ?? "Spans that name no model: agents, tools, retrievers, …"}>
                {entry.model ?? "(spans without a model)"}
              </td>
              <td className="number mono" data-testid="model-calls">
                {exactCount(entry.calls)}
              </td>
              <td className={entry.errors > 0 ? "number mono status-error" : "number mono"} data-testid="model-errors">
                {exactCount(entry.errors)}
              </td>
              <td className={entry.timeouts > 0 ? "number mono status-timeout" : "number mono"} data-testid="model-timeouts">
                {exactCount(entry.timeouts)}
              </td>
              <td className="number mono" data-testid="model-tokens">
                {exactCount(entry.tokens)}
              </td>
              <td className="number mono" data-testid="model-cost">
                {cost(entry.costUsd)}
              </td>
              <td className="model-messages">
                {entry.messages.slice(0, MAX_MESSAGES).map((group) => (
                  <button key={group.message ?? " none"} type="button" className="model-message" onClick={() => onSelect(group.firstSpanId)} title={(group.message ?? "These spans failed without an error text").slice(0, 600)} data-testid="model-message" data-span-id={group.firstSpanId}>
                    <span className="mono message-count">{exactCount(group.count)}×</span>
                    <span className={group.timeouts === group.count ? "message-text status-timeout" : "message-text status-error"}>{group.message === null ? (group.timeouts === group.count ? "timeout, no error text" : "no error text") : group.message.slice(0, 300)}</span>
                  </button>
                ))}
                {entry.messages.length > MAX_MESSAGES ? <span className="muted">and {exactCount(entry.messages.length - MAX_MESSAGES)} more kinds of error</span> : null}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
