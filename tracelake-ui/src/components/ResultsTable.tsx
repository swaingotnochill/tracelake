import { Link, useNavigate } from "@tanstack/react-router";
import { useVirtualizer } from "@tanstack/react-virtual";
import { ArrowDown, ArrowUp, ArrowUpDown, CircleAlert, CircleCheck, Loader, RefreshCw, SearchX, Timer } from "lucide-react";
import { memo, useCallback, useEffect, useRef, useState } from "react";
import type { SearchFilters, SortBy, SortOrder, TraceRow } from "../api/types";
import { type Chip, chipsOf, withoutChip } from "../lib/filters";
import { cost, duration, exactCount, timestamp } from "../lib/format";
import { highlightParts } from "../lib/highlight";
import { useScrollPosition } from "../lib/hooks";
import { useKeys } from "../lib/keys";
import { MAX_TICKED, type ResultsSearch } from "../lib/search";
import { UNINDEXED_WORD_BYTES, sentTerms } from "../lib/textQuery";
import { ErrorPanel } from "./ErrorPanel";
import { FilterChip } from "./FilterBar";
import { KeysHint } from "./KeysHint";

export const ROW_PX = 44;
/** Rows below the last one on screen that should already be loaded; fewer starts loading the next page. */
const LOAD_AHEAD_ROWS = 60;
/** Rows loaded past a restored position before the list is shown, so it opens where it was. */
const RESTORE_MARGIN_ROWS = 40;

/** Everything the results list needs from the search's infinite query. */
export interface ResultsState {
  rows: TraceRow[];
  total: number;
  capped: boolean;
  error: unknown;
  isPending: boolean;
  isFetching: boolean;
  isPlaceholderData: boolean;
  hasNextPage: boolean;
  isFetchingNextPage: boolean;
  isFetchNextPageError: boolean;
  /** Running the search again (Refresh) failed: the rows are those of the earlier answer. */
  isRefetchError: boolean;
  fetchNextPage: () => void;
  refetch: () => void;
}

interface Props {
  tenant: string;
  namespace: string;
  results: ResultsState;
  filters: SearchFilters;
  sort: { by: SortBy; order: SortOrder; scoreName?: string | undefined };
  scoreNames: string[];
  onSort: (by: SortBy) => void;
  onScoreName: (name: string | undefined) => void;
  /** Index of the first row shown, from the URL. */
  top: number;
  onTop: (index: number) => void;
  /** Changes when the filters or the sort change: the list then starts at its top. */
  listKey: string;
  linkSearch: ResultsSearch;
  /** Spans were written to the namespace after these results were loaded. */
  newerWrites: boolean;
  onFilters: (next: SearchFilters) => void;
  onClear: () => void;
  /** The traces ticked for a comparison (at most two), and what a click on a row's box does. */
  ticked: readonly string[];
  onTick: (traceId: string) => void;
}

/** The matching traces as a table: sortable columns, rows loaded by cursor while scrolling. */
export function ResultsTable(props: Props) {
  const { tenant, namespace, results, filters, top, onTop, listKey } = props;
  const { rows, error, isPending, isFetching, isPlaceholderData, hasNextPage, isFetchingNextPage, fetchNextPage } = results;
  // The scrolling box as state, not a ref: it leaves the page while an error is shown, and a new one comes back.
  const [scroller, setScroller] = useState<HTMLDivElement | null>(null);
  const footer = rows.length > 0 ? 1 : 0;
  const virtualizer = useVirtualizer({ count: rows.length + footer, getScrollElement: () => scroller, estimateSize: () => ROW_PX, overscan: 12 });
  const items = virtualizer.getVirtualItems();
  const lastShown = items.at(-1)?.index ?? 0;
  // A position that comes with the URL (a pasted link, Back) is reached once the rows above it are
  // loaded: they are loaded first, the list showing what is there, and then it moves to the position.
  // Only the list's first position counts: scrolling it changes the URL's too, and is never a restore.
  const reached = useRef<string | null>(null);
  const restoring = reached.current !== listKey && top > 0 && rows.length < top + RESTORE_MARGIN_ROWS && hasNextPage && !error && !isPlaceholderData;
  useEffect(() => {
    if (!restoring && !isPending && !isPlaceholderData) reached.current = listKey;
  }, [restoring, isPending, isPlaceholderData, listKey]);
  const wanted = Math.max(lastShown + LOAD_AHEAD_ROWS, restoring ? top + RESTORE_MARGIN_ROWS : 0);
  useEffect(() => {
    if (rows.length < wanted && hasNextPage && !isFetchingNextPage && !isPlaceholderData && !error) fetchNextPage();
  }, [rows.length, wanted, hasNextPage, isFetchingNextPage, isPlaceholderData, error, fetchNextPage]);
  useScrollPosition(restoring ? null : scroller, ROW_PX, top, onTop, listKey);
  // A list that arrives for new filters starts at its top, even if the old, dimmed one was scrolled meanwhile.
  const wasPlaceholder = useRef(isPlaceholderData);
  useEffect(() => {
    if (wasPlaceholder.current && !isPlaceholderData) {
      scroller?.scrollTo({ top: 0 });
      if (top !== 0) onTop(0);
    }
    wasPlaceholder.current = isPlaceholderData;
  }, [isPlaceholderData, scroller, top, onTop]);

  // The rows are memoised: they get one function that stays the same and calls the latest handler.
  const onTickRef = useRef(props.onTick);
  onTickRef.current = props.onTick;
  const onTick = useCallback((traceId: string) => onTickRef.current(traceId), []);
  const ticksFull = props.ticked.length >= MAX_TICKED;
  const cursor = useKeyboardCursor(props, virtualizer.scrollToIndex);

  if (error && !isFetching && (rows.length === 0 || results.isRefetchError)) {
    return <ErrorPanel error={error} what={`the traces of ${tenant}/${namespace}`} onRetry={() => results.refetch()} />;
  }
  if (isPending || (error && isFetching && rows.length === 0)) {
    return (
      <div className="loading" data-testid="results-loading">
        <Loader size={18} className="spin" /> Searching…
      </div>
    );
  }
  return (
    <div className="results" data-testid="results" data-stale={isPlaceholderData ? "true" : "false"}>
      <Summary {...props} restoring={restoring} />
      {/* Narrower than the columns need, the table scrolls sideways in here, header and rows together. */}
      <div className={rows.length === 0 ? "results-table empty" : "results-table"} data-testid="results-table">
        <TableHead {...props} />
        {rows.length === 0 ? null : (
          <div className={isPlaceholderData ? "results-scroll stale" : "results-scroll"} ref={setScroller} data-testid="results-scroll">
            <div style={{ height: virtualizer.getTotalSize(), position: "relative" }}>
              {items.map((item) => {
                const row = rows[item.index];
                if (!row) return <ListEnd key="end" results={results} start={item.start} size={item.size} />;
                return <ResultRow key={row.trace_id} row={row} tenant={tenant} namespace={namespace} linkSearch={props.linkSearch} scoreName={props.sort.scoreName} index={item.index} size={item.size} start={item.start} terms={termsOf(filters.q)} ticked={props.ticked.includes(row.trace_id)} ticksFull={ticksFull} onTick={onTick} chosen={item.index === cursor} />;
              })}
            </div>
          </div>
        )}
      </div>
      {rows.length === 0 ? <NoResults filters={filters} onFilters={props.onFilters} onClear={props.onClear} /> : null}
    </div>
  );
}

/** The trace last opened with Enter, and in which list: coming back to that list, it is the chosen row again. */
let lastOpened: { listKey: string; traceId: string } | null = null;

const RESULT_KEYS: [string, string][] = [
  ["j  ↓", "next trace"],
  ["k  ↑", "previous trace"],
  ["Enter", "open the chosen trace"],
];

/**
 * A row of the results chosen with the keyboard: j or ↓ the next, k or ↑ the
 * previous (the first press takes the first row on screen), Enter opens it.
 * It is kept in view. It belongs to this list only: new filters or a new sort
 * start without one. Not in the address.
 */
function useKeyboardCursor(props: Props, scrollToIndex: (index: number, options: { align: "auto" }) => void): number {
  const { results, listKey, top, tenant, namespace, linkSearch } = props;
  const { rows } = results;
  const navigate = useNavigate();
  const [chosen, setChosen] = useState<{ listKey: string; traceId: string } | null>(() => (lastOpened?.listKey === listKey ? lastOpened : null));
  const index = chosen && chosen.listKey === listKey ? rows.findIndex((row) => row.trace_id === chosen.traceId) : -1;
  const move = (step: 1 | -1) => {
    if (rows.length === 0 || results.isPlaceholderData) return;
    const next = index < 0 ? Math.min(top, rows.length - 1) : Math.min(rows.length - 1, Math.max(0, index + step));
    const row = rows[next];
    if (row) setChosen({ listKey, traceId: row.trace_id });
  };
  useKeys({
    j: () => move(1),
    k: () => move(-1),
    ArrowDown: () => move(1),
    ArrowUp: () => move(-1),
    Enter: () => {
      const row = rows[index];
      if (!row) return;
      lastOpened = { listKey, traceId: row.trace_id };
      void navigate({ to: "/t/$tenant/$namespace/trace/$traceId", params: { tenant, namespace, traceId: row.trace_id }, search: linkSearch });
    },
  });
  const scrollRef = useRef(scrollToIndex);
  scrollRef.current = scrollToIndex;
  const chosenId = chosen?.traceId;
  useEffect(() => {
    if (index >= 0) scrollRef.current(index, { align: "auto" });
  }, [chosenId]);
  return index;
}

/** The searched terms, for highlighting; a cache so that rows see the same array and stay memoised. */
const termsCache = new Map<string, string[]>();
function termsOf(typed: string | undefined): string[] {
  if (!typed) return [];
  let terms = termsCache.get(typed);
  if (!terms) {
    terms = sentTerms(typed).terms;
    termsCache.clear();
    termsCache.set(typed, terms);
  }
  return terms;
}

/** The total, "1,234 traces" or "10,000+ traces" past the server's count limit. */
export function totalText(total: number, capped: boolean): string {
  return capped ? `${exactCount(total)}+` : exactCount(total);
}

function Summary({ results, newerWrites, filters, top, restoring }: Props & { restoring: boolean }) {
  const { total, capped, isFetching, isFetchingNextPage, rows, hasNextPage } = results;
  const updating = isFetching && !isFetchingNextPage;
  return (
    <div className="results-summary" data-testid="results-summary">
      <strong data-testid="results-count" data-total={total} data-capped={capped ? "true" : "false"} title={capped ? "The server counts matches up to this many; there are more." : undefined}>
        {totalText(total, capped)}
      </strong>{" "}
      {total === 1 && !capped ? "trace" : "traces"}
      {rows.length > 0 && hasNextPage ? (
        <span className="muted" data-testid="results-loaded">
          {" "}
          · {exactCount(rows.length)} loaded, more as you scroll
        </span>
      ) : rows.length > 0 && capped ? (
        <span className="muted" data-testid="results-loaded">
          {" "}
          · all {exactCount(rows.length)} loaded
        </span>
      ) : null}
      {restoring ? (
        <span className="updating" data-testid="results-restoring">
          <Loader size={13} className="spin" /> loading the rows up to row {exactCount(top + 1)}, where the list was…
        </span>
      ) : null}
      <TextNote typed={filters.q} />
      {newerWrites && !isFetching ? (
        <span className="newer-note" role="status" data-testid="newer-writes">
          · this namespace has been written to since the list was loaded
        </span>
      ) : null}
      {updating ? (
        <span className="updating" data-testid="results-updating">
          <Loader size={13} className="spin" /> updating…
        </span>
      ) : (
        <button type="button" className={newerWrites ? "button small primary push-right" : "button small push-right"} onClick={() => results.refetch()} title="Run the search again" data-testid="results-refresh">
          <RefreshCw size={12} /> Refresh
        </button>
      )}
      <KeysHint keys={RESULT_KEYS} note="The keys work while no text box has the focus and this list is closed (a tick box does not count as a text box); Esc closes the list." />
    </div>
  );
}

const shorten = (text: string, length: number) => (text.length > length ? `${text.slice(0, length)}…` : text);

/** Says so when the typed text is not searched for as it stands. */
function TextNote({ typed }: { typed: string | undefined }) {
  if (typed === undefined) return null;
  const { terms, leftOut, unindexed, query } = sentTerms(typed);
  const longWords =
    unindexed.length > 0 ? (
      <span className="limit-note" data-testid="text-unindexed">
        {" "}
        · {unindexed.length === 1 ? `“${shorten(unindexed[0] ?? "", 24)}” is` : `${unindexed.length} words are`} too long to be found: the server does not index words of {UNINDEXED_WORD_BYTES} characters or more.
      </span>
    ) : null;
  if (query === undefined) {
    return (
      <>
        {longWords ?? (
          <span className="limit-note" data-testid="text-ignored">
            {" "}
            · the text “{shorten(typed, 60)}” {/[\p{Alphabetic}\p{N}]/u.test(typed) ? "holds only operators (AND, OR, NOT), nothing to look for." : "has no letters or digits to search for."}
          </span>
        )}
        <span className="limit-note"> The text filter was left out.</span>
      </>
    );
  }
  return (
    <>
      {longWords}
      {leftOut > 0 ? (
        <span className="limit-note" data-testid="text-shortened">
          {" "}
          · only the first {terms.length} words of the text are searched for.
        </span>
      ) : null}
    </>
  );
}

interface Column {
  label: string;
  sort?: SortBy;
  className?: string;
}

const COLUMNS: Column[] = [
  { label: "" },
  { label: "Name" },
  { label: "Start time", sort: "date" },
  { label: "Duration", sort: "duration", className: "number" },
  { label: "Cost", sort: "cost", className: "number" },
  { label: "Tokens", sort: "tokens", className: "number" },
  { label: "Spans", className: "number" },
  { label: "Errors", sort: "errors" },
  { label: "Models" },
  { label: "Score", sort: "score", className: "number" },
  { label: "Preview" },
];

const ORDER_WORDS: Record<SortBy, Record<SortOrder, string>> = {
  date: { desc: "newest first", asc: "oldest first" },
  duration: { desc: "longest first", asc: "shortest first" },
  cost: { desc: "most expensive first", asc: "cheapest first" },
  tokens: { desc: "most tokens first", asc: "fewest tokens first" },
  errors: { desc: "most errors first", asc: "fewest errors first" },
  score: { desc: "highest first", asc: "lowest first" },
};

function TableHead({ sort, onSort, scoreNames, onScoreName }: Props) {
  return (
    <div className="results-head" role="row" data-testid="results-head">
      {COLUMNS.map((column) => {
        const sorted = column.sort !== undefined && column.sort === sort.by;
        const ariaSort = sorted ? (sort.order === "asc" ? "ascending" : "descending") : column.sort ? "none" : undefined;
        return (
          <span key={column.label || "status"} role="columnheader" aria-sort={ariaSort} className={[column.className, sorted ? "sorted" : ""].join(" ").trim() || undefined}>
            {column.sort ? (
              <button
                type="button"
                className="sort-button"
                onClick={() => column.sort && onSort(column.sort)}
                title={sorted ? `Sorted ${ORDER_WORDS[sort.by][sort.order]}; click for ${ORDER_WORDS[sort.by][sort.order === "asc" ? "desc" : "asc"]}` : `Sort by ${column.label.toLowerCase()}`}
                data-testid={`sort-${column.sort}`}
                data-sorted={sorted ? sort.order : "none"}
              >
                {column.label}
                {sorted ? sort.order === "asc" ? <ArrowUp size={12} aria-label="ascending" /> : <ArrowDown size={12} aria-label="descending" /> : <ArrowUpDown size={11} className="sort-idle" />}
              </button>
            ) : (
              column.label
            )}
            {column.sort === "score" ? <ScoreNamePicker names={scoreNames} value={sort.scoreName} onChange={onScoreName} /> : null}
          </span>
        );
      })}
    </div>
  );
}

/** Which score the Score column shows and sorts by: one name, or the highest of any. */
function ScoreNamePicker({ names, value, onChange }: { names: string[]; value: string | undefined; onChange: (name: string | undefined) => void }) {
  const all = [...new Set([...names, ...(value ? [value] : [])])].sort();
  return (
    <select className="score-name" value={value ?? ""} onChange={(event) => onChange(event.target.value || undefined)} aria-label="Score shown" title="Which score this column shows and sorts by" data-testid="sort-score-name">
      <option value="">any (highest)</option>
      {all.map((name) => (
        <option key={name} value={name}>
          {name}
        </option>
      ))}
    </select>
  );
}

/** The row after the last loaded one: more is loading, it failed, or this is the end. */
function ListEnd({ results, start, size }: { results: ResultsState; start: number; size: number }) {
  const style = { height: size, transform: `translateY(${start}px)` };
  if (results.isFetchNextPageError) {
    return (
      <div className="list-end error-text" style={style} data-testid="results-more-failed">
        Loading more results failed.{" "}
        <button type="button" className="link-button" onClick={() => results.fetchNextPage()} data-testid="results-more-retry">
          Retry
        </button>
      </div>
    );
  }
  if (results.hasNextPage) {
    return (
      <div className="list-end muted" style={style} data-testid="results-more">
        <Loader size={13} className="spin" /> Loading more…
      </div>
    );
  }
  return (
    <div className="list-end muted" style={style} data-testid="results-end">
      End of the results: {exactCount(results.rows.length)} {results.rows.length === 1 ? "trace" : "traces"}.
    </div>
  );
}

/** What to show when nothing matches: the filters that caused it, each removable, and Clear. */
function NoResults({ filters, onFilters, onClear }: { filters: SearchFilters; onFilters: (next: SearchFilters) => void; onClear: () => void }) {
  const chips: Chip[] = chipsOf(filters);
  return (
    <div className="empty-state small" data-testid="results-empty">
      <SearchX size={28} />
      <h2>No traces match</h2>
      {chips.length > 0 ? (
        <>
          <p>No trace in this namespace passes all of these filters. Remove one to widen the search:</p>
          <div className="chip-row centered" data-testid="empty-filters">
            {chips.map((chip) => (
              <FilterChip key={chip.id} chip={chip} onRemove={() => onFilters(withoutChip(filters, chip))} />
            ))}
          </div>
          <button type="button" className="button primary" onClick={onClear} data-testid="empty-clear">
            Clear all filters
          </button>
        </>
      ) : (
        <p>This namespace has no traces yet.</p>
      )}
    </div>
  );
}

/** Characters of context kept before the first match when a preview starts further in. */
const CONTEXT_CHARS = 16;

/**
 * Matching words marked, the rest as it is. With `focus`, a text whose first
 * match lies beyond the first few words starts shortly before it ("…"), so
 * the match is on screen in a one-line cell.
 */
export function Highlighted({ text, terms, focus = false }: { text: string; terms: string[]; focus?: boolean }) {
  if (terms.length === 0) return <>{text}</>;
  let parts = highlightParts(text, terms);
  const firstHit = parts.findIndex((part) => part.hit);
  const offset = parts.slice(0, Math.max(firstHit, 0)).reduce((sum, part) => sum + part.text.length, 0);
  if (focus && firstHit > 0 && offset > 2 * CONTEXT_CHARS) {
    const lead = parts[firstHit - 1]?.text ?? "";
    parts = [{ text: `…${lead.slice(-CONTEXT_CHARS)}`, hit: false }, ...parts.slice(firstHit)];
  }
  return (
    <>
      {parts.map((part, index) =>
        part.hit ? (
          <mark key={index} className="hit" data-testid="hit">
            {part.text}
          </mark>
        ) : (
          part.text
        ),
      )}
    </>
  );
}

interface RowProps {
  row: TraceRow;
  tenant: string;
  namespace: string;
  linkSearch: ResultsSearch;
  scoreName: string | undefined;
  index: number;
  size: number;
  start: number;
  terms: string[];
  /** This trace is ticked for a comparison. */
  ticked: boolean;
  /** Two traces are ticked already: no further box can be ticked. */
  ticksFull: boolean;
  onTick: (traceId: string) => void;
  /** The row chosen with the keyboard (j / k, the arrow keys): Enter opens it. */
  chosen: boolean;
}

/** The value the Score column shows: the chosen score's highest value, or the highest of any. */
export function scoreOf(row: TraceRow, name: string | undefined): number | null {
  const values = row.scores.filter((score) => name === undefined || score.name === name).map((score) => score.max);
  return values.length > 0 ? Math.max(...values) : null;
}

/** One result. Memoised: while the list scrolls, rows that stay on screen are not drawn again. */
const ResultRow = memo(function ResultRow({ row, tenant, namespace, linkSearch, index, size, start, terms, scoreName, ticked, ticksFull, onTick, chosen }: RowProps) {
  const score = scoreOf(row, scoreName);
  const errorTitle = row.first_error ? `First error in ${row.first_error.name}${row.first_error.message ? `: ${row.first_error.message}` : ""}` : undefined;
  return (
    <>
    {/* The tick box sits beside the link, not inside it: a click on it never opens the trace. */}
    <label className={ticked ? "row-tick ticked" : "row-tick"} style={{ height: size, transform: `translateY(${start}px)` }} title={ticked ? "Ticked for a comparison; click to untick" : ticksFull ? "Two traces are ticked already; untick one to tick another" : "Tick to compare this trace with another"} data-testid="row-tick" data-trace-id={row.trace_id}>
      <input type="checkbox" checked={ticked} disabled={!ticked && ticksFull} onChange={() => onTick(row.trace_id)} aria-label={`Compare trace ${row.trace_id}`} />
    </label>
    <Link
      to="/t/$tenant/$namespace/trace/$traceId"
      params={{ tenant, namespace, traceId: row.trace_id }}
      search={linkSearch}
      className={chosen ? "result-row kb-selected" : "result-row"}
      style={{ height: size, transform: `translateY(${start}px)` }}
      aria-current={chosen ? "true" : undefined}
      data-testid="result-row"
      data-chosen={chosen ? "true" : undefined}
      data-trace-id={row.trace_id}
      data-index={index}
    >
      <TraceStatus status={row.status} />
      <span className="name-cell">
        <span className="root-name" title={row.root.name} data-testid="root-name">
          <Highlighted text={row.root.name} terms={terms} />
        </span>
        <span className="mono trace-id" title={row.trace_id}>
          {row.trace_id}
        </span>
      </span>
      <span className="mono cell-time" title={row.start_time} data-testid="cell-start">
        {timestamp(row.start_time)}
      </span>
      <span className="number" data-testid="cell-duration" data-value={row.duration_ms ?? ""}>
        {duration(row.duration_ms)}
      </span>
      <span className="number" data-testid="cell-cost" data-value={row.cost_usd ?? ""}>
        {cost(row.cost_usd)}
      </span>
      <span className="number" data-testid="cell-tokens" data-value={row.tokens ?? ""}>
        {row.tokens === null ? "–" : exactCount(row.tokens)}
      </span>
      <span className="number">{exactCount(row.span_count)}</span>
      <span className="errors-cell" title={errorTitle} data-testid="cell-errors" data-value={row.error_count}>
        <span className={row.error_count > 0 ? "error-count failed" : "error-count"}>{exactCount(row.error_count)}</span>
        <span className="error-text">{row.first_error?.message ?? ""}</span>
      </span>
      <span className="chips" title={row.models.join(", ")}>
        {row.models.map((name) => (
          <span key={name} className="chip">
            {name}
          </span>
        ))}
      </span>
      <span className="number" data-testid="cell-score" data-value={score ?? ""}>
        {score === null ? "–" : score.toFixed(2)}
      </span>
      <span className="preview-cell">
        <Preview which="input" text={row.root.input_preview} truncated={row.root.input_truncated} terms={terms} />
        <Preview which="output" text={row.root.output_preview} truncated={row.root.output_truncated} terms={terms} />
      </span>
    </Link>
    </>
  );
});

function Preview({ which, text, truncated, terms }: { which: "input" | "output"; text: string | null; truncated: boolean; terms: string[] }) {
  return (
    <span className="preview-line" data-testid={`preview-${which}`} data-truncated={truncated ? "true" : "false"} title={text === null ? undefined : truncated ? `${text}… (the first 512 bytes; open the trace for all of it)` : text}>
      <span className="preview-label">{which === "input" ? "in" : "out"}</span>
      {text === null ? (
        <span className="muted">–</span>
      ) : (
        <>
          <Highlighted text={text} terms={terms} focus />
          {truncated ? (
            <span className="truncated-mark" data-testid="truncated">
              … truncated
            </span>
          ) : null}
        </>
      )}
    </span>
  );
}

/** The worst status among the trace's spans, as an icon. */
function TraceStatus({ status }: { status: TraceRow["status"] }) {
  if (status === "error") {
    return (
      <span className="status-error" data-status="error" title="A span of this trace failed">
        <CircleAlert size={14} aria-label="a span failed" />
      </span>
    );
  }
  if (status === "timeout") {
    return (
      <span className="status-timeout" data-status="timeout" title="A span of this trace timed out">
        <Timer size={14} aria-label="a span timed out" />
      </span>
    );
  }
  return (
    <span className="status-ok" data-status="ok" title="Every span of this trace is ok">
      <CircleCheck size={14} aria-label="every span ok" />
    </span>
  );
}
