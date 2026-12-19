import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { Link, getRouteApi, parseSearchWith, useLocation } from "@tanstack/react-router";
import { GitCompareArrows, X } from "lucide-react";
import { useMemo, useRef } from "react";
import { namespacesQuery, schemaQuery, searchQuery } from "../api/queries";
import type { NamespaceSchema, SearchFilters, SearchSort, SortBy, TraceRow } from "../api/types";
import type { Choices } from "../components/FilterEditor";
import { FilterBar } from "../components/FilterBar";
import { NamespaceTabs } from "../components/NamespaceTabs";
import { type ResultsState, ResultsTable } from "../components/ResultsTable";
import { fitToTypes, searchRequest, sortSpec } from "../lib/filters";
import { useTitle } from "../lib/hooks";
import { initialSearchAt } from "../lib/initialAddress";
import { isAttributePath, traceField } from "../lib/paths";
import { type IgnoredParam, type ResultsSearch, ignoredParams, listOf, parseFilters, parseResultsSearch, parseSearchValue, parseSort, toggleTicked } from "../lib/search";

const route = getRouteApi("/t/$tenant/$namespace");

/** One namespace: the filters and the matching traces. */
export function SearchPage() {
  const { tenant, namespace } = route.useParams();
  // The router hands back whatever is in the address; only well-formed filters are used.
  const rawSearch = route.useSearch();
  const key = JSON.stringify([parseFilters(rawSearch), parseSort(rawSearch)]);
  const [linkFilters, sort] = useMemo(() => JSON.parse(key) as [SearchFilters, SearchSort], [key]);
  const top = parseResultsSearch(rawSearch).top ?? 0;
  // The traces ticked for a comparison: in the address, so they outlive scrolling, new filters and a reload.
  const cmpKey = JSON.stringify(parseResultsSearch(rawSearch).cmp ?? []);
  const ticked = useMemo(() => JSON.parse(cmpKey) as string[], [cmpKey]);
  const navigate = route.useNavigate();
  // A custom filter's operator has to fit its path's type, which comes with the schema: a link's
  // custom filters wait for it (briefly; not when it fails), and those that cannot match are left out.
  const schema = useQuery(schemaQuery(tenant, namespace));
  const typeOf = useMemo(() => pathTypes(schema.data), [schema.data]);
  const fitted = useMemo(() => fitToTypes(linkFilters, typeOf), [linkFilters, typeOf]);
  const filters = fitted.filters;
  const waitForSchema = schema.isPending && (linkFilters.where ?? []).some((filter) => !filter.path.startsWith("trace."));
  const body = useMemo(() => searchRequest(tenant, namespace, filters, sort), [tenant, namespace, filters, sort]);
  const results = useResults(body, !waitForSchema);
  const choices = useChoices(tenant, namespace, results.rows, filters);
  const newerWrites = useNewerWrites(tenant, namespace, results.lastWriteBefore);
  useTitle(`${tenant}/${namespace}`);

  // Filters and the sort live in the URL, and a change starts the new list
  // from its top. Each change is a step Back returns from; while text is
  // typed, its searches share one step.
  const typing = useRef(false);
  const go = (next: ResultsSearch, typed = false) => {
    void navigate({ search: clean({ ...next, cmp: ticked }), replace: typed && typing.current });
    typing.current = typed;
  };
  const setFilters = (next: SearchFilters, typed = false) => go({ ...next, ...sort }, typed);
  const spec = sortSpec(sort);
  const setSort = (by: SortBy) => {
    const order = by === spec.by && spec.order === "desc" ? "asc" : undefined;
    go({ ...filters, sort: by === "date" ? undefined : by, order, sname: by === "score" ? sort.sname : undefined });
  };
  const setScoreName = (name: string | undefined) => go({ ...filters, sort: "score", order: sort.sort === "score" ? sort.order : undefined, sname: name });
  const fromLink = useIgnoredParams();
  const ignored = useMemo(() => [...fromLink, ...fitted.dropped], [fromLink, fitted.dropped]);
  const setTop = (index: number) => void navigate({ search: (previous) => clean({ ...previous, top: index }), replace: true });
  // Opening a trace carries the filters, the sort and the position along, for the way back.
  const linkSearch = useMemo(() => clean({ ...filters, ...sort, top, cmp: ticked }), [filters, sort, top, ticked]);
  const setTicked = (next: string[]) => void navigate({ search: (previous) => clean({ ...previous, cmp: next }), replace: true });

  return (
    <div className="page" data-testid="search-page">
      <div className="page-header">
        <h1>
          <span className="crumb">{tenant}</span>
          <span className="crumb-separator">/</span>
          <span data-testid="namespace-title">{namespace}</span>
        </h1>
        <span className="spacer" />
        <NamespaceTabs tenant={tenant} namespace={namespace} active="traces" />
      </div>
      <FilterBar filters={filters} choices={choices} ignored={ignored} onChange={setFilters} onClear={() => go({ ...sort })} />
      {ticked.length > 0 ? (
        <div className="compare-bar" role="region" aria-label="Traces ticked for a comparison" data-testid="compare-bar">
          {ticked.map((traceId, index) => (
            <span key={traceId} className="ticked-trace" data-testid="ticked-trace" data-trace-id={traceId}>
              <span className={index === 0 ? "side-badge a" : "side-badge b"}>{index === 0 ? "A" : "B"}</span>
              <span className="mono" title={traceId}>
                {traceId}
              </span>
              <button type="button" className="icon-button" onClick={() => setTicked(toggleTicked(ticked, traceId))} aria-label={`Untick ${traceId}`} title="Untick">
                <X size={13} />
              </button>
            </span>
          ))}
          {ticked.length < 2 ? (
            <span className="muted" data-testid="compare-hint">
              Tick one more trace to compare it with this one.
            </span>
          ) : null}
          <span className="spacer" />
          {ticked.length === 2 ? (
            <Link to="/t/$tenant/$namespace/compare" params={{ tenant, namespace }} search={{ ...linkSearch, a: ticked[0], b: ticked[1] }} className="button primary" data-testid="compare-go">
              <GitCompareArrows size={14} /> Compare
            </Link>
          ) : (
            <button type="button" className="button primary" disabled title="Tick two traces first" data-testid="compare-go">
              <GitCompareArrows size={14} /> Compare
            </button>
          )}
          <button type="button" className="button" onClick={() => setTicked([])} data-testid="compare-clear">
            Clear
          </button>
        </div>
      ) : null}
      <ResultsTable
        tenant={tenant}
        namespace={namespace}
        results={results}
        filters={filters}
        sort={{ by: spec.by, order: spec.order, scoreName: sort.sname }}
        scoreNames={choices.scoreNames}
        onSort={setSort}
        onScoreName={setScoreName}
        top={top}
        onTop={setTop}
        listKey={`${tenant}/${namespace}/${JSON.stringify(body)}`}
        linkSearch={linkSearch}
        newerWrites={newerWrites}
        onFilters={setFilters}
        onClear={() => go({ ...sort })}
        ticked={ticked}
        onTick={(traceId) => setTicked(toggleTicked(ticked, traceId))}
      />
    </div>
  );
}

/**
 * The filters of the link the page was opened with that could not be read,
 * for a note, until the filters change. The router has already dropped them
 * from the address, so they are read from the address as it was opened.
 */
function useIgnoredParams(): IgnoredParam[] {
  const searchStr = useLocation({ select: (location) => location.searchStr });
  const opened = useRef(searchStr);
  return useMemo(() => {
    const initial = initialSearchAt(window.location.pathname);
    if (initial === null || searchStr !== opened.current) return [];
    return ignoredParams(parseSearchWith(parseSearchValue)(initial));
  }, [searchStr]);
}

/** A path's type: a trace value's from its definition, an attribute's from the schema (undefined while unknown). */
function pathTypes(schema: NamespaceSchema | undefined): (path: string) => string | undefined {
  return (path) => traceField(path)?.fieldType ?? schema?.paths[path]?.field_type;
}

/** Drops empty values and defaults, in one fixed order, so equal views have equal links. */
function clean(search: ResultsSearch): ResultsSearch {
  return parseResultsSearch({ ...search });
}

/** The search as pages loaded by cursor, flattened into rows. */
function useResults(body: ReturnType<typeof searchRequest>, enabled: boolean): ResultsState & { lastWriteBefore: string | null } {
  const query = useInfiniteQuery({ ...searchQuery(body), enabled });
  const pages = query.data?.pages;
  const rows = useMemo(() => (pages ?? []).flatMap((answer) => answer.page.traces), [pages]);
  const first = pages?.[0];
  return {
    rows,
    total: first?.page.total ?? 0,
    capped: first?.page.total_capped ?? false,
    lastWriteBefore: first?.lastWriteBefore ?? null,
    error: query.error,
    isPending: query.isPending,
    isFetching: query.isFetching,
    isPlaceholderData: query.isPlaceholderData,
    hasNextPage: query.hasNextPage,
    isFetchingNextPage: query.isFetchingNextPage,
    isFetchNextPageError: query.isFetchNextPageError,
    isRefetchError: query.isRefetchError,
    fetchNextPage: query.fetchNextPage as () => void,
    refetch: query.refetch as () => void,
  };
}

/**
 * Whether the namespace was written to after the results on screen were
 * loaded: its last write time in the sidebar's list (refreshed every few
 * seconds) is later than the one read just before the search ran. Nothing is
 * reloaded behind the reader's back: the page offers a Refresh instead.
 */
function useNewerWrites(tenant: string, namespace: string, lastWriteBefore: string | null): boolean {
  const { data } = useQuery(namespacesQuery());
  const lastWrite = data?.namespaces.find((entry) => entry.tenant_id === tenant && entry.namespace === namespace)?.last_write_time ?? null;
  return lastWriteBefore !== null && lastWrite !== null && Date.parse(lastWrite) > Date.parse(lastWriteBefore);
}

/** Values seen in this namespace's results and URL so far, per namespace and kind. */
const seen = new Map<string, { model: Set<string>; type: Set<string>; tag: Set<string>; scoreNames: Set<string> }>();

function seenIn(key: string) {
  let found = seen.get(key);
  if (!found) {
    found = { model: new Set(), type: new Set(), tag: new Set(), scoreNames: new Set() };
    seen.set(key, found);
  }
  return found;
}

/**
 * The choices of the filter dropdowns: the namespace's schema (models, tags,
 * span types, score names, attribute paths), plus what the results and the
 * URL hold, so a dropdown is never missing what is on screen, even while the
 * schema loads or when it cannot be read.
 */
function useChoices(tenant: string, namespace: string, rows: TraceRow[], filters: SearchFilters): Choices {
  const schema = useQuery(schemaQuery(tenant, namespace));
  return useMemo(() => {
    const known = seenIn(`${tenant}/${namespace}`);
    for (const row of rows) {
      for (const model of row.models) known.model.add(model);
      for (const type of row.span_types) known.type.add(type);
      for (const tag of row.tags) known.tag.add(tag);
      for (const score of row.scores) known.scoreNames.add(score.name);
    }
    const data = schema.data;
    for (const model of [...listOf(filters.model), ...(data?.models ?? [])]) known.model.add(model);
    for (const type of [...listOf(filters.type), ...(data?.span_types ?? [])]) known.type.add(type);
    for (const tag of [...listOf(filters.tag), ...(data?.tags ?? [])]) known.tag.add(tag);
    for (const name of [...(filters.score ?? []).map((score) => score.name), ...(data?.score_names ?? [])]) known.scoreNames.add(name);
    const paths = new Map<string, string>();
    for (const [path, entry] of Object.entries(data?.paths ?? {})) if (isAttributePath(path)) paths.set(path, entry.field_type);
    for (const filter of filters.where ?? []) {
      if (!isAttributePath(filter.path) || paths.has(filter.path)) continue;
      paths.set(filter.path, typeof filter.value === "number" ? "f64" : typeof filter.value === "boolean" ? "bool" : "string");
    }
    const sorted = (values: Set<string>) => [...values].sort();
    return {
      model: sorted(known.model),
      type: sorted(known.type),
      tag: sorted(known.tag),
      scoreNames: sorted(known.scoreNames),
      paths: [...paths].sort(([left], [right]) => left.localeCompare(right)).map(([path, fieldType]) => ({ path, fieldType })),
      state: data ? "loaded" : schema.error ? "failed" : "loading",
    };
  }, [tenant, namespace, rows, filters, schema.data, schema.error]);
}
