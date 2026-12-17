import { useQuery } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { useVirtualizer } from "@tanstack/react-virtual";
import { Building2, Database, RefreshCw } from "lucide-react";
import { useEffect, useMemo, useRef } from "react";
import { namespacesQuery } from "../api/queries";
import type { NamespaceEntry } from "../api/types";
import { compactCount, exactCount, relativeTime, timestamp } from "../lib/format";
import { useNow } from "../lib/hooks";
import { ErrorPanel } from "./ErrorPanel";

type SidebarRow =
  | { kind: "tenant"; tenant: string; namespaces: number; spans: number | null; /** The latest write among its namespaces. */ lastWrite: string | null }
  | { kind: "namespace"; entry: NamespaceEntry };

const TENANT_ROW_PX = 30;
const NAMESPACE_ROW_PX = 46;
const RELATIVE_TIME_REFRESH_MS = 15_000;

/** "1 span", "2 spans", "112k spans". */
const spans = (count: number, format: (value: number) => string) => `${format(count)} ${count === 1 ? "span" : "spans"}`;

function toRows(entries: NamespaceEntry[]): SidebarRow[] {
  const rows: SidebarRow[] = [];
  let header: Extract<SidebarRow, { kind: "tenant" }> | null = null;
  for (const entry of entries) {
    if (header === null || header.tenant !== entry.tenant_id) {
      header = { kind: "tenant", tenant: entry.tenant_id, namespaces: 0, spans: 0, lastWrite: null };
      rows.push(header);
    }
    header.namespaces += 1;
    header.spans = header.spans === null || typeof entry.span_count !== "number" ? null : header.spans + entry.span_count;
    if (entry.last_write_time && (header.lastWrite === null || Date.parse(entry.last_write_time) > Date.parse(header.lastWrite))) header.lastWrite = entry.last_write_time;
    rows.push({ kind: "namespace", entry });
  }
  return rows;
}

/** Tenants and their namespaces, each with its span count and last write time. */
export function Sidebar() {
  const { data, error, isPending, isFetching, refetch } = useQuery(namespacesQuery());
  const params = useParams({ strict: false });
  const now = useNow(RELATIVE_TIME_REFRESH_MS);
  const rows = useMemo(() => toRows(data?.namespaces ?? []), [data]);
  const scroller = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => scroller.current,
    estimateSize: (index) => (rows[index]?.kind === "tenant" ? TENANT_ROW_PX : NAMESPACE_ROW_PX),
    overscan: 10,
  });

  // Opened from a link or reloaded: bring the namespace being shown into view, once the list is there.
  const activeIndex = rows.findIndex((row) => row.kind === "namespace" && row.entry.tenant_id === params.tenant && row.entry.namespace === params.namespace);
  const activeKey = activeIndex >= 0 ? `${params.tenant}/${params.namespace}` : "";
  useEffect(() => {
    // Depends on which namespace is shown, not on its position: the list is not moved under the reader at every refresh.
    if (activeKey !== "") virtualizer.scrollToIndex(activeIndex, { align: "auto" });
  }, [activeKey]);

  return (
    <nav className="sidebar" aria-label="Tenants and namespaces" data-testid="sidebar">
      <div className="sidebar-title">
        <span>Namespaces</span>
        <button type="button" className="icon-button" onClick={() => void refetch()} title="Refresh the list" aria-label="Refresh the list">
          <RefreshCw size={13} className={isFetching ? "spin" : undefined} />
        </button>
      </div>
      {error && data ? (
        <div className="sidebar-stale" role="status" data-testid="sidebar-stale">
          Not updating: the last refresh failed.{" "}
          <button type="button" className="link-button" onClick={() => void refetch()}>
            Retry
          </button>
        </div>
      ) : null}
      {isPending ? (
        <div className="sidebar-note" data-testid="sidebar-loading">
          Loading namespaces…
        </div>
      ) : error && !data ? (
        <ErrorPanel compact error={error} what="the list of namespaces" onRetry={() => void refetch()} retrying={isFetching} />
      ) : rows.length === 0 ? (
        <div className="sidebar-note" data-testid="sidebar-empty">
          No namespaces yet. They appear here once spans are posted to <code>/v1/spans</code>.
        </div>
      ) : (
        <div className="sidebar-scroll" ref={scroller}>
          <div style={{ height: virtualizer.getTotalSize(), position: "relative" }}>
            {virtualizer.getVirtualItems().map((item) => {
              const row = rows[item.index];
              if (!row) return null;
              const style = { position: "absolute" as const, top: 0, left: 0, right: 0, height: item.size, transform: `translateY(${item.start}px)` };
              if (row.kind === "tenant") {
                return (
                  <div key={`t:${row.tenant}`} className="tenant-row" style={style} data-testid="tenant-row" title={`Tenant ${row.tenant}`}>
                    <Building2 size={13} />
                    <span className="tenant-name">{row.tenant}</span>
                    <span className="tenant-meta">
                      <span data-testid="tenant-spans" title={row.spans === null ? `${row.namespaces} namespaces` : `${spans(row.spans, exactCount)} in ${row.namespaces} ${row.namespaces === 1 ? "namespace" : "namespaces"}`}>
                        {row.spans === null ? `${row.namespaces} ns` : spans(row.spans, compactCount)}
                      </span>
                      {row.lastWrite ? (
                        <>
                          <span aria-hidden="true"> · </span>
                          <span data-testid="tenant-last-write" title={`Last write ${timestamp(row.lastWrite)}`}>
                            {relativeTime(row.lastWrite, now)}
                          </span>
                        </>
                      ) : null}
                    </span>
                  </div>
                );
              }
              const { entry } = row;
              const active = params.tenant === entry.tenant_id && params.namespace === entry.namespace;
              return (
                <Link
                  key={`n:${entry.tenant_id}/${entry.namespace}`}
                  to="/t/$tenant/$namespace"
                  params={{ tenant: entry.tenant_id, namespace: entry.namespace }}
                  search={{}}
                  className={active ? "namespace-row active" : "namespace-row"}
                  style={style}
                  data-testid="namespace-row"
                  data-tenant={entry.tenant_id}
                  data-namespace={entry.namespace}
                >
                  <Database size={13} />
                  <span className="namespace-name">{entry.namespace}</span>
                  <span className="namespace-meta">
                    <span data-testid="namespace-spans" title={typeof entry.span_count === "number" ? spans(entry.span_count, exactCount) : "Span count not reported by this server"}>
                      {typeof entry.span_count === "number" ? spans(entry.span_count, compactCount) : "– spans"}
                    </span>
                    <span aria-hidden="true"> · </span>
                    <span data-testid="namespace-last-write" title={entry.last_write_time ? `Last write ${timestamp(entry.last_write_time)}` : "Last write time unknown"}>
                      {entry.last_write_time ? relativeTime(entry.last_write_time, now) : "no write time"}
                    </span>
                  </span>
                </Link>
              );
            })}
          </div>
        </div>
      )}
    </nav>
  );
}
