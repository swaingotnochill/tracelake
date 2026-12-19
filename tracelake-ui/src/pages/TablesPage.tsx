import { type UseQueryResult, useQuery } from "@tanstack/react-query";
import { Link, getRouteApi } from "@tanstack/react-router";
import { Fragment, useEffect, useMemo, useState } from "react";
import { Loader, MousePointerClick, RefreshCw, Table2, X } from "lucide-react";
import { tableRecordQuery, tableRecordsQuery, tableSchemaQuery, tablesQuery } from "../api/queries";
import type { RecordList, TableField, TableRecord, TableSchema } from "../api/types";
import { ErrorPanel } from "../components/ErrorPanel";
import { JsonView } from "../components/JsonView";
import { NamespaceTabs } from "../components/NamespaceTabs";
import { exactCount, timestamp } from "../lib/format";
import { useTitle } from "../lib/hooks";

const route = getRouteApi("/t/$tenant/$namespace/tables");
const ROW_LIMIT = 500;

function recordIdOf(record: TableRecord, schema: TableSchema): string | null {
  const value = record[schema.primary_key];
  return typeof value === "string" ? value : null;
}

function formatNumber(value: number): string {
  return value.toLocaleString("en-US", { maximumFractionDigits: 4 });
}

function cellText(field: TableField, value: unknown): string {
  if (value === null || value === undefined) return "–";
  if (field.field_type === "timestamp" && typeof value === "number" && Number.isFinite(value)) {
    const date = new Date(value / 1_000_000);
    return Number.isNaN(date.getTime()) ? String(value) : timestamp(date.toISOString());
  }
  if (field.field_type === "f64" && typeof value === "number") return formatNumber(value);
  if (field.field_type === "i64" && typeof value === "number") return exactCount(value);
  if (field.field_type === "bool") return value ? "true" : "false";
  if (typeof value === "string") return value;
  return JSON.stringify(value) ?? String(value);
}

function statusClass(value: unknown): string | undefined {
  if (value === "success" || value === "ok") return "status-ok";
  if (value === "error") return "status-error";
  if (value === "timeout") return "status-timeout";
  return undefined;
}

/** One namespace's typed tables, starting with inspect_ai_samples when present. */
export function TablesPage() {
  const { tenant, namespace } = route.useParams();
  const search = route.useSearch();
  const navigate = route.useNavigate();
  const tables = useQuery(tablesQuery(tenant, namespace));
  const tableNames = tables.data?.tables ?? [];
  const requested = search.table;
  const selected = requested && tableNames.includes(requested) ? requested : tableNames[0];
  const schema = useQuery({ ...tableSchemaQuery(tenant, namespace, selected ?? ""), enabled: selected !== undefined });
  const columns = useMemo(() => (schema.data ? schema.data.fields.filter((field) => field.field_type !== "json") : []), [schema.data]);
  const projection = useMemo(() => columns.map((field) => field.name), [columns]);
  const records = useQuery({
    ...tableRecordsQuery(tenant, namespace, selected ?? "", projection, ROW_LIMIT),
    enabled: selected !== undefined && schema.data !== undefined,
  });
  const [selectedId, setSelectedId] = useState<string | null>(null);
  useEffect(() => {
    setSelectedId(null);
  }, [tenant, namespace, selected]);
  useTitle(selected ? `${selected} · ${tenant}/${namespace}` : `${tenant}/${namespace}`);

  const refresh = () => {
    void tables.refetch();
    void schema.refetch();
    void records.refetch();
  };
  const chooseTable = (name: string) => {
    setSelectedId(null);
    void navigate({ search: { table: name } });
  };

  return (
    <div className="page" data-testid="tables-page">
      <div className="page-header">
        <h1>
          <span className="crumb">{tenant}</span>
          <span className="crumb-separator">/</span>
          <span className="crumb">{namespace}</span>
          <span className="crumb-separator">/</span>
          <span>Tables</span>
        </h1>
        <span className="spacer" />
        <NamespaceTabs tenant={tenant} namespace={namespace} active="tables" />
      </div>
      {tables.error && !tables.isFetching ? (
        <ErrorPanel error={tables.error} what={`the tables of ${tenant}/${namespace}`} onRetry={() => void tables.refetch()} />
      ) : tables.isPending ? (
        <div className="loading" data-testid="tables-loading">
          <Loader size={18} className="spin" /> Loading tables…
        </div>
      ) : tableNames.length === 0 ? (
        <div className="empty-state small" data-testid="tables-empty">
          <Table2 size={26} />
          <h2>No tables in this namespace</h2>
          <p>Register a table schema with PUT /v1/tables/{tenant}/{namespace}/&lt;table&gt;/schema, or post inspect-ai eval logs to /v1/evals.</p>
        </div>
      ) : (
        <>
          {tableNames.length > 1 ? (
            <div className="segmented" role="group" aria-label="Tables" data-testid="table-picker">
              {tableNames.map((name) => (
                <button
                  key={name}
                  type="button"
                  className={name === selected ? "active" : ""}
                  aria-pressed={name === selected}
                  onClick={() => chooseTable(name)}
                  data-testid="table-option"
                  data-table={name}
                >
                  <Table2 size={13} /> {name}
                </button>
              ))}
            </div>
          ) : null}
          {schema.error && !schema.isFetching ? (
            <ErrorPanel error={schema.error} what={`the schema of ${selected}`} onRetry={() => void schema.refetch()} />
          ) : !schema.data || !selected ? (
            <div className="loading" data-testid="table-schema-loading">
              <Loader size={18} className="spin" /> Loading the table schema…
            </div>
          ) : (
            <TableBody
              tenant={tenant}
              namespace={namespace}
              schema={schema.data}
              columns={columns}
              records={records}
              selectedId={selectedId}
              onSelect={setSelectedId}
              onRefresh={refresh}
            />
          )}
        </>
      )}
    </div>
  );
}

interface TableBodyProps {
  tenant: string;
  namespace: string;
  schema: TableSchema;
  columns: TableField[];
  records: UseQueryResult<RecordList>;
  selectedId: string | null;
  onSelect: (id: string | null) => void;
  onRefresh: () => void;
}

function TableBody(props: TableBodyProps) {
  const { tenant, namespace, schema, columns, records, selectedId, onSelect, onRefresh } = props;
  const rows = records.data?.records ?? [];
  const loaded = records.data !== undefined;
  const refreshing = records.isFetching && loaded;
  return (
    <div className="data-split" data-testid="table-view">
      <div className="data-panel">
        <div className="data-summary" data-testid="table-summary">
          <strong data-testid="table-name">{schema.table}</strong>
          <span className="muted">
            schema v{schema.version} · {schema.fields.length} {schema.fields.length === 1 ? "field" : "fields"} · primary key <span className="mono">{schema.primary_key}</span>
          </span>
          <span className="muted" data-testid="table-row-count">
            {loaded ? `${exactCount(rows.length)}${rows.length >= ROW_LIMIT ? "+" : ""} ${rows.length === 1 ? "row" : "rows"}` : "loading rows"}
          </span>
          {selectedId === null && rows.length > 0 ? <span className="muted">Click a row for every field and JSON column.</span> : null}
          <span className="spacer" />
          <button type="button" className="button small" onClick={onRefresh} disabled={records.isFetching} data-testid="table-refresh" title="Reload the table's rows">
            <RefreshCw size={13} className={records.isFetching ? "spin" : undefined} /> Refresh
          </button>
        </div>
        {records.error && !records.isFetching ? (
          <ErrorPanel error={records.error} what={`rows of ${schema.table}`} onRetry={() => void records.refetch()} />
        ) : records.isPending ? (
          <div className="loading" data-testid="records-loading">
            <Loader size={18} className="spin" /> Loading rows…
          </div>
        ) : rows.length === 0 ? (
          <div className="empty-state small" data-testid="records-empty">
            <h2>This table has no rows yet</h2>
          </div>
        ) : (
          <div className={refreshing ? "data-scroll stale" : "data-scroll"} data-testid="record-scroll">
            <table className="data-table" data-testid="record-table">
              <thead>
                <tr>
                  {columns.map((field) => (
                    <th key={field.name} data-field={field.name}>{field.name}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rows.map((record, index) => {
                  const id = recordIdOf(record, schema);
                  const isSelected = id !== null && id === selectedId;
                  const select = () => {
                    if (id !== null) onSelect(isSelected ? null : id);
                  };
                  return (
                    <tr
                      key={id ?? String(index)}
                      className={isSelected ? "selected" : undefined}
                      data-testid="record-row"
                      data-record-id={id ?? ""}
                      tabIndex={0}
                      onClick={select}
                      onKeyDown={(event) => {
                        if (event.key === "Enter" || event.key === " ") {
                          event.preventDefault();
                          select();
                        }
                      }}
                    >
                      {columns.map((field) => {
                        const value = record[field.name];
                        const text = cellText(field, value);
                        return (
                          <td key={field.name} title={text} className={field.field_type === "string" ? undefined : "mono"}>
                            {field.name === "trace_id" && typeof value === "string" && value ? (
                              <Link
                                to="/t/$tenant/$namespace/trace/$traceId"
                                params={{ tenant, namespace, traceId: value }}
                                search={{}}
                                className="record-link"
                                data-testid="record-trace-link"
                                onClick={(event) => event.stopPropagation()}
                              >
                                {value}
                              </Link>
                            ) : field.name === "status" ? (
                              <span className={statusClass(value)}>{text}</span>
                            ) : (
                              text
                            )}
                          </td>
                        );
                      })}
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>
      {selectedId !== null ? (
        <RecordDetail tenant={tenant} namespace={namespace} schema={schema} recordId={selectedId} onClose={() => onSelect(null)} />
      ) : null}
    </div>
  );
}

interface RecordDetailProps {
  tenant: string;
  namespace: string;
  schema: TableSchema;
  recordId: string | null;
  onClose: () => void;
}

function RecordDetail({ tenant, namespace, schema, recordId, onClose }: RecordDetailProps) {
  const query = useQuery({
    ...tableRecordQuery(tenant, namespace, schema.table, recordId ?? ""),
    enabled: recordId !== null,
  });
  const [showAll, setShowAll] = useState(false);
  const [toggled, setToggled] = useState<ReadonlySet<string>>(new Set());
  useEffect(() => {
    setShowAll(false);
    setToggled(new Set());
  }, [schema.table, recordId]);

  if (recordId === null) {
    return (
      <aside className="detail placeholder record-detail" data-testid="record-detail">
        <MousePointerClick size={22} />
        <p>Select a row to see every field, including JSON columns such as input, output, and scores.</p>
      </aside>
    );
  }
  const record = query.data;
  const scalarFields = schema.fields.filter((field) => field.field_type !== "json");
  const jsonFields = schema.fields.filter((field) => field.field_type === "json");
  const traceId = record && typeof record.trace_id === "string" ? record.trace_id : null;
  const onToggle = (key: string) =>
    setToggled((previous) => {
      const next = new Set(previous);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  return (
    <aside className="detail record-detail" data-testid="record-detail" aria-label="Record details">
      <div className="detail-header">
        <h2 title={recordId}>{recordId}</h2>
        {traceId ? (
          <Link
            to="/t/$tenant/$namespace/trace/$traceId"
            params={{ tenant, namespace, traceId }}
            search={{}}
            className="button small"
            data-testid="record-open-trace"
          >
            Open trace
          </Link>
        ) : null}
        <button type="button" className="icon-button" onClick={onClose} aria-label="Close record details" data-testid="record-close">
          <X size={14} />
        </button>
      </div>
      <div className="detail-body">
        {query.error && !query.isFetching ? (
          <ErrorPanel compact error={query.error} what={`record ${recordId}`} onRetry={() => void query.refetch()} />
        ) : query.isPending ? (
          <div className="loading" data-testid="record-loading">
            <Loader size={18} className="spin" /> Loading record…
          </div>
        ) : !record ? (
          <p className="muted">This record has no fields.</p>
        ) : (
          <>
            <h3>Fields</h3>
            <dl className="facts">
              {scalarFields.map((field) => (
                <Fragment key={field.name}>
                  <dt>{field.name}</dt>
                  <dd className={field.field_type === "string" ? undefined : "mono"}>{cellText(field, record[field.name])}</dd>
                </Fragment>
              ))}
            </dl>
            {jsonFields.map((field) => {
              const value = record[field.name];
              return (
                <Fragment key={field.name}>
                  <h3>{field.name}</h3>
                  {value === undefined || value === null ? (
                    <p className="muted">No {field.name}.</p>
                  ) : (
                    <JsonView
                      value={value}
                      label={field.name}
                      showAll={showAll}
                      onShowAll={() => setShowAll(true)}
                      toggled={toggled}
                      onToggle={onToggle}
                    />
                  )}
                </Fragment>
              );
            })}
          </>
        )}
      </div>
    </aside>
  );
}
