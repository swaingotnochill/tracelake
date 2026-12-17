import { Search } from "lucide-react";
import { useMemo } from "react";
import { filterAttributes, flattenAttributes } from "../lib/attributes";
import { exactCount } from "../lib/format";
import { useDebouncedText } from "../lib/hooks";

const TYPING_PAUSE_MS = 150;
/** More rows than anyone reads; the filter box finds the rest. */
const MAX_ROWS = 500;
const MAX_FILTER_CHARS = 200;

interface Props {
  attributes: unknown;
  /** The filter text, from the URL. */
  filter: string;
  onFilter: (text: string | undefined) => void;
}

/** A span's attributes, one row per leaf value: path, value, type. The box narrows the rows by path or value. */
export function AttributeTable({ attributes, filter, onFilter }: Props) {
  const rows = useMemo(() => flattenAttributes(attributes), [attributes]);
  const matching = useMemo(() => filterAttributes(rows, filter), [rows, filter]);
  const [draft, setDraft] = useDebouncedText(filter, (value) => onFilter(value || undefined), TYPING_PAUSE_MS);
  if (rows.length === 0) {
    return (
      <p className="muted" data-testid="attributes-empty">
        This span has no attributes.
      </p>
    );
  }
  const shown = matching.slice(0, MAX_ROWS);
  return (
    <div className="attributes" data-testid="attributes">
      <div className="attributes-bar">
        <label className="text-box attributes-filter">
          <Search size={13} />
          <input type="search" value={draft} maxLength={MAX_FILTER_CHARS} onChange={(event) => setDraft(event.target.value)}
            onKeyDown={(event) => {
              // Escape leaves the box and keeps the text, as in "find in trace": the page's keys work again.
              if (event.key === "Escape") {
                event.preventDefault();
                event.currentTarget.blur();
              }
            }}
            placeholder="Filter by path or value" aria-label="Filter attributes by path or value" data-testid="attributes-filter" />
        </label>
        <span className="muted" data-testid="attributes-count">
          {filter ? `${exactCount(matching.length)} of ${exactCount(rows.length)}` : exactCount(rows.length)} {rows.length === 1 ? "attribute" : "attributes"}
        </span>
      </div>
      {matching.length === 0 ? (
        <p className="muted" data-testid="attributes-no-match">
          No attribute path or value contains “{filter}”.
        </p>
      ) : (
        <table className="attributes-table" data-testid="attributes-table">
          <thead>
            <tr>
              <th>Path</th>
              <th>Value</th>
              <th>Type</th>
            </tr>
          </thead>
          <tbody>
            {shown.map((row) => (
              <tr key={row.path} data-testid="attribute-row" data-path={row.path}>
                <td className="mono attribute-path">{row.path}</td>
                <td className={`mono attribute-value json-${row.type === "null" ? "null" : row.type}`}>{row.value}</td>
                <td className="muted attribute-type">{row.type}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {matching.length > shown.length ? (
        <p className="muted" data-testid="attributes-more">
          The first {exactCount(shown.length)} of {exactCount(matching.length)} rows are shown; type in the box to find the others.
        </p>
      ) : null}
    </div>
  );
}
