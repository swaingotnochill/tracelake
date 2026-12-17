import { X } from "lucide-react";
import { type ReactNode, useMemo } from "react";
import type { Span } from "../api/types";
import { byteLength, firstBytes } from "../lib/attributes";
import { type Comparison, type DiffLine, type Field, type PairRow, diffLines, fieldValue, offsets, payloadText, rowRouteText } from "../lib/compare";
import { bytes, cost, duration, exactCount } from "../lib/format";
import type { CompareTab } from "../lib/search";
import { type SpanNode, spanTypeName } from "../lib/tree";
import { differenceText, signed } from "./CompareRows";
import { StatusBadge } from "./icons";
import { HUGE_BYTES, HUGE_SHOWN_BYTES } from "./JsonView";

const TABS: { id: CompareTab; label: string; fields: Field[] }[] = [
  { id: "fields", label: "Fields", fields: ["status", "finished", "type", "model", "provider", "tokens", "cost", "tags", "scores"] },
  { id: "input", label: "Input", fields: ["input"] },
  { id: "output", label: "Output", fields: ["output"] },
  { id: "error", label: "Error", fields: ["error"] },
  { id: "attributes", label: "Attributes", fields: ["attributes"] },
];

/** Unchanged lines kept around each change; longer unchanged stretches are folded. */
const CONTEXT_LINES = 3;
/** More lines than this are not drawn; the note says how many were left out. */
const MAX_DRAWN_LINES = 3000;

interface Props {
  comparison: Comparison;
  /** Index into comparison.rows. */
  index: number;
  tab: CompareTab;
  onTab: (tab: CompareTab) => void;
  onClose: () => void;
  /** Text differences show every line. */
  allLines: boolean;
  onAllLines: (all: boolean) => void;
  /** A link that opens one side's span on its trace page. */
  openSpan: (side: "a" | "b", spanId: string) => ReactNode;
}

/** Everything about the selected row: both spans field by field, and their input, output, error and attributes as text differences. */
export function PairDetail({ comparison, index, tab, onTab, onClose, allLines, onAllLines, openSpan }: Props) {
  const row = comparison.rows[index] as PairRow;
  const route = useMemo(() => rowRouteText(comparison.rows, index), [comparison, index]);
  const first = comparison.first === index;
  return (
    <aside className="compare-detail" aria-label="Selected pair of spans" data-testid="pair-detail" data-kind={row.kind}>
      <div className="detail-header">
        <span className={`kind-chip kind-${row.kind}${row.decisive ? " decisive" : ""}`} data-testid="pair-kind">
          {differenceText(row)}
        </span>
        {first ? <span className="first-mark">first difference{row.time === null ? "" : `, ${duration(row.time)} into the trace`}</span> : null}
        <h2 title={`Route: ${route}`} data-testid="pair-route">
          {route}
        </h2>
        <button type="button" className="icon-button" onClick={onClose} aria-label="Close the details" title="Close" data-testid="pair-close">
          <X size={16} />
        </button>
      </div>
      <div className="tabs" role="tablist">
        {TABS.map(({ id, label, fields }) => {
          const differs = fields.some((field) => row.fields.includes(field));
          return (
            <button key={id} type="button" role="tab" aria-selected={tab === id} className={tab === id ? "tab active" : "tab"} onClick={() => onTab(id)} data-testid={`pair-tab-${id}`} data-differs={differs ? "true" : "false"}>
              {label}
              {differs ? <span className="tab-dot" title="Differs between A and B" /> : null}
            </button>
          );
        })}
      </div>
      <div className="detail-body" role="tabpanel" data-testid={`pair-panel-${tab}`}>
        {tab === "fields" ? <FieldTable comparison={comparison} row={row} onTab={onTab} openSpan={openSpan} /> : <TextDiff row={row} field={tab} allLines={allLines} onAllLines={onAllLines} />}
      </div>
    </aside>
  );
}

interface FieldRow {
  label: string;
  field?: Field;
  a: ReactNode;
  b: ReactNode;
  /** The difference B − A in words, when there is one to show. */
  delta?: string;
  /** Shown as differing even though it is not one of the compared fields (run time). */
  note?: boolean;
  tab?: CompareTab;
}

const DASH = <span className="muted">–</span>;

/** A payload's kind and size, as the trace page states it: a text's own bytes, JSON without indentation. */
function size(value: unknown): string {
  if (value === null || value === undefined) return "none";
  return typeof value === "string" ? `text, ${bytes(byteLength(value))}` : `JSON, ${bytes(byteLength(JSON.stringify(value) ?? ""))}`;
}

function tokensText(span: Span): ReactNode {
  if (!span.tokens) return DASH;
  return (
    <>
      {exactCount(span.tokens.total)} <span className="muted">({exactCount(span.tokens.prompt)} prompt + {exactCount(span.tokens.completion)} completion)</span>
    </>
  );
}

function chips(items: string[]): ReactNode {
  if (items.length === 0) return DASH;
  return (
    <span className="chips">
      {items.map((item) => (
        <span key={item} className="chip">
          {item}
        </span>
      ))}
    </span>
  );
}

function cells(comparison: Comparison, row: PairRow, openSpan: Props["openSpan"]): FieldRow[] {
  const each = (read: (span: Span, node: SpanNode, side: "a" | "b") => ReactNode) => ({
    a: row.a ? read(row.a.span, row.a, "a") : null,
    b: row.b ? read(row.b.span, row.b, "b") : null,
  });
  const elapsed = (node: SpanNode | null) => (node === null || node.endMs === null ? null : node.endMs - node.startMs);
  const both = row.a !== null && row.b !== null;
  const minus = (b: number | null | undefined, a: number | null | undefined) => (both && typeof a === "number" && typeof b === "number" ? b - a : null);
  const timeDelta = minus(elapsed(row.b), elapsed(row.a));
  const costDelta = minus(row.b?.span.cost_usd, row.a?.span.cost_usd);
  const tokenDelta = minus(row.b?.span.tokens?.total, row.a?.span.tokens?.total);
  const startDelta = both ? offsets(row.b as SpanNode, comparison.b).start - offsets(row.a as SpanNode, comparison.a).start : null;
  return [
    {
      label: "Span ID",
      ...each((span, _, side) => (
        <>
          <code>{span.span_id}</code> {openSpan(side, span.span_id)}
        </>
      )),
    },
    { label: "Status", field: "status", ...each((span) => <StatusBadge status={span.status} />) },
    { label: "Error", field: "error", tab: "error", ...each((span) => (span.error ? <span className="status-error">{span.error.length > 160 ? `${span.error.slice(0, 160)}…` : span.error}</span> : DASH)) },
    { label: "Type", field: "type", ...each((span) => (typeof span.span_type === "string" ? span.span_type : `custom: ${spanTypeName(span.span_type)}`)) },
    { label: "Model", field: "model", ...each((span) => span.model ?? DASH) },
    { label: "Provider", field: "provider", ...each((span) => span.provider ?? DASH) },
    { label: "Starts", ...each((_, node, side) => `${duration(offsets(node, comparison[side]).start)} into the trace`), delta: startDelta ? signed(startDelta, duration) : undefined },
    // "finished" is the compared field here: one run's span ended and the other's did not.
    { label: "Run time", field: "finished", ...each((_, node) => (node.endMs === null ? "not finished" : duration(node.endMs - node.startMs))), delta: timeDelta ? signed(timeDelta, duration) : undefined, note: timeDelta !== null && timeDelta !== 0 },
    { label: "Tokens", field: "tokens", ...each(tokensText), delta: tokenDelta ? signed(tokenDelta, exactCount) : undefined },
    { label: "Cost", field: "cost", ...each((span) => (typeof span.cost_usd === "number" ? cost(span.cost_usd) : DASH)), delta: costDelta ? signed(costDelta, cost) : undefined },
    { label: "Input", field: "input", tab: "input", ...each((span) => size(span.input)) },
    { label: "Output", field: "output", tab: "output", ...each((span) => size(span.output)) },
    { label: "Tags", field: "tags", ...each((span) => chips(span.tags ?? [])) },
    { label: "Scores", field: "scores", ...each((span) => chips((span.scores ?? []).map((score) => `${score.name}: ${score.value}`))) },
    { label: "Attributes", field: "attributes", tab: "attributes", ...each((span) => size(span.attributes ?? null)) },
  ];
}

/** Both spans field by field; the rows that differ are marked. */
function FieldTable({ comparison, row, onTab, openSpan }: { comparison: Comparison; row: PairRow; onTab: (tab: CompareTab) => void; openSpan: Props["openSpan"] }) {
  const list = cells(comparison, row, openSpan);
  return (
    <table className="field-table" data-testid="field-table">
      <thead>
        <tr>
          <th>Field</th>
          <th>
            <span className="side-badge a">A</span>
          </th>
          <th>
            <span className="side-badge b">B</span>
          </th>
          <th>B compared with A</th>
        </tr>
      </thead>
      <tbody>
        {list.map(({ label, field, a, b, delta, note, tab }) => {
          const differs = field !== undefined && row.fields.includes(field);
          const compared = row.a !== null && row.b !== null;
          // A difference in numbers when there is one (+518 ms), else "differs" or "same" for the compared fields.
          const text = !compared ? "" : (delta ?? (field === undefined ? "" : differs ? "differs" : "same"));
          return (
            <tr key={label} className={differs ? "differs" : note ? "noted" : undefined} data-testid={`field-${label.toLowerCase().replace(/ /g, "-")}`} data-differs={differs ? "true" : "false"}>
              <th scope="row">{label}</th>
              <td>{a ?? <span className="muted">not in A</span>}</td>
              <td>{b ?? <span className="muted">not in B</span>}</td>
              <td>
                <span className={differs ? "verdict differs" : delta ? "verdict mono" : "verdict muted"} data-testid="verdict">
                  {text}
                </span>
                {tab !== undefined && (differs || !compared) ? (
                  <>
                    {" "}
                    <button type="button" className="link-button" onClick={() => onTab(tab)}>
                      show
                    </button>
                  </>
                ) : null}
              </td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

type TextField = Exclude<CompareTab, "fields">;

const WORDS: Record<TextField, string> = { input: "input", output: "output", error: "error text", attributes: "attributes" };

/**
 * One side's text of a field. A payload over 1 MB is cut to its first 64 KB,
 * by the trace page's own measure: the bytes of its JSON as it was sent
 * (without the indentation added for reading).
 */
function sideText(node: SpanNode | null, field: TextField) {
  if (node === null) return null;
  const value = fieldValue(node.span, field);
  const text = payloadText(value);
  const size = byteLength(JSON.stringify(value) ?? "");
  const cut = size > HUGE_BYTES;
  return { empty: value === null, text: cut ? firstBytes(text, HUGE_SHOWN_BYTES) : text, bytes: size, cut };
}

/** A line-by-line difference of one field of the two spans (or the one span's text when only one trace has it). */
function TextDiff({ row, field, allLines, onAllLines }: { row: PairRow; field: TextField; allLines: boolean; onAllLines: (all: boolean) => void }) {
  const a = useMemo(() => sideText(row.a, field), [row, field]);
  const b = useMemo(() => sideText(row.b, field), [row, field]);
  const lines = useMemo(() => diffLines(a?.text ?? "", b?.text ?? ""), [a, b]);
  const what = WORDS[field];
  const changed = lines.filter((line) => line.op !== "same").length;
  const removed = lines.filter((line) => line.op === "remove").length;
  const shown = useMemo(() => (allLines ? lines.map((line): Shown => ({ line })) : folded(lines)), [lines, allLines]);
  const hasFolds = !allLines && shown.some((item) => item.hidden !== undefined);
  const bothEmpty = (a === null || a.empty) && (b === null || b.empty);
  return (
    <div className="text-diff" data-testid="text-diff" data-field={field} data-changed={changed}>
      <div className="text-diff-summary" data-testid="text-diff-summary">
        {a === null || b === null ? (
          <span>
            Only trace {a === null ? "B" : "A"} has this span; its {what} {bothEmpty ? "is empty." : "is shown."}
          </span>
        ) : bothEmpty ? (
          <span>Neither span has {field === "attributes" ? "attributes" : `an ${what}`}.</span>
        ) : changed === 0 && row.fields.includes(field) ? (
          <span>The part of the {what} that is shown is the same in A and B; they differ further on.</span>
        ) : changed === 0 ? (
          <span>The {what} {field === "attributes" ? "are" : "is"} the same in A and B.</span>
        ) : (
          <span>
            {a.empty || b.empty ? `${a.empty ? "A" : "B"} has no ${what}. ` : null}
            <strong className="diff-count remove">−{exactCount(removed)}</strong> {removed === 1 ? "line" : "lines"} only in A, <strong className="diff-count add">+{exactCount(changed - removed)}</strong> only in B
          </span>
        )}
        {[
          ["A", a],
          ["B", b],
        ].map(([side, text]) =>
          text !== null && typeof text === "object" && text.cut ? (
            <span key={side as string} className="warning-text" data-testid="text-diff-cut">
              {side as string}'s {what} is {exactCount(text.bytes)} bytes of JSON ({bytes(text.bytes)}), more than 1 MB: only its first {bytes(HUGE_SHOWN_BYTES)} are shown and compared.
            </span>
          ) : null,
        )}
        {hasFolds || allLines ? (
          <button type="button" className="button small push-right" onClick={() => onAllLines(!allLines)} data-testid="text-diff-all">
            {allLines ? "Fold unchanged lines" : "Show every line"}
          </button>
        ) : null}
      </div>
      {bothEmpty ? null : (
        <div className="diff-lines mono" role="table" aria-label={`${what} of A and B, line by line`} data-testid="diff-lines">
          {shown.slice(0, MAX_DRAWN_LINES).map((item, index) =>
            item.hidden !== undefined ? (
              <button key={index} type="button" className="diff-fold" onClick={() => onAllLines(true)} data-testid="diff-fold">
                ⋯ {exactCount(item.hidden)} unchanged {item.hidden === 1 ? "line" : "lines"}
              </button>
            ) : (
              <Line key={index} line={item.line as DiffLine} />
            ),
          )}
          {shown.length > MAX_DRAWN_LINES ? (
            <div className="diff-fold" data-testid="diff-more">
              {exactCount(shown.length - MAX_DRAWN_LINES)} more lines are not drawn; open the span in its trace to see all of it.
            </div>
          ) : null}
        </div>
      )}
    </div>
  );
}

interface Shown {
  line?: DiffLine;
  /** A fold: this many unchanged lines are not shown. */
  hidden?: number;
}

/** The changed lines with a few unchanged ones around each; longer unchanged stretches become one fold. */
function folded(lines: DiffLine[]): Shown[] {
  const keep = new Uint8Array(lines.length);
  lines.forEach((line, index) => {
    if (line.op === "same") return;
    for (let at = Math.max(0, index - CONTEXT_LINES); at <= Math.min(lines.length - 1, index + CONTEXT_LINES); at += 1) keep[at] = 1;
  });
  // Nothing changed: the text is shown whole (up to the drawing limit).
  if (!keep.includes(1)) return lines.map((line) => ({ line }));
  const shown: Shown[] = [];
  let hidden = 0;
  lines.forEach((line, index) => {
    if (keep[index]) {
      if (hidden > 0) shown.push({ hidden });
      hidden = 0;
      shown.push({ line });
    } else hidden += 1;
  });
  if (hidden > 0) shown.push({ hidden });
  return shown;
}

function Line({ line }: { line: DiffLine }) {
  return (
    <div className={`diff-line ${line.op}`} role="row" data-testid="diff-line" data-op={line.op}>
      <span className="line-number" aria-label={line.a === null ? undefined : `line ${line.a} of A`}>
        {line.a ?? ""}
      </span>
      <span className="line-number" aria-label={line.b === null ? undefined : `line ${line.b} of B`}>
        {line.b ?? ""}
      </span>
      <span className="diff-sign" aria-hidden="true">
        {line.op === "remove" ? "−" : line.op === "add" ? "+" : ""}
      </span>
      <span className="diff-text">{line.text}</span>
    </div>
  );
}
