import { useVirtualizer } from "@tanstack/react-virtual";
import { Flag, Unlink } from "lucide-react";
import { type KeyboardEvent, memo, useLayoutEffect, useMemo, useRef, useState } from "react";
import { type Comparison, type PairRow, offsets, rowId } from "../lib/compare";
import { cost, duration, exactCount } from "../lib/format";
import { useScrollPosition } from "../lib/hooks";
import type { SpanNode, TraceTree } from "../lib/tree";
import { SpanTypeIcon, StatusIcon } from "./icons";

export const COMPARE_ROW_PX = 30;
const INDENT_PX = 12;
/** Deeper rows are not indented further; a small number shows their depth instead (as on the trace page). */
const MAX_INDENT_LEVELS = 8;
/** Rows left above the row the list opens at, so it is seen in its surroundings. */
const ROWS_ABOVE = 4;
/** In the list of what to draw: the heading above the spans whose parent was not received. */
const HEADING = -1;

interface Props {
  comparison: Comparison;
  /** Indexes into comparison.rows of the rows to show, top to bottom. */
  shown: number[];
  /** Index into comparison.rows of the selected row, or -1. */
  selected: number;
  onSelect: (row: PairRow) => void;
  /** Index of the first line shown, from the URL; undefined: open at the selected row, else at the first difference. */
  scroll: number | undefined;
  onScroll: (index: number) => void;
  /** Changes when the list should bring a row into view again (the "First difference" button). */
  reveal: { row: number; count: number };
}

/** A signed difference: "+518 ms", "−3", or "=" when there is none. */
export function signed(value: number | null, format: (magnitude: number) => string): string {
  if (value === null || !Number.isFinite(value)) return "–";
  // Sums of costs differ by rounding alone: less than a millionth of a millionth is no difference.
  if (Math.abs(value) < 1e-12) return "=";
  return `${value > 0 ? "+" : "−"}${format(Math.abs(value))}`;
}

const runTime = (node: SpanNode | null) => (node === null || node.endMs === null ? null : node.endMs - node.startMs);
const minus = (b: number | null | undefined, a: number | null | undefined) => (typeof a === "number" && typeof b === "number" ? b - a : null);

/**
 * Both traces as one list: a pair of spans per row, or a span that only one
 * trace has with a gap on the other side. Only the rows on screen are in the
 * page.
 */
export function CompareRows({ comparison, shown, selected, onSelect, scroll, onScroll, reveal }: Props) {
  const { rows, first } = comparison;
  const [scroller, setScroller] = useState<HTMLDivElement | null>(null);
  // What is drawn: the rows, with a heading before the spans whose parent was not received.
  const lines = useMemo(() => {
    const list: number[] = [];
    let headed = false;
    for (const index of shown) {
      if (!headed && rows[index]?.orphan) {
        list.push(HEADING);
        headed = true;
      }
      list.push(index);
    }
    return list;
  }, [shown, rows]);
  const virtualizer = useVirtualizer({ count: lines.length, getScrollElement: () => scroller, estimateSize: () => COMPARE_ROW_PX, overscan: 12 });
  const lineOf = (row: number) => (row < 0 ? -1 : lines.indexOf(row));
  const selectedLine = lineOf(selected);

  // Where the list opens when the address does not say: at the selected row, else at the first difference.
  const opening = useRef<number | null>(null);
  if (opening.current === null) {
    const line = lineOf(selected >= 0 ? selected : first);
    opening.current = Math.max(0, line - ROWS_ABOVE);
  }
  useScrollPosition(scroller, COMPARE_ROW_PX, scroll ?? opening.current, onScroll);

  // Bring the selection into view when it moves (not on first load: the position above wins), and
  // centre the row the "First difference" button asks for. One scroll per change, set directly on the
  // box from its visible height (clientHeight leaves out a horizontal scrollbar), before the browser
  // paints: no second scroll can pull the row away again.
  const mounted = useRef(false);
  const revealed = useRef(0);
  useLayoutEffect(() => {
    if (!scroller) return;
    const wasMounted = mounted.current;
    mounted.current = true;
    const asked = reveal.count !== revealed.current;
    revealed.current = reveal.count;
    const line = asked ? lineOf(reveal.row) : selectedLine;
    if (line < 0 || (!asked && !wasMounted)) return;
    const top = line * COMPARE_ROW_PX;
    const room = scroller.clientHeight;
    const maxTop = Math.max(0, scroller.scrollHeight - room);
    if (asked) scroller.scrollTop = Math.min(maxTop, Math.max(0, top - (room - COMPARE_ROW_PX) / 2));
    else if (top < scroller.scrollTop) scroller.scrollTop = top;
    else if (top + COMPARE_ROW_PX > scroller.scrollTop + room) scroller.scrollTop = top + COMPARE_ROW_PX - room;
  }, [selectedLine, reveal.count, scroller]);

  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    const step = event.key === "ArrowDown" ? 1 : -1;
    let line = selectedLine < 0 ? (step > 0 ? -1 : lines.length) : selectedLine;
    do line += step;
    while (lines[line] === HEADING);
    const row = rows[lines[line] ?? -1];
    if (row) onSelect(row);
    event.preventDefault();
  };

  return (
    <div className="compare-rows" data-testid="compare-rows">
      <div className="compare-head" aria-hidden="true">
        <span>Span</span>
        <span>Difference</span>
        <span className="side side-a">
          <span className="side-badge a">A</span>
          <span className="number">Time</span>
          <span className="number">Cost</span>
          <span className="number">Tokens</span>
        </span>
        <span className="side side-b">
          <span className="side-badge b">B</span>
          <span className="number">Time</span>
          <span className="number">Cost</span>
          <span className="number">Tokens</span>
        </span>
        <span className="side deltas" title="B minus A">
          <span className="number">Δ time</span>
          <span className="number">Δ cost</span>
          <span className="number">Δ tokens</span>
        </span>
      </div>
      <div className="compare-scroll" ref={setScroller} tabIndex={0} role="tree" aria-label="Spans of both traces" onKeyDown={onKeyDown} data-testid="compare-scroll">
        <div style={{ height: virtualizer.getTotalSize(), position: "relative" }}>
          {virtualizer.getVirtualItems().map((item) => {
            const index = lines[item.index];
            if (index === HEADING) {
              // The same line as on the trace page, counted the same way: the top spans of the group.
              const { a, b } = comparison;
              const loops = a.loops + b.loops;
              return (
                <div key="heading" className="orphan-heading" style={{ height: COMPARE_ROW_PX, transform: `translateY(${item.start}px)` }} role="group" aria-label="Parent not received" data-testid="compare-orphans-heading" data-a={a.orphans} data-b={b.orphans}>
                  <Unlink size={13} />
                  <strong>Parent not received</strong>
                  <span data-testid="orphan-count">
                    {exactCount(a.orphans)} {a.orphans === 1 ? "span" : "spans"} in A, {exactCount(b.orphans)} in B
                  </span>
                  <span className="orphan-note">
                    compared only with each other{loops > 0 ? `; ${exactCount(loops)} of them cut out of a loop of parent links` : ""}
                  </span>
                </div>
              );
            }
            const row = index === undefined ? undefined : rows[index];
            if (!row) return null;
            return <CompareRow key={rowId(row)} row={row} a={comparison.a} b={comparison.b} top={item.start} line={item.index} selected={index === selected} first={index === first} onSelect={onSelect} />;
          })}
        </div>
      </div>
    </div>
  );
}

/** What the last column says about a row. */
export function differenceText(row: PairRow): string {
  if (row.kind === "same") return "same";
  if (row.kind === "onlyA") return "only in A";
  if (row.kind === "onlyB") return "only in B";
  return `differs: ${row.fields.join(", ")}`;
}

interface RowProps {
  row: PairRow;
  a: TraceTree;
  b: TraceTree;
  top: number;
  line: number;
  selected: boolean;
  first: boolean;
  onSelect: (row: PairRow) => void;
}

/** One pair. Memoised: while the list scrolls, rows that stay on screen are not drawn again. */
const CompareRow = memo(function CompareRow({ row, a, b, top, line, selected, first, onSelect }: RowProps) {
  const node = (row.a ?? row.b) as SpanNode;
  const { name } = row;
  const place = placeText(row);
  const classes = ["compare-row", `kind-${row.kind}`, row.decisive ? "decisive" : "", selected ? "selected" : "", first ? "first-difference" : ""].filter(Boolean).join(" ");
  const startA = row.a ? offsets(row.a, a).start : null;
  const startB = row.b ? offsets(row.b, b).start : null;
  return (
    <div
      className={classes}
      style={{ height: COMPARE_ROW_PX, transform: `translateY(${top}px)` }}
      role="treeitem"
      aria-selected={selected}
      aria-level={row.depth + 1}
      onClick={() => onSelect(row)}
      data-testid="compare-row"
      data-row={rowId(row)}
      data-kind={row.kind}
      data-a={row.a?.span.span_id}
      data-b={row.b?.span.span_id}
      data-first={first ? "true" : undefined}
      data-line={line}
      data-depth={row.depth}
    >
      <span className="span-name" style={{ paddingLeft: Math.min(row.depth, MAX_INDENT_LEVELS) * INDENT_PX }}>
        {row.depth > MAX_INDENT_LEVELS ? (
          <span className="depth-mark" title={`${row.depth} levels below the top; the indentation stops at ${MAX_INDENT_LEVELS}`}>
            {row.depth}
          </span>
        ) : null}
        <SpanTypeIcon type={node.span.span_type} />
        <span className={name === "" ? "name-text muted" : "name-text"} title={name || "This span has no name"}>
          {name || "(no name)"}
        </span>
        {place ? (
          <span className="muted step-index" title={placeTitle(row)} data-testid="place">
            {place}
          </span>
        ) : null}
      </span>
      <span className="difference" title={differenceText(row)} data-testid="difference">
        {first ? (
          <span className="first-mark" data-testid="first-mark" title="The earliest difference between the two traces, by time">
            <Flag size={11} /> first difference
          </span>
        ) : null}
        {first && row.kind === "different" ? null : <span className="kind-mark">{row.kind === "different" ? "differs" : differenceText(row)}</span>}
        {row.kind === "different" ? <span className="difference-fields">{row.fields.join(", ")}</span> : null}
      </span>
      <Side node={row.a} side="a" start={startA} />
      <Side node={row.b} side="b" start={startB} />
      <span className="side deltas">
        <Delta value={minus(runTime(row.b), runTime(row.a))} format={duration} testId="delta-time" />
        <Delta value={minus(row.b?.span.cost_usd, row.a?.span.cost_usd)} format={cost} testId="delta-cost" />
        <Delta value={minus(row.b?.span.tokens?.total, row.a?.span.tokens?.total)} format={exactCount} testId="delta-tokens" />
      </span>
    </div>
  );
});

/**
 * A span's place among its siblings of the same name, when it is not the
 * first: "#2". When the two traces have it at different places (one of them
 * has an extra span of that name before it): "#1 in A, #2 in B".
 */
export function placeText(row: PairRow): string {
  const { indexA, indexB } = row;
  if (indexA !== null && indexB !== null && indexA !== indexB) return `#${indexA + 1} in A, #${indexB + 1} in B`;
  const index = indexA ?? indexB ?? 0;
  return index > 0 ? `#${index + 1}` : "";
}

const PAIRING = "Spans of one name under the same parent are paired by their place among them. When one trace has more of them, those that did the same in both traces (status, error, model, input, output) are lined up first, and the extra ones have no partner.";

function placeTitle(row: PairRow): string {
  const name = row.name || "(no name)";
  const { indexA, indexB } = row;
  if (indexA !== null && indexB !== null && indexA !== indexB) return `The ${ordinal(indexA + 1)} span called "${name}" under this parent in A, the ${ordinal(indexB + 1)} in B. ${PAIRING}`;
  return `The ${ordinal((indexA ?? indexB ?? 0) + 1)} span called "${name}" under this parent. ${PAIRING}`;
}

function ordinal(value: number): string {
  const tail = value % 100;
  const suffix = tail >= 11 && tail <= 13 ? "th" : value % 10 === 1 ? "st" : value % 10 === 2 ? "nd" : value % 10 === 3 ? "rd" : "th";
  return `${value}${suffix}`;
}

function Side({ node, side, start }: { node: SpanNode | null; side: "a" | "b"; start: number | null }) {
  if (node === null) {
    return (
      <span className={`side side-${side} missing`} data-testid={`side-${side}`} data-missing="true">
        not in {side.toUpperCase()}
      </span>
    );
  }
  const { span } = node;
  return (
    <span className={`side side-${side}`} data-testid={`side-${side}`} data-status={span.status} title={`${span.span_id} · starts ${duration(start)} into trace ${side.toUpperCase()}${span.error ? ` · ${span.error.slice(0, 300)}` : ""}`}>
      <span className="status-mark">
        <StatusIcon status={span.status} />
      </span>
      <span className={node.endMs === null ? "number unfinished" : "number mono"} data-testid="cell-time">
        {node.endMs === null ? "not finished" : duration(node.endMs - node.startMs)}
      </span>
      <span className="number mono" data-testid="cell-cost">
        {typeof span.cost_usd === "number" ? cost(span.cost_usd) : ""}
      </span>
      <span className="number mono" data-testid="cell-tokens">
        {span.tokens ? exactCount(span.tokens.total) : ""}
      </span>
    </span>
  );
}

function Delta({ value, format, testId }: { value: number | null; format: (magnitude: number) => string; testId: string }) {
  const text = signed(value, format);
  return (
    <span className={value === null || value === 0 ? "number mono muted" : "number mono"} data-testid={testId} data-value={value ?? ""}>
      {text === "–" ? "" : text}
    </span>
  );
}
