import { useVirtualizer } from "@tanstack/react-virtual";
import { ChevronDown, ChevronRight, Unlink, ZoomOut } from "lucide-react";
import { type KeyboardEvent, type MouseEvent, type PointerEvent, memo, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { type CriticalPath, type Stretch, hidesPath, markedStretches } from "../lib/criticalPath";
import { cost, duration, exactCount } from "../lib/format";
import { useScrollPosition } from "../lib/hooks";
import type { TraceView } from "../lib/search";
import type { Row, TraceTree } from "../lib/tree";
import { MIN_ZOOM_MS, type Zoom, place, rangeLabels, tickLabels, zoomBetween } from "../lib/zoom";
import { SpanTypeIcon, StatusIcon } from "./icons";

const ROW_PX = 28;
const INDENT_PX = 12;
/** Deeper spans are not indented further, so their names keep some room; a small number shows their depth instead. */
const MAX_INDENT_LEVELS = 8;
/** Tick marks at thirds of the trace's duration; the last one is the end. */
const RULER_TICKS = [0, 1 / 3, 2 / 3, 1];
const MIN_BAR_PERCENT = 0.15;
const WIDE_BAR_PERCENT = 18;
const LABEL_FLIP_PERCENT = 85;
/** The rows' side padding (styles.css, .rows-head and .span-row). */
const ROW_PADDING_PX = 10;
/** How long the note that a zoom was refused stays. */
const REFUSED_NOTE_MS = 4000;
/** A press that moves less than this before it is let go is a click, not a drag. */
const DRAG_MIN_PX = 5;

interface Props {
  tree: TraceTree;
  rows: Row[];
  view: TraceView;
  selectedId: string | undefined;
  onSelect: (spanId: string) => void;
  onToggle: (spanId: string) => void;
  /** Index of the first row shown, from the URL. */
  scroll: number;
  onScroll: (index: number) => void;
  /** The critical path, when it is to be marked. */
  path?: CriticalPath | undefined;
  /** The waterfall's zoom, in ms after the trace's start; undefined for the whole trace. */
  zoom?: Zoom | undefined;
  /** A drag across the waterfall zooms in; a double-click zooms out (undefined). False when a zoom was refused (it would show the whole trace). */
  onZoom?: (zoom: Zoom | undefined) => boolean | void;
}

/** What a row shows of the critical path: whether it is on it, what of its bar to mark, and whether path spans are hidden inside it. */
interface PathMark {
  stretches: Stretch[];
  hides: boolean;
}

/**
 * The span tree, as a table (tree view) or against a time axis (waterfall).
 * Only the rows on screen are in the page, so traces of thousands of spans
 * scroll as smoothly as small ones.
 */
export function SpanRows({ tree, rows, view, selectedId, onSelect, onToggle, scroll, onScroll, path, zoom, onZoom }: Props) {
  const [scroller, setScroller] = useState<HTMLDivElement | null>(null);
  // The spans whose parent was not received come last among the top-level rows, under one heading.
  // The heading is a line of the list like any row, so every row after it sits one line lower.
  const headingAt = tree.orphans > 0 ? rows.findIndex((row) => row.node.orphan && row.node.depth === 0) : -1;
  const lineOf = (rowIndex: number) => (headingAt >= 0 && rowIndex >= headingAt ? rowIndex + 1 : rowIndex);
  const virtualizer = useVirtualizer({ count: rows.length + (headingAt >= 0 ? 1 : 0), getScrollElement: () => scroller, estimateSize: () => ROW_PX, overscan: 15 });
  const selectedIndex = selectedId === undefined ? -1 : rows.findIndex((row) => row.node.span.span_id === selectedId);

  // The list's position is in the URL, so a reload or a pasted link shows the same rows.
  const rowsReady = rows.length > 0 && scroller !== null;
  useScrollPosition(scroller, ROW_PX, scroll, onScroll);

  // Bring the selected span into view when the selection moves, and on first
  // load unless the link says where the list was scrolled to. The effect
  // deliberately depends on the selection only, not on everything it reads.
  const opening = useRef(true);
  useEffect(() => {
    if (!rowsReady) return;
    const keepLinkedPosition = opening.current && scroll > 0;
    opening.current = false;
    if (selectedIndex >= 0 && !keepLinkedPosition) virtualizer.scrollToIndex(lineOf(selectedIndex), { align: "auto" });
  }, [selectedIndex, rowsReady, view]);

  // After a zoom, when no row on screen reaches into the zoomed stretch, the list moves to the selected
  // row if it does, else to the first row that does. A link's own position or selection wins on opening.
  const zoomKey = zoom ? `${zoom.start}..${zoom.end}` : "";
  const zoomHandled = useRef<string | null>(null);
  useEffect(() => {
    if (!rowsReady || zoomKey === zoomHandled.current) return;
    const opening = zoomHandled.current === null;
    zoomHandled.current = zoomKey;
    if (!zoom || !scroller || (opening && (scroll > 0 || selectedIndex >= 0))) return;
    // A row shows something of the stretch when its span starts or ends inside it (a bar over all of it, like the root's, says little).
    const placed = (row: Row | undefined) => {
      if (!row) return undefined;
      const start = row.node.startMs - tree.startMs;
      return place(start, row.node.endMs === null ? total : Math.max(start, row.node.endMs - tree.startMs), zoom);
    };
    const shows = (row: Row | undefined) => {
      const at = placed(row);
      return at !== undefined && at.outside === null && !(at.cutStart && at.cutEnd);
    };
    const reaches = (row: Row | undefined) => placed(row)?.outside === null;
    const top = scroller.scrollTop;
    const bottom = top + scroller.clientHeight;
    const onScreen = virtualizer.getVirtualItems().filter((item) => item.end > top && item.start < bottom && item.index !== headingAt);
    if (onScreen.some((item) => shows(rows[headingAt >= 0 && item.index > headingAt ? item.index - 1 : item.index]))) return;
    // The selected span if it reaches into the stretch; else the first span that starts in it, else the first that ends in it.
    const starts = (row: Row | undefined) => {
      const at = placed(row);
      return at !== undefined && at.outside === null && !at.cutStart;
    };
    let target = reaches(rows[selectedIndex]) ? selectedIndex : rows.findIndex(starts);
    if (target < 0) target = rows.findIndex(shows);
    // Nothing starts or ends in the stretch: the innermost span that runs through it.
    if (target < 0) rows.forEach((row, index) => {
      if (reaches(row) && (target < 0 || row.node.depth > (rows[target]?.node.depth ?? 0))) target = index;
    });
    if (target >= 0) virtualizer.scrollToIndex(lineOf(target), { align: target === selectedIndex ? "center" : "start" });
  }, [zoomKey, rowsReady]);

  // A new "find" text starts a new list: show it from the top unless the selection is in it.
  const filtering = rows[0]?.canToggle === false;
  const rowCount = rows.length;
  const findChanged = useRef(false);
  useEffect(() => {
    // Not on first load: a link's own position wins.
    if (findChanged.current && filtering && selectedIndex < 0) scroller?.scrollTo({ top: 0 });
    findChanged.current = true;
  }, [filtering, rowCount]);

  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const row = rows[selectedIndex];
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      const next = rows[Math.min(rows.length - 1, Math.max(0, selectedIndex + (event.key === "ArrowDown" ? 1 : -1)))];
      if (next) onSelect(next.node.span.span_id);
      event.preventDefault();
    } else if (row && !row.canToggle) {
      // Nothing to fold while "find in trace" is filtering the rows.
    } else if (row && event.key === "ArrowLeft" && row.hasChildren && !row.collapsed) {
      onToggle(row.node.span.span_id);
      event.preventDefault();
    } else if (row && event.key === "ArrowRight" && row.collapsed) {
      onToggle(row.node.span.span_id);
      event.preventDefault();
    }
  };

  const total = Math.max(1, tree.endMs - tree.startMs);
  // The stretch of time the waterfall shows, in ms after the trace's start.
  const stretch = useMemo(() => zoom ?? { start: 0, end: total }, [zoom, total]);
  // Of each row on the critical path: what of its bar to mark. A span whose path children are not rows
  // (folded, or left out by "find") carries their time too.
  const marks = useMemo(() => {
    if (!path) return null;
    const shownNodes = new Set(rows.map((row) => row.node));
    const shown = (child: Row["node"]) => shownNodes.has(child);
    const byId = new Map<string, PathMark>();
    for (const row of rows) {
      if (path.byId.has(row.node.span.span_id)) byId.set(row.node.span.span_id, { stretches: markedStretches(path, row.node, shown), hides: hidesPath(path, row.node, shown) });
    }
    return byId;
  }, [path, rows]);
  // The head leaves room for the list's scroll bar, so the ruler lines up with the bars below it.
  const scrollBar = useScrollBarWidth(scroller);
  // A drag that would show the whole trace again zooms nothing; the head says why for a few seconds.
  const [refused, setRefused] = useState(false);
  useEffect(() => {
    if (!refused) return;
    const timer = window.setTimeout(() => setRefused(false), REFUSED_NOTE_MS);
    return () => window.clearTimeout(timer);
  }, [refused]);
  const tooShort = tree.endMs - tree.startMs <= MIN_ZOOM_MS;
  const zoomTo = (next: Zoom | undefined) => {
    const accepted = onZoom?.(next);
    if (next && accepted === false) setRefused(true);
  };
  const zoomDrag = useZoomDrag(view === "waterfall" && onZoom ? zoomTo : undefined, stretch, total);
  const rulerLabels = useMemo(() => tickLabels(stretch, RULER_TICKS), [stretch]);
  const zoomRange = zoom ? rangeLabels(zoom) : null;
  return (
    <div className={`span-rows view-${view}`} data-testid="span-rows" data-view={view} data-zoom={zoom ? `${zoom.start}..${zoom.end}` : undefined} ref={zoomDrag.box} onPointerDown={zoomDrag.onPointerDown} onClickCapture={zoomDrag.onClickCapture} onDoubleClick={zoom ? zoomDrag.onDoubleClick : undefined}>
      {view === "tree" ? (
        <div className="rows-head" aria-hidden="true" style={scrollBar > 0 ? { paddingRight: ROW_PADDING_PX + scrollBar } : undefined}>
          <span>Span</span>
          <span className="number">Duration</span>
          <span className="col-model">Model</span>
          <span className="number col-tokens">Tokens</span>
          <span className="number">Cost</span>
        </div>
      ) : (
        <div className="rows-head" style={scrollBar > 0 ? { paddingRight: ROW_PADDING_PX + scrollBar } : undefined} data-testid="waterfall-ruler">
          {zoom ? (
            <span className="zoom-state" data-testid="zoom-state">
              <button type="button" className="button small primary" onClick={() => onZoom?.(undefined)} title="Show the whole trace again (0, or double-click the waterfall)" data-testid="zoom-out">
                <ZoomOut size={13} /> Zoom out
              </button>
              <span className="mono zoom-range" title={`Zoomed into ${zoomRange?.[0]} to ${zoomRange?.[1]} of the trace's ${duration(tree.endMs - tree.startMs)}`} data-testid="zoom-range">
                {zoomRange?.[0]} to {zoomRange?.[1]}
              </span>
            </span>
          ) : (
            <span>
              Span{" "}
              {refused ? (
                <span className="drag-hint refused" role="status" data-testid="zoom-refused">
                  · {tooShort ? "nothing finer to zoom into: this trace's times are whole milliseconds" : "that is the whole trace already"}
                </span>
              ) : (
                <span className="drag-hint">· {tooShort ? "too short to zoom into" : "drag across the bars to zoom in"}</span>
              )}
            </span>
          )}
          <span className={zoom ? "ruler zoomed" : "ruler"} ref={zoomDrag.ruler} title={zoom ? "The zoomed stretch of the trace. Drag to zoom in further; double-click or 0 to see the whole trace." : "Drag across the bars or this ruler to zoom into that stretch of time"} data-testid="ruler">
            {RULER_TICKS.map((tick, index) => (
              <span key={tick} className="tick" style={{ left: `${tick * 100}%` }} data-testid="ruler-tick">
                {rulerLabels[index]}
              </span>
            ))}
          </span>
        </div>
      )}
      <div className="rows-scroll" ref={setScroller} tabIndex={0} role="tree" aria-label="Spans" onKeyDown={onKeyDown} data-testid="rows-scroll">
        <div style={{ height: virtualizer.getTotalSize(), position: "relative" }}>
          {virtualizer.getVirtualItems().map((item) => {
            if (item.index === headingAt) return <OrphanHeading key=" heading" count={tree.orphans} below={tree.orphanDescendants} loops={tree.loops} top={item.start} />;
            const rowIndex = headingAt >= 0 && item.index > headingAt ? item.index - 1 : item.index;
            const row = rows[rowIndex];
            if (!row) return null;
            return <SpanRow key={row.node.span.span_id} row={row} view={view} tree={tree} total={total} stretch={stretch} zoomed={zoom !== undefined} mark={marks?.get(row.node.span.span_id)} top={item.start} selected={rowIndex === selectedIndex} onSelect={onSelect} onToggle={onToggle} />;
          })}
        </div>
      </div>
      {view === "waterfall" ? (
        <div className="zoom-band" ref={zoomDrag.band} hidden data-testid="zoom-band">
          <span className="zoom-band-label" />
        </div>
      ) : null}
    </div>
  );
}

/** The line above the spans whose parent span is not in the trace. */
const OrphanHeading = memo(function OrphanHeading({ count, below, loops, top }: { count: number; below: number; loops: number; top: number }) {
  const missing = `the parent span ${count === 1 ? "it names" : "they name"} is not in this trace (not sent, lost, or still on its way)`;
  const looped = `no parent to sit under: ${count === 1 ? "its" : "their"} parent links lead back to the span itself`;
  const note = loops === 0 ? missing : loops === count ? looped : `${missing}, or leads back to the span itself`;
  return (
    <div className="orphan-heading" style={{ height: ROW_PX, transform: `translateY(${top}px)` }} role="group" aria-label={`Parent not received: ${count} ${count === 1 ? "span" : "spans"}`} data-testid="orphan-heading" data-count={count}>
      <Unlink size={13} />
      <strong>Parent not received</strong>
      <span data-testid="orphan-count">
        {exactCount(count)} {count === 1 ? "span" : "spans"}
      </span>
      {below > 0 ? (
        <span data-testid="orphan-below">
          with {exactCount(below)} more under {count === 1 ? "it" : "them"}
        </span>
      ) : null}
      <span className="orphan-note" title={note} data-testid="orphan-note">
        {note}
      </span>
    </div>
  );
});

interface RowProps {
  row: Row;
  view: TraceView;
  tree: TraceTree;
  total: number;
  /** The stretch the waterfall shows, in ms after the trace's start. */
  stretch: Zoom;
  zoomed: boolean;
  /** Set when the span is on the critical path. */
  mark: PathMark | undefined;
  top: number;
  selected: boolean;
  onSelect: (spanId: string) => void;
  onToggle: (spanId: string) => void;
}

/** One span. Memoised: while the list scrolls, rows that stay on screen are not drawn again. */
const SpanRow = memo(function SpanRow({ row, view, tree, total, stretch, zoomed, mark, top, selected, onSelect, onToggle }: RowProps) {
  const { node } = row;
  const { span } = node;
  const elapsed = node.endMs === null ? null : node.endMs - node.startMs;
  const classes = ["span-row", selected ? "selected" : "", row.match ? "match" : "", mark ? "critical" : ""].filter(Boolean).join(" ");
  return (
    <div
      className={classes}
      style={{ height: ROW_PX, transform: `translateY(${top}px)` }}
      role="treeitem"
      aria-selected={selected}
      aria-level={node.depth + 1}
      aria-expanded={row.hasChildren ? !row.collapsed : undefined}
      onClick={(event) => {
        // The second click of a double-click (which zooms the waterfall out) selects nothing more.
        if (view === "waterfall" && event.detail > 1) return;
        onSelect(span.span_id);
      }}
      data-testid="span-row"
      data-span-id={span.span_id}
      data-status={span.status}
      data-depth={node.depth}
      data-critical={mark ? (mark.hides ? "inside" : "on") : undefined}
    >
      {mark ? <span className={mark.hides ? "critical-mark hides" : "critical-mark"} title={mark.hides ? "On the critical path, and so are spans inside it that are not shown" : "On the critical path"} data-testid="critical-mark" /> : null}
      <span className="span-name" style={{ paddingLeft: Math.min(node.depth, MAX_INDENT_LEVELS) * INDENT_PX }}>
        {row.hasChildren && row.canToggle ? (
          <button
            type="button"
            className="twisty"
            onClick={(event) => {
              event.stopPropagation();
              onToggle(span.span_id);
            }}
            aria-label={row.collapsed ? `Expand ${span.name}` : `Collapse ${span.name}`}
            data-testid="twisty"
          >
            {row.collapsed ? <ChevronRight size={14} /> : <ChevronDown size={14} />}
          </button>
        ) : (
          <span className="twisty-space" />
        )}
        {node.depth > MAX_INDENT_LEVELS ? (
          <span className="depth-mark" title={`${node.depth} levels below the root; the indentation stops at ${MAX_INDENT_LEVELS}`} data-testid="depth-mark">
            {node.depth}
          </span>
        ) : null}
        <SpanTypeIcon type={span.span_type} />
        <span className="status-mark" title={span.status}>
          <StatusIcon status={span.status} />
        </span>
        <span className={span.name === "" ? "name-text muted" : "name-text"} title={span.name || "This span has no name"}>
          {span.name || "(no name)"}
        </span>
        {node.orphan ? (
          <span className="orphan" title={node.loop ? `Parent ${span.parent_span_id ?? ""} leads back to this span: the loop is cut here` : `Parent ${span.parent_span_id ?? ""} was not received`} data-testid="orphan-mark">
            <Unlink size={12} />
          </span>
        ) : null}
        {row.collapsed ? <span className="muted collapsed-count">({node.children.length} hidden)</span> : null}
        {mark?.hides ? (
          <span className="critical-inside" data-testid="critical-inside">
            {row.collapsed ? "critical path inside" : "critical path continues in spans not shown"}
          </span>
        ) : null}
      </span>
      {view === "tree" ? (
        <>
          <span className="number mono">{duration(elapsed)}</span>
          <span className="model-text col-model" title={span.model ?? undefined}>
            {span.model ?? ""}
          </span>
          <span className="number mono col-tokens">{span.tokens ? exactCount(span.tokens.total) : ""}</span>
          <span className="number mono">{typeof span.cost_usd === "number" ? cost(span.cost_usd) : ""}</span>
        </>
      ) : (
        <span className="timeline">
          {zoomed ? <ZoomedBar startMs={node.startMs - tree.startMs} elapsed={elapsed} total={total} stretch={stretch} /> : <Bar startMs={node.startMs - tree.startMs} elapsed={elapsed} total={total} />}
          {mark ? <PathSegments stretches={mark.stretches} traceStart={tree.startMs} stretch={stretch} /> : null}
        </span>
      )}
    </div>
  );
});

function Bar({ startMs, elapsed, total }: { startMs: number; elapsed: number | null; total: number }) {
  const left = Math.min(100, Math.max(0, (startMs / total) * 100));
  const width = Math.min(100 - left, Math.max(MIN_BAR_PERCENT, ((elapsed ?? total - startMs) / total) * 100));
  const label = elapsed === null ? "not finished" : duration(elapsed);
  // The label goes inside a wide bar, otherwise beside it on the side with room.
  const inside = width >= WIDE_BAR_PERCENT;
  const labelStyle = inside ? { left: `${left}%` } : left + width > LABEL_FLIP_PERCENT ? { right: `${100 - left}%` } : { left: `${left + width}%` };
  // A bar that reaches the end is pinned to the right edge, so its minimum width in pixels cannot push it past the timeline.
  const barStyle = left + width >= 100 ? { right: 0, width: `${width}%` } : { left: `${left}%`, width: `${width}%` };
  return (
    <>
      <span className={elapsed === null ? "bar open" : "bar"} style={barStyle} data-testid="bar" />
      <span className={inside ? "bar-label mono inside" : "bar-label mono"} style={labelStyle}>
        {label}
      </span>
    </>
  );
}

/** A bar in a zoomed waterfall: cut where it runs past an edge of the zoomed stretch, or only marked at the edge when it lies outside. */
function ZoomedBar({ startMs, elapsed, total, stretch }: { startMs: number; elapsed: number | null; total: number; stretch: Zoom }) {
  // A span that never ended runs to the end of the trace.
  const endMs = elapsed === null ? total : startMs + Math.max(0, elapsed);
  const at = place(startMs, endMs, stretch);
  const label = elapsed === null ? "not finished" : duration(elapsed);
  if (at.outside) {
    const title = `${label}, ${at.outside === "before" ? "before" : "after"} the zoomed stretch (from ${duration(startMs)} to ${duration(endMs)})`;
    return (
      <span className={`bar-outside ${at.outside}`} title={title} data-testid="bar-outside" data-side={at.outside}>
        {at.outside === "before" ? `‹ ${label}` : `${label} ›`}
      </span>
    );
  }
  const width = Math.max(MIN_BAR_PERCENT, at.width);
  const left = Math.min(at.left, 100 - width);
  const inside = width >= WIDE_BAR_PERCENT;
  const labelStyle = inside ? { left: `${left}%` } : left + width > LABEL_FLIP_PERCENT ? { right: `${100 - left}%` } : { left: `${left + width}%` };
  const classes = ["bar", elapsed === null ? "open" : "", at.cutStart ? "cut-start" : "", at.cutEnd ? "cut-end" : ""].filter(Boolean).join(" ");
  const cut = at.cutStart && at.cutEnd ? "both" : at.cutStart ? "start" : at.cutEnd ? "end" : undefined;
  return (
    <>
      <span className={classes} style={{ left: `${left}%`, width: `${width}%` }} title={cut ? "The bar runs on past the edge of the zoomed stretch" : undefined} data-testid="bar" data-cut={cut} />
      <span className={inside ? "bar-label mono inside" : "bar-label mono"} style={labelStyle}>
        {label}
      </span>
    </>
  );
}

/** The parts of a bar that are on the critical path, as a line under the bar. */
function PathSegments({ stretches, traceStart, stretch }: { stretches: Stretch[]; traceStart: number; stretch: Zoom }) {
  return (
    <>
      {stretches.map(([from, to]) => {
        const at = place(from - traceStart, to - traceStart, stretch);
        if (at.outside) return null;
        return <span key={from} className="critical-segment" style={{ left: `${at.left}%`, width: `${at.width}%` }} data-testid="critical-segment" data-from={from - traceStart} data-to={to - traceStart} />;
      })}
    </>
  );
}

/**
 * Zooming the waterfall with the mouse: a press on the bars or the ruler that
 * is dragged sideways draws a band over the stretch and, when let go, zooms
 * into it; a press that hardly moves stays a click. Esc while dragging drops
 * the drag. The band is moved by hand, not by React, so dragging stays smooth
 * however many rows there are.
 */
function useZoomDrag(onZoom: ((zoom: Zoom | undefined) => boolean | void) | undefined, stretch: Zoom, total: number) {
  const box = useRef<HTMLDivElement>(null);
  const ruler = useRef<HTMLSpanElement>(null);
  const band = useRef<HTMLDivElement>(null);
  const swallowClick = useRef(false);
  const latest = useRef({ onZoom, stretch, total });
  latest.current = { onZoom, stretch, total };

  const onPointerDown = (event: PointerEvent<HTMLDivElement>) => {
    const scale = ruler.current?.getBoundingClientRect();
    const frame = box.current?.getBoundingClientRect();
    if (!latest.current.onZoom || !scale || !frame || !band.current || event.button !== 0 || !event.isPrimary) return;
    if (event.clientX < scale.left || event.clientX > scale.right || (event.target as Element).closest("button, a, input")) return;
    const bandBox = band.current;
    const label = bandBox.firstElementChild as HTMLElement | null;
    const startX = event.clientX;
    const clamp = (x: number) => Math.min(scale.right, Math.max(scale.left, x));
    const timeAt = (x: number) => {
      const { stretch: shown } = latest.current;
      return shown.start + ((clamp(x) - scale.left) / scale.width) * (shown.end - shown.start);
    };
    let dragging = false;
    /** Esc was pressed: the drag is dropped, and the press ends without zooming or selecting. */
    let dropped = false;
    let lastX = startX;
    const draw = () => {
      const from = clamp(Math.min(startX, lastX));
      const to = clamp(Math.max(startX, lastX));
      bandBox.style.left = `${from - frame.left}px`;
      bandBox.style.width = `${Math.max(1, to - from)}px`;
      if (label) {
        const [start, end] = rangeLabels({ start: timeAt(from), end: Math.max(timeAt(to), timeAt(from) + Number.EPSILON) });
        label.textContent = `${start} to ${end}`;
      }
    };
    const onMove = (move: globalThis.PointerEvent) => {
      if (dropped) return;
      lastX = move.clientX;
      if (!dragging && Math.abs(lastX - startX) < DRAG_MIN_PX) return;
      if (!dragging) {
        dragging = true;
        bandBox.hidden = false;
        document.body.classList.add("zoom-dragging");
      }
      draw();
    };
    const stop = () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", cancel);
      window.removeEventListener("keydown", onKey, true);
      bandBox.hidden = true;
      document.body.classList.remove("zoom-dragging");
    };
    const cancel = () => stop();
    const onUp = (up: globalThis.PointerEvent) => {
      if (!dropped) lastX = up.clientX;
      stop();
      if (!dragging) return;
      swallowNextClick();
      if (!dropped) latest.current.onZoom?.(zoomBetween(timeAt(startX), timeAt(lastX), latest.current.total));
    };
    const onKey = (key: globalThis.KeyboardEvent) => {
      if (key.key !== "Escape" || !dragging) return;
      // Esc drops the drag, and does nothing else (not even leave the page).
      key.preventDefault();
      key.stopPropagation();
      dropped = true;
      bandBox.hidden = true;
      document.body.classList.remove("zoom-dragging");
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", cancel);
    window.addEventListener("keydown", onKey, true);
  };
  /** The click that ends a drag is not a click on a row. */
  const swallowNextClick = () => {
    swallowClick.current = true;
    window.setTimeout(() => {
      swallowClick.current = false;
    }, 0);
  };
  const onClickCapture = (event: MouseEvent<HTMLDivElement>) => {
    if (!swallowClick.current) return;
    swallowClick.current = false;
    event.stopPropagation();
    event.preventDefault();
  };
  const onDoubleClick = (event: MouseEvent<HTMLDivElement>) => {
    if (!latest.current.onZoom || (event.target as Element).closest("button, a, input")) return;
    latest.current.onZoom(undefined);
  };
  return { box, ruler, band, onPointerDown, onClickCapture, onDoubleClick };
}

/** How wide the scroll bar of a scrolling box is (0 while it has none), kept up to date as the box and its content change size. */
function useScrollBarWidth(element: HTMLElement | null): number {
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    if (!element) return;
    const measure = () => setWidth(Math.max(0, element.offsetWidth - element.clientWidth));
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    if (element.firstElementChild) observer.observe(element.firstElementChild);
    return () => observer.disconnect();
  }, [element]);
  return width;
}
