import { type KeyboardEvent, type PointerEvent, useRef, useState } from "react";
import { type PaneName, PANES, paneMax, usePaneSize } from "../lib/panes";
import { useWindowSize } from "../lib/hooks";

const KEY_STEP_PX = 24;

interface Props {
  /** The pane whose size the handle changes. */
  pane: PaneName;
  /** Where the pane is, seen from the handle: dragging towards it makes it smaller. */
  side: "left" | "right" | "bottom";
  label: string;
}

/**
 * A drag handle between two panes. Drag it with the mouse or a finger, move
 * it with the arrow keys when it has the focus, double-click to go back to
 * the default size. The size is kept for this browser in local storage.
 */
export function Splitter({ pane, side, label }: Props) {
  const { width, height } = useWindowSize();
  const windowSize = side === "bottom" ? height : width;
  const [size, setSize, reset] = usePaneSize(pane, windowSize);
  const [dragging, setDragging] = useState(false);
  const start = useRef<{ at: number; size: number } | null>(null);
  const horizontal = side === "bottom";
  // Moving the handle towards the pane shrinks it.
  const direction = side === "left" ? 1 : -1;

  const onPointerDown = (event: PointerEvent<HTMLDivElement>) => {
    if (event.button !== 0) return;
    // Without this the browser may start a native drag of something nearby (a link in the sidebar) and cancel the pointer.
    event.preventDefault();
    event.currentTarget.focus();
    event.currentTarget.setPointerCapture(event.pointerId);
    start.current = { at: horizontal ? event.clientY : event.clientX, size };
    setDragging(true);
    document.body.classList.add(horizontal ? "dragging-rows" : "dragging-cols");
  };
  const onPointerMove = (event: PointerEvent<HTMLDivElement>) => {
    if (!start.current) return;
    const delta = (horizontal ? event.clientY : event.clientX) - start.current.at;
    setSize(start.current.size + delta * direction);
  };
  const onPointerUp = (event: PointerEvent<HTMLDivElement>) => {
    if (!start.current) return;
    start.current = null;
    setDragging(false);
    event.currentTarget.releasePointerCapture(event.pointerId);
    document.body.classList.remove("dragging-rows", "dragging-cols");
  };
  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const grow = horizontal ? "ArrowUp" : side === "left" ? "ArrowRight" : "ArrowLeft";
    const shrink = horizontal ? "ArrowDown" : side === "left" ? "ArrowLeft" : "ArrowRight";
    if (event.key === grow) setSize(size + KEY_STEP_PX);
    else if (event.key === shrink) setSize(size - KEY_STEP_PX);
    else if (event.key === "Home") setSize(PANES[pane].min);
    else if (event.key === "End") setSize(paneMax(pane, windowSize));
    else return;
    event.preventDefault();
  };

  return (
    <div
      className={`splitter ${horizontal ? "horizontal" : "vertical"}${dragging ? " dragging" : ""}`}
      role="separator"
      aria-orientation={horizontal ? "horizontal" : "vertical"}
      aria-label={label}
      aria-valuenow={size}
      aria-valuemin={PANES[pane].min}
      aria-valuemax={paneMax(pane, windowSize)}
      tabIndex={0}
      title={`Drag to resize; double-click for the default size`}
      onPointerDown={onPointerDown}
      onPointerMove={onPointerMove}
      onPointerUp={onPointerUp}
      onPointerCancel={onPointerUp}
      onDoubleClick={reset}
      onKeyDown={onKeyDown}
      data-testid={`splitter-${pane}`}
    />
  );
}
