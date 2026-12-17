import { ChevronDown, ChevronRight } from "lucide-react";
import { type ReactNode, useMemo } from "react";
import { jsonKey } from "../lib/attributes";
import { exactCount } from "../lib/format";

/** Objects and lists this many levels down start open; deeper ones start closed. */
const OPEN_LEVELS = 3;
/** A text longer than this is cut until it is opened. */
export const TEXT_PREVIEW_CHARS = 2000;
/** An object or list with more entries than this shows only the first ones until it is opened. */
export const ENTRIES_PREVIEW = 100;
const INDENT_PX = 14;
const GUTTER_PX = 16;

type Json = unknown;

interface Shared {
  /** Keys of the nodes whose state differs from the default (from the URL). */
  toggled: ReadonlySet<string>;
  onToggle: (key: string) => void;
  /** Everything that would be cut is drawn whole. */
  full: boolean;
}

interface Props extends Shared {
  value: Json;
  /** The first part of every node's key: "input", "output", "data". */
  root: string;
}

const isContainer = (value: Json): value is Record<string, Json> | Json[] => typeof value === "object" && value !== null;

/** Whether the tree cuts anything short: a long text, or an object or list with many entries. */
export function cutsAnything(value: Json): boolean {
  const stack: Json[] = [value];
  while (stack.length > 0) {
    const item = stack.pop();
    if (typeof item === "string") {
      if (item.length > TEXT_PREVIEW_CHARS) return true;
    } else if (isContainer(item)) {
      const children = Array.isArray(item) ? item : Object.values(item);
      if (children.length > ENTRIES_PREVIEW) return true;
      for (const child of children) stack.push(child);
    }
  }
  return false;
}

/** The tree never draws more lines than this, whatever is opened: more would stall the page. */
export const MAX_LINES = 3000;

/** One line of the drawn tree. */
export type TreeLine =
  | { kind: "leaf"; depth: number; name?: string; value: Json; path: string; comma: boolean }
  | { kind: "empty"; depth: number; name?: string; list: boolean; comma: boolean }
  | { kind: "open"; depth: number; name?: string; list: boolean; path: string; what: string }
  | { kind: "closed"; depth: number; name?: string; list: boolean; path: string; what: string; count: string; comma: boolean }
  | { kind: "close"; depth: number; list: boolean; comma: boolean }
  | { kind: "more"; depth: number; key: string; hidden: number; count: string };

/**
 * The lines to draw, top to bottom, for what is open: at most `limit` of
 * them. `stopped` says that the tree went on. A loop instead of recursion, so
 * a value nested thousands of levels deep is no trouble either.
 */
export function treeLines(value: Json, root: string, toggled: ReadonlySet<string>, full: boolean, limit = MAX_LINES): { lines: TreeLine[]; stopped: boolean } {
  const lines: TreeLine[] = [];
  type Task = { line: TreeLine } | { name?: string; value: Json; path: string; depth: number; last: boolean };
  const stack: Task[] = [{ value, path: root, depth: 0, last: true }];
  while (stack.length > 0) {
    if (lines.length >= limit) return { lines, stopped: true };
    const task = stack.pop() as Task;
    if ("line" in task) {
      lines.push(task.line);
      continue;
    }
    const { name, path, depth } = task;
    const comma = !task.last;
    const item = task.value;
    if (!isContainer(item)) {
      lines.push({ kind: "leaf", depth, name, value: item, path, comma });
      continue;
    }
    const list = Array.isArray(item);
    const keys: (string | number)[] | null = list ? null : Object.keys(item);
    const size = list ? item.length : (keys as string[]).length;
    if (size === 0) {
      lines.push({ kind: "empty", depth, name, list, comma });
      continue;
    }
    const what = name ?? (depth === 0 ? "the whole value" : "this entry");
    const count = `${exactCount(size)} ${list ? (size === 1 ? "item" : "items") : size === 1 ? "key" : "keys"}`;
    const expanded = depth < OPEN_LEVELS !== toggled.has(path);
    if (!expanded) {
      lines.push({ kind: "closed", depth, name, list, path, what, count, comma });
      continue;
    }
    lines.push({ kind: "open", depth, name, list, path, what });
    const allKey = `${path}/*`;
    const capped = !full && size > ENTRIES_PREVIEW && !toggled.has(allKey);
    // Never more entries than there are lines left to draw them on.
    const shown = Math.min(capped ? ENTRIES_PREVIEW : size, limit - lines.length + 1);
    stack.push({ line: { kind: "close", depth, list, comma } });
    if (capped) stack.push({ line: { kind: "more", depth: depth + 1, key: allKey, hidden: size - ENTRIES_PREVIEW, count } });
    // Pushed in reverse, so that they come off the stack in their own order.
    for (let index = shown - 1; index >= 0; index -= 1) {
      const key = list ? index : ((keys as string[])[index] as string);
      const child = list ? item[index] : (item as Record<string, Json>)[key as string];
      stack.push({ name: list ? undefined : String(key), value: child, path: jsonKey(path, key), depth: depth + 1, last: !capped && index === size - 1 });
    }
  }
  return { lines, stopped: false };
}

/**
 * A JSON value as a tree whose objects and lists fold. It reads like the
 * pretty-printed JSON it stands for: keys in quotes, commas, brackets; the
 * fold marks and "n keys" notes are drawn beside the text, not in it. Past
 * MAX_LINES lines the drawing stops and says so.
 */
export function JsonTree({ value, root, toggled, onToggle, full }: Props) {
  const { lines, stopped } = useMemo(() => treeLines(value, root, toggled, full), [value, root, toggled, full]);
  const shared = { toggled, onToggle, full };
  return (
    <>
      <pre className="json-tree" data-testid="json-tree" data-lines={lines.length}>
        {lines.map((line, index) => (
          <TreeLineRow key={index} line={line} shared={shared} />
        ))}
      </pre>
      {stopped ? (
        <p className="json-note" data-testid="json-stopped-note">
          Only the first {exactCount(lines.length)} lines are drawn: more would stall the page. Fold a part to see what comes after it; Copy copies all of it.
        </p>
      ) : null}
    </>
  );
}

function Line({ depth, children, fold }: { depth: number; children: ReactNode; fold?: ReactNode }) {
  return (
    <div className="json-line" style={{ paddingLeft: GUTTER_PX + depth * INDENT_PX }}>
      {fold}
      {children}
    </div>
  );
}

function TreeLineRow({ line, shared }: { line: TreeLine; shared: Shared }) {
  if (line.kind === "close") {
    return (
      <Line depth={line.depth}>
        {line.list ? "]" : "}"}
        {line.comma ? "," : ""}
      </Line>
    );
  }
  if (line.kind === "more") {
    return (
      <Line depth={line.depth}>
        <button type="button" className="json-more" onClick={() => shared.onToggle(line.key)} data-testid="json-more-entries">
          show the other {exactCount(line.hidden)} of {line.count}
        </button>
      </Line>
    );
  }
  const label = line.name === undefined ? null : (
    <>
      <span className="json-key">{JSON.stringify(line.name)}</span>
      {": "}
    </>
  );
  if (line.kind === "leaf") {
    return (
      <Line depth={line.depth}>
        {label}
        <Leaf value={line.value} path={line.path} shared={shared} />
        {line.comma ? "," : ""}
      </Line>
    );
  }
  const [open, close] = line.list ? ["[", "]"] : ["{", "}"];
  if (line.kind === "empty") {
    return (
      <Line depth={line.depth}>
        {label}
        {open}
        {close}
        {line.comma ? "," : ""}
      </Line>
    );
  }
  const expanded = line.kind === "open";
  const fold = (
    <button type="button" className="json-fold" onClick={() => shared.onToggle(line.path)} aria-expanded={expanded} aria-label={`${expanded ? "Collapse" : "Expand"} ${line.what}`} data-testid="json-fold" data-key={line.path}>
      {expanded ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
    </button>
  );
  if (line.kind === "open") {
    return (
      <Line depth={line.depth} fold={fold}>
        {label}
        {open}
      </Line>
    );
  }
  return (
    <Line depth={line.depth} fold={fold}>
      {label}
      {open}
      <button type="button" className="json-closed" onClick={() => shared.onToggle(line.path)} data-summary={line.count} aria-label={`Expand ${line.what}: ${line.count}`} data-testid="json-closed" />
      {close}
      {line.comma ? "," : ""}
    </Line>
  );
}

function Leaf({ value, path, shared }: { value: Json; path: string; shared: Shared }) {
  if (typeof value !== "string") {
    const kind = value === null ? "null" : typeof value;
    return <span className={`json-value json-${kind}`}>{JSON.stringify(value) ?? "null"}</span>;
  }
  const long = value.length > TEXT_PREVIEW_CHARS;
  const whole = !long || shared.full || shared.toggled.has(path);
  if (whole) {
    return (
      <>
        <span className="json-value json-string">{JSON.stringify(value)}</span>
        {long && !shared.full ? (
          <button type="button" className="json-more" onClick={() => shared.onToggle(path)} data-testid="json-less-text">
            show less
          </button>
        ) : null}
      </>
    );
  }
  // The opening quote and the beginning; the rest is one click away.
  return (
    <>
      <span className="json-value json-string">{JSON.stringify(value.slice(0, TEXT_PREVIEW_CHARS)).slice(0, -1)}…</span>
      <button type="button" className="json-more" onClick={() => shared.onToggle(path)} data-testid="json-more-text">
        show all {exactCount(value.length)} characters
      </button>
    </>
  );
}
