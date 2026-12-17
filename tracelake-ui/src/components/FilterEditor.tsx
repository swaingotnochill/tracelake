import { Check, X } from "lucide-react";
import { type ReactNode, useState } from "react";
import type { CustomFilter, CustomOp, CustomScope, ScoreFilter, ScoreScope, SearchFilters, SpanStatus } from "../api/types";
import { type FilterKind, KIND_LABELS, type ListKind, OP_SYMBOLS, type RangeKind, opHint, opsFor, typedValue, valueText, whereText } from "../lib/filters";
import { fromLocalInput, toLocalInput } from "../lib/format";
import { TRACE_FIELDS } from "../lib/paths";
import { type Range, formatRange, listOf, parseRange } from "../lib/search";

/** What the dropdowns offer: the namespace's schema, plus anything seen in the results or the URL. */
export interface Choices {
  model: string[];
  type: string[];
  tag: string[];
  scoreNames: string[];
  /** Span attribute paths with their types ("string", "i64", "[]string", ...). */
  paths: { path: string; fieldType: string }[];
  /** Whether the schema has arrived; while it has not, or when it failed, the lists hold only what was seen. */
  state: "loading" | "loaded" | "failed";
}

/** The filter being edited: its kind, and for a score or custom filter which one (absent: a new one). */
export interface Editing {
  kind: Exclude<FilterKind, "q">;
  index?: number;
}

interface Props {
  editing: Editing;
  filters: SearchFilters;
  choices: Choices;
  onApply: (next: SearchFilters) => void;
  onCancel: () => void;
}

/** The form for one filter: opened from "Add filter" or by clicking its chip. */
export function FilterEditor({ editing, filters, choices, onApply, onCancel }: Props) {
  const { kind } = editing;
  const body = (() => {
    switch (kind) {
      case "status":
        return <StatusEditor filters={filters} onApply={onApply} />;
      case "model":
      case "type":
      case "tag":
        return <ListEditor kind={kind} filters={filters} choices={choices} onApply={onApply} />;
      case "root":
        return <RootEditor filters={filters} onApply={onApply} />;
      case "date":
        return <DateEditor filters={filters} onApply={onApply} />;
      case "score":
        return <ScoreEditor index={editing.index} filters={filters} choices={choices} onApply={onApply} />;
      case "where":
        return <CustomEditor index={editing.index} filters={filters} choices={choices} onApply={onApply} />;
      default:
        return <RangeEditor kind={kind} filters={filters} onApply={onApply} />;
    }
  })();
  return (
    <div
      className="filter-editor"
      role="dialog"
      aria-label={`${KIND_LABELS[kind]} filter`}
      data-testid="filter-editor"
      data-kind={kind}
      onKeyDown={(event) => {
        if (event.key === "Escape") onCancel();
      }}
    >
      <div className="filter-editor-title">
        <strong>{kind === "where" ? "Custom filter" : KIND_LABELS[kind]}</strong>
        <button type="button" className="icon-button" onClick={onCancel} aria-label="Close" data-testid="filter-cancel">
          <X size={14} />
        </button>
      </div>
      {body}
    </div>
  );
}

/** The editor's Apply button; disabled with a reason while the form cannot be applied. */
function ApplyRow({ problem }: { problem?: string | undefined }) {
  return (
    <div className="filter-editor-actions">
      {problem ? (
        <span className="limit-note" data-testid="filter-problem">
          {problem}
        </span>
      ) : null}
      <button type="submit" className="button primary small push-right" disabled={problem !== undefined} data-testid="filter-apply">
        <Check size={12} /> Apply
      </button>
    </div>
  );
}

/** A form whose submit (Enter, or Apply) applies it. */
function EditorForm({ children, onSubmit }: { children: ReactNode; onSubmit: () => void }) {
  return (
    <form
      className="filter-editor-form"
      onSubmit={(event) => {
        event.preventDefault();
        onSubmit();
      }}
    >
      {children}
    </form>
  );
}

function Checkboxes({ values, chosen, onChange, testId }: { values: string[]; chosen: string[]; onChange: (next: string[]) => void; testId: string }) {
  return (
    <div className="checkbox-list" data-testid={testId}>
      {values.map((value) => (
        <label key={value} className="checkbox-row">
          <input type="checkbox" checked={chosen.includes(value)} onChange={(event) => onChange(event.target.checked ? [...chosen, value] : chosen.filter((item) => item !== value))} value={value} />
          <span>{value}</span>
        </label>
      ))}
    </div>
  );
}

type ApplyProps = { filters: SearchFilters; onApply: (next: SearchFilters) => void };

const one = <T extends string>(values: T[]) => (values.length === 0 ? undefined : values.length === 1 ? values[0] : values);

function StatusEditor({ filters, onApply }: ApplyProps) {
  const [chosen, setChosen] = useState<string[]>(listOf(filters.status));
  const apply = () => onApply({ ...filters, status: one(chosen as SpanStatus[]) });
  return (
    <EditorForm onSubmit={apply}>
      <p className="filter-help">Traces whose status (the worst among their spans) is one of these.</p>
      <Checkboxes values={["ok", "error", "timeout"]} chosen={chosen} onChange={setChosen} testId="filter-options" />
      <ApplyRow problem={chosen.length === 0 ? "Pick at least one." : undefined} />
    </EditorForm>
  );
}

const LIST_HELP: Record<ListKind, string> = {
  model: "Traces with a span of one of these models.",
  type: "Traces with a span of one of these types.",
  tag: "Traces with a span carrying one of these tags.",
};

function ListEditor({ kind, filters, choices, onApply }: ApplyProps & { kind: ListKind; choices: Choices }) {
  const [chosen, setChosen] = useState<string[]>(listOf(filters[kind]));
  const [narrow, setNarrow] = useState("");
  const values = choices[kind].filter((value) => value.toLowerCase().includes(narrow.toLowerCase()));
  const apply = () => onApply({ ...filters, [kind]: one(chosen) });
  return (
    <EditorForm onSubmit={apply}>
      <p className="filter-help">{LIST_HELP[kind]}</p>
      <SchemaNote state={choices.state} count={choices[kind].length} />
      {choices[kind].length > 8 ? <input type="search" className="filter-input" placeholder="Narrow the list" value={narrow} onChange={(event) => setNarrow(event.target.value)} data-testid="filter-narrow" /> : null}
      <Checkboxes values={values} chosen={chosen} onChange={setChosen} testId="filter-options" />
      <ApplyRow problem={chosen.length === 0 ? "Pick at least one." : undefined} />
    </EditorForm>
  );
}

function SchemaNote({ state, count }: { state: Choices["state"]; count: number }) {
  const text =
    state === "loading"
      ? "Loading the namespace's schema…"
      : state === "failed"
        ? "The namespace's schema could not be loaded; these are the values seen in the results so far."
        : count === 0
          ? "None in this namespace."
          : `${count} in this namespace.`;
  return (
    <p className="filter-help muted" data-testid="schema-note" data-state={state}>
      {text}
    </p>
  );
}

function RootEditor({ filters, onApply }: ApplyProps) {
  const [prefixes, setPrefixes] = useState<string[]>(listOf(filters.root).length > 0 ? listOf(filters.root) : [""]);
  const kept = [...new Set(prefixes.filter((prefix) => prefix !== ""))];
  const apply = () => onApply({ ...filters, root: one(kept) });
  return (
    <EditorForm onSubmit={apply}>
      <p className="filter-help">Traces whose root span's name starts with one of these (letter case counts).</p>
      {prefixes.map((prefix, index) => (
        <input
          key={index}
          className="filter-input"
          value={prefix}
          autoFocus={index === 0}
          onChange={(event) => setPrefixes(prefixes.map((item, position) => (position === index ? event.target.value : item)))}
          placeholder="e.g. support-"
          data-testid="filter-root"
        />
      ))}
      <button type="button" className="link-button" onClick={() => setPrefixes([...prefixes, ""])} data-testid="filter-root-more">
        + another prefix
      </button>
      <ApplyRow problem={kept.length === 0 ? "Type a prefix." : undefined} />
    </EditorForm>
  );
}

function DateEditor({ filters, onApply }: ApplyProps) {
  const [from, setFrom] = useState(toLocalInput(filters.from));
  const [to, setTo] = useState(toLocalInput(filters.to));
  const fromIso = fromLocalInput(from);
  const toIso = fromLocalInput(to);
  const apply = () => onApply({ ...filters, from: fromIso, to: toIso });
  const problem = !fromIso && !toIso ? "Set a start, an end, or both." : fromIso && toIso && fromIso > toIso ? "The start is after the end." : undefined;
  return (
    <EditorForm onSubmit={apply}>
      <p className="filter-help">Traces that started in this range (both ends included), in your time zone.</p>
      <label className="field">
        <span>From</span>
        <input type="datetime-local" value={from} onChange={(event) => setFrom(event.target.value)} data-testid="filter-from" />
      </label>
      <label className="field">
        <span>To</span>
        <input type="datetime-local" value={to} onChange={(event) => setTo(event.target.value)} data-testid="filter-to" />
      </label>
      <ApplyRow problem={problem} />
    </EditorForm>
  );
}

const RANGE_HELP: Record<RangeKind, { text: string; unit: string }> = {
  slat: { text: "Traces with a span whose duration is in this range.", unit: "ms" },
  tlat: { text: "Traces whose duration (first span start to last span end) is in this range.", unit: "ms" },
  scost: { text: "Traces with a span whose cost is in this range.", unit: "USD" },
  tcost: { text: "Traces whose total cost is in this range.", unit: "USD" },
};

/** A number input's text as a number, undefined when empty, NaN when not a number. */
const numberOf = (text: string) => (text.trim() === "" ? undefined : Number(text));
const rangeProblem = (min: number | undefined, max: number | undefined, needOne: boolean): string | undefined => {
  if (Number.isNaN(min) || Number.isNaN(max)) return "Enter numbers.";
  if (needOne && min === undefined && max === undefined) return "Set a minimum, a maximum, or both.";
  if (min !== undefined && max !== undefined && min > max) return "The minimum is above the maximum.";
  return undefined;
};

function MinMax({ min, max, setMin, setMax, unit }: { min: string; max: string; setMin: (value: string) => void; setMax: (value: string) => void; unit: string }) {
  return (
    <div className="min-max">
      <label className="field">
        <span>Min {unit}</span>
        <input type="number" step="any" value={min} onChange={(event) => setMin(event.target.value)} data-testid="filter-min" />
      </label>
      <label className="field">
        <span>Max {unit}</span>
        <input type="number" step="any" value={max} onChange={(event) => setMax(event.target.value)} data-testid="filter-max" />
      </label>
    </div>
  );
}

function RangeEditor({ kind, filters, onApply }: ApplyProps & { kind: RangeKind }) {
  const current: Range = parseRange(filters[kind]) ?? {};
  const [min, setMin] = useState(current.min === undefined ? "" : String(current.min));
  const [max, setMax] = useState(current.max === undefined ? "" : String(current.max));
  const range = { min: numberOf(min), max: numberOf(max) };
  const apply = () => onApply({ ...filters, [kind]: formatRange(range) });
  return (
    <EditorForm onSubmit={apply}>
      <p className="filter-help">{RANGE_HELP[kind].text}</p>
      <MinMax min={min} max={max} setMin={setMin} setMax={setMax} unit={RANGE_HELP[kind].unit} />
      <ApplyRow problem={rangeProblem(range.min, range.max, true)} />
    </EditorForm>
  );
}

function replaceAt<T>(items: T[] | undefined, index: number | undefined, item: T): T[] {
  const list = [...(items ?? [])];
  if (index === undefined || index >= list.length) list.push(item);
  else list[index] = item;
  return list;
}

function ScoreEditor({ index, filters, choices, onApply }: ApplyProps & { index: number | undefined; choices: Choices }) {
  const current: Partial<ScoreFilter> = index === undefined ? {} : (filters.score?.[index] ?? {});
  const [name, setName] = useState(current.name ?? choices.scoreNames[0] ?? "");
  const [scope, setScope] = useState<ScoreScope>(current.scope ?? "span");
  const [min, setMin] = useState(current.min === undefined ? "" : String(current.min));
  const [max, setMax] = useState(current.max === undefined ? "" : String(current.max));
  const names = [...new Set([...choices.scoreNames, ...(current.name ? [current.name] : [])])].sort();
  const bounds = { min: numberOf(min), max: numberOf(max) };
  const apply = () => {
    const filter: ScoreFilter = { name, scope };
    if (bounds.min !== undefined) filter.min = bounds.min;
    if (bounds.max !== undefined) filter.max = bounds.max;
    onApply({ ...filters, score: replaceAt(filters.score, index, filter) });
  };
  return (
    <EditorForm onSubmit={apply}>
      <SchemaNote state={choices.state} count={choices.scoreNames.length} />
      <label className="field">
        <span>Score name</span>
        <select value={name} onChange={(event) => setName(event.target.value)} data-testid="filter-score-name">
          {names.length === 0 ? <option value="">No scores in this namespace</option> : null}
          {names.map((item) => (
            <option key={item} value={item}>
              {item}
            </option>
          ))}
        </select>
      </label>
      <label className="field">
        <span>Of</span>
        <select value={scope} onChange={(event) => setScope(event.target.value as ScoreScope)} data-testid="filter-score-scope">
          <option value="span">some span (any span's score is in range)</option>
          <option value="trace">the trace (its highest score of this name)</option>
        </select>
      </label>
      <MinMax min={min} max={max} setMin={setMin} setMax={setMax} unit="" />
      <ApplyRow problem={name === "" ? "Pick a score name." : rangeProblem(bounds.min, bounds.max, false)} />
    </EditorForm>
  );
}

const SCOPES: CustomScope[] = ["any", "all", "root", "trace"];

/** The paths the custom filter offers for a scope, with their types. */
function pathChoices(scope: CustomScope, choices: Choices): { path: string; fieldType: string }[] {
  const fields = scope === "trace" ? TRACE_FIELDS.map((field) => ({ path: field.path, fieldType: field.fieldType })) : [];
  return [...fields, ...choices.paths];
}

function CustomEditor({ index, filters, choices, onApply }: ApplyProps & { index: number | undefined; choices: Choices }) {
  const current: Partial<CustomFilter> = index === undefined ? {} : (filters.where?.[index] ?? {});
  const [scope, setScope] = useState<CustomScope>(current.scope ?? "any");
  const [path, setPath] = useState(current.path ?? choices.paths[0]?.path ?? "");
  const [chosenOp, setOp] = useState<CustomOp>(current.op ?? "eq");
  const [raw, setRaw] = useState(current.value === undefined ? "" : String(current.value));
  const offered = pathChoices(scope, choices);
  const fieldType = offered.find((entry) => entry.path === path)?.fieldType ?? "string";
  // Only the operators that can match this path's type are offered; another path may take the choice away.
  const ops = opsFor(fieldType);
  const op = ops.includes(chosenOp) ? chosenOp : (ops[0] ?? "exists");
  const hint = opHint(fieldType, op);
  const typed = op === "exists" ? undefined : typedValue(raw, fieldType);
  const problem = path === "" ? "Pick a path." : typed && "error" in typed ? typed.error : undefined;
  const changeScope = (next: CustomScope) => {
    setScope(next);
    // A trace value only exists for the whole trace.
    if (next !== "trace" && path.startsWith("trace.")) setPath(choices.paths[0]?.path ?? "");
    if (next === "trace" && path === "") setPath(TRACE_FIELDS[0]?.path ?? "");
  };
  const apply = () => {
    const filter: CustomFilter = { path, op, scope };
    if (typed && "value" in typed) filter.value = typed.value;
    onApply({ ...filters, where: replaceAt(filters.where, index, filter) });
  };
  return (
    <EditorForm onSubmit={apply}>
      <p className="filter-help">Where it must hold, a path from the namespace's schema, and an operator.</p>
      <SchemaNote state={choices.state} count={choices.paths.length} />
      <label className="field">
        <span>Applies to</span>
        <select value={scope} onChange={(event) => changeScope(event.target.value as CustomScope)} data-testid="custom-scope">
          {SCOPES.map((item) => (
            <option key={item} value={item}>
              {SCOPE_CHOICES[item]}
            </option>
          ))}
        </select>
      </label>
      <PathSelect scope={scope} path={path} setPath={setPath} choices={choices} />
      <div className="min-max">
        <label className="field">
          <span>Operator</span>
          <select value={op} onChange={(event) => setOp(event.target.value as CustomOp)} data-testid="custom-op">
            {ops.map((item) => (
              <option key={item} value={item}>
                {OP_SYMBOLS[item]}
              </option>
            ))}
          </select>
        </label>
        {op === "exists" ? null : <ValueInput fieldType={fieldType} raw={raw} setRaw={setRaw} />}
      </div>
      {hint ? (
        <p className="filter-help muted" data-testid="custom-hint">
          {hint}
        </p>
      ) : null}
      <p className="filter-help muted" data-testid="custom-preview">
        {path || "…"} {op === "exists" ? "exists" : `${OP_SYMBOLS[op]} ${typed && "value" in typed ? valueText(typed.value) : "…"}`} on {whereText({ path, scope })}
      </p>
      <ApplyRow problem={problem} />
    </EditorForm>
  );
}

/** What each scope means, in the dropdown. */
const SCOPE_CHOICES: Record<CustomScope, string> = {
  any: "any span (some span has it)",
  all: "all spans (every span has it)",
  root: "root span",
  trace: "whole trace (its own values, or the root span's attributes)",
};

/** The path dropdown: span attributes, and for the whole trace first the trace's own values. */
function PathSelect({ scope, path, setPath, choices }: { scope: CustomScope; path: string; setPath: (path: string) => void; choices: Choices }) {
  const attributes = choices.paths.map((entry) => (
    <option key={entry.path} value={entry.path}>
      {entry.path} ({entry.fieldType})
    </option>
  ));
  return (
    <label className="field">
      <span>Path</span>
      <select value={path} onChange={(event) => setPath(event.target.value)} data-testid="custom-path">
        {choices.paths.length === 0 && scope !== "trace" ? <option value="">No attribute paths</option> : null}
        {scope === "trace" ? (
          <>
            <optgroup label="Values of the whole trace">
              {TRACE_FIELDS.map((field) => (
                <option key={field.path} value={field.path}>
                  {field.path}: {field.label}
                </option>
              ))}
            </optgroup>
            <optgroup label="The root span's attributes">{attributes}</optgroup>
          </>
        ) : (
          attributes
        )}
      </select>
    </label>
  );
}

function ValueInput({ fieldType, raw, setRaw }: { fieldType: string; raw: string; setRaw: (value: string) => void }) {
  const element = fieldType.replace(/^\[\]/, "");
  if (element === "bool") {
    return (
      <label className="field">
        <span>Value</span>
        <select value={raw} onChange={(event) => setRaw(event.target.value)} data-testid="custom-value">
          <option value="">…</option>
          <option value="true">true</option>
          <option value="false">false</option>
        </select>
      </label>
    );
  }
  const numeric = element === "i64" || element === "f64";
  return (
    <label className="field">
      <span>Value ({element})</span>
      <input type={numeric ? "number" : "text"} step="any" value={raw} onChange={(event) => setRaw(event.target.value)} data-testid="custom-value" />
    </label>
  );
}
