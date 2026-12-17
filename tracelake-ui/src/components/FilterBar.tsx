import { Plus, Search, SlidersHorizontal, X } from "lucide-react";
import { type ReactNode, type RefObject, useEffect, useRef, useState } from "react";
import type { SearchFilters } from "../api/types";
import { type Chip, type FilterKind, KIND_LABELS, chipsOf, withoutChip } from "../lib/filters";
import { useDebouncedText } from "../lib/hooks";
import type { IgnoredParam } from "../lib/search";
import { combinesTerms } from "../lib/textQuery";
import { type Choices, type Editing, FilterEditor } from "./FilterEditor";

const TYPING_PAUSE_MS = 300;
/** What is typed ends up in the address, and an address has to stay well under what browsers and servers accept. */
const MAX_TEXT_CHARS = 2000;
const TEXT_HELP =
  'Finds traces with a span whose name, input, output or error has all these words, in any order and letter case. ' +
  'OR between words asks for either; AND binds tighter, so a b OR c means (a AND b) OR c. Brackets group. ' +
  'NOT word or -word leaves out spans with that word. "Quotes" keep words next to each other, in that order. ' +
  "A trace is listed when one of its spans holds the whole text: words in different spans do not add up, and NOT leaves out spans, not traces. " +
  'Other punctuation only separates words.';

/** The kinds "Add filter" offers, in its order. */
const ADDABLE: Exclude<FilterKind, "q">[] = ["status", "model", "type", "tag", "root", "date", "tlat", "slat", "tcost", "scost", "score", "where"];
/** Kinds that can be added more than once; the others are edited when already there. */
const REPEATABLE = new Set<FilterKind>(["score", "where"]);

interface Props {
  filters: SearchFilters;
  choices: Choices;
  /** Parameters of the address that could not be read and were left out, with why. */
  ignored: IgnoredParam[];
  /** `typed`: the change comes from typing in the text box. */
  onChange: (next: SearchFilters, typed?: boolean) => void;
  onClear: () => void;
}

/** The free-text box, the active filters as chips, and "Add filter". */
export function FilterBar({ filters, choices, ignored, onChange, onClear }: Props) {
  // The debounced commit runs later; it must add to the filters as they are then, not as they were when typing began.
  const filtersRef = useRef(filters);
  filtersRef.current = filters;
  const [text, setText] = useDebouncedText(filters.q ?? "", (value) => onChange({ ...filtersRef.current, q: value.trim() || undefined }, true), TYPING_PAUSE_MS);
  const [editing, setEditing] = useState<Editing | null>(null);
  const [menuOpen, setMenuOpen] = useState(false);
  const textBox = useRef<HTMLInputElement>(null);
  const chips = chipsOf(filters);
  // Clear also empties what is still being typed, so a pending change cannot bring a filter back.
  const clear = () => {
    setText("");
    setEditing(null);
    onClear();
  };
  const open = (chip: Chip) => {
    setMenuOpen(false);
    if (chip.kind === "q") textBox.current?.focus();
    else setEditing({ kind: chip.kind, index: chip.index });
  };
  const remove = (chip: Chip) => {
    if (chip.kind === "q") setText("");
    setEditing(null);
    onChange(withoutChip(filters, chip));
  };
  const apply = (next: SearchFilters) => {
    setEditing(null);
    onChange(next);
  };

  return (
    <div className="filter-bar" data-testid="search-bar">
      <form className="filter-row" role="search" onSubmit={(event) => event.preventDefault()}>
        <label className={filters.q ? "text-box active" : "text-box"} title={TEXT_HELP}>
          <Search size={14} />
          <input ref={textBox} type="search" value={text} maxLength={MAX_TEXT_CHARS} onChange={(event) => setText(event.target.value)} placeholder='Search text: words, "a phrase", this OR that, -without' aria-label="Text" data-testid="filter-text" />
        </label>
        <AddFilter open={menuOpen} setOpen={setMenuOpen} filters={filters} onPick={(kind) => setEditing({ kind })} />
        <button type="button" className="button" onClick={clear} disabled={chips.length === 0 && text === ""} data-testid="filter-clear">
          <X size={14} /> Clear all
        </button>
      </form>
      {filters.q && combinesTerms(filters.q) ? (
        <p className="filter-help muted text-scope-note" data-testid="text-scope-note">
          Text is matched one span at a time: a trace is listed when one of its spans holds all of it. NOT and -word leave out spans, not traces.
        </p>
      ) : null}
      {chips.length > 0 ? (
        <div className="chip-row" data-testid="filter-chips">
          {chips.map((chip) => (
            <FilterChip key={chip.id} chip={chip} editing={editing !== null && editing.kind === chip.kind && editing.index === chip.index} onOpen={() => open(chip)} onRemove={() => remove(chip)} />
          ))}
        </div>
      ) : null}
      {ignored.length > 0 ? (
        <p className="limit-note" role="status" data-testid="url-ignored">
          Left out of this link: {ignored.map((item) => `${item.param} (${item.reason})`).join("; ")}.
        </p>
      ) : null}
      {editing ? (
        <Popover onClose={() => setEditing(null)}>
          <FilterEditor key={`${editing.kind}:${editing.index ?? "new"}`} editing={editing} filters={filters} choices={choices} onApply={apply} onCancel={() => setEditing(null)} />
        </Popover>
      ) : null}
    </div>
  );
}

/** One active filter: its name and value (click to change it) and a button that removes it. */
export function FilterChip({ chip, editing, onOpen, onRemove }: { chip: Chip; editing?: boolean; onOpen?: () => void; onRemove: () => void }) {
  return (
    <span className={editing ? "filter-chip active editing" : "filter-chip active"} data-testid="filter-chip" data-kind={chip.kind} data-chip={chip.id}>
      <button type="button" className="filter-chip-body" onClick={onOpen} disabled={!onOpen} title={onOpen ? "Change this filter" : undefined} data-testid="chip-open">
        <span className="filter-chip-label">{chip.label}</span>
        <span className="filter-chip-value">{chip.value}</span>
      </button>
      <button type="button" className="filter-chip-remove" onClick={onRemove} aria-label={`Remove filter ${chip.label} ${chip.value}`} title="Remove this filter" data-testid="chip-remove">
        <X size={12} />
      </button>
    </span>
  );
}

interface AddProps {
  open: boolean;
  setOpen: (open: boolean) => void;
  filters: SearchFilters;
  onPick: (kind: Exclude<FilterKind, "q">) => void;
}

/** "Add filter" and its menu of filter kinds; the kinds already in use are marked. */
function AddFilter({ open, setOpen, filters, onPick }: AddProps) {
  const active = new Set(chipsOf(filters).map((chip) => chip.kind));
  const wrapper = useRef<HTMLDivElement>(null);
  return (
    <div className="add-filter" ref={wrapper}>
      <button type="button" className="button" aria-haspopup="menu" aria-expanded={open} onClick={() => setOpen(!open)} data-testid="add-filter">
        <SlidersHorizontal size={14} /> Add filter
      </button>
      {open ? (
        <Popover onClose={() => setOpen(false)} inside={wrapper}>
          <div className="filter-menu" role="menu" data-testid="filter-menu">
            {ADDABLE.map((kind) => (
              <button
                key={kind}
                type="button"
                role="menuitem"
                className={active.has(kind) ? "filter-menu-item active" : "filter-menu-item"}
                onClick={() => {
                  setOpen(false);
                  onPick(kind);
                }}
                data-testid={`add-filter-${kind}`}
                data-active={active.has(kind) ? "true" : "false"}
              >
                {REPEATABLE.has(kind) ? <Plus size={12} /> : <span className={active.has(kind) ? "menu-dot on" : "menu-dot"} />}
                {kind === "where" ? "Custom filter (attribute path)" : KIND_LABELS[kind]}
                {active.has(kind) && !REPEATABLE.has(kind) ? <span className="muted small-note">in use</span> : null}
              </button>
            ))}
          </div>
        </Popover>
      ) : null}
    </div>
  );
}

/** Closes its content on Escape or a click outside it (and outside `inside`, the button that toggles it). */
function Popover({ children, onClose, inside }: { children: ReactNode; onClose: () => void; inside?: RefObject<HTMLElement | null> }) {
  const box = useRef<HTMLDivElement>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  useEffect(() => {
    const onPointer = (event: PointerEvent) => {
      const target = event.target as Node;
      if (box.current?.contains(target) || inside?.current?.contains(target)) return;
      onCloseRef.current();
    };
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") onCloseRef.current();
    };
    // Registered after the click that opened it has finished.
    const timer = window.setTimeout(() => document.addEventListener("pointerdown", onPointer), 0);
    document.addEventListener("keydown", onKey);
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener("pointerdown", onPointer);
      document.removeEventListener("keydown", onKey);
    };
  }, []);
  return (
    <div className="popover" ref={box}>
      {children}
    </div>
  );
}
