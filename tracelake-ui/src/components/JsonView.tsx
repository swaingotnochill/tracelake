import { Check, Copy, TriangleAlert } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { byteLength, firstBytes } from "../lib/attributes";
import { copyText } from "../lib/clipboard";
import { bytes, exactCount } from "../lib/format";
import { JsonTree, cutsAnything } from "./JsonTree";

/** A plain text above this many characters starts with only its beginning drawn, until the user asks for all of it. */
const PREVIEW_CHARS = 20_000;
/** A payload whose JSON text is larger than this is never drawn whole... */
export const HUGE_BYTES = 1_048_576;
/** ...only this much of its beginning, as text. */
export const HUGE_SHOWN_BYTES = 65_536;
const COPY_NOTE_MS = 1500;

function render(value: unknown): string {
  if (typeof value === "string") return value;
  return JSON.stringify(value, null, 2) ?? "";
}

const NO_KEYS: ReadonlySet<string> = new Set();

interface Props {
  value: unknown;
  /** What is shown, for the empty note, the copy button and the tree's node keys ("input", "output", "data"). */
  label: string;
  /** Draw everything that would be cut (from the URL, so a reload shows the same). */
  showAll: boolean;
  onShowAll: () => void;
  /** JSON nodes opened or closed by hand (from the URL). */
  toggled?: ReadonlySet<string>;
  onToggle?: (key: string) => void;
}

/**
 * A span's input, output or raw data. JSON is a tree that folds; plain text
 * is text. Copy always copies all of it, whatever is drawn:
 *   - a payload over 1 MB shows its first 64 KB as text, and says so;
 *   - long texts and long lists start cut, with "show all" beside them.
 */
export function JsonView({ value, label, showAll, onShowAll, toggled = NO_KEYS, onToggle }: Props) {
  const text = useMemo(() => render(value), [value]);
  // The size that counts for the 1 MB limit is that of the data as it was sent: its JSON, without the
  // indentation added here, and for a text with its quotes and escapes.
  const jsonSize = useMemo(() => byteLength(JSON.stringify(value) ?? ""), [value]);
  const size = useMemo(() => (typeof value === "string" ? byteLength(value) : jsonSize), [value, jsonSize]);
  const huge = jsonSize > HUGE_BYTES;
  const isText = typeof value === "string";
  const cut = useMemo(() => !huge && !isText && cutsAnything(value), [huge, isText, value]);
  const beginning = useMemo(() => (huge ? firstBytes(text, HUGE_SHOWN_BYTES) : ""), [huge, text]);
  const [copied, setCopied] = useState<"yes" | "failed" | null>(null);
  useEffect(() => {
    if (copied === null) return;
    const timer = window.setTimeout(() => setCopied(null), COPY_NOTE_MS);
    return () => window.clearTimeout(timer);
  }, [copied]);

  if (value === null || value === undefined) {
    return (
      <p className="muted" data-testid="json-empty">
        This span has no {label}.
      </p>
    );
  }
  const truncatedText = isText && !huge && !showAll && text.length > PREVIEW_CHARS;
  const copy = () => void copyText(text).then((done) => setCopied(done ? "yes" : "failed"));
  return (
    <div className="json-view" data-testid="json-view" data-huge={huge ? "true" : "false"}>
      <div className="json-toolbar">
        <span className="muted" data-testid="json-size">
          {isText ? "text" : "JSON"}, {bytes(size)}
        </span>
        <button type="button" className="button small" onClick={copy} data-testid="json-copy" data-copied={copied ?? "no"}>
          {copied === "yes" ? <Check size={13} /> : copied === "failed" ? <TriangleAlert size={13} /> : <Copy size={13} />}{" "}
          {copied === "yes" ? "Copied" : copied === "failed" ? "Could not copy" : "Copy"}
        </button>
      </div>
      {huge ? (
        <>
          <p className="json-note" data-testid="json-huge-note">
            This {label} is {exactCount(jsonSize)} bytes of JSON ({bytes(jsonSize)}), more than 1 MB: only its first {bytes(HUGE_SHOWN_BYTES)} are shown, as text. Copy copies all of it.
          </p>
          <pre>{beginning}</pre>
        </>
      ) : isText ? (
        <pre>{truncatedText ? text.slice(0, PREVIEW_CHARS) : text}</pre>
      ) : (
        <JsonTree value={value} root={label} toggled={toggled} onToggle={onToggle ?? (() => undefined)} full={showAll} />
      )}
      {truncatedText ? (
        <button type="button" className="button" onClick={onShowAll} data-testid="json-show-all">
          Show all {bytes(size)} (the first {bytes(PREVIEW_CHARS)} are shown)
        </button>
      ) : cut && !showAll ? (
        <button type="button" className="button" onClick={onShowAll} data-testid="json-show-all">
          Show everything: long texts and long lists are cut short
        </button>
      ) : null}
    </div>
  );
}
