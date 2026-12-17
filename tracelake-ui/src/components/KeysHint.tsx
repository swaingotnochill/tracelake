import { Keyboard } from "lucide-react";
import { useEffect, useRef, useState } from "react";

/**
 * The keyboard shortcuts of a page, behind a small "Keys" button. While the
 * list is open the page's keys are held back; Esc, the button, or a click
 * elsewhere closes it.
 */
export function KeysHint({ keys, note }: { keys: [string, string][]; note: string }) {
  const box = useRef<HTMLDetailsElement>(null);
  const [open, setOpen] = useState(false);
  useEffect(() => {
    if (!open) return;
    const onPointer = (event: PointerEvent) => {
      if (box.current && !box.current.contains(event.target as Node)) box.current.open = false;
    };
    document.addEventListener("pointerdown", onPointer);
    return () => document.removeEventListener("pointerdown", onPointer);
  }, [open]);
  return (
    <details className="keys-hint popup" ref={box} onToggle={(event) => setOpen(event.currentTarget.open)} data-testid="keys-hint">
      <summary className="button subtle" title="Keyboard shortcuts of this page" aria-label="Keys">
        <Keyboard size={14} /> <span className="wide-only">Keys</span>
      </summary>
      <dl className="keys-list" data-testid="keys-list">
        {keys.map(([key, what]) => (
          <div key={key}>
            <dt>
              <kbd>{key}</kbd>
            </dt>
            <dd>{what}</dd>
          </div>
        ))}
        <p className="muted">{note}</p>
      </dl>
    </details>
  );
}
