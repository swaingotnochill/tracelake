/**
 * Copies text to the clipboard and says whether it worked. The modern API only
 * exists on https and on localhost; on a plain-http address the older
 * selection-based way is used instead.
 */
export async function copyText(text: string): Promise<boolean> {
  if (window.isSecureContext && navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Permission refused or the document lost focus: try the older way.
    }
  }
  const focused = document.activeElement;
  const area = document.createElement("textarea");
  area.value = text;
  area.setAttribute("readonly", "");
  area.style.position = "fixed";
  area.style.opacity = "0";
  // Inside an open modal dialog only the dialog's own content can take the selection.
  const host = document.querySelector("dialog[open]") ?? document.body;
  host.appendChild(area);
  area.select();
  let copied = false;
  try {
    copied = document.execCommand("copy");
  } catch {
    copied = false;
  }
  area.remove();
  // Selecting the text took the keyboard focus; give it back to the button that was pressed.
  if (focused instanceof HTMLElement) focused.focus();
  return copied;
}
