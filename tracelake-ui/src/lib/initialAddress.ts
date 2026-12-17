// The address the page was opened with. The router tidies the address as it
// loads (what it cannot read is dropped from it), so what a hand-edited link
// held has to be kept from before, to say what was left out.

let initial: { pathname: string; search: string } | null = null;

/** Keeps the address as it is now; called once, before the router starts. */
export function rememberInitialAddress(): void {
  initial = { pathname: window.location.pathname, search: window.location.search };
}

/** The query string the page was opened with, when the page is still at the same path; else null. */
export function initialSearchAt(pathname: string): string | null {
  return initial && initial.pathname === pathname ? initial.search : null;
}
