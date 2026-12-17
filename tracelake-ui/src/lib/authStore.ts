// Whether the token dialog is open, shared between the API layer (which sees
// the 401) and the dialog component.

export interface AuthState {
  /** The dialog is open. */
  open: boolean;
  /** The server answered 401: a token is required (as opposed to the user opening the dialog). */
  required: boolean;
  /** The dialog is open because a token was sent and the server refused it. */
  rejected: boolean;
  /** The saved token was refused by the server; true until the token changes. */
  refused: boolean;
}

const CLOSED: AuthState = { open: false, required: false, rejected: false, refused: false };
let state: AuthState = CLOSED;
/** The user chose "Not now": do not reopen on every further 401 until they ask or the token changes. */
let snoozed = false;
const listeners = new Set<() => void>();

function set(next: AuthState): void {
  state = next;
  listeners.forEach((listener) => listener());
}

export const authStore = {
  subscribe(listener: () => void): () => void {
    listeners.add(listener);
    return () => listeners.delete(listener);
  },
  getSnapshot(): AuthState {
    return state;
  },
  /** Called when a request came back 401. `hadToken` says whether a token was sent with it. */
  demand(hadToken: boolean): void {
    if (snoozed) {
      if (state.refused !== hadToken) set({ ...state, refused: hadToken });
      return;
    }
    if (state.open && state.required && state.rejected === hadToken && state.refused === hadToken) return;
    set({ open: true, required: true, rejected: hadToken, refused: hadToken });
  },
  /** Called when the user asks to change the token. */
  show(): void {
    snoozed = false;
    set({ open: true, required: false, rejected: false, refused: state.refused });
  },
  /** Closes the dialog after a token was saved or forgotten; the next 401 may open it again. */
  close(): void {
    snoozed = false;
    set(CLOSED);
  },
  /** Closes the dialog because the user does not want to enter a token now. */
  dismiss(): void {
    snoozed = state.required;
    set({ ...CLOSED, refused: state.refused });
  },
  /** For tests: back to the state of a freshly loaded page. */
  reset(): void {
    snoozed = false;
    set(CLOSED);
  },
};
