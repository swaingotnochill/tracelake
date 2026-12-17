import { useQueryClient } from "@tanstack/react-query";
import { KeyRound } from "lucide-react";
import { type FormEvent, type SyntheticEvent, useEffect, useRef, useState, useSyncExternalStore } from "react";
import { getToken, setToken } from "../api/client";
import { authStore } from "../lib/authStore";

/** Asks for the server's token. Opens by itself when the server answers 401. */
export function TokenDialog() {
  const auth = useSyncExternalStore(authStore.subscribe, authStore.getSnapshot);
  return auth.open ? <OpenTokenDialog required={auth.required} rejected={auth.rejected} /> : null;
}

/**
 * Mounted only while the dialog is open, so the field starts empty each time
 * it opens and keeps what is typed for as long as it stays open, whatever the
 * requests in the background answer meanwhile.
 */
function OpenTokenDialog({ required, rejected }: { required: boolean; rejected: boolean }) {
  const queryClient = useQueryClient();
  const [value, setValue] = useState("");
  const dialog = useRef<HTMLDialogElement>(null);
  const hasToken = getToken() !== null;

  // A modal <dialog> keeps Tab inside it and makes the page behind inert.
  // Focus goes back to where it was (the "Token" button, usually) on closing.
  useEffect(() => {
    const opener = document.activeElement;
    const element = dialog.current;
    if (element && !element.open) element.showModal();
    return () => {
      element?.close();
      if (opener instanceof HTMLElement && opener.isConnected) opener.focus();
    };
  }, []);

  const retryEverything = () => {
    authStore.close();
    void queryClient.invalidateQueries();
  };
  const save = (event: FormEvent) => {
    event.preventDefault();
    const token = value.trim();
    if (!token) return;
    setToken(token);
    retryEverything();
  };
  const forget = () => {
    setToken(null);
    retryEverything();
  };
  // Escape: the same as "Not now" / "Cancel".
  const cancel = (event: SyntheticEvent) => {
    event.preventDefault();
    authStore.dismiss();
  };

  return (
    <dialog ref={dialog} className="modal" aria-labelledby="token-title" onCancel={cancel} data-testid="token-dialog">
      <form onSubmit={save}>
        <h2 id="token-title">
          <KeyRound size={18} /> {required ? "This server needs a token" : "Server token"}
        </h2>
        {required && rejected ? (
          <p className="modal-warning" data-testid="token-rejected">
            The server did not accept the token that is saved here (401). Check it and try again.
          </p>
        ) : null}
        <p>
          {required
            ? "The TraceLake server answered 401: it only serves requests that carry a token. Paste an admin token or a tenant token."
            : "Paste an admin token or a tenant token. Leave it as it is to keep the current one."}{" "}
          The token is kept in this browser only and is never put in the address bar.
        </p>
        <label htmlFor="token-input">Token</label>
        <input
          id="token-input"
          type="password"
          autoComplete="off"
          value={value}
          onChange={(event) => setValue(event.target.value)}
          placeholder={hasToken ? "A token is saved; paste a new one to replace it" : "Paste the token"}
          data-testid="token-input"
        />
        <div className="modal-actions">
          {hasToken ? (
            <button type="button" className="button" onClick={forget} data-testid="token-forget">
              Forget saved token
            </button>
          ) : null}
          <span className="spacer" />
          <button type="button" className="button" onClick={() => authStore.dismiss()} data-testid="token-cancel">
            {required ? "Not now" : "Cancel"}
          </button>
          <button type="submit" className="button primary" disabled={value.trim() === ""} data-testid="token-save">
            Save and retry
          </button>
        </div>
      </form>
    </dialog>
  );
}
