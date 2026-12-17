// Whether the token in use may delete a trace of a tenant, and how to say so.

import type { ErrorKind } from "../api/client";
import type { Whoami } from "../api/types";

export interface DeletePermission {
  allowed: boolean;
  /** A few words shown beside the disabled button; absent when deleting is allowed. */
  note?: string;
  /** The full explanation, for the tooltip and for screen readers. */
  reason: string;
}

/**
 * What GET /v1/whoami says about deleting a trace of `tenant`. `whoami` is
 * undefined while it loads or when it failed; `failure` is then the kind of
 * failure, or undefined while still loading. A server that cannot answer the
 * question (an older one without /v1/whoami, or any other failure but 401)
 * leaves the button usable: its answer to the delete itself decides.
 */
export function deletePermission(whoami: Whoami | undefined, failure: ErrorKind | "unknown" | undefined, tenant: string): DeletePermission {
  if (whoami) {
    if (whoami.auth === "tenant" && whoami.tenant_id !== tenant) {
      return { allowed: false, note: `Token of another tenant: cannot delete`, reason: `The token in use belongs to tenant ${whoami.tenant_id ?? "?"}. Deleting a trace of ${tenant} needs a write token for ${tenant}, or the admin token.` };
    }
    if (!whoami.can_write) {
      return { allowed: false, note: "Read-only token: cannot delete", reason: `The token in use may only read. Deleting a trace needs a write token for ${tenant}, or the admin token.` };
    }
    return { allowed: true, reason: "Removes this trace from the server, for everyone" };
  }
  if (failure === undefined) return { allowed: false, reason: "Checking what the token in use may do…" };
  if (failure === "unauthorized") return { allowed: false, note: "Token needed to delete", reason: "This server only lets a write token or the admin token delete a trace. Enter one with “Token” in the top bar." };
  return { allowed: true, reason: "Removes this trace from the server, for everyone" };
}
