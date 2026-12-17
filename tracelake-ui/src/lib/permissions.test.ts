import { describe, expect, it } from "vitest";
import { deletePermission } from "./permissions";

describe("deletePermission", () => {
  it("allows a server without tokens, the admin token, and a write token of the tenant", () => {
    expect(deletePermission({ auth: "none", tenant_id: null, can_write: true }, undefined, "acme").allowed).toBe(true);
    expect(deletePermission({ auth: "admin", tenant_id: null, can_write: true }, undefined, "acme").allowed).toBe(true);
    expect(deletePermission({ auth: "tenant", tenant_id: "acme", can_write: true }, undefined, "acme").allowed).toBe(true);
  });

  it("refuses a read-only token, and says so", () => {
    const permission = deletePermission({ auth: "tenant", tenant_id: "acme", can_write: false }, undefined, "acme");
    expect(permission.allowed).toBe(false);
    expect(permission.note).toBe("Read-only token: cannot delete");
    expect(permission.reason).toContain("write token for acme");
  });

  it("refuses a token of another tenant, even one that may write", () => {
    const permission = deletePermission({ auth: "tenant", tenant_id: "globex", can_write: true }, undefined, "acme");
    expect(permission.allowed).toBe(false);
    expect(permission.note).toContain("another tenant");
    expect(permission.reason).toContain("globex");
  });

  it("waits while the answer is loading, and asks for a token after a 401", () => {
    expect(deletePermission(undefined, undefined, "acme")).toMatchObject({ allowed: false });
    expect(deletePermission(undefined, undefined, "acme").note).toBeUndefined();
    expect(deletePermission(undefined, "unauthorized", "acme")).toMatchObject({ allowed: false, note: "Token needed to delete" });
  });

  it("leaves the decision to the delete itself when the server cannot say (an older server, a failure)", () => {
    expect(deletePermission(undefined, "not_found", "acme").allowed).toBe(true);
    expect(deletePermission(undefined, "server", "acme").allowed).toBe(true);
    expect(deletePermission(undefined, "offline", "acme").allowed).toBe(true);
  });
});
