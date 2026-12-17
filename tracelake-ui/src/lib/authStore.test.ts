import { beforeEach, describe, expect, it } from "vitest";
import { authStore } from "./authStore";

beforeEach(() => authStore.reset());

describe("authStore", () => {
  it("opens when the server asks for a token", () => {
    authStore.demand(false);
    expect(authStore.getSnapshot()).toEqual({ open: true, required: true, rejected: false, refused: false });
  });

  it("says the saved token was refused when a request that carried one got 401", () => {
    authStore.demand(true);
    expect(authStore.getSnapshot()).toEqual({ open: true, required: true, rejected: true, refused: true });
  });

  it("stays closed after 'Not now' however many further 401s arrive, but remembers the refusal", () => {
    authStore.demand(true);
    authStore.dismiss();
    authStore.demand(true);
    authStore.demand(true);
    expect(authStore.getSnapshot()).toEqual({ open: false, required: false, rejected: false, refused: true });
  });

  it("opens again when the user asks, and a later 401 may turn it into a demand", () => {
    authStore.demand(true);
    authStore.dismiss();
    authStore.show();
    expect(authStore.getSnapshot()).toEqual({ open: true, required: false, rejected: false, refused: true });
    authStore.demand(true);
    expect(authStore.getSnapshot()).toEqual({ open: true, required: true, rejected: true, refused: true });
  });

  it("forgets the refusal once the token changes", () => {
    authStore.demand(true);
    authStore.close();
    expect(authStore.getSnapshot()).toEqual({ open: false, required: false, rejected: false, refused: false });
  });

  it("cancelling a dialog the user opened does not silence later demands", () => {
    authStore.show();
    authStore.dismiss();
    authStore.demand(false);
    expect(authStore.getSnapshot().open).toBe(true);
  });

  it("tells subscribers only when something changed", () => {
    let calls = 0;
    const stop = authStore.subscribe(() => {
      calls += 1;
    });
    authStore.demand(false);
    authStore.demand(false);
    authStore.demand(false);
    stop();
    authStore.demand(true);
    expect(calls).toBe(1);
  });
});
