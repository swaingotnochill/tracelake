// The test and expect every spec imports, with the harness's extras:
//   state        what global-setup started and the expected answers per corpus
//   snap(name)   a full-page screenshot at e2e/screenshots/<name>.png
//   pageIssues   uncaught exceptions and console errors; any that was not
//                expected fails the test
// and helpers that make the API fail on purpose: failApi, holdApi, restoreApi.
import fs from "node:fs";
import path from "node:path";
import { test as base, expect, type Page, type PageScreenshotOptions, type Route } from "@playwright/test";
import { screenshotsDir } from "./harness/paths";
import { readState, type E2EState } from "./harness/state";

export { expect };
export type { E2EState };

export interface PageIssue {
  kind: "uncaught exception" | "console error";
  text: string;
  /** Where the browser says it came from, when it says. */
  url?: string;
}

/** What the page complained about during one test. */
export class PageIssues {
  /** Everything seen, expected or not. */
  readonly all: PageIssue[] = [];
  private readonly allowed: (string | RegExp)[] = [];
  private readonly failedUrls = new Set<string>();

  /**
   * Marks issues as expected: a test that provokes an error on purpose names
   * it here, by a piece of its text or its URL. Applies to issues already
   * seen and to later ones.
   */
  allow(...patterns: (string | RegExp)[]): void {
    this.allowed.push(...patterns);
  }

  /** Called by failApi: the browser logs every failed request as a console error. */
  expectFailedRequest(url: string): void {
    this.failedUrls.add(url);
  }

  record(issue: PageIssue): void {
    this.all.push(issue);
  }

  /** Throws when the page reported anything that was not expected. The `page` fixture calls this after every test. */
  assertNone(): void {
    const unexpected = this.unexpected();
    if (unexpected.length === 0) return;
    const list = unexpected.map((issue) => `  - ${issue.kind}: ${issue.text}${issue.url ? ` (${issue.url})` : ""}`).join("\n");
    throw new Error(
      `The page reported ${unexpected.length} unexpected error(s):\n${list}\n` +
        "If the test provokes them on purpose, name them with pageIssues.allow(...).",
    );
  }

  unexpected(): PageIssue[] {
    return this.all.filter((issue) => {
      if (issue.kind === "console error" && issue.url && this.failedUrls.has(issue.url) && issue.text.startsWith("Failed to load resource")) {
        return false;
      }
      const haystack = `${issue.text} ${issue.url ?? ""}`;
      return !this.allowed.some((pattern) => (typeof pattern === "string" ? haystack.includes(pattern) : pattern.test(haystack)));
    });
  }
}

export type Snap = (name: string, options?: Omit<PageScreenshotOptions, "path">) => Promise<string>;

interface Options {
  /**
   * True by default: a test fails when its page throws an uncaught exception
   * or logs a console error that was not expected. Turn it off for a whole
   * file or describe block with `test.use({ failOnPageErrors: false })`;
   * to expect one particular error, prefer `pageIssues.allow(...)`.
   */
  failOnPageErrors: boolean;
}

interface Fixtures {
  pageIssues: PageIssues;
  snap: Snap;
}

interface WorkerFixtures {
  state: E2EState;
}

const issuesByPage = new WeakMap<Page, PageIssues>();
/** Screenshot name to the test that took it, to catch two tests sharing a name. */
const snapOwners = new Map<string, string>();
const SNAP_NAME = /^[a-z0-9][a-z0-9-]*(\/[a-z0-9][a-z0-9-]*)*$/;

export const test = base.extend<Options & Fixtures, WorkerFixtures>({
  failOnPageErrors: [true, { option: true }],

  state: [
    async ({}, use) => {
      await use(readState());
    },
    { scope: "worker" },
  ],

  pageIssues: async ({}, use) => {
    await use(new PageIssues());
  },

  page: async ({ page, pageIssues, failOnPageErrors }, use) => {
    issuesByPage.set(page, pageIssues);
    page.on("pageerror", (error) => pageIssues.record({ kind: "uncaught exception", text: error.stack ?? error.message }));
    page.on("console", (message) => {
      if (message.type() !== "error") return;
      pageIssues.record({ kind: "console error", text: message.text(), url: message.location().url || undefined });
    });

    await use(page);

    if (failOnPageErrors) pageIssues.assertNone();
  },

  snap: async ({ page }, use, testInfo) => {
    await use(async (name, options = {}) => {
      if (!SNAP_NAME.test(name)) {
        throw new Error(`snap("${name}"): use lower-case letters, digits and dashes, with "/" for folders`);
      }
      const owner = snapOwners.get(name);
      if (owner !== undefined && owner !== testInfo.testId) {
        throw new Error(`snap("${name}"): another test already saved a screenshot under this name`);
      }
      snapOwners.set(name, testInfo.testId);

      const file = path.join(screenshotsDir, `${name}.png`);
      await fs.promises.mkdir(path.dirname(file), { recursive: true });
      await page.evaluate(() => document.fonts.ready.then(() => undefined));
      await page.screenshot({ fullPage: true, animations: "disabled", caret: "hide", ...options, path: file });
      await testInfo.attach(name, { path: file, contentType: "image/png" });
      return file;
    });
  },
});

// ---------------------------------------------------------------------------
// Making the API fail on purpose

export type FailStatus = 401 | 403 | 404 | 429 | 500 | 503 | 504;

/** Error text per status; where the server has its own wording, this is it. */
const DEFAULT_MESSAGE: Record<FailStatus, string> = {
  401: "unauthorized",
  403: "forbidden",
  404: "not found",
  429: "too many concurrent queries for tenant",
  500: "internal error",
  503: "service unavailable",
  504: "query timed out",
};

interface Match {
  /** Which requests: a glob ("**\/v1/traces/search") or a regular expression on the URL, as in page.route. */
  match: string | RegExp;
  /** Only requests with this HTTP method; any method when left out. */
  method?: "GET" | "POST" | "PUT" | "DELETE";
}

export interface ApiFailure extends Match {
  /** The HTTP status to answer with, or "offline" to drop the connection as if the server were down. */
  status: FailStatus | "offline";
  /** Fail only the first N matching requests and let later ones through. All of them when left out. */
  times?: number;
  /** The text of the {"error": ...} body. */
  message?: string;
  /**
   * "json" (the default) answers {"error": message} like the server's handlers do.
   * "empty" answers with no body at all, like the server's own 401 and 403.
   */
  body?: "json" | "empty";
}

export interface ApiFault {
  /** How many requests it has failed so far. */
  readonly hits: number;
}

export interface ApiHold {
  /** How many requests are waiting or were let go. */
  readonly hits: number;
  /** Lets the waiting requests, and every later one, through to the server. */
  release(): void;
}

interface Installed {
  match: string | RegExp;
  handler: (route: Route) => Promise<void>;
  release?: () => void;
}

const installedByPage = new WeakMap<Page, Installed[]>();

async function install(page: Page, entry: Installed): Promise<void> {
  const installed = installedByPage.get(page) ?? [];
  installedByPage.set(page, installed);
  installed.push(entry);
  await page.route(entry.match, entry.handler);
}

/**
 * Makes matching API requests fail from now on, without touching the server.
 * The browser's own "Failed to load resource" console line for these requests
 * counts as expected; anything else the page logs as an error still fails the test.
 */
export async function failApi(page: Page, failure: ApiFailure): Promise<ApiFault> {
  const fault = { hits: 0 };
  const handler = async (route: Route): Promise<void> => {
    const request = route.request();
    const spent = failure.times !== undefined && fault.hits >= failure.times;
    if (spent || (failure.method !== undefined && request.method() !== failure.method)) {
      await route.fallback();
      return;
    }
    fault.hits++;
    issuesByPage.get(page)?.expectFailedRequest(request.url());
    if (failure.status === "offline") {
      await route.abort("connectionrefused");
    } else if (failure.body === "empty") {
      await route.fulfill({ status: failure.status, body: "" });
    } else {
      const error = failure.message ?? DEFAULT_MESSAGE[failure.status];
      await route.fulfill({ status: failure.status, contentType: "application/json", body: JSON.stringify({ error }) });
    }
  };
  await install(page, { match: failure.match, handler });
  return fault;
}

/**
 * Keeps matching requests waiting until release() is called, so a loading
 * state can be looked at and photographed without racing the server.
 */
export async function holdApi(page: Page, held: Match): Promise<ApiHold> {
  let open = false;
  let hits = 0;
  let letGo: () => void = () => {};
  const gate = new Promise<void>((resolve) => (letGo = resolve));
  const release = (): void => {
    open = true;
    letGo();
  };
  const handler = async (route: Route): Promise<void> => {
    if (!open && (held.method === undefined || route.request().method() === held.method)) {
      hits++;
      await gate;
    }
    // The page may be gone by the time a held request is let go.
    await route.fallback().catch(() => undefined);
  };
  await install(page, { match: held.match, handler, release });
  return {
    get hits() {
      return hits;
    },
    release,
  };
}

/** Removes everything failApi and holdApi installed on this page; held requests are let go. */
export async function restoreApi(page: Page): Promise<void> {
  const installed = installedByPage.get(page) ?? [];
  installedByPage.delete(page);
  for (const entry of installed) {
    entry.release?.();
    await page.unroute(entry.match, entry.handler);
  }
}
