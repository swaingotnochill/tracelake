# End-to-end tests

Playwright drives the built viewer in a real Chrome against real `tracelake-server`
processes filled with generated traces. Everything is local to `tracelake-ui`:
`@playwright/test` is a dev dependency, and the browser is the Chrome already
installed on the machine (Playwright's own browser download is not used).

## Running

```bash
cd tracelake-ui
npm install                                  # once
npx playwright test                          # everything
npx playwright test e2e/harness.spec.ts      # only the harness's own checks
npx playwright test -g "big-5000"            # tests whose title matches
npx playwright show-report                   # the HTML report of the last run
```

A run does this before the first test (`global-setup.ts`):

1. Builds the viewer (`npm run build`) and the two binaries
   (`cargo build --release -p tracelake-server -p tracelake-gen`, using rustup's cargo
   from `~/.cargo/bin`, into `CARGO_TARGET_DIR` when it is set). A binary named by
   `E2E_SERVER_BIN` or `E2E_GEN_BIN` is used as it is and not built.
2. Prepares six corpora under `e2e/.cache/corpora`:

   | Namespace | What | Size |
   |-----------|------|------|
   | `acme/synthetic` | `tracelake-gen --traces 10000 --twins 20 --seed 42` | 10,060 traces, 112,030 spans |
   | `acme/small` | `--namespace small --traces 200 --seed 7 --shape support` | 200 traces, 2,254 spans |
   | `globex/prod` | `--tenant globex --namespace prod --traces 500 --seed 11` | 500 traces, 5,621 spans |
   | `acme/twins` | `--namespace twins --traces 0 --twins 100 --seed 2026` | 300 traces (100 twin groups), 3,130 spans |
   | `acme/edge` | built by `harness/edge-corpus.ts` | 7 traces, 5,030 spans |
   | odd (6 tenants, 50 namespaces) | built by `harness/odd-corpus.ts` | 62 traces, 7,211 spans |

   The edge corpus holds the awkward cases: `big-5000` (exactly 5,000 spans, six levels
   deep), `orphans` (three spans whose parent does not exist), `two-roots`,
   `huge-payload` (one 300 KB output), `trace ünï cödé 1` (spaces and accents in the id),
   `html-names` (a span named `<b>bold</b> & co`, script tags in names and payloads) and
   `unfinished` (spans without an end time, a custom span type).

   The odd corpus is everything that is hard on a viewer rather than on a database.
   Tenant `tén ant #1?&+%`, namespace `n s%20#?&+=ü` and trace `tr #?%&+= é 100%25 😀`
   hold spans with ids such as `sp ?x=1&y=2`, `100%`, `a+b`, `null`, `"q"`, `%41`, `x#frag`
   and `{}`. `acme/odd` has the same trace again and: `deep-80` (a chain 80 levels
   deep), `wide-7000` (7,000 spans under 71 parents), `long-things` (a 408-character
   name, a 17,400-character error, 40 tags, a 2 MB input, an empty span name, payloads
   that are `0`, `false` and `""`), `time-odd` (a child that starts before its parent, a
   span that ends before it starts, one that runs three days, one that never ends),
   `only-timeout`, `status-error-no-text`, `ok-with-error-text`, `cycle` (spans that are
   each other's parent), `many-models` (25 models), a 275-character trace id,
   `trace.with.dots.json` and a trace called `assets`. Tenant `many` has 45 namespaces;
   one tenant and namespace are about 70 characters long; tenant `assets` has a
   namespace `index.html`; and `日本語テナント` / `مساحة` / `трейс` are not Latin at all.
3. Starts the **main server** on `127.0.0.1:18170`: no authentication, the five corpora above the odd one,
   the viewer at `/ui`.
4. Starts the **auth server** on `127.0.0.1:18171`: admin token `e2e-admin-token`, tenant
   tokens `e2e-acme-read` (tenant `acme`, read only) and `e2e-acme-write` (tenant `acme`,
   read and write), holding `acme/small` and `globex/prod`.
5. Starts the **odd server** on `127.0.0.1:18172`: no authentication, only the odd
   corpus, the viewer at `/ui`. It is separate so that the tenants and counts the other
   specs rely on on the main server never change.
6. Writes `e2e/.cache/state.json`: addresses, tokens, and the expected answers for each
   corpus (counts, sample trace ids, twin groups, ready-made search filters with their
   match counts; for the odd corpus every trace with its span count and status, under
   `state.odd`). Specs read it through the `state` fixture; `harness/state.ts` describes
   every field.

After the last test `global-teardown.ts` stops the three servers. If a run is killed
before that, the next run finds the servers it left (`e2e/.cache/servers.json`) and
stops them first. It never stops a process it did not start; if something else holds a
port, the run fails and says so.

## How long setup takes

Measured on a 4-core desktop with release binaries, while other builds were running:

| Step | Time |
|------|------|
| First run: generate the corpora | 5 to 9 s |
| First run: post 125,000 spans to the main server | 13 to 14 s |
| First run: compact them | 16 to 18 s |
| First run: fill the auth server | 2 to 3 s |
| First run in total, builds not counted | 37 to 43 s |
| Later runs, builds not counted: corpora and data folders are reused | under 1 s |
| `npm run build` | 7 to 8 s |
| `cargo build --release`, nothing changed | 3 s |
| `cargo build --release`, after a change to the Rust sources | about 5 minutes |
| `cargo build --release`, from nothing | 38 minutes |

So a later run starts its first test after about 12 s, or under a second with
`E2E_SKIP_BUILD=1`.

Corpora are regenerated when the generator's flags or its binary change. A server's
data folder is filled again only when the generated spans themselves differ, so
rebuilding the generator without changing its output does not cost a new ingest.
Tests that write to a server leave their spans in its cached data folder for later runs.

## Settings

| Variable | Default | Meaning |
|----------|---------|---------|
| `E2E_SKIP_BUILD=1` | off | use `dist` and the release binaries as they are |
| `E2E_SERVER_BIN` | `<target>/release/tracelake-server` | a `tracelake-server` built elsewhere (another branch, another target folder); used as it is, never rebuilt |
| `E2E_GEN_BIN` | `<target>/release/tracelake-gen` | the same for `tracelake-gen` |
| `CARGO_TARGET_DIR` | `target` in the repository | where the release binaries are built and looked for (`<target>` above) |
| `E2E_PORT` | 18170 | main server port |
| `E2E_AUTH_PORT` | 18171 | auth server port |
| `E2E_ODD_PORT` | 18172 | odd server port |
| `E2E_CACHE_DIR` | `e2e/.cache` | where corpora, data folders, logs and `state.json` go |
| `E2E_DIST_DIR` | `dist` | a built viewer to serve at `/ui` instead of `tracelake-ui/dist`; it is used as it is, never rebuilt |
| `E2E_SCREENSHOTS_DIR` | `e2e/screenshots` | where `snap()` saves its pictures |
| `CHROME_PATH` | newest Chrome under `~/.cache/puppeteer/chrome` or `/home/claude/.cache/puppeteer/chrome` | the browser to launch |
| `CI` | unset | when set: one worker instead of two, `test.only` is an error |

Two runs cannot share a cache folder or ports. To run a second one at the same time,
give it its own:
`E2E_CACHE_DIR=/tmp/e2e-2 E2E_PORT=18180 E2E_AUTH_PORT=18181 E2E_ODD_PORT=18182 npx playwright test`.

## What is tested where

| Spec | What it covers | Screenshots under `e2e/screenshots/` |
|------|----------------|--------------------------------------|
| `sidebar.spec.ts` | tenants and namespaces with span counts and last write times, checked row by row against `GET /v1/namespaces`; empty and loading states; a new write showing up | `sidebar/` |
| `search.spec.ts` | the 10k-trace list: the first page and its total, status, model (from the schema), text and time range and their combination, Clear, loading states, typing, text pasted from logs, status icons, the "written to since loaded" note and Refresh, another time zone; choosing a result with `j` / `k` / the arrow keys, `Enter` to open it and `Esc` back to it | `search/` |
| `search-filters.spec.ts` | filters as chips (add, change, remove, highlighted, marked in the menu), every filter kind, the model / span type / tag / score dropdowns from the schema, the custom filter with every operator and every scope, the "no results" display, a whole view through reload and a pasted link | `search/` |
| `search-sort.spec.ts` | sorting by each column both ways (and by one score name), empty values last, infinite scroll by cursor through all 10,060 traces without repeats or gaps, a failed page retried, totals (exact and 10,000+), free text with AND / OR / quotes, highlighted matches, previews cut at 512 bytes | `search/` |
| `trace.spec.ts` | the span tree (icons per type, colours per status, folding, keyboard), the detail panel (error, model, tokens, cost, input, output), the waterfall (every bar against the span's times), zooming the waterfall (a drag over the bars or the ruler, the band while dragging, the zoomed ruler, bars cut at an edge or wholly outside checked against the span's times, zooming in again, Back, Zoom out, double-click, `0`, a click or a tiny drag still selecting, Esc dropping a drag, frames while dragging over 5,000 spans), a 5,000-span trace, awkward traces | `trace/`, `big-trace/`, `awkward/` |
| `url.spec.ts` | a pasted link opens the same view: one test or more per URL parameter (the waterfall's `zoom` and `critical=off` among them) | `url/` |
| `position.spec.ts` | list positions and "Show all" in the URL: reload, pasted link, Results, Back | `url/` |
| `errors.spec.ts` | server down, 401, 403, 429, 504, 500, 503 on the sidebar, the search page and the trace page, each with Retry; 400, 404, an unknown page, answers that are not JSON or not the expected JSON, a drawing bug, no answer for a minute; the token dialog | `errors/`, `token/` |
| `copy.spec.ts` | the Copy button with and without the browser's clipboard API | `trace/` |
| `layout.spec.ts` | windows of 800, 1024 and 1920 pixels | `layout/` |
| `panes.spec.ts` | dragging the handles between the sidebar, the span list and the detail panel, by mouse and keyboard, and the sizes surviving a reload | `layout/` |
| `odd.spec.ts` | the odd corpus: ids made of URL syntax, names that look like files, 45 namespaces, long names, status corner cases, an 80-level chain, 7,000 spans, impossible times, a parent cycle | `awkward/`, `sidebar/`, `search/`, `layout/` |
| `compare.spec.ts` | comparing two traces: the tick boxes of the results (two at most, in the address, through scrolling, filters and a reload), the comparison page's rows checked cell by cell against the two traces, the first difference marked and scrolled to on twin pairs (the button that brings it back is tested on the twin pair whose first difference lies furthest down, in a window made low enough that it is out of view at the top, whatever the window size), only differences, next / previous, `Enter` into the details and `Esc` back to the results, the details (fields, line differences, folding, an extra call among calls of one name, a span that has not finished, a payload over 1 MB cut to 64 KB and one under 1 MB shown whole), spans whose parent was not received, choosing and swapping traces, a missing trace and a failing server, the whole way from a trace page ("Compare with…", pick, first difference) and back (each trace, each span selected on its trace page), two 2,001-span traces and the 5,000-span trace (time to draw, scrolling), awkward ids, a narrow window. Writes its own traces to `acme/e2e-compare` | `compare/` |
| `compare-twins.spec.ts` | no browser: every twin group of `acme/twins` (100) and `acme/synthetic` (20) is read from the server and compared by `src/lib/compare.ts`; the first difference must be the failing span of the failing twin and the extra call of the retry twin, 100 of 100, and in a retry twin the extra call must be the only span without a partner (the call it repeats paired with itself, one place further down) | |
| `live.spec.ts` | a trace that grows while it is open | |
| `debug.spec.ts` | debugging on the trace page: the "Parent not received" group (tree, waterfall, folded, under "find"); span details (every field, the attributes table and its filter, input and output as a JSON tree, long texts and lists cut short, a payload over 1 MB cut to 64 KB with Copy copying all, a 150,000-entry payload that "Show everything" must not stall on); previous / next error, slowest and most costly span, the keys j k e Shift+E s / Enter Esc (Esc closing the Keys list or a dialog first), the "Keys" list; the critical path (the debugging trace, where a span whose parent was not received ran before the root; a trace with spans side by side: the marked rows, the marks under the bars checked against the times, the line that says what it covers, turning it off, folded spans and "find", the 5,000-span trace against an independent reading of the rule, and the time to work it out); the summary and the per-model table with error messages; deleting a trace (no tokens, read-only token, write token, admin token, another tenant's token, a 403, a server without `/v1/whoami`) and the trace being gone from the results and "not found" at its link; "Compare with…"; a 2,000-span trace opening in under a second (median of five fresh loads) and scrolling smoothly | `debug/` |
| `same-origin.spec.ts` | the app requests nothing outside its own server, and the built files name no outside address | |
| `harness.spec.ts` | the harness itself: corpora, servers, the installed Chrome, the fixtures | |

### Traces the specs write themselves

`debug.spec.ts` (like `live.spec.ts`) posts its own traces, built by
`harness/debug-corpus.ts`, into namespaces of their own, so the corpora above and their
counts never change: `acme/e2e-debug` on the main server (one 16-span trace with every
debugging case: failed calls of three models, a timeout without text, two spans whose
parent was never sent, a deep payload, a 1.2 MB output; a 10-span trace whose spans partly run side by side, for the critical path; one 2,000-span trace; a span with 150,000 input entries) and
`acme/e2e-delete` on the main and the auth server (three-span traces to delete). `trace.spec.ts` writes a 1 ms trace to `acme/e2e-zoom` (and removes it). Trace
ids carry the time of the run, and each spec deletes what it wrote; the namespaces
themselves stay in the sidebar with 0 spans.

The 2,000-span test measures, in the browser's own clock, from the start of the
navigation to the first span rows being in the page, painted, and the page free for
input again, over five loads in fresh browser contexts (nothing cached), and fails when
the median is over one second. Measured here (4 cores, software rendering): median
0.5 s; the numbers of a run are in the report as a "timing" annotation.

## Where things go

| Path | What | In git |
|------|------|--------|
| `e2e/screenshots/<name>.png` | one picture per `snap("<name>")`, overwritten on every run | no |
| `e2e/.cache/` | corpora, server data, `logs/server-main.log`, `logs/server-auth.log`, `state.json` | no |
| `test-results/` | Playwright's trace and screenshot for each failed test | no |
| `playwright-report/` | the HTML report | no |

None of these folders is in git (`tracelake-ui/.gitignore` lists them all), so the
screenshots exist only after a run on this machine.

To start from nothing: `rm -rf e2e/.cache` (while no run is going). To refill only the
servers: `rm -rf e2e/.cache/data`. A screenshot whose test was renamed or removed stays
in `e2e/screenshots` until it is deleted by hand.

## Checking that a test can fail

A test is only worth having if it fails when the viewer is wrong. To try one against a
deliberately broken viewer without touching the real one:

```bash
# 1. Copy the app (not node_modules, dist or e2e), break the copy, and build it.
mkdir -p /tmp/broken && cp -r src public index.html package.json tsconfig.json vite.config.ts /tmp/broken/
ln -s "$PWD/node_modules" /tmp/broken/node_modules
#    ...edit something under /tmp/broken/src...
(cd /tmp/broken && npx vite build)

# 2. Run the test against that build, with its own ports, cache and screenshot folder.
E2E_SKIP_BUILD=1 E2E_DIST_DIR=/tmp/broken/dist E2E_SCREENSHOTS_DIR=/tmp/broken/shots \
  E2E_CACHE_DIR=/tmp/e2e-2 E2E_PORT=18180 E2E_AUTH_PORT=18181 E2E_ODD_PORT=18182 \
  npx playwright test e2e/trace.spec.ts -g "has its own icon"
```

The test should fail there and pass without `E2E_DIST_DIR`. Every server of the run
serves the build named by `E2E_DIST_DIR`; the tests themselves are the ones in `e2e/`.

## Expected answers: the oracle

The search specs do not take the server's word for what a search should return.
`harness/oracle.ts` works it out from the corpus's own spans (`spans.jsonl`, or the batch
files of a hand-built corpus) the way `docs/api.md` defines it: each trace's derived values
(root, status, duration, tokens, cost, scores, first error, previews), every filter, the
text query the viewer sends, the custom filter's operators and scopes, the sort with its
tie-break, and the total capped at 10,000. `harness/expected.ts` loads it once per worker:
`expectedSearch("prod", { status: ["error"] })` gives the trace ids in order and the total.

## Writing a spec

Import `test` and `expect` from `./fixtures`, not from `@playwright/test`:

```ts
import { expect, failApi, holdApi, restoreApi, test } from "./fixtures";

test("the trace list shows a server error", async ({ page, state, snap }) => {
  await failApi(page, { match: "**/v1/traces/search", status: 500 });
  await page.goto(state.ui.url);
  await expect(page.getByRole("alert")).toBeVisible();
  await snap("trace-list-error-500");
  await restoreApi(page);
});
```

- `state`: the contents of `state.json`, typed.
- The odd server is another origin: open it with
  `browser.newContext({ baseURL: state.odd.baseUrl })`, or with full addresses.
- `snap(name, options?)`: a full-page PNG at `e2e/screenshots/<name>.png`, also attached
  to the report. Names are lower-case letters, digits and dashes (`/` makes a folder);
  two tests using the same name is an error.
- Every test fails if its page throws an uncaught exception or logs a console error.
  A test that provokes one on purpose calls `pageIssues.allow("part of the message")`;
  `test.use({ failOnPageErrors: false })` turns the check off for a file or a describe block.
- `failApi(page, { match, status, times?, method?, message?, body? })`: matching requests
  are answered with 401, 403, 404, 429, 500, 503 or 504 and a `{"error": "..."}` body,
  or dropped with `status: "offline"`. `times: 1` fails only the first request, so a retry
  succeeds. The server's own 401 and 403 have no body: `body: "empty"` imitates that.
  Chrome logs every failed request as a console error; for requests `failApi` failed, that
  line is expected automatically.
- `holdApi(page, { match })`: matching requests wait until `release()`, so a loading state
  can be checked and photographed without racing the server.
- `restoreApi(page)`: removes everything `failApi` and `holdApi` installed.

The browser is Chrome at 1440×900, timezone UTC, locale en-US. Every corpus has fixed
timestamps (generated traces on 2026-11-01, edge traces on 2026-11-02), so nothing
depends on the day the tests run.
