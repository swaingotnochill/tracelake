# tracelake-ui

A web viewer for TraceLake. React, TypeScript, Vite, and TanStack Router, Query, and
Virtual; every dependency is an npm package, and nothing is loaded from a CDN.

## Use it

```bash
cd ~/tracelake/tracelake-ui
npm install
npm run build                 # writes tracelake-ui/dist
cd ~/tracelake
cargo run -p tracelake-server # serves the app at http://127.0.0.1:8080/ui
```

The server serves `tracelake-ui/dist` (or the folder named by `TRACELAKE_UI_DIR`) at
`/ui`, without a token, and answers every path under `/ui` that is not a file with the
app itself, so reloads and pasted links work.

## What it shows

- **Sidebar**: tenants and their namespaces, each with its span count and the time of
  its last write, refreshed every 10 seconds.
- **Search** (`/ui/t/<tenant>/<namespace>`): a text box, the active filters as chips, and
  a table of the matching traces.
  - **Filters.** "Add filter" offers status, model, span type, tag, root name prefix, date
    range, trace and span latency, trace and span cost, score (of some span, or the
    trace's highest) and a **custom filter**. Each active filter is a highlighted chip:
    click it to change it, × to remove it; the menu marks the kinds in use. Models, tags,
    span types, score names and attribute paths come from the namespace's schema
    (`GET /v1/namespaces/{tenant}/{namespace}/schema`, kept for ten minutes); values seen in
    the results are offered too, so a dropdown still works if the schema cannot be read.
    Different filters must all hold; the values picked inside one filter are alternatives.
  - **Custom filter**: where it must hold (any span, all spans, the root span, or the
    whole trace), a path, an operator (=, !=, <, >, contains, exists) and a value. For
    spans the paths are the namespace's attribute paths as the schema lists them, bracket
    forms included (`attributes["space key"]`, `attributes.items[].name`). For the whole
    trace the dropdown offers first the trace's own values (`trace.duration_ms`,
    `trace.total_cost`, `trace.total_tokens`, `trace.span_count`, `trace.error_count`,
    `trace.has_error`, `trace.tool_calls`, `trace.status`, `trace.models`, …) and then the
    root span's attributes, labelled as such. What is typed is sent with the path's type:
    a number for `i64` and `f64`, true or false for `bool`, text otherwise. An attribute
    that is null or empty counts as missing. Several custom filters must all hold.
  - **Text** finds traces with a span whose name, input, output or error has **all** the
    typed words, in any order and letter case. `OR` (in capitals) between words asks for
    either; `AND` may be written but is what words side by side get anyway, and it binds
    tighter than OR, so `refund policy OR invoice` means (refund and policy) or invoice.
    Brackets group: `refund (policy OR invoice)`. `NOT word` or `-word` (also
    `-"a phrase"` and `-(…)`) leaves out spans with it; text that only excludes looks
    through every span. The text is matched one span at a time, as the server does: a
    trace is listed when one of its spans holds all of it, so `refund -policy` lists a
    trace that has a span with "refund" and without "policy" even if another span says
    "policy". A line under the box says so whenever the text combines terms. Words inside "double quotes" must appear next to each other in
    that order. Other punctuation only separates words, so an error message pasted from a
    log is searched word by word, and an unmatched bracket or quote is ignored. It matches
    whole words, not parts of them, and the server's index skips words of 40 bytes or
    more. (The server's own `text_query` is a query language; the viewer never sends what
    was typed as it stands but writes a valid query within the server's limits, see
    `src/lib/textQuery.ts`.) Matching words (not excluded ones) are highlighted in the
    root span's name and in the previews.
  - **Table**: status, root span name (and trace id), start time, duration, cost, tokens,
    spans, errors (with the first error's message), models, a score, and a preview of the
    root span's input and output (the first 512 bytes, marked when cut). Click Start time,
    Duration, Cost, Tokens, Errors or Score to sort by it, again to flip the order; the Score
    column shows and sorts by one score name or the highest of any. Traces without a
    value come last either way.
  - **Loading**: 200 traces at a time, the next ones by cursor as the list is scrolled;
    only the rows on screen are in the page. The total says "1,234 traces", or "10,000+
    traces" past the server's count limit. When nothing matches, the page says so and
    lists the filters in force, each removable, with "Clear all filters".
  - **Keys**, while no text box has the focus: `j` or `↓` chooses the next trace, `k` or
    `↑` the previous one (the first press takes the first row on screen); the chosen row
    is highlighted and kept in view, and `Enter` opens it. Coming back from that trace
    (`Esc`, "Results" or Back), the same row is chosen. The choice belongs to the list:
    new filters or a new sort start without one; it is not in the address. A tick box
    with the focus does not count as a text box: the keys go on working after a tick
    (Space still ticks). The "Keys" button beside Refresh lists them.
  Typing is debounced, the previous results stay visible while new ones load.
- **Trace** (`/ui/t/<tenant>/<namespace>/trace/<trace id>`): the span tree, collapsible,
  with an icon per span type and a colour per status; a **waterfall** view of the same
  rows on a time axis; "find in trace"; and a **detail panel** for the selected span.
  Arrow keys move the selection and fold or unfold. For debugging:
  - **Parent not received.** Spans that name a parent span which is not in the trace
    (not sent, lost, or still on its way) are listed after the real roots, under a
    heading "Parent not received" that says how many there are (and how many more spans
    sit under them), in the tree and in the waterfall. A span whose parent links form a loop is cut out of the loop and listed
    there too.
  - **Summary.** Run time, cost, tokens, errors, timeouts and spans of the whole trace,
    and **By model**: for each model its calls, errors, timeouts, tokens and cost, and
    the distinct error messages of its failed calls with how often each occurred; a
    message goes to the first span that has it. Spans that name no model (agents, tools)
    are the table's last row. The table is shown from the start when a span of the trace
    failed and the window has room for it (the details beside the span list, and at
    least 820 px of height); in a smaller window the button says that there are errors.
  - **Jump to.** Previous / next error, the slowest span, the most costly span. "Error"
    here is a span with status error or timeout; they are visited in the order of the
    list, round and round. The **slowest span** is the one with the largest duration
    among the finished spans that have no children (a parent lasts at least as long as
    its children, so the longest span of all would nearly always be the root). The **most
    costly span** is the one with the largest `cost_usd` of its own. Of equals, the first
    in the list wins. While "find in
    trace" narrows the list, all of these stay within the rows it leaves.
  - **Critical path**: the chain of spans that make up the trace's run time, marked in
    the tree and in the waterfall (a violet stripe at the row's left edge; in the
    waterfall, a violet line under the parts of the bars that are on the path). The trace
    is read as one run from its earliest start to its latest end, with the top-level
    spans (real roots, and spans whose parent was not received) as its steps. Going back
    from the end: the step that ended last is on the path (the end waited for it); the
    path goes on inside it, and then on from its start among the steps that ended by
    then, so top-level spans that ran one after another are all on it. Inside a span it
    is the same with its children: the child that ended last, at or before the point
    reached, then on from that child's start. A child is only looked at within its
    parent's time on the path: one whose clock puts it before its parent's start or after
    its end is cut to that time (and left out if nothing is left). Of spans that end
    together, the one that started first. Time no child on the path covers is the
    parent's own time: that part of the parent's bar is marked. Spans that have not
    finished, and spans of no length, are left out. So the marks never overlap, and add
    up to the run time less any pause in which no top-level span ran. A line says how
    many spans the path holds, how much of the run time it covers, and how much of that
    is the parents' own time (cut short in a narrow window; its tooltip says all). A
    folded span with path spans inside it is marked so ("critical path inside", a dotted
    stripe) and, in the waterfall, its whole path time is marked on its bar; the same
    goes for a span whose path children "find in trace" leaves out. The "Critical path"
    button turns the marks off and on. It is worked out once per trace, when the trace
    loads: for the 5,000-span trace in 3 to 22 ms (medians of 4 to 9 ms in three runs of
    five) on a busy 4-core machine.
  - **Zoom** (waterfall): drag across the bars, or across the time ruler, to zoom into
    that stretch of time; a band shows it while dragging (Esc drops the drag). A press
    that hardly moves is a click and selects the span as before. While zoomed, the
    ruler shows the zoomed stretch, a bar that runs past an edge is cut there (a torn
    edge), a bar wholly before or after it is only named at that edge (`‹ 2.10 s`,
    `1.12 s ›`), and dragging again zooms in further. When the rows on screen show
    nothing of the zoomed stretch (no span starting or ending in it), the list moves to
    the selected span if it reaches into the stretch, else to the first span that starts
    in it, else to the first that ends in it, else to the innermost span running through it. However deep the zoom, the ruler's labels differ: when plain
    times would repeat (a millisecond five minutes into a trace), the first tick is
    written finely (`5m 00.0000 s`) and the others as the time since it (`+0.3 ms`).
    The shortest zoom is 1 ms (span times are whole milliseconds); a drag on a trace of
    1 ms or less, or one that would show the whole trace, zooms nothing and says why,
    leaving the address and the history alone. **Zoom out** above the span names,
    a double-click on the waterfall, or `0` shows the whole trace again; every zoom is a
    step in the browser's history, so Back undoes it. The tree view has no time axis and
    ignores the zoom.
  - **Keys**, while no text box has the focus and no dialog is open: `j` / `k` next /
    previous span, `e` next error (`Shift+E` previous), `s` the slowest span, `Enter`
    moves the focus into the selected span's details, `Esc` goes back to the results
    the trace was opened from (as the "Results" link does), `0` zooms the waterfall
    out, `/` puts the cursor in "find in trace". `Esc` first leaves a text box (find in
    trace and the attribute filter keep their text) and closes an open dialog or the
    "Keys" list; only then does it leave the page. While a dialog, a menu or the "Keys"
    list is open the other keys wait (a click elsewhere closes the list too). They work with Caps Lock on, and not
    with Ctrl, Alt or Meta. The "Keys" button lists them.
  - **Span details.** Overview: every field of the span (status, type, ids, parent,
    times, model and provider, tokens, cost, tags, scores, error) with its input and
    output. **Attributes**: a table with one row per leaf value (path such as
    `customer.tier` or `items[0].name`, value, type) and a box that narrows the rows by
    path or value. **Input**, **Output** and **Raw**: JSON as a tree whose objects and
    lists fold; three levels start open. A text over 2,000 characters and a list or
    object over 100 entries start cut, each with "show all" beside it, and "Show
    everything" lifts every cut at once. However much is opened, the tree never draws
    more than 3,000 lines (more would stall the page) and says where it stopped. A
    payload whose JSON is **over 1 MB** (1,048,576 bytes; a text is measured as JSON
    too, with its quotes) is not drawn as a tree: its first 64 KB (65,536 bytes) are
    shown as text, with a note that gives the size in bytes. Copy always copies the
    whole payload (JSON as the viewer indents it).
  - **Delete trace**, with a confirm step, for a token that may write to the tenant (a
    write token of that tenant, the admin token, or a server without tokens; the viewer
    asks `GET /v1/whoami`). With a read-only token or a token of another tenant the
    button is disabled and says why; should the server refuse anyway (403), the dialog
    says so. After a delete the viewer returns to the results, read afresh, which no
    longer hold the trace; its link then shows "Not found (404)". A server without
    `/v1/whoami` leaves the button usable and decides when asked to delete. A trace
    that did not load (not found, an error) can be neither deleted nor compared: the
    server would accept the delete of an id it does not have and then hide the trace
    if its spans arrive later.
  - **Compare with…** opens a picker: paste or type a trace id, or pick one of the
    results the trace was opened from (typing narrows them). It opens
    `/ui/t/<tenant>/<namespace>/compare?a=<this trace>&b=<the picked one>`, with the
    filters, sort and position of those results, so the comparison's "Results" leads
    back to them.

## Comparing two traces

`/ui/t/<tenant>/<namespace>/compare?a=<trace id>&b=<trace id>` shows two traces of one
namespace span by span.

- **Choosing them.** Each result row has a tick box. Tick two (not more: the other boxes
  are then disabled) and a bar appears with **Compare** and **Clear**; the first ticked is
  A, the second B. The ticks are in the address (`cmp`), so they survive scrolling, a new
  sort or filter, a reload, and the way to a trace and back. A trace page's "Compare
  with…" opens the same page. With only `a` in the address, the page asks for the other
  trace id; the pencil beside a trace id changes that trace, **Swap A and B** turns them
  round.
- **Which spans belong together.** Every span has a *route*: from its root down, each
  step is a span name and the span's place among the siblings of that name (in start
  order, then by span id): `coding-agent › attempt-2 › apply-patch #2`. The first step
  is the root's name and its place among roots of that name. Under parents that belong
  together, the spans of one name are paired by that place, the first with the first,
  the second with the second, whatever their ids; so spans with equal routes are a
  pair, and the others are *only in A* or *only in B*.
  One case is treated apart, because pairing by place alone would tell it wrongly: when
  the two traces have a **different number** of siblings of one name (one run made a
  call the other did not, or repeated one), every later span of that name would be
  paired with its neighbour. There, the spans that did the same in both traces (same
  status, error, model, input and output) are lined up first, in order; the spans
  between two of those are paired by place; what is left over has no partner. A pair
  whose two places then differ says so: `apply-patch #2 in A, #3 in B` (the tooltip on
  it explains the rule). A retry that repeats a call therefore shows as one extra span,
  only in B, and nothing else; an inserted step does not drag the steps after it along.
  With the same number on both sides the rule is place alone: the same two calls made
  in the other order are two pairs that differ.
  Spans whose parent was not received are paired only with each other, and are listed
  under "Parent not received" after the rest; the heading looks as on the trace page
  and counts the same spans (the top ones of the group) for A and for B. A span cut out
  of a loop of parent links belongs to that group too.
- **The rows.** Both trees as one list, parents before children, only the rows on screen
  in the page. Each row has the span's name, a mark (**same**, **differs** with the
  fields that differ, **only in A**, **only in B**), then for A and for B the status,
  run time, cost and tokens, with a gap where one trace lacks the span, and B minus A for
  run time, cost and tokens. Compared are status, whether the span has finished, error,
  model, input, output, type, provider, tokens, cost, tags, scores and attributes (JSON
  with its keys in any order is the same; no tokens or no cost is the same as zero).
  Run time is shown but a different run time alone is "same": it always differs between
  two runs. **Only differences** leaves the rows that are not "same" and the rows above
  them; **Previous** / **Next** step through them, the arrow keys move row by row. `Enter`
  moves the focus into the selected pair's details, and `Esc` goes back to the results
  (as "Results" does; the same rules as on the trace page); the "Keys" button lists them. In a
  window too narrow for all columns the list scrolls sideways; the name and the mark
  come first.
- **The first difference** is marked, and the list opens scrolled to it; the button
  "First difference" selects it and brings it back. It is the earliest difference by
  time, each trace on its own clock (offsets from its own first span):
  - a pair whose **input or model** differ counts from its **start** (the earlier of the
    two sides' starts): those were decided before the span ran;
  - a pair whose **status, error or output** differ, or of which only one has
    **finished**, counts from its **end**: the **earlier** of the two sides' ends, because
    from then on one run had a result the other did not have. A side that has not
    finished has no end, so the other side's counts (neither finished: the start);
  - a span **only one trace has** counts from its own **start**. One exception: where its
    parent ended with a different status in the two traces (one run failed or timed out
    there, the other went on), it does not count before the other trace's parent ended,
    since what the surviving run did next follows from that failure. Under a parent that
    is itself on one side only, not before the parent's own time;
  - differences only in attributes, run time, tokens, cost, type, provider, tags or
    scores are shown but take no part;
  - at the same moment a pair that differs comes before a one-sided span; among pairs,
    the one that comes first when children are listed before their parents (the failed
    step before the parent that failed with it); among one-sided spans, the one highest
    up the page.

  So a call that one run made, or skipped, early on is the first difference even when
  later steps differ because of it; and a step that failed is the first difference, not
  the steps the other run went on to make.

  On the generator's twin traces (`tracelake-gen --twins`) this finds the failing step
  of a failing twin and the extra call of a retry twin in 100 of 100 groups, either way
  round (`e2e/compare-twins.spec.ts`; also 2,300 of 2,300 over 23 corpora of other
  seeds, shapes, depths, error rates and delivery orders). The timing as first written
  down (the later of a pair's two ends, every one-sided span from its own start, ties
  to the deeper span) finds 57 to 92 of 100 failing steps, depending on the corpus: a
  failing call ends sooner than the good one, so the baseline's next step starts before
  "the later end"; and calls that start together (the RAG shape's searches) include one
  the failing twin never made.
- **Details of a row**: both spans field by field (the differing fields marked, with the
  difference in numbers where there is one), links that open either span on its trace
  page, and a line-by-line difference of the input, the output, the error text and the
  attributes (JSON indented with sorted keys, text as it is). Unchanged stretches are
  folded to three lines around each change until "Show every line". A payload over 1 MB
  (1,048,576 bytes of JSON as it was sent, the trace page's own measure) is shown and
  compared only in its first 64 KB, and the page says so; a text with more than 1,500
  changed lines is shown as all removed, then all added, and at most 3,000 lines of a
  difference are drawn.

Measured here (Chrome, local server, a busy 4-core machine), from the start of
navigation to the rows being drawn: two traces of 2,001 spans 0.40 to 0.70 s, the
5,000-span trace against itself 0.42 to 0.94 s over five runs of three loads each (the
first load of a run is the slow one).

## The URL is the view

Everything you can change is in the address: filters (`q`, `status`, `model`, `type`,
`tag`, `root`, `from`, `to`, the ranges `slat`, `tlat`, `scost`, `tcost` written `min..max`,
`score` and `where` as JSON lists), the sort (`sort`, `order=asc`, `sname`), how far the
results are scrolled (`top`, the first row shown; the rows above it are loaded first), the
selected span (`span`), the view (`view=waterfall`), what is folded (`fold=all` plus
`x`, the spans that differ from the default), the detail tab (`tab`), the find text
(`find`), how far the span list is scrolled (`scroll`), whether a large input or
output is shown whole (`full`), the nodes of the input / output tree that were opened
or closed by hand (`j`, until another span is selected), the text in the attributes
filter (`attr`), whether the per-model table was shown or hidden by hand
(`bymodel`), the waterfall's zoom (`zoom=<start>..<end>`, in ms after the trace's start,
rounded to about a thousandth of the zoomed stretch), and `critical=off` when the critical
path is turned off. Reloading or pasting the link opens the same view, and
"Results" or Back from a trace returns to the same place in the list. The traces ticked
for a comparison are `cmp`. The comparison page has the two traces (`a`, `b`), the
selected row (`row`, written `a:<span id>`, or `b:<span id>` for a span only B has),
`show=diff` for only the differences, the details tab (`tab`), `lines=all` when a
text difference shows every line, and how far its list is scrolled (`scroll`; without
it the list opens at the selected row, else at the first difference). The token is the
one thing that is never in the URL. Not kept: how far the detail panel itself is
scrolled, whether the "Keys" list or a dialog is open, and the result row chosen with the
keyboard. (Links from before the table had a `limit`; it is ignored.)

Each change of the filters or the sort (adding, changing or removing a chip, a sort
click, Clear) is a step in the browser's history, so Back returns to the filters before
it and never leaves the namespace for a removed chip; typing in the text box is one step
for the whole text. Scrolling replaces the current entry. On a trace page, each zoom of
the waterfall (in or out) is a step too; other changes there replace the entry. A hand-edited link is read
carefully: text stays text (`?q=1e3` searches for "1e3"), and a filter that could not be
sent (a minimum above its maximum, a date range that ends before it starts, an unknown
value) is left out, with a note that names it.

Times are shown and entered in the browser's time zone; the top bar says which. The
address always holds UTC.

## Tokens and failures

If the server answers 401, the viewer asks for a token, keeps it in this browser's
local storage, and sends it as `Authorization: Bearer …`. "Token" in the top bar
changes or forgets it. A tenant token only lists its own tenant.

A saved token that the server refuses is shown as "Token refused" in the top bar.

Every failure (server not reachable, 401, 403, 404, 429, 504, any 5xx, no answer within
a minute, an answer that is not JSON or not the JSON the viewer expects, a bug while
drawing) shows a message that says what happened, with a **Retry** button. The sidebar
keeps its last good list and says that it is not updating.

## Fresh data

The sidebar refreshes itself every 10 seconds. The results list does not change under
the reader: when spans are written to the namespace after the list was loaded, a note
says so and **Refresh** loads them. The trace page has a **Refresh** of its own for a
trace that is still being written.

## Panes

The sidebar, the span list and the detail panel are separated by handles that can be
dragged (or moved with the arrow keys when focused; double-click restores the default
size). Sizes are a preference of this browser, kept in local storage, not part of the
URL. Under 1100 px of window width the detail panel sits below the span list and its
handle moves up and down.

## Develop

```bash
npm run dev          # Vite dev server at http://127.0.0.1:5173/ui/, API calls proxied
                     # to http://127.0.0.1:8080 (TRACELAKE_API=... to change)
npm test             # unit tests (vitest): tree building, URL state, filters and the
                     # search request, text query, highlighting, formatting, the API
                     # client, the token state, the hooks, the trace summary and
                     # jumps, the attributes table, the JSON tree, delete permission,
                     # the comparison (routes,
                     # pairing, first difference, line differences), the critical
                     # path, the waterfall zoom, the page keys
npm run typecheck
npm run test:e2e     # Playwright, see e2e/README.md
```

`scripts/record-demo.mjs` records a short video tour of the viewer against the demo
server (how to run it is at the top of the file).

Layout: `src/api` (fetch wrapper, error kinds, answer shapes, queries), `src/lib` (span
tree, URL state, text query, formatting, hooks, `compare.ts`: the comparison of two traces), `src/components`, `src/pages`,
`src/router.tsx`.

The build has no source map (the server hands out everything in `dist` without a
token); `npx vite build --sourcemap` makes one for debugging.
