// Traces that are awkward on purpose: ids full of URL syntax, an 80-level
// chain, a trace of 7,000 spans, megabyte payloads, impossible times, parent
// cycles, 45 namespaces under one tenant, names in other scripts. They live on
// a server of their own ("odd"), so the counts the other specs rely on stay put.
// Everything is fixed: the same spans, byte for byte, on every run.
import type { Span, SpanStatus, SpanType } from "./span";

/** Like Span, but attributes may be anything JSON can hold: null, a list, an object. */
export type OddSpan = Omit<Span, "attributes" | "tags" | "scores"> & {
  attributes: unknown;
  tags: string[];
  scores: { name: string; value: number }[];
};

const DAY = "2026-11-03";
const AT_TEN = `${DAY}T10:00:00Z`;
const AT_TEN_AND_ONE = `${DAY}T10:00:01Z`;
const BASE_MS = Date.parse(AT_TEN);

export const ODD = {
  /** The namespace most of the odd traces are in. */
  tenant: "acme",
  namespace: "odd",
  /** A tenant, namespace and trace id made of characters that mean something in a URL. */
  urlTenant: "tén ant #1?&+%",
  urlNamespace: "n s%20#?&+=ü",
  urlTraceId: "tr #?%&+= é 100%25 😀",
  urlModel: "mödel/with space+plus#1",
  htmlError: "boom & <b>x</b>",
  deepTraceId: "deep-80",
  wideTraceId: "wide-7000",
  longThingsTraceId: "long-things",
  timeOddTraceId: "time-odd",
  onlyTimeoutTraceId: "only-timeout",
  errorNoTextTraceId: "status-error-no-text",
  okWithErrorTextTraceId: "ok-with-error-text",
  cycleTraceId: "cycle",
  manyModelsTraceId: "many-models",
  longTraceId: `very-long-trace-id-${"0123456789abcdef".repeat(16)}`,
  dotsTraceId: "trace.with.dots.json",
  assetsTraceId: "assets",
  manyTenant: "many",
  longTenant: "a-tenant-with-a-very-long-name-that-does-not-fit-in-the-sidebar-at-all",
  longNamespace: "a-namespace-with-a-very-long-name-that-does-not-fit-in-the-sidebar-either",
  fileTenant: "assets",
  fileNamespace: "index.html",
  scriptTenant: "日本語テナント",
  scriptNamespace: "مساحة",
  scriptTraceId: "трейс",
  scriptSpanId: "спан",
} as const;

/** Span ids that read like numbers, JSON, or parts of a URL. The root is "root #1". */
export const ODD_SPAN_IDS = [
  "sp ?x=1&y=2",
  "100%",
  "a+b",
  "1e3",
  "123",
  "null",
  "true",
  "[1]",
  '"q"',
  "ünï cödé",
  "%41",
  "a,b",
  "x#frag",
  " lead",
  "{}",
  "-1",
  "0x10",
  "00123",
] as const;

const DEEP_LEVELS = 80;
const WIDE_SPANS = 7000;
const MANY_NAMESPACES = 45;
const MANY_MODELS = 25;
const WIDE_TYPES: SpanType[] = ["llm", "tool", "retriever", "agent", "chain", "eval", "system"];

function iso(offsetMs: number): string {
  return new Date(BASE_MS + offsetMs).toISOString();
}

/** A span with every optional field empty; `fields` fills in the rest. */
function span(tenant: string, namespace: string, traceId: string, fields: Partial<OddSpan> & Pick<OddSpan, "span_id" | "name">): OddSpan {
  return {
    tenant_id: tenant,
    namespace,
    trace_id: traceId,
    parent_span_id: null,
    span_type: "chain",
    start_time: AT_TEN,
    end_time: AT_TEN_AND_ONE,
    status: "ok",
    attributes: null,
    input: null,
    output: null,
    tokens: null,
    cost_usd: null,
    model: null,
    provider: null,
    error: null,
    tags: [],
    scores: [],
    ...fields,
  };
}

/**
 * One root and eighteen spans whose ids are ODD_SPAN_IDS; every third hangs
 * off the one before it. With `statuses` they cycle through error, timeout
 * and ok; without, every span is ok.
 */
function urlSyntaxTrace(tenant: string, namespace: string, statuses: boolean): OddSpan[] {
  const cycle: SpanStatus[] = ["error", "timeout", "ok"];
  const root = span(tenant, namespace, ODD.urlTraceId, { span_id: "root #1", name: "odd root #1", span_type: "tool", start_time: iso(0), end_time: iso(500) });
  const rest = ODD_SPAN_IDS.map((id, index) => {
    const status: SpanStatus = statuses ? (cycle[index % 3] ?? "ok") : "ok";
    const llm = index % 2 === 0;
    return span(tenant, namespace, ODD.urlTraceId, {
      span_id: id,
      name: `odd ${id}`,
      parent_span_id: index % 3 === 2 ? (ODD_SPAN_IDS[index - 1] ?? null) : root.span_id,
      span_type: llm ? "llm" : "tool",
      start_time: iso((index + 1) * 100),
      end_time: iso((index + 1) * 100 + 500),
      status,
      model: llm ? ODD.urlModel : null,
      error: status === "error" ? ODD.htmlError : null,
    });
  });
  return [root, ...rest];
}

/** A chain 80 levels deep, each span a little shorter than the one round it. */
function deepTrace(): OddSpan[] {
  return Array.from({ length: DEEP_LEVELS }, (_, level) =>
    span(ODD.tenant, ODD.namespace, ODD.deepTraceId, {
      span_id: `d${level}`,
      name: `level ${level} of a deep chain with a fairly long descriptive name`,
      parent_span_id: level === 0 ? null : `d${level - 1}`,
      span_type: "agent",
      start_time: iso(level * 10),
      end_time: iso(10_000 - level * 10),
    }),
  );
}

/**
 * 7,000 spans, very wide: w1 to w70 hang off the root w0, and every later
 * span off one of w1 to w70, about 99 each. Every 97th fails, every 211th
 * times out, every 500th is called "needle-N", every seventh is a model call.
 */
function wideTrace(): OddSpan[] {
  return Array.from({ length: WIDE_SPANS }, (_, index) => {
    const llm = index % 7 === 0;
    const status: SpanStatus = index % 97 === 0 ? "error" : index % 211 === 0 ? "timeout" : "ok";
    const start = index * 7;
    return span(ODD.tenant, ODD.namespace, ODD.wideTraceId, {
      span_id: `w${index}`,
      name: index % 500 === 0 ? `needle-${index}` : `step ${index}`,
      parent_span_id: index === 0 ? null : `w${index <= 70 ? 0 : ((index - 1) % 70) + 1}`,
      span_type: WIDE_TYPES[index % 7] ?? "chain",
      start_time: iso(start),
      end_time: iso(start + 300 + (index % 13) * 40),
      status,
      tokens: llm ? { prompt: 100 + index, completion: 50, total: 150 + index } : null,
      cost_usd: llm ? index * 0.0001 : null,
      model: llm ? (index % 14 === 0 ? "gpt-4o" : "claude-sonnet-4-5") : null,
      error: status === "error" ? `failure number ${index}` : null,
    });
  });
}

/** Very long names, texts and numbers; a 2 MB input; payloads that are not objects; an empty name. */
function longThingsTrace(): OddSpan[] {
  const here = [ODD.tenant, ODD.namespace, ODD.longThingsTraceId] as const;
  const message = "lorem ipsum dolor sit amet ".repeat(20);
  return [
    span(...here, {
      span_id: "root",
      name: "Supercalifragilisticexpialidocious".repeat(12),
      status: "error",
      attributes: { deep: { a: { b: { c: { d: [1, 2, 3, { e: "f" }] } } } }, url: `https://example.com/${"x".repeat(500)}` },
      input: { messages: Array.from({ length: 50 }, (_, index) => ({ role: index % 2 === 0 ? "assistant" : "user", content: message })) },
      output: `plain text output\nwith\ttabs and unicode 😀 ünï \u202Eright-to-left\u202C and a long unbroken ${"y".repeat(3000)}`,
      tokens: { prompt: 123_456_789, completion: 987_654_321, total: 1_111_111_110 },
      cost_usd: 12345.678901,
      model: "a-very-long-model-name/with-provider-prefix-and-version-2026-11-03-preview-exp-0001",
      provider: "some-very-long-provider-name-inc",
      error: "line of a very long error message with stack frames at module.function (file.ts:10:20)\n".repeat(200),
      tags: Array.from({ length: 40 }, (_, index) => `tag-number-${index}`),
      scores: Array.from({ length: 12 }, (_, index) => ({ name: `score_${index}`, value: index / 7 })),
    }),
    span(...here, {
      span_id: "child-2mb",
      name: "two megabyte input",
      parent_span_id: "root",
      span_type: "llm",
      start_time: iso(100),
      end_time: iso(200),
      input: { blob: "z".repeat(2_000_000) },
      output: { multi: "é".repeat(30_000) },
    }),
    span(...here, {
      span_id: "child-types",
      name: "scalar payloads",
      parent_span_id: "root",
      start_time: iso(200),
      end_time: iso(300),
      attributes: [],
      input: 0,
      output: false,
      tokens: { prompt: 0, completion: 0, total: 0 },
      cost_usd: 0,
    }),
    span(...here, {
      span_id: "child-empty-string",
      name: "",
      parent_span_id: "root",
      start_time: iso(300),
      end_time: iso(400),
      input: "",
      output: {},
      cost_usd: 1e-9,
    }),
  ];
}

/** Times that should not happen: a child before its parent, an end before the start, three days, no end. */
function timeOddTrace(): OddSpan[] {
  const child = (spanId: string, name: string, startMs: number, endMs: number | null, status: SpanStatus = "ok") =>
    span(ODD.tenant, ODD.namespace, ODD.timeOddTraceId, {
      span_id: spanId,
      name,
      parent_span_id: "root",
      start_time: iso(startMs),
      end_time: endMs === null ? null : iso(endMs),
      status,
    });
  return [
    span(ODD.tenant, ODD.namespace, ODD.timeOddTraceId, { span_id: "root", name: "root 1s", start_time: iso(0), end_time: iso(1000) }),
    child("before-parent", "child starts 5s before its parent", -5000, 500),
    child("negative", "ends before it starts", 800, 300),
    child("zero", "zero duration", 400, 400),
    child("days", "runs three days", 900, 3 * 24 * 3600 * 1000),
    child("open", "never finished", 950, null),
    child("timeout-noerr", "timeout without error text", 960, 990, "timeout"),
  ];
}

function singleSpanTraces(): OddSpan[] {
  const one = (traceId: string, spanId: string, name: string, fields: Partial<OddSpan> = {}) =>
    span(ODD.tenant, ODD.namespace, traceId, { span_id: spanId, name, ...fields });
  return [
    one(ODD.onlyTimeoutTraceId, "r", "timed out, no error text", { status: "timeout" }),
    one(ODD.errorNoTextTraceId, "r", "status error, no error text", { status: "error" }),
    one(ODD.okWithErrorTextTraceId, "r", "status ok but error text set", { error: "warning only" }),
    // Two spans that name each other as parent, and one that names itself.
    one(ODD.cycleTraceId, "a", "a (parent b)", { parent_span_id: "b" }),
    one(ODD.cycleTraceId, "b", "b (parent a)", { parent_span_id: "a" }),
    one(ODD.cycleTraceId, "self", "its own parent", { parent_span_id: "self" }),
  ];
}

/** 25 model calls, each with a model of its own. */
function manyModelsTrace(): OddSpan[] {
  return Array.from({ length: MANY_MODELS }, (_, index) =>
    span(ODD.tenant, ODD.namespace, ODD.manyModelsTraceId, {
      span_id: `m${index}`,
      name: `call ${index}`,
      parent_span_id: index === 0 ? null : "m0",
      span_type: "llm",
      start_time: iso(index * 50),
      end_time: iso(index * 50 + 40),
      model: `provider-${index}/model-name-number-${index}`,
    }),
  );
}

function oddNames(): OddSpan[] {
  return [
    span(ODD.tenant, ODD.namespace, ODD.longTraceId, { span_id: "r", name: "long id" }),
    span(ODD.tenant, ODD.namespace, ODD.dotsTraceId, { span_id: "r.js", name: "dots" }),
    span(ODD.tenant, ODD.namespace, ODD.assetsTraceId, { span_id: "index.html", name: "named like a file" }),
    ...manyNamespaces().map((namespace) => span(ODD.manyTenant, namespace, "t", { span_id: "s", name: "x" })),
    span(ODD.longTenant, ODD.longNamespace, "t", { span_id: "s", name: "span" }),
    span(ODD.fileTenant, ODD.fileNamespace, "t", { span_id: "s", name: "span" }),
    span(ODD.scriptTenant, ODD.scriptNamespace, ODD.scriptTraceId, { span_id: ODD.scriptSpanId, name: "unicode names 😀" }),
  ];
}

function manyNamespaces(): string[] {
  return Array.from({ length: MANY_NAMESPACES }, (_, index) => `ns-${String(index).padStart(2, "0")}`);
}

/** Every span of the odd corpus, in a fixed order. */
export function buildOddSpans(): OddSpan[] {
  return [
    ...urlSyntaxTrace(ODD.urlTenant, ODD.urlNamespace, true),
    ...urlSyntaxTrace(ODD.tenant, ODD.namespace, false),
    ...deepTrace(),
    ...wideTrace(),
    ...longThingsTrace(),
    ...timeOddTrace(),
    ...singleSpanTraces(),
    ...manyModelsTrace(),
    ...oddNames(),
  ];
}

// ---------------------------------------------------------------------------
// What the specs need to know about these traces

export interface OddTrace {
  tenant: string;
  namespace: string;
  traceId: string;
  spans: number;
  /** What a search reports for the trace: error if any span failed, else timeout if any timed out, else ok. */
  status: SpanStatus;
}

export interface OddFacts {
  /** Totals over every tenant. */
  traces: number;
  spans: number;
  tenants: string[];
  /** Every namespace, sorted by tenant and then namespace. */
  namespaces: { tenant: string; namespace: string; traces: number; spans: number }[];
  /** Every trace, in the order it was posted. */
  traceList: OddTrace[];
  /** acme/odd, where most of the traces are. */
  main: { tenant: string; namespace: string; traces: number; spans: number; traceIds: string[] };
  /** Tenant, namespace, trace id and span ids made of URL syntax; statuses cycle error, timeout, ok. */
  urlSyntax: {
    tenant: string;
    namespace: string;
    traceId: string;
    spans: number;
    rootSpanId: string;
    /** The eighteen spans below the root, in start order. */
    spanIds: { id: string; name: string; parentId: string; type: string; status: SpanStatus }[];
    /** The model of every other span, and the error text of the failed ones. */
    model: string;
    error: string;
    /** The same trace, every span ok, in acme/odd. */
    plainCopy: { tenant: string; namespace: string; traceId: string };
  };
  deep: { traceId: string; spans: number; depth: number; rootSpanId: string; deepestSpanId: string; spanIds: string[] };
  wide: {
    traceId: string;
    spans: number;
    rootSpanId: string;
    lastSpanId: string;
    /** Direct children of the root; the rest hang off those. */
    rootChildren: number;
    errorSpans: number;
    timeoutSpans: number;
    /** The spans called "needle-N"; a find for "needle" matches exactly these. */
    needleSpanIds: string[];
    models: string[];
  };
  longThings: {
    traceId: string;
    spans: number;
    rootSpanId: string;
    /** The root's 408-character name. */
    name: string;
    model: string;
    provider: string;
    errorChars: number;
    tags: number;
    scores: number;
    totalTokens: number;
    costUsd: number;
    /** A span with a 2,000,000-character input. */
    bigInputSpanId: string;
    bigInputChars: number;
    /** A span whose input is 0, output false and attributes an empty list. */
    scalarSpanId: string;
    /** A span whose name is the empty string. */
    emptyNameSpanId: string;
  };
  timeOdd: {
    traceId: string;
    spans: number;
    rootSpanId: string;
    beforeParentSpanId: string;
    endsBeforeStartSpanId: string;
    zeroSpanId: string;
    threeDaysSpanId: string;
    openSpanId: string;
    timeoutSpanId: string;
  };
  /** Traces whose status and error text do not go together the usual way. */
  statusCases: { traceId: string; status: SpanStatus; errorText: string | null }[];
  cycle: { traceId: string; spanIds: string[] };
  manyModels: { traceId: string; spans: number; models: string[] };
  /** A 275-character trace id, one that ends like a file name, and one called "assets". */
  longTraceId: string;
  dotsTraceId: string;
  assetsTraceId: string;
  /** One tenant with 45 namespaces, one span each. */
  many: { tenant: string; namespaces: string[]; traceId: string };
  /** A tenant and namespace of about 70 characters each. */
  longNames: { tenant: string; namespace: string; traceId: string };
  /** A tenant and namespace named like the viewer's own files. */
  fileNames: { tenant: string; namespace: string; traceId: string };
  /** Japanese, Arabic and Cyrillic names. */
  otherScripts: { tenant: string; namespace: string; traceId: string; spanId: string };
}

export interface OddCorpus {
  spans: OddSpan[];
  facts: OddFacts;
}

function worst(statuses: SpanStatus[]): SpanStatus {
  return statuses.includes("error") ? "error" : statuses.includes("timeout") ? "timeout" : "ok";
}

function must<T>(value: T | undefined | null, what: string): T {
  if (value === undefined || value === null) throw new Error(`odd corpus: ${what} is missing`);
  return value;
}

export function buildOddCorpus(): OddCorpus {
  const spans = buildOddSpans();

  const byTrace = new Map<string, OddSpan[]>();
  for (const one of spans) {
    const key = JSON.stringify([one.tenant_id, one.namespace, one.trace_id]);
    byTrace.set(key, [...(byTrace.get(key) ?? []), one]);
  }
  const traceList: OddTrace[] = [...byTrace.values()].map((group) => {
    const first = must(group[0], "a span");
    return { tenant: first.tenant_id, namespace: first.namespace, traceId: first.trace_id, spans: group.length, status: worst(group.map((one) => one.status)) };
  });
  const of = (traceId: string, tenant: string = ODD.tenant, namespace: string = ODD.namespace) =>
    must(byTrace.get(JSON.stringify([tenant, namespace, traceId])), `trace ${traceId}`);

  const byNamespace = new Map<string, { tenant: string; namespace: string; traces: number; spans: number }>();
  for (const trace of traceList) {
    const key = JSON.stringify([trace.tenant, trace.namespace]);
    const entry = byNamespace.get(key) ?? { tenant: trace.tenant, namespace: trace.namespace, traces: 0, spans: 0 };
    entry.traces += 1;
    entry.spans += trace.spans;
    byNamespace.set(key, entry);
  }
  // The order GET /v1/namespaces uses: by tenant, then namespace, as bytes.
  const bytewise = (left: string, right: string) => Buffer.compare(Buffer.from(left), Buffer.from(right));
  const namespaces = [...byNamespace.values()].sort((left, right) => bytewise(left.tenant, right.tenant) || bytewise(left.namespace, right.namespace));
  const mainTraces = traceList.filter((trace) => trace.tenant === ODD.tenant && trace.namespace === ODD.namespace);

  const urlTrace = of(ODD.urlTraceId, ODD.urlTenant, ODD.urlNamespace);
  const wide = of(ODD.wideTraceId);
  const wideRoot = must(wide[0], "the wide root");
  const longRoot = must(of(ODD.longThingsTraceId)[0], "the long root");
  const bigInput = must(of(ODD.longThingsTraceId).find((one) => one.span_id === "child-2mb"), "the 2 MB span");
  const statusCase = (traceId: string) => {
    const group = of(traceId);
    return { traceId, status: worst(group.map((one) => one.status)), errorText: group.find((one) => one.error !== null)?.error ?? null };
  };
  const unique = (values: (string | null)[]) => [...new Set(values.filter((value): value is string => value !== null))];

  const facts: OddFacts = {
    traces: traceList.length,
    spans: spans.length,
    tenants: unique(namespaces.map((entry) => entry.tenant)),
    namespaces,
    traceList,
    main: {
      tenant: ODD.tenant,
      namespace: ODD.namespace,
      traces: mainTraces.length,
      spans: mainTraces.reduce((sum, trace) => sum + trace.spans, 0),
      traceIds: mainTraces.map((trace) => trace.traceId),
    },
    urlSyntax: {
      tenant: ODD.urlTenant,
      namespace: ODD.urlNamespace,
      traceId: ODD.urlTraceId,
      spans: urlTrace.length,
      rootSpanId: must(urlTrace[0], "the url-syntax root").span_id,
      spanIds: urlTrace.slice(1).map((one) => ({
        id: one.span_id,
        name: one.name,
        parentId: must(one.parent_span_id, "a parent"),
        type: typeof one.span_type === "string" ? one.span_type : one.span_type.custom,
        status: one.status,
      })),
      model: ODD.urlModel,
      error: ODD.htmlError,
      plainCopy: { tenant: ODD.tenant, namespace: ODD.namespace, traceId: ODD.urlTraceId },
    },
    deep: {
      traceId: ODD.deepTraceId,
      spans: DEEP_LEVELS,
      depth: DEEP_LEVELS,
      rootSpanId: "d0",
      deepestSpanId: `d${DEEP_LEVELS - 1}`,
      spanIds: of(ODD.deepTraceId).map((one) => one.span_id),
    },
    wide: {
      traceId: ODD.wideTraceId,
      spans: wide.length,
      rootSpanId: wideRoot.span_id,
      lastSpanId: must(wide.at(-1), "the last wide span").span_id,
      rootChildren: wide.filter((one) => one.parent_span_id === wideRoot.span_id).length,
      errorSpans: wide.filter((one) => one.status === "error").length,
      timeoutSpans: wide.filter((one) => one.status === "timeout").length,
      needleSpanIds: wide.filter((one) => one.name.startsWith("needle-")).map((one) => one.span_id),
      models: unique(wide.map((one) => one.model)).sort(),
    },
    longThings: {
      traceId: ODD.longThingsTraceId,
      spans: of(ODD.longThingsTraceId).length,
      rootSpanId: longRoot.span_id,
      name: longRoot.name,
      model: must(longRoot.model, "the long model"),
      provider: must(longRoot.provider, "the long provider"),
      errorChars: must(longRoot.error, "the long error").length,
      tags: longRoot.tags.length,
      scores: longRoot.scores.length,
      totalTokens: must(longRoot.tokens, "the huge token count").total,
      costUsd: must(longRoot.cost_usd, "the huge cost"),
      bigInputSpanId: bigInput.span_id,
      bigInputChars: (bigInput.input as { blob: string }).blob.length,
      scalarSpanId: "child-types",
      emptyNameSpanId: must(of(ODD.longThingsTraceId).find((one) => one.name === ""), "the span without a name").span_id,
    },
    timeOdd: {
      traceId: ODD.timeOddTraceId,
      spans: of(ODD.timeOddTraceId).length,
      rootSpanId: "root",
      beforeParentSpanId: "before-parent",
      endsBeforeStartSpanId: "negative",
      zeroSpanId: "zero",
      threeDaysSpanId: "days",
      openSpanId: "open",
      timeoutSpanId: "timeout-noerr",
    },
    statusCases: [ODD.wideTraceId, ODD.onlyTimeoutTraceId, ODD.errorNoTextTraceId, ODD.okWithErrorTextTraceId].map(statusCase),
    cycle: { traceId: ODD.cycleTraceId, spanIds: of(ODD.cycleTraceId).map((one) => one.span_id) },
    manyModels: { traceId: ODD.manyModelsTraceId, spans: MANY_MODELS, models: unique(of(ODD.manyModelsTraceId).map((one) => one.model)) },
    longTraceId: ODD.longTraceId,
    dotsTraceId: ODD.dotsTraceId,
    assetsTraceId: ODD.assetsTraceId,
    many: { tenant: ODD.manyTenant, namespaces: manyNamespaces(), traceId: "t" },
    longNames: { tenant: ODD.longTenant, namespace: ODD.longNamespace, traceId: "t" },
    fileNames: { tenant: ODD.fileTenant, namespace: ODD.fileNamespace, traceId: "t" },
    otherScripts: { tenant: ODD.scriptTenant, namespace: ODD.scriptNamespace, traceId: ODD.scriptTraceId, spanId: ODD.scriptSpanId },
  };
  return { spans, facts };
}
