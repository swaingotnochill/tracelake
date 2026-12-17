// What global-setup found and started, written to e2e/.cache/state.json for
// the specs to read through the `state` fixture.
import fs from "node:fs";
import type { EdgeFacts } from "./edge-corpus";
import type { OddFacts } from "./odd-corpus";
import { statePath } from "./paths";

export interface ServerInfo {
  baseUrl: string;
  port: number;
  pid: number;
  dataDir: string;
  logFile: string;
}

export interface TwinGroup {
  group: string;
  shape: string;
  baselineTraceId: string;
  failingTraceId: string;
  /** The step that fails in the failing twin; same id in the baseline. */
  failingSpanId: string;
  failingSpanName: string;
  failingError: string;
  retryTraceId: string;
  /** The baseline's tool call that the retry twin repeats. */
  retriedSpanId: string;
  retriedSpanName: string;
  /** The extra, failed call that only the retry twin has. */
  retrySpanId: string;
  retryShiftMs: number;
}

/** Expected answers for a generated corpus, worked out from its spans.jsonl. */
export interface CorpusFacts {
  tenant: string;
  namespace: string;
  /** The tracelake-gen flags that made it. */
  generatorArgs: string[];
  traces: number;
  spans: number;
  tracesByShape: Record<string, number>;
  spansByStatus: Record<string, number>;
  /** Traces whose root span has status error. */
  failedTraces: number;
  /** Traces with at least one span of that status: what a status search returns. */
  tracesWithStatus: Record<string, number>;
  /** Traces with at least one span of that model: what a model search returns. */
  tracesByModel: Record<string, number>;
  /** A few ordinary (not twin) trace ids per shape, roots with status ok. */
  sampleTraceIds: Record<string, string[]>;
  /** A few ordinary traces whose root span has status error. */
  errorTraceIds: string[];
  /** The trace with the most spans. */
  largestTrace: { traceId: string; spans: number };
  /** Earliest and latest span start time. */
  firstSpanStart: string;
  lastSpanStart: string;
  /**
   * A tenth of the generator's 24-hour window, with the traces that have a
   * span starting inside it. Both bounds are inclusive, as in a search.
   */
  timeSlice: { start: string; end: string; matchingTraces: number };
  /**
   * A word with the traces that hold it in a span name, input, output or
   * error: what a text_query for it returns. Some traces match, not all.
   */
  textTerm: { term: string; matchingTraces: number };
  twins: TwinGroup[];
}

export interface E2EState {
  createdAt: string;
  repoRoot: string;
  /** No authentication; holds every corpus; serves the viewer at /ui. */
  main: ServerInfo;
  /** Requires a bearer token; holds acme/small and globex/prod. */
  auth: ServerInfo & {
    adminToken: string;
    /** May read tenant acme only. */
    acmeReadToken: string;
    /** May read and write tenant acme: the token that can delete its traces. */
    acmeWriteToken: string;
    namespaces: { tenant: string; namespace: string }[];
  };
  /**
   * No authentication; holds only the odd corpus (harness/odd-corpus.ts):
   * awkward ids, a very deep and a very wide trace, 45 namespaces under one
   * tenant. It serves the viewer at /ui too: open it with
   * browser.newContext({ baseURL: state.odd.baseUrl }).
   */
  odd: ServerInfo & OddFacts;
  ui: {
    distDir: string;
    /** The viewer's address on the main server. */
    url: string;
    /** False while the server binary does not serve /ui yet. */
    served: boolean;
  };
  corpora: {
    /** acme/synthetic: about 10,000 traces of mixed shapes, with twin groups. */
    synthetic: CorpusFacts;
    /** acme/small: 200 support traces. */
    small: CorpusFacts;
    /** globex/prod: 500 traces of another tenant. */
    prod: CorpusFacts;
    /** acme/twins: 100 twin groups and nothing else (300 traces), for the comparison page. */
    twins: CorpusFacts;
    /** acme/edge: the hand-built traces. */
    edge: EdgeFacts;
  };
  /** Ready-made filters on acme/synthetic with the number of traces each matches. */
  search: {
    errorTraceId: string;
    model: { name: string; matchingTraces: number };
    /** Matches some traces but not all. */
    text: { term: string; matchingTraces: number };
    /** About a tenth of the corpus; both bounds are inclusive, on span start time. */
    timeRange: { start: string; end: string; matchingTraces: number };
  };
  /** How long each part of setup took, in milliseconds. */
  timings: Record<string, number>;
}

export function readState(): E2EState {
  if (!fs.existsSync(statePath)) {
    throw new Error(`${statePath} is missing: run the tests with "npx playwright test" so global setup writes it`);
  }
  return JSON.parse(fs.readFileSync(statePath, "utf8")) as E2EState;
}

export function writeState(state: E2EState): void {
  fs.writeFileSync(statePath, `${JSON.stringify(state, null, 2)}\n`);
}
