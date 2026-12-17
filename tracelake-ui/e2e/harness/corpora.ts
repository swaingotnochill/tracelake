// The test corpora: three made by tracelake-gen and one built by hand. Each is
// kept under e2e/.cache/corpora and reused for as long as its key matches.
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";
import { promisify } from "node:util";
import { buildEdgeCorpus, EDGE_NAMESPACE, EDGE_TENANT, type EdgeFacts } from "./edge-corpus";
import { buildOddCorpus, type OddFacts } from "./odd-corpus";
import { corporaDir, genBin, repoRoot } from "./paths";
import type { Span } from "./span";
import type { CorpusFacts, TwinGroup } from "./state";

const run = promisify(execFile);

/** Bump to make every cached corpus stale after a change to this file. */
const CACHE_VERSION = 2;
const KEY_FILE = "e2e-corpus.json";
const HAND_BUILT_BATCH_SPANS = 1000;

export type GeneratedName = "synthetic" | "small" | "prod" | "twins";

interface GeneratedSpec {
  name: GeneratedName;
  tenant: string;
  namespace: string;
  args: string[];
}

/** tracelake-gen flags per corpus; anything not named keeps the generator's default. */
export const GENERATED: readonly GeneratedSpec[] = [
  { name: "synthetic", tenant: "acme", namespace: "synthetic", args: ["--traces", "10000", "--twins", "20", "--seed", "42"] },
  {
    name: "small",
    tenant: "acme",
    namespace: "small",
    args: ["--namespace", "small", "--traces", "200", "--seed", "7", "--shape", "support"],
  },
  {
    name: "prod",
    tenant: "globex",
    namespace: "prod",
    args: ["--tenant", "globex", "--namespace", "prod", "--traces", "500", "--seed", "11"],
  },
  // Only twin groups, a hundred of them, for the comparison page: each is a baseline, a failing and a retry trace.
  { name: "twins", tenant: "acme", namespace: "twins", args: ["--namespace", "twins", "--traces", "0", "--twins", "100", "--seed", "2026"] },
];

/** 06:00 to 08:24 on the generator's default day: a tenth of its 24-hour window. */
const TIME_SLICE = { start: "2026-11-01T06:00:00Z", end: "2026-11-01T08:24:00Z" };
/** A word the generator puts in some traces of every corpus, but never in all. */
const TEXT_TERM = "refund";
const TEXT_TERM_AS_WORD = new RegExp(`(^|[^a-z0-9])${TEXT_TERM}([^a-z0-9]|$)`, "i");
const SAMPLES_PER_SHAPE = 5;
const SHAPE_BY_ROOT_NAME: Record<string, string> = {
  "support-agent": "support",
  "coding-agent": "coding",
  "rag-pipeline": "rag",
};

export interface BatchFile {
  file: string;
  spans: number;
}

/** A corpus on disk, ready to post. */
export interface Corpus<Facts> {
  name: string;
  /** What to call it in a message: "acme/synthetic". */
  label: string;
  /** Where its spans go. The odd corpus is spread over several tenants and has "*" here. */
  tenant: string;
  namespace: string;
  dir: string;
  batches: BatchFile[];
  /** Hash of the span data; a server's data directory is valid for these hashes only. */
  contentHash: string;
  facts: Facts;
  /** False when the cached copy was used. */
  generated: boolean;
}

export interface Corpora {
  synthetic: Corpus<CorpusFacts>;
  small: Corpus<CorpusFacts>;
  prod: Corpus<CorpusFacts>;
  twins: Corpus<CorpusFacts>;
  edge: Corpus<EdgeFacts>;
  /** Goes to a server of its own. */
  odd: Corpus<OddFacts>;
}

interface CacheRecord<Facts> {
  key: string;
  contentHash: string;
  batches: BatchFile[];
  facts: Facts;
}

interface GenManifest {
  counts: {
    traces: number;
    spans: number;
    traces_by_shape: Record<string, number>;
    spans_by_status: Record<string, number>;
    failed_traces: number;
  };
  twins: {
    group: string;
    baseline_trace_id: string;
    failing_trace_id: string;
    failing_span_id: string;
    failing_span_name: string;
    error: string;
    retry_trace_id: string;
    retried_span_id: string;
    retried_span_name: string;
    retry_span_id: string;
    retry_shift_ms: number;
  }[];
  batches: { file: string; spans: number; bytes: number }[];
  late_batches: unknown[];
}

function sha256(text: string): string {
  return createHash("sha256").update(text).digest("hex");
}

async function hashFile(file: string): Promise<string> {
  const hash = createHash("sha256");
  for await (const chunk of fs.createReadStream(file)) hash.update(chunk as Buffer);
  return hash.digest("hex");
}

function readCache<Facts>(dir: string, key: string): CacheRecord<Facts> | undefined {
  const file = path.join(dir, KEY_FILE);
  if (!fs.existsSync(file)) return undefined;
  try {
    const record = JSON.parse(fs.readFileSync(file, "utf8")) as CacheRecord<Facts>;
    const complete = record.batches.every((batch) => fs.existsSync(path.join(dir, batch.file)));
    return record.key === key && complete ? record : undefined;
  } catch {
    return undefined;
  }
}

function writeCache<Facts>(dir: string, record: CacheRecord<Facts>): void {
  fs.writeFileSync(path.join(dir, KEY_FILE), `${JSON.stringify(record, null, 2)}\n`);
}

interface TraceNotes {
  spans: number;
  rootName?: string;
  rootStatus?: string;
  twin: boolean;
  statuses: Set<string>;
  models: Set<string>;
  inSlice: boolean;
  hasTerm: boolean;
}

function bump(counts: Record<string, number>, key: string): void {
  counts[key] = (counts[key] ?? 0) + 1;
}

function sorted(counts: Record<string, number>): Record<string, number> {
  return Object.fromEntries(Object.entries(counts).sort(([a], [b]) => a.localeCompare(b)));
}

/** Reads spans.jsonl once and works out the answers the specs compare against. */
async function factsFromSpans(spec: GeneratedSpec, dir: string, manifest: GenManifest): Promise<CorpusFacts> {
  const traces = new Map<string, TraceNotes>();
  const spansByStatus: Record<string, number> = {};
  const sliceStart = Date.parse(TIME_SLICE.start);
  const sliceEnd = Date.parse(TIME_SLICE.end);
  let spans = 0;
  let first = "";
  let last = "";

  const lines = readline.createInterface({ input: fs.createReadStream(path.join(dir, "spans.jsonl")), crlfDelay: Infinity });
  for await (const line of lines) {
    if (line === "") continue;
    const span = JSON.parse(line) as Span;
    spans++;
    let notes = traces.get(span.trace_id);
    if (!notes) {
      notes = { spans: 0, twin: false, statuses: new Set(), models: new Set(), inSlice: false, hasTerm: false };
      traces.set(span.trace_id, notes);
    }
    notes.spans++;
    notes.statuses.add(span.status);
    if (span.model) notes.models.add(span.model);
    if (span.parent_span_id === null) {
      notes.rootName = span.name;
      notes.rootStatus = span.status;
      notes.twin = span.attributes?.twin !== undefined;
    }
    const start = Date.parse(span.start_time);
    if (start >= sliceStart && start <= sliceEnd) notes.inSlice = true;
    // The fields the server's text index covers.
    if (!notes.hasTerm) {
      const searched = [span.name, JSON.stringify(span.input ?? ""), JSON.stringify(span.output ?? ""), span.error ?? ""];
      notes.hasTerm = searched.some((text) => TEXT_TERM_AS_WORD.test(text));
    }
    if (first === "" || span.start_time < first) first = span.start_time;
    if (span.start_time > last) last = span.start_time;
    bump(spansByStatus, span.status);
  }

  const tracesByShape: Record<string, number> = {};
  const tracesWithStatus: Record<string, number> = {};
  const tracesByModel: Record<string, number> = {};
  const sampleTraceIds: Record<string, string[]> = {};
  const errorTraceIds: string[] = [];
  const shapeOf = new Map<string, string>();
  let failedTraces = 0;
  let inSlice = 0;
  let withTerm = 0;
  let largest = { traceId: "", spans: 0 };
  for (const [traceId, notes] of traces) {
    const shape = SHAPE_BY_ROOT_NAME[notes.rootName ?? ""] ?? "unknown";
    shapeOf.set(traceId, shape);
    bump(tracesByShape, shape);
    for (const status of notes.statuses) bump(tracesWithStatus, status);
    for (const model of notes.models) bump(tracesByModel, model);
    if (notes.rootStatus === "error") failedTraces++;
    if (notes.inSlice) inSlice++;
    if (notes.hasTerm) withTerm++;
    if (notes.spans > largest.spans) largest = { traceId, spans: notes.spans };
    if (notes.twin) continue;
    const samples = (sampleTraceIds[shape] ??= []);
    if (notes.rootStatus === "ok" && samples.length < SAMPLES_PER_SHAPE) samples.push(traceId);
    if (notes.rootStatus === "error" && errorTraceIds.length < SAMPLES_PER_SHAPE) errorTraceIds.push(traceId);
  }

  // The manifest is the generator's own count; disagreeing with it means this
  // reader is wrong, and every expected answer with it.
  const counts = manifest.counts;
  if (counts.spans !== spans || counts.traces !== traces.size || counts.failed_traces !== failedTraces) {
    throw new Error(
      `${spec.tenant}/${spec.namespace}: spans.jsonl has ${traces.size} traces, ${spans} spans, ${failedTraces} failed; ` +
        `manifest.json says ${counts.traces}, ${counts.spans}, ${counts.failed_traces}`,
    );
  }

  const twins: TwinGroup[] = manifest.twins.map((twin) => ({
    group: twin.group,
    shape: shapeOf.get(twin.baseline_trace_id) ?? "unknown",
    baselineTraceId: twin.baseline_trace_id,
    failingTraceId: twin.failing_trace_id,
    failingSpanId: twin.failing_span_id,
    failingSpanName: twin.failing_span_name,
    failingError: twin.error,
    retryTraceId: twin.retry_trace_id,
    retriedSpanId: twin.retried_span_id,
    retriedSpanName: twin.retried_span_name,
    retrySpanId: twin.retry_span_id,
    retryShiftMs: twin.retry_shift_ms,
  }));

  return {
    tenant: spec.tenant,
    namespace: spec.namespace,
    generatorArgs: spec.args,
    traces: traces.size,
    spans,
    tracesByShape: sorted(tracesByShape),
    spansByStatus: sorted(spansByStatus),
    failedTraces,
    tracesWithStatus: sorted(tracesWithStatus),
    tracesByModel: sorted(tracesByModel),
    sampleTraceIds,
    errorTraceIds,
    largestTrace: largest,
    firstSpanStart: first,
    lastSpanStart: last,
    timeSlice: { ...TIME_SLICE, matchingTraces: inSlice },
    textTerm: { term: TEXT_TERM, matchingTraces: withTerm },
    twins,
  };
}

async function generated(spec: GeneratedSpec): Promise<Corpus<CorpusFacts>> {
  const dir = path.join(corporaDir, `${spec.tenant}-${spec.namespace}`);
  const bin = fs.statSync(genBin);
  const key = sha256(JSON.stringify({ CACHE_VERSION, args: spec.args, size: bin.size, mtimeMs: bin.mtimeMs, TIME_SLICE, TEXT_TERM }));
  const common = { name: spec.name, label: `${spec.tenant}/${spec.namespace}`, tenant: spec.tenant, namespace: spec.namespace, dir };

  const cached = readCache<CorpusFacts>(dir, key);
  if (cached) return { ...common, batches: cached.batches, contentHash: cached.contentHash, facts: cached.facts, generated: false };

  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
  try {
    await run(genBin, ["--out", dir, ...spec.args], { cwd: repoRoot });
  } catch (error) {
    const detail = (error as { stderr?: string }).stderr ?? String(error);
    throw new Error(`tracelake-gen failed for ${spec.tenant}/${spec.namespace}: ${detail}`);
  }

  const manifest = JSON.parse(fs.readFileSync(path.join(dir, "manifest.json"), "utf8")) as GenManifest;
  if (manifest.late_batches.length > 0) throw new Error(`${spec.name}: late batches are not supported by this harness`);
  const batches = manifest.batches.map(({ file, spans }) => ({ file, spans }));
  const facts = await factsFromSpans(spec, dir, manifest);
  const contentHash = await hashFile(path.join(dir, "spans.jsonl"));
  writeCache(dir, { key, contentHash, batches, facts });
  return { ...common, batches, contentHash, facts, generated: true };
}

/** Writes a corpus that was built in TypeScript as batch files, unless the same bytes are there already. */
function handBuilt<Facts>(place: { name: string; label: string; tenant: string; namespace: string }, spans: unknown[], facts: Facts): Corpus<Facts> {
  const dir = path.join(corporaDir, place.name === "odd" ? "odd" : `${place.tenant}-${place.namespace}`);
  const bodies: string[] = [];
  const batches: BatchFile[] = [];
  for (let at = 0; at < spans.length; at += HAND_BUILT_BATCH_SPANS) {
    const slice = spans.slice(at, at + HAND_BUILT_BATCH_SPANS);
    bodies.push(JSON.stringify({ spans: slice }));
    batches.push({ file: `batch-${String(batches.length + 1).padStart(6, "0")}.json`, spans: slice.length });
  }
  // Building is instant, so the key is simply the bytes that would be posted.
  const contentHash = sha256(bodies.join("\n"));
  const common = { ...place, dir, batches, contentHash, facts };

  if (readCache<Facts>(dir, contentHash)) return { ...common, generated: false };
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
  batches.forEach((batch, index) => fs.writeFileSync(path.join(dir, batch.file), bodies[index] ?? ""));
  writeCache(dir, { key: contentHash, contentHash, batches, facts });
  return { ...common, generated: true };
}

function edge(): Corpus<EdgeFacts> {
  const { spans, facts } = buildEdgeCorpus();
  return handBuilt({ name: "edge", label: `${EDGE_TENANT}/${EDGE_NAMESPACE}`, tenant: EDGE_TENANT, namespace: EDGE_NAMESPACE }, spans, facts);
}

function odd(): Corpus<OddFacts> {
  const { spans, facts } = buildOddCorpus();
  const label = `odd (${facts.tenants.length} tenants, ${facts.namespaces.length} namespaces)`;
  return handBuilt({ name: "odd", label, tenant: "*", namespace: "odd" }, spans, facts);
}

/** Generates whatever is missing or stale and returns every corpus. */
export async function prepareCorpora(): Promise<Corpora> {
  if (!fs.existsSync(genBin)) {
    throw new Error(`${genBin} is missing: run without E2E_SKIP_BUILD=1, or build it with cargo build --release -p tracelake-gen`);
  }
  fs.mkdirSync(corporaDir, { recursive: true });
  const [synthetic, small, prod, twins] = await Promise.all(GENERATED.map(generated));
  if (!synthetic || !small || !prod || !twins) throw new Error("a generated corpus is missing");
  return { synthetic, small, prod, twins, edge: edge(), odd: odd() };
}
