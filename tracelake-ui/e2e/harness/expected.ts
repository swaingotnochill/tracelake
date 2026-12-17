// The oracle (oracle.ts) loaded for one test corpus, once per worker: what a
// search over it must return, worked out from the corpus's own spans.
import fs from "node:fs";
import path from "node:path";
import { deriveTraces, type OracleTrace, readSpans, type SearchBody, search } from "./oracle";
import { corporaDir } from "./paths";
import type { Span } from "./span";

export type CorpusName = "synthetic" | "small" | "prod" | "edge";

const DIRS: Record<CorpusName, string> = { synthetic: "acme-synthetic", small: "acme-small", prod: "globex-prod", edge: "acme-edge" };
const loaded = new Map<CorpusName, OracleTrace[]>();

/** A corpus's spans: spans.jsonl for a generated one, the batch files for a hand-built one. */
function corpusSpans(name: CorpusName): Span[] {
  const dir = path.join(corporaDir, DIRS[name]);
  const jsonl = path.join(dir, "spans.jsonl");
  if (fs.existsSync(jsonl)) return readSpans(jsonl);
  const batches = fs.readdirSync(dir).filter((file) => /^batch-\d+\.json$/.test(file)).sort();
  return batches.flatMap((file) => (JSON.parse(fs.readFileSync(path.join(dir, file), "utf8")) as { spans: Span[] }).spans);
}

/** Every trace of a corpus with its derived values (read once per worker). */
export function corpusTraces(name: CorpusName): OracleTrace[] {
  let traces = loaded.get(name);
  if (!traces) {
    traces = deriveTraces(corpusSpans(name));
    loaded.set(name, traces);
  }
  return traces;
}

/** What a search over a corpus must return: the trace ids in order, and the total as the server reports it. */
export function expectedSearch(name: CorpusName, body: SearchBody): { ids: string[]; total: number; capped: boolean; traces: OracleTrace[] } {
  const found = search(corpusTraces(name), body);
  return { ids: found.traces.map((trace) => trace.row.trace_id), total: found.total, capped: found.capped, traces: found.traces };
}
