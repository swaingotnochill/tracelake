// Fills a server for record-debug-demo.mjs: twin groups from tracelake-gen,
// the debugging trace of e2e/harness/debug-corpus.ts, and a small trace for
// the demo to delete. Run with Node 22.6+ (it reads a .ts file):
//
//   node --experimental-strip-types scripts/debug-demo-data.mjs
//
// DEMO_BASE (default http://127.0.0.1:8091), DEMO_TENANT (acme), DEMO_NAMESPACE
// (agents), DEMO_GEN (the tracelake-gen binary, default ../target/release/tracelake-gen),
// DEMO_DEBUG_TRACE, DEMO_SCRATCH_TRACE as in the recording script.
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
const { debugTrace } = await import("../e2e/harness/debug-corpus.ts");
const BASE = process.env.DEMO_BASE ?? "http://127.0.0.1:8091";
const TENANT = process.env.DEMO_TENANT ?? "acme";
const NAMESPACE = process.env.DEMO_NAMESPACE ?? "agents";
const GEN = process.env.DEMO_GEN ?? new URL("../../target/release/tracelake-gen", import.meta.url).pathname;
const post = async (spans) => {
  const answer = await fetch(BASE + "/v1/spans", { method: "POST", headers: { "content-type": "application/json" }, body: typeof spans === "string" ? spans : JSON.stringify({ spans }) });
  if (!answer.ok) throw new Error("POST /v1/spans: " + answer.status + " " + (await answer.text()));
  return (await answer.json()).written;
};
const out = fs.mkdtempSync(path.join(os.tmpdir(), "debug-demo-"));
execFileSync(GEN, ["--out", out, "--traces", "0", "--twins", "6", "--seed", "2026", "--shape", "coding", "--tenant", TENANT, "--namespace", NAMESPACE, "--no-jsonl"], { stdio: "inherit" });
let written = 0;
for (const name of fs.readdirSync(out).filter((file) => /^batch-\d+\.json$/.test(file)).sort()) written += await post(fs.readFileSync(path.join(out, name), "utf8"));
written += await post(debugTrace(TENANT, NAMESPACE, process.env.DEMO_DEBUG_TRACE ?? "nightly-export-run"));
const scratch = debugTrace(TENANT, NAMESPACE, process.env.DEMO_SCRATCH_TRACE ?? "scratch-run").filter((span) => ["debug-agent", "plan", "search-1"].includes(span.span_id));
written += await post(scratch);
await fetch(BASE + "/v1/compact", { method: "POST" });
fs.rmSync(out, { recursive: true, force: true });
console.log("wrote", written, "spans to", TENANT + "/" + NAMESPACE);
