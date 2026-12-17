#!/usr/bin/env bash
# End-to-end check against a real server process.
#
# Builds the server and the generator, starts a fresh server on a spare port with
# its own temporary data directory, generates a corpus (twins, out-of-order
# batches, late spans), posts the batches, compacts, posts the late spans, and
# checks every trace the server returns against spans.jsonl, the twin groups
# against the manifest, and GET /v1/namespaces. Compacts again and re-checks.
# Stops the server and deletes the temporary directory at the end.
#
# Usage: tracelake-gen/scripts/live-check.sh [extra tracelake-gen flags]
# Env:   PORT (default 18090), KEEP=1 keeps the temporary directory.
set -euo pipefail

cd "$(dirname "$0")/../.."
export PATH="$HOME/.cargo/bin:$PATH"
PORT="${PORT:-18090}"
BASE="http://127.0.0.1:$PORT"
WORK="$(mktemp -d /tmp/tracelake-live-check.XXXXXX)"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ]; then kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true; fi
  if [ "${KEEP:-0}" = "1" ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT

if curl -s -o /dev/null "$BASE/"; then
  echo "port $PORT is already in use; set PORT to a free one" >&2
  exit 1
fi

echo "== building"
cargo build -q -p tracelake-server -p tracelake-gen

echo "== generating"
target/debug/tracelake-gen --out "$WORK/corpus" --traces 300 --twins 10 \
  --out-of-order --late-rate 0.2 --batch-spans 500 --namespace live-check "$@"

echo "== starting the server on $BASE"
TRACELAKE_ADDR="127.0.0.1:$PORT" TRACELAKE_DATA_DIR="$WORK/data" TRACELAKE_COMPACT_INTERVAL_MS=0 \
  target/debug/tracelake-server > "$WORK/server.log" 2>&1 &
SERVER_PID=$!
for _ in $(seq 1 100); do curl -s -o /dev/null "$BASE/" && break; sleep 0.2; done

post_all() {
  local pattern="$1"
  for f in "$WORK"/corpus/$pattern; do
    [ -e "$f" ] || continue
    curl -sS --fail-with-body "$BASE/v1/spans" -H 'content-type: application/json' -d @"$f" > /dev/null
  done
}

echo "== posting on-time batches, compacting, posting late batches"
post_all 'batch-*.json'
curl -sS --fail-with-body -X POST "$BASE/v1/compact" > /dev/null
post_all 'late-*.json'

echo "== checking"
BASE="$BASE" CORPUS="$WORK/corpus" python3 - <<'PYTHON'
import json, os, sys, urllib.request

base, corpus = os.environ["BASE"], os.environ["CORPUS"]
manifest = json.load(open(os.path.join(corpus, "manifest.json")))
tenant, namespace = manifest["config"]["tenant_id"], manifest["config"]["namespace"]
expected = {}
for line in open(os.path.join(corpus, "spans.jsonl")):
    span = json.loads(line)
    expected.setdefault(span["trace_id"], {})[span["span_id"]] = span

def get(path):
    with urllib.request.urlopen(base + path) as response:
        return json.load(response)

def post(path, body):
    request = urllib.request.Request(base + path, data=json.dumps(body).encode(), headers={"content-type": "application/json"})
    with urllib.request.urlopen(request) as response:
        return json.load(response)

def check_traces(phase):
    bad = 0
    for trace_id, spans in expected.items():
        got = {span["span_id"]: span for span in get(f"/v1/traces/{tenant}/{namespace}/{trace_id}")["spans"]}
        if got != spans:
            bad += 1
            if bad <= 3:
                missing = sorted(set(spans) - set(got)); extra = sorted(set(got) - set(spans))
                print(f"  MISMATCH {trace_id}: missing {missing[:5]}, unexpected {extra[:5]}")
    print(f"{phase}: {len(expected) - bad} of {len(expected)} traces match spans.jsonl")
    return bad == 0

ok = True
assert len(expected) == manifest["counts"]["traces"], "spans.jsonl and the manifest disagree"
print(f"late spans posted after compaction: {manifest['counts']['late_spans']}")
ok &= check_traces("after late delivery")

for group in manifest["twins"]:
    def root(trace_id):
        return next(s for s in expected[trace_id].values() if s["parent_span_id"] is None)
    fail = expected[group["failing_trace_id"]]
    retry = expected[group["retry_trace_id"]]
    good = (root(group["baseline_trace_id"])["status"] == "ok"
            and root(group["failing_trace_id"])["status"] == "error"
            and fail[group["failing_span_id"]]["status"] == "error"
            and group["retry_span_id"] in retry
            and len(retry) == len(expected[group["baseline_trace_id"]]) + 1)
    if not good:
        ok = False
        print(f"  TWIN GROUP WRONG: {group['group']}")
print(f"twin groups checked: {len(manifest['twins'])}")

try:
    listed = get("/v1/namespaces")["namespaces"]
    found = any(entry["tenant_id"] == tenant and entry["namespace"] == namespace for entry in listed)
    print(f"GET /v1/namespaces lists {tenant}/{namespace}: {found}")
    ok &= found
except Exception as error:
    ok = False
    print(f"GET /v1/namespaces failed: {error}")

post("/v1/compact", {})
ok &= check_traces("after a second compaction (late spans move into new segments)")

found = set()
cursor = None
while True:
    page = post("/v1/traces/search", {"tenant_id": tenant, "namespace": namespace, "text_query": "injected", "limit": 100, "cursor": cursor})
    found |= {row["trace_id"] for row in page["traces"]}
    cursor = page.get("next_cursor")
    if not cursor:
        break
fails = {g["failing_trace_id"] for g in manifest["twins"]}
print(f"text search for the injected twin failures finds all {len(fails)} failing twins: {fails <= found}")
ok &= fails <= found

print("PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
PYTHON
