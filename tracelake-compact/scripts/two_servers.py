#!/usr/bin/env python3
"""Two real tracelake-server processes on one data directory: who may compact, what the
other one answers, and what a server started after a kill does. Verification tool.

  two_servers.py <work_dir>      (server binary in TRACELAKE_SERVER_BIN)
"""
import json, os, signal, socket, subprocess, sys, time, urllib.request, urllib.error

BIN = os.environ["TRACELAKE_SERVER_BIN"]
LEASE = 3000
GRACE = 1000


def free_port():
    while True:
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        if port > 19000:
            return port


def http(port, method, path, body=None, timeout=60):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request("http://127.0.0.1:%d%s" % (port, path), data=data, method=method,
                                 headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()
    except Exception as e:
        return None, {}, repr(e)


def start(work, name, data):
    port = free_port()
    env = dict(os.environ, TRACELAKE_ADDR="127.0.0.1:%d" % port, TRACELAKE_DATA_DIR=data,
               TRACELAKE_STORE="local", TRACELAKE_MANIFEST_LEASE_MS=str(LEASE),
               TRACELAKE_ORPHAN_GRACE_MS=str(GRACE), TRACELAKE_COMPACT_INTERVAL_MS="0",
               TRACELAKE_UI_DIR=os.path.join(work, "no-ui"))
    log = open(os.path.join(work, name + ".log"), "w")
    p = subprocess.Popen([BIN], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL, cwd=work)
    deadline = time.time() + 60
    while time.time() < deadline:
        if p.poll() is not None:
            print("  %s ended at start-up with code %s: %s" % (name, p.returncode, tail(work, name)))
            return p, port
        status, _, _ = http(port, "GET", "/v1/namespaces", timeout=2)
        if status is not None:
            break
        time.sleep(0.1)
    print("  %s up: pid %d, port %d" % (name, p.pid, port))
    return p, port


def tail(work, name, n=6):
    lines = open(os.path.join(work, name + ".log")).read().splitlines()
    keep = [l for l in lines if not l.startswith("  ") and "endpoints" not in l]
    return keep[-n:]


def span(trace, i):
    return {"tenant_id": "acme", "namespace": "prod", "trace_id": trace, "span_id": "%s-s%d" % (trace, i),
            "parent_span_id": None, "span_type": "llm", "name": "run", "start_time": "2026-10-01T12:00:00Z",
            "end_time": None, "status": "ok", "input": {"q": trace}, "output": None, "tokens": None,
            "cost_usd": None, "model": None, "provider": None, "error": None}


def put_spans(port, trace, n=3):
    return http(port, "POST", "/v1/spans", {"spans": [span(trace, i) for i in range(n)]})


def show(label, r):
    status, headers, body = r
    extra = ""
    if "retry-after" in {k.lower() for k in headers}:
        extra = " Retry-After=%s" % next(v for k, v in headers.items() if k.lower() == "retry-after")
    print("  %-46s -> %s%s %s" % (label, status, extra, body[:200]))
    return r


def lock(data, sub="segments/acme/prod"):
    try:
        return json.load(open(os.path.join(data, sub, "manifest.lock")))
    except (OSError, ValueError) as e:
        return {"error": str(e)}


def main():
    work = os.path.abspath(sys.argv[1])
    data = os.path.join(work, "data")
    os.makedirs(data)
    procs = []
    try:
        print("1. first server alone")
        a, pa = start(work, "A", data); procs.append(a)
        show("A: POST /v1/spans t-a1", put_spans(pa, "t-a1"))
        show("A: POST /v1/compact", http(pa, "POST", "/v1/compact"))
        schema = {"version": 1, "table": "findings", "primary_key": "finding_id", "fields": [
            {"name": "finding_id", "field_type": "string", "required": True},
            {"name": "score", "field_type": "string", "required": True}]}
        show("A: PUT table schema", http(pa, "PUT", "/v1/tables/acme/prod/findings/schema", schema))
        show("A: POST records", http(pa, "POST", "/v1/tables/acme/prod/findings/records",
                                     {"records": [{"finding_id": "f-%d" % i, "score": str(i)} for i in range(5)]}))
        show("A: POST /v1/compact (records)", http(pa, "POST", "/v1/compact"))
        print("  lock files: namespace", lock(data), "table", lock(data, "segments/acme/prod/tables/findings"))

        print("2. second server on the same data directory while A lives; A gets no request")
        b, pb = start(work, "B", data); procs.append(b)
        t_b = time.time()
        show("B: GET trace t-a1", http(pb, "GET", "/v1/traces/acme/prod/t-a1"))
        show("B: POST /v1/spans t-b1", put_spans(pb, "t-b1"))
        answers = []
        first_ok = None
        while time.time() - t_b < LEASE / 1000.0 * 4 + 20:
            status, headers, body = http(pb, "POST", "/v1/compact")
            ra = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
            answers.append((round(time.time() - t_b, 1), status, ra))
            if status == 200:
                first_ok = time.time() - t_b
                print("  B: POST /v1/compact answered 200 %.1f s after B started, A still running: %s; body %s"
                      % (first_ok, a.poll() is None, body[:120]))
                break
            last = body
            time.sleep(0.4)
        print("  B's answers before that (seconds after B's start, status, Retry-After):", answers[:-1] if first_ok else answers)
        if first_ok is None:
            print("  B was refused for the whole %.0f s; last body %s" % (time.time() - t_b, last[:160]))
        print("  A log:", [l for l in tail(work, "A", 12) if "another process" in l or "error" in l])
        print("  lock file:", lock(data), "A pid", a.pid, "B pid", b.pid)
        show("A: POST /v1/spans t-a2 (A is fenced)", put_spans(pa, "t-a2"))
        show("A: POST /v1/compact (A is fenced)", http(pa, "POST", "/v1/compact"))
        status, _, body = http(pa, "GET", "/v1/traces/acme/prod/t-a1")
        print("  A: GET trace t-a1 -> %s" % status)
        schema2 = dict(schema, fields=[schema["fields"][0], {"name": "score", "field_type": "i64", "required": True}])
        show("B: PUT table schema with a type change", http(pb, "PUT", "/v1/tables/acme/prod/findings/schema", schema2))
        show("B: GET record f-3", http(pb, "GET", "/v1/tables/acme/prod/findings/records/f-3"))
        time.sleep(LEASE / 1000.0 * 1.5)
        print("  lock files 1.5 leases later: namespace", lock(data).get("owner"), "table",
              lock(data, "segments/acme/prod/tables/findings").get("owner"), "(B is %s-...)" % b.pid)
        show("B: POST /v1/spans t-b2", put_spans(pb, "t-b2"))
        show("B: POST /v1/compact", http(pb, "POST", "/v1/compact"))

        print("3. A is killed")
        a.kill(); a.wait()
        for trace in ("t-a1", "t-b1", "t-b2", "t-a2"):
            status, _, body = http(pb, "GET", "/v1/traces/acme/prod/" + trace)
            n = len(json.loads(body).get("spans", [])) if status == 200 else None
            print("  B: GET trace %s -> %s, %s spans" % (trace, status, n))

        print("4. B is killed; an orphan file is left; C starts at once")
        b.kill(); b.wait()
        t_kill = time.time()
        orphan = os.path.join(data, "segments/acme/prod/segment-000099.tracepack")
        open(orphan, "w").write("left by a crash")
        old = time.time() - GRACE / 1000.0 - 60
        os.utime(orphan, (old, old))
        c, pc = start(work, "C", data); procs.append(c)
        show("C: POST /v1/compact right after start", http(pc, "POST", "/v1/compact"))
        gone_at = None
        while time.time() - t_kill < LEASE / 1000.0 + 15:
            if not os.path.exists(orphan):
                gone_at = time.time() - t_kill
                break
            time.sleep(0.1)
        print("  orphan file deleted %s s after the kill (lease %.1f s)" % (gone_at and round(gone_at, 2), LEASE / 1000.0))
        print("  C log:", [l for l in tail(work, "C", 30) if "maintenance" in l or "orphan" in l or "lock" in l])
        show("C: POST /v1/compact after the lease", http(pc, "POST", "/v1/compact"))
        for trace in ("t-a1", "t-b1", "t-b2", "t-a2"):
            status, _, body = http(pc, "GET", "/v1/traces/acme/prod/" + trace)
            n = len(json.loads(body).get("spans", [])) if status == 200 else None
            print("  C: GET trace %s -> %s, %s spans" % (trace, status, n))
        m = json.load(open(os.path.join(data, "segments/acme/prod/manifest.json")))
        print("  manifest: generation %d, %d segments, files all present: %s" % (
            m["generation"], len(m["segments"]),
            all(os.path.getsize(os.path.join(data, f["path"])) == f["size_bytes"] for s in m["segments"] for f in s["files"])))
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
                p.wait()


if __name__ == "__main__":
    main()
