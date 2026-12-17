#!/usr/bin/env python3
"""Controller, watcher, reader and checker for the manifest-lock stress.

Verification tool, not part of the product. The worker processes are the Rust
example tracelake-compact/examples/lock_stress.rs (path in LOCK_STRESS_BIN).

  lock_stress.py run <round_dir> [options]    run one round and check it
  lock_stress.py check <round_dir>            check a finished round again
  lock_stress.py watch <ns_dir> <out>         (internal) inotify log
  lock_stress.py read <data_dir> <out>        (internal) manifest/lock reader
  lock_stress.py repro-overwrite <round_dir>  a stopped compactor writes over a published segment
"""
import argparse, ctypes, hashlib, json, os, random, re, signal, struct, subprocess, sys, time, zlib

BIN = os.environ.get("LOCK_STRESS_BIN", "")
RECORDS = os.environ.get("STRESS_MODE") == "records"
# the directory all workers share: the namespace's, or the table's in records mode
NS = os.path.join("segments", "t", "ns", "tables", "tbl") if RECORDS else os.path.join("segments", "t", "ns")
KEEP = {"manifest.json", "manifest.lock", "schema.json"}


def now_ms():
    return time.time() * 1000.0


class Out:
    def __init__(self, path):
        self.f = open(path, "a", buffering=1)

    def line(self, **kw):
        self.f.write(json.dumps(kw) + "\n")


# ---------------------------------------------------------------- watcher
IN_MOVED_TO, IN_DELETE, IN_Q_OVERFLOW = 0x80, 0x200, 0x4000
GEN_RE = re.compile(rb'"generation":(\d+)')
OWNER_RE = re.compile(rb'"owner":"([^"]*)"')


def watch(ns_dir, out_path):
    out = Out(out_path)
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    fd = libc.inotify_init1(0)
    if fd < 0 or libc.inotify_add_watch(fd, ns_dir.encode(), IN_MOVED_TO | IN_DELETE) < 0:
        raise OSError(ctypes.get_errno(), "inotify")
    out.line(ev="watching", t=now_ms())
    stop = []
    signal.signal(signal.SIGTERM, lambda *a: stop.append(1))
    import select
    while True:
        ready, _, _ = select.select([fd], [], [], 0.2)
        if not ready:
            if stop:
                break
            continue
        buf = os.read(fd, 1 << 20)
        t = now_ms()
        pos = 0
        counts = {}
        while pos < len(buf):
            _wd, mask, _cookie, length = struct.unpack_from("iIII", buf, pos)
            name = buf[pos + 16:pos + 16 + length].rstrip(b"\0").decode()
            pos += 16 + length
            if mask & IN_Q_OVERFLOW:
                out.line(ev="overflow", t=t)
                continue
            kind = "moved_to" if mask & IN_MOVED_TO else "delete"
            if name == "manifest.json" and kind == "moved_to":
                # generation and owner are near the start of the file
                try:
                    with open(os.path.join(ns_dir, name), "rb") as f:
                        head = f.read(4096)
                    gen = GEN_RE.search(head)
                    owner = OWNER_RE.search(head)
                    out.line(ev="manifest", t=t, tr=now_ms(), gen=int(gen.group(1)) if gen else None,
                             owner=owner.group(1).decode() if owner else None)
                except OSError as e:
                    out.line(ev="manifest", t=t, error=str(e))
            elif name == "manifest.lock" and kind == "moved_to":
                counts["lock"] = counts.get("lock", 0) + 1
            elif kind == "delete":
                out.line(ev="delete", t=t, name=name)
            else:
                out.line(ev="file", t=t, name=name)
        if counts:
            out.line(ev="lock_moves", t=t, n=counts["lock"])
    out.line(ev="stopped", t=now_ms())


# ---------------------------------------------------------------- reader
def check_files(data_dir, manifest, cache):
    """Problems of the files a manifest names: (path, what)."""
    bad = []
    for seg in manifest.get("segments", []):
        for f in seg["files"]:
            path = os.path.join(data_dir, f["path"])
            try:
                st = os.stat(path)
            except FileNotFoundError:
                bad.append((f["path"], "missing"))
                continue
            if st.st_size != f["size_bytes"]:
                bad.append((f["path"], "size %d, manifest says %d" % (st.st_size, f["size_bytes"])))
                continue
            key = (f["path"], st.st_ino, st.st_mtime_ns, st.st_size)
            crc = cache.get(key)
            if crc is None:
                try:
                    with open(path, "rb") as fh:
                        crc = zlib.crc32(fh.read())
                except FileNotFoundError:
                    bad.append((f["path"], "missing"))
                    continue
                cache[key] = crc
            if crc != f["crc32"]:
                bad.append((f["path"], "crc %d, manifest says %d" % (crc, f["crc32"])))
    return bad


def read_manifest_raw(data_dir):
    try:
        with open(os.path.join(data_dir, NS, "manifest.json"), "rb") as f:
            return f.read()
    except FileNotFoundError:
        return None


def read(data_dir, out_path):
    out = Out(out_path)
    stop = []
    signal.signal(signal.SIGTERM, lambda *a: stop.append(1))
    cache = {}
    last_gen, last_sha = 0, None
    last_lock = None
    polls = full_checks = 0
    last_full = 0.0
    reported = set()
    while not stop:
        t = now_ms()
        polls += 1
        # lock file
        try:
            with open(os.path.join(data_dir, NS, "manifest.lock"), "rb") as f:
                raw = f.read()
            try:
                lock = json.loads(raw)
                cur = (lock["owner"], lock["lease_expires_unix_ms"])
                if last_lock and last_lock[0] != cur[0]:
                    out.line(ev="lock_owner", t=t, prev=last_lock[0], prev_expires=last_lock[1],
                             owner=cur[0], expires=cur[1], early_ms=last_lock[1] - t)
                    if t < last_lock[1]:
                        out.line(ev="VIOLATION", what="lock taken over before the lease ran out", t=t,
                                 prev=last_lock[0], prev_expires=last_lock[1], owner=cur[0])
                if last_lock and last_lock[0] == cur[0] and cur[1] < last_lock[1]:
                    out.line(ev="VIOLATION", what="lease expiry moved backwards", t=t, owner=cur[0],
                             was=last_lock[1], now=cur[1])
                last_lock = cur
            except (ValueError, KeyError):
                out.line(ev="VIOLATION", what="lock file is not valid", t=t, raw=raw[:200].decode("latin1"))
        except FileNotFoundError:
            pass
        # manifest
        raw = read_manifest_raw(data_dir)
        if raw is not None:
            try:
                manifest = json.loads(raw)
            except ValueError:
                out.line(ev="VIOLATION", what="manifest is not valid JSON", t=t, size=len(raw))
                manifest = None
            if manifest is not None:
                gen = manifest["generation"]
                sha = hashlib.sha1(raw).hexdigest()
                if gen < last_gen:
                    out.line(ev="VIOLATION", what="generation went backwards", t=t, was=last_gen, now=gen)
                elif gen == last_gen and sha != last_sha:
                    out.line(ev="VIOLATION", what="two different manifests with one generation", t=t, gen=gen)
                new = gen != last_gen
                if new:
                    out.line(ev="gen", t=t, gen=gen, owner=manifest.get("owner"),
                             segments=len(manifest["segments"]),
                             pending=len(manifest.get("hot_deletes_pending", [])),
                             deleted=len(manifest.get("deleted", [])))
                last_gen, last_sha = gen, sha
                if new and t - last_full > 30:
                    last_full = t
                    full_checks += 1
                    bad = check_files(data_dir, manifest, cache)
                    if bad:
                        # confirmed only if the manifest is still the same one
                        raw2 = read_manifest_raw(data_dir)
                        if raw2 == raw:
                            bad2 = check_files(data_dir, manifest, cache)
                            raw3 = read_manifest_raw(data_dir)
                            if bad2 and raw3 == raw:
                                out.line(ev="VIOLATION", what="current manifest names a bad file", t=t,
                                         gen=gen, files=bad2[:8])
                        else:
                            # the manifest moved on; a file still named with the same record must still be good
                            try:
                                m2 = json.loads(raw2)
                            except ValueError:
                                m2 = None
                            if m2:
                                named = {f["path"]: f for s in m2["segments"] for f in s["files"]}
                                still = [b for b in bad if b[0] in named]
                                if still:
                                    bad2 = [b for b in check_files(data_dir, m2, cache)
                                            if b[0] in {s[0] for s in still}]
                                    raw3 = read_manifest_raw(data_dir)
                                    try:
                                        m3 = json.loads(raw3)
                                        named3 = {f["path"] for s in m3["segments"] for f in s["files"]}
                                    except ValueError:
                                        named3 = set()
                                    bad3 = [b for b in bad2 if b[0] in named3 and b[0] not in reported]
                                    if bad3:
                                        reported.update(b[0] for b in bad3)
                                        out.line(ev="VIOLATION", what="manifests keep naming a bad file", t=t,
                                                 gen=m2["generation"], files=bad3[:8])
                                out.line(ev="transient", t=t, gen=gen, n=len(bad))
        time.sleep(0.001)
    out.line(ev="stopped", t=now_ms(), polls=polls, full_checks=full_checks)


# ---------------------------------------------------------------- controller
def all_threads_stopped(pid):
    try:
        for tid in os.listdir("/proc/%d/task" % pid):
            with open("/proc/%d/task/%s/stat" % (pid, tid)) as f:
                if f.read().rsplit(")", 1)[1].split()[0] not in ("T", "t"):
                    return False
    except OSError:
        return True   # the thread or the process is gone
    return True



class Controller:
    def __init__(self, round_dir, a):
        self.round, self.a = round_dir, a
        self.data = os.path.join(round_dir, "data")
        self.ns = os.path.join(self.data, NS)
        self.logs = os.path.join(round_dir, "logs")
        os.makedirs(self.ns)
        os.makedirs(self.logs)
        self.out = Out(os.path.join(round_dir, "controller.jsonl"))
        self.rng = random.Random(a.seed)
        self.procs = {}      # slot -> (owner, Popen)
        self.stopped = {}    # slot -> time to continue
        self.restart = {}    # slot -> time to restart
        self.incarnation = {}

    def env(self, extra=None):
        env = dict(os.environ)
        env["STRESS_PAUSE_MS"] = str(self.a.pause_ms)
        if self.a.grace_ms is not None:
            env["STRESS_GRACE_MS"] = str(self.a.grace_ms)
        env["STRESS_DELETE_EVERY"] = str(self.a.delete_every)
        env.update(extra or {})
        return env

    def spawn_worker(self, owner, extra=None, lease=None):
        err = open(os.path.join(self.logs, owner + ".err"), "w")
        p = subprocess.Popen([BIN, "worker", self.data, owner, str(lease or self.a.lease_ms),
                              os.path.join(self.logs, owner + ".jsonl")],
                             env=self.env(extra), stdout=err, stderr=err, stdin=subprocess.DEVNULL)
        self.out.line(ev="spawn", t=now_ms(), owner=owner, pid=p.pid)
        return p

    def spawn(self, slot):
        n = self.incarnation.get(slot, 0)
        self.incarnation[slot] = n + 1
        owner = "w%d-%d" % (slot, n)
        self.procs[slot] = (owner, self.spawn_worker(owner))

    def kill(self, slot):
        owner, p = self.procs.pop(slot)
        t0 = now_ms()
        p.kill()
        p.wait()
        self.out.line(ev="kill", t0=t0, t=now_ms(), owner=owner)
        self.stopped.pop(slot, None)

    def run(self):
        a = self.a
        me = os.path.abspath(__file__)
        watcher = subprocess.Popen([sys.executable, me, "watch", self.ns, os.path.join(self.round, "watch.jsonl")])
        reader = subprocess.Popen([sys.executable, me, "read", self.data, os.path.join(self.round, "read.jsonl")])
        # no worker before the watcher watches, or its first renames would not be counted
        watch_log = os.path.join(self.round, "watch.jsonl")
        give_up = time.time() + 60
        while time.time() < give_up and not (os.path.exists(watch_log) and os.path.getsize(watch_log) > 0):
            time.sleep(0.02)
        time.sleep(0.3)
        self.out.line(ev="begin", t=now_ms(), args=vars(a))
        for slot in range(a.workers):
            self.spawn(slot)
        deadline = time.time() + a.duration
        next_event = time.time() + self.rng.expovariate(1000.0 / a.event_mean_ms) if a.event_mean_ms else None
        lease = a.lease_ms / 1000.0
        while time.time() < deadline:
            t = time.time()
            for slot, due in list(self.stopped.items()):
                if t >= due:
                    owner, p = self.procs[slot]
                    os.kill(p.pid, signal.SIGCONT)
                    self.out.line(ev="cont", t=now_ms(), owner=owner)
                    del self.stopped[slot]
            for slot, due in list(self.restart.items()):
                if t >= due:
                    del self.restart[slot]
                    self.spawn(slot)
            for slot, (owner, p) in list(self.procs.items()):
                if p.poll() is not None:
                    self.out.line(ev="died", t=now_ms(), owner=owner, code=p.returncode)
                    del self.procs[slot]
                    self.stopped.pop(slot, None)
                    self.restart[slot] = t
            if next_event is not None and t >= next_event:
                next_event = t + self.rng.expovariate(1000.0 / a.event_mean_ms)
                roll = self.rng.random()
                running = [s for s in self.procs if s not in self.stopped]
                if roll < a.kill_all_prob and self.procs:
                    for slot in list(self.procs):
                        self.kill(slot)
                        self.restart[slot] = t + self.rng.uniform(0.0, 2.5) * lease
                    self.out.line(ev="killed_all", t=now_ms())
                elif roll < a.kill_all_prob + a.stop_prob and running:
                    slot = self.rng.choice(running)
                    owner, p = self.procs[slot]
                    sent = now_ms()
                    os.kill(p.pid, signal.SIGSTOP)
                    # The kernel stops a process only when the thread it chose for the signal
                    # leaves the system call it is in; an fsync on a busy disk delays that by
                    # hundreds of milliseconds, and the other threads run on meanwhile. So wait
                    # until every thread is stopped, and count the stop from then.
                    give_up = time.time() + 5
                    while time.time() < give_up and not all_threads_stopped(p.pid):
                        time.sleep(0.001)
                    # some shorter than the lease, most longer
                    hold = self.rng.uniform(a.stop_min, a.stop_max) * lease
                    self.out.line(ev="stop", t=now_ms(), sent=sent, owner=owner, for_ms=hold * 1000)
                    self.stopped[slot] = time.time() + hold
                elif self.procs:
                    slot = self.rng.choice(list(self.procs))
                    self.kill(slot)
                    self.restart[slot] = t + self.rng.uniform(0.0, 2.0) * lease
            time.sleep(0.002)
        # the end: everybody dies, one more compactor takes over
        for slot in list(self.procs):
            owner, p = self.procs[slot]
            if slot in self.stopped:
                os.kill(p.pid, signal.SIGCONT)
                self.out.line(ev="cont", t=now_ms(), owner=owner)
        time.sleep(0.05)
        for slot in list(self.procs):
            self.kill(slot)
        t_dead = now_ms()
        try:
            with open(os.path.join(self.ns, "manifest.lock")) as f:
                lock = json.load(f)
        except (OSError, ValueError) as e:
            lock = {"error": str(e)}
        self.out.line(ev="all_dead", t=t_dead, lock=lock)
        final = self.spawn_worker("final-0")
        final_log = os.path.join(self.logs, "final-0.jsonl")
        first_ok = None
        give_up = time.time() + lease * 3 + 20
        while time.time() < give_up and first_ok is None:
            time.sleep(0.005)
            if os.path.exists(final_log):
                for line in open(final_log):
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    if e.get("ev") == "pass" and e.get("ok"):
                        first_ok = e
                        break
        self.out.line(ev="final_first_ok", t=now_ms(), t_dead=t_dead, lock=lock,
                      first_ok_t1=first_ok and first_ok["t1"],
                      after_dead_ms=first_ok and first_ok["t1"] - t_dead)
        time.sleep(0.2)
        final.kill()
        final.wait()
        self.out.line(ev="kill", t0=now_ms(), t=now_ms(), owner="final-0")
        if a.grace_ms is not None:
            # let every leftover grow older than the grace, then one clean pass
            time.sleep(lease + a.grace_ms / 1000.0 + 0.3)
            sweeper = self.spawn_worker("sweep-0", {"STRESS_PASSES": "3"})
            try:
                sweeper.wait(timeout=120)
            except subprocess.TimeoutExpired:
                sweeper.kill()
                self.out.line(ev="sweeper_timeout", t=now_ms())
            self.out.line(ev="swept", t=now_ms(), code=sweeper.returncode)
        time.sleep(0.3)
        for p in (watcher, reader):
            p.terminate()
            p.wait()
        with open(os.path.join(self.round, "dump.json"), "w") as f:
            subprocess.run([BIN, "dump", self.data], stdout=f, check=False)
        self.out.line(ev="end", t=now_ms(), listing=sorted(os.listdir(self.ns)))


# ---------------------------------------------------------------- checker
def jsonl(path):
    rows = []
    if os.path.exists(path):
        for line in open(path):
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    return rows


def check(round_dir, quiet=False):
    data = os.path.join(round_dir, "data")
    ns = os.path.join(data, NS)
    ctl = jsonl(os.path.join(round_dir, "controller.jsonl"))
    watch_rows = jsonl(os.path.join(round_dir, "watch.jsonl"))
    read_rows = jsonl(os.path.join(round_dir, "read.jsonl"))
    args = next(e["args"] for e in ctl if e["ev"] == "begin")
    lease = args["lease_ms"]
    problems, notes = [], []
    R = {"args": args}

    # worker logs
    owners = {}
    for name in sorted(os.listdir(os.path.join(round_dir, "logs"))):
        if name.endswith(".jsonl"):
            owners[name[:-6]] = jsonl(os.path.join(round_dir, "logs", name))
    passes = [dict(e, owner=o) for o, rows in owners.items() for e in rows if e["ev"] == "pass"]
    passes.sort(key=lambda e: e["t1"])
    ok = [e for e in passes if e["ok"]]
    kinds = {}
    for e in passes:
        k = "ok" if e["ok"] else e["kind"]
        kinds[k] = kinds.get(k, 0) + 1
    R["passes"] = kinds
    R["ok_passes_that_wrote_a_segment"] = len([e for e in ok if e["segments"]])
    others = [e for e in passes if not e["ok"] and e["kind"] == "other"]
    R["other_errors"] = {}
    for e in others:
        msg = re.sub(r"\d+", "N", e["detail"]["error"])[:160]
        R["other_errors"][msg] = R["other_errors"].get(msg, 0) + 1
    cleans = [dict(e, owner=o) for o, rows in owners.items() for e in rows if e["ev"] == "clean"]
    R["cleaner_runs_that_deleted"] = len([c for c in cleans if c["deleted"]])
    R["cleaner_files_deleted"] = sum(len(c["deleted"]) for c in cleans)
    clean_failed = [c for c in cleans if c["failed"]] + \
        [e for o, rows in owners.items() for e in rows if e["ev"] == "clean_error"]
    R["cleaner_failures"] = len(clean_failed)
    if clean_failed:
        notes.append("cleaner failures, e.g. %s" % json.dumps(clean_failed[0])[:300])

    # controller facts
    kills = [e for e in ctl if e["ev"] == "kill"]
    stops = [e for e in ctl if e["ev"] == "stop"]
    R["kills"], R["stops"] = len(kills), len(stops)
    R["stops_longer_than_lease"] = len([s for s in stops if s["for_ms"] > lease])
    R["died_unexpectedly"] = [e for e in ctl if e["ev"] == "died"]
    if R["died_unexpectedly"]:
        problems.append("workers died on their own: %s" % R["died_unexpectedly"][:3])
    # intervals in which an owner was not running: (from, to)
    life = {}
    for e in ctl:
        if e["ev"] == "spawn":
            life[e["owner"]] = {"spawn": e["t"], "dead": float("inf"), "stops": []}
        elif e["ev"] == "kill" and e["owner"] in life:
            life[e["owner"]]["dead"] = e["t0"]
        elif e["ev"] == "stop":
            life[e["owner"]]["stops"].append([e["t"], float("inf")])
        elif e["ev"] == "cont":
            life[e["owner"]]["stops"][-1][1] = e["t"]

    def ran_throughout(owner, a, b):
        l = life.get(owner)
        if l is None or l["spawn"] > a or l["dead"] < b:
            return False
        return not any(s[0] < b and s[1] > a for s in l["stops"])

    # a dead or stopped owner's lease cannot keep anyone out for longer than the lease
    late_refusals = []
    worst_remaining = 0
    advisory = 0
    for e in passes:
        if e["ok"] or e["kind"] != "locked":
            continue
        l = life.get(e["detail"]["holder"])
        if l is None and not e["detail"]["holder"].startswith(("final-", "sweep-")):
            # not a worker: the advisory lock was busy, or the lock file was not readable
            advisory += 1
            continue
        worst_remaining = max(worst_remaining, e["detail"]["remaining_ms"])
        if l is None:
            continue
        # the refusal was decided between t0 and t1: the holder must have been gone all that time
        # and for more than a lease before it
        gone = l["dead"]
        for s in l["stops"]:
            if s[0] <= e["t0"] and e["t1"] <= s[1]:
                gone = min(gone, s[0])
        if e["t0"] > gone + lease + 30:
            late_refusals.append((e["owner"], e["detail"]["holder"], round(e["t0"] - gone)))
    R["largest_remaining_ms_in_a_refusal"] = worst_remaining
    R["refusals_because_the_advisory_lock_was_busy"] = advisory
    R["refusals_naming_an_owner_gone_for_more_than_the_lease"] = len(late_refusals)
    if late_refusals:
        problems.append("refused because of an owner that was dead or stopped for more than the lease: %d, e.g. %s"
                        % (len(late_refusals), late_refusals[:3]))
    if worst_remaining > lease:
        problems.append("a refusal named %d ms of lease left, the lease is %d" % (worst_remaining, lease))
    # (a) lock take-overs seen by the reader
    takeovers = [e for e in read_rows if e["ev"] == "lock_owner"]
    R["lock_takeovers_seen"] = len(takeovers)
    live = [e for e in takeovers if ran_throughout(e["prev"], e["t"] - lease - 50, e["t"])]
    R["lock_takeovers_from_an_owner_that_was_running"] = len(live)
    if live:
        notes.append("lock taken from an owner that was alive and not stopped for the lease before: %d, e.g. %s"
                     % (len(live), json.dumps(live[0])))
    # (a) successes of different owners closer together than a lease
    close = []
    handovers = 0
    live_handovers = []
    # only passes that wrote a segment are known to have held the lock
    wrote = [e for e in ok if e["segments"]]
    for x, y in zip(wrote, wrote[1:]):
        if x["owner"] != y["owner"]:
            handovers += 1
            if y["t1"] - x["t0"] < lease:
                close.append((x["owner"], x["t0"], x["t1"], y["owner"], y["t0"], y["t1"]))
            if ran_throughout(x["owner"], x["t1"] - 1, y["t1"]):
                live_handovers.append((x["owner"], x["t1"], y["owner"], y["t1"]))
    R["publisher_changes"] = handovers
    R["publisher_changes_within_one_lease"] = len(close)
    if close:
        problems.append("two owners published within one lease of each other: %d, e.g. %s" % (len(close), close[0]))
    R["publisher_changes_while_previous_publisher_kept_running"] = len(live_handovers)
    if live_handovers:
        notes.append("publisher changed while the previous publisher was alive and never stopped: %d, e.g. %s"
                     % (len(live_handovers), live_handovers[0]))

    # (b) generations
    moves = [e for e in watch_rows if e["ev"] == "manifest"]
    R["manifest_renames_seen_by_inotify"] = len(moves)
    R["lock_renames_seen_by_inotify"] = sum(e["n"] for e in watch_rows if e["ev"] == "lock_moves")
    R["segment_file_deletes_seen"] = len([e for e in watch_rows if e["ev"] == "delete" and e["name"].startswith("segment-")])
    if any(e["ev"] == "overflow" for e in watch_rows):
        notes.append("inotify queue overflowed: rename count is a lower bound")
    gens = [e["gen"] for e in moves if e.get("gen") is not None]
    if any(b < a for a, b in zip(gens, gens[1:])):
        problems.append("generation went backwards in the inotify log")
    try:
        final = json.load(open(os.path.join(ns, "manifest.json")))
    except (OSError, ValueError) as e:
        problems.append("final manifest does not read: %s" % e)
        final = {"generation": None, "segments": []}
    R["final_generation"] = final["generation"]
    R["final_segments"] = len(final["segments"])
    if final["generation"] != len(moves) and not any(e["ev"] == "overflow" for e in watch_rows):
        problems.append("final generation %s but %d renames onto manifest.json" % (final["generation"], len(moves)))
    # (c) reader
    viol = [e for e in read_rows if e["ev"] == "VIOLATION"]
    R["reader"] = next((e for e in read_rows if e["ev"] == "stopped"), None)
    R["reader_generations_seen"] = len([e for e in read_rows if e["ev"] == "gen"])
    R["reader_transient_mismatches"] = len([e for e in read_rows if e["ev"] == "transient"])
    R["reader_violations"] = {}
    for v in viol:
        R["reader_violations"][v["what"]] = R["reader_violations"].get(v["what"], 0) + 1
    for what, n in R["reader_violations"].items():
        example = next(v for v in viol if v["what"] == what)
        problems.append("reader: %s (%d times), e.g. %s" % (what, n, json.dumps(example)[:400]))
    # final files
    bad = check_files(data, final, {})
    R["final_bad_files"] = len(bad)
    if bad:
        problems.append("final manifest names bad files: %d, e.g. %s" % (len(bad), bad[:3]))
    named = {os.path.basename(f["path"]) for s in final["segments"] for f in s["files"]}
    listing = sorted(os.listdir(ns))
    unnamed = [n for n in listing if n not in named and n not in KEEP]
    R["final_unnamed_files"] = unnamed[:20]
    if unnamed and args.get("grace_ms") is not None:
        problems.append("files no manifest names are left after the grace: %s" % unnamed[:8])
    # (b)(e) every success is in the final manifest
    final_segments = {s["segment_id"]: s for s in final["segments"]}
    try:
        dump = json.load(open(os.path.join(round_dir, "dump.json")))
    except (OSError, ValueError) as e:
        dump = {"segments": {}}
        problems.append("dump failed: %s" % e)
    where = {}
    dup = 0
    pack_errors = []
    mixed = []
    for seg, d in dump.get("segments", {}).items():
        if "error" in d:
            pack_errors.append((seg, d["error"]))
            continue
        if len(d["spans"]) != d["span_count"]:
            problems.append("segment %s holds %d spans, manifest says %d" % (seg, len(d["spans"]), d["span_count"]))
        if len({s.split(".")[1 if RECORDS else 0] for s in d["spans"]}) > 1:
            mixed.append(seg)
        for s in d["spans"]:
            if s in where:
                dup += 1
            where[s] = seg
    R["spans_in_final_segments"] = len(where)
    if pack_errors:
        problems.append("trace packs that do not decode: %d, e.g. %s" % (len(pack_errors), pack_errors[:2]))
    if dup:
        problems.append("%d spans are in more than one segment" % dup)
    if mixed:
        problems.append("segments holding spans of more than one worker: %s" % mixed[:5])
    deleted_traces = {e["trace"] for rows in owners.values() for e in rows if e["ev"] == "delete"}
    spans_per_trace = int(os.environ.get("STRESS_SPANS", "2"))
    lost_segments, lost_spans, changed = [], [], []
    acknowledged = 0
    for e in ok:
        for seg in e["segments"]:
            cur = final_segments.get(seg["id"])
            if cur is None:
                if not deleted_traces:
                    lost_segments.append((e["owner"], e["round"], seg["id"]))
            else:
                rec = [{"path": f["path"], "size": f["size_bytes"], "crc": f["crc32"]} for f in cur["files"]]
                if rec != seg["files"] and not deleted_traces:
                    changed.append((e["owner"], e["round"], seg["id"]))
        if e["segments"]:
            for trace in e["traces"]:
                if trace in deleted_traces:
                    continue
                for k in range(spans_per_trace):
                    acknowledged += 1
                    if "%s.s%d" % (trace, k) not in where:
                        lost_spans.append("%s.s%d" % (trace, k))
    for e in passes:
        for trace in e.get("gone_from_hot", []):
            if trace in deleted_traces:
                continue
            for k in range(spans_per_trace):
                acknowledged += 1
                if "%s.s%d" % (trace, k) not in where:
                    lost_spans.append("%s.s%d" % (trace, k))
    R["spans_compacted_by_workers"] = acknowledged
    R["traces_deleted_by_workers"] = len(deleted_traces)
    if lost_segments:
        problems.append("segments a worker published are not in the final manifest: %d, e.g. %s"
                        % (len(lost_segments), lost_segments[:3]))
    if changed:
        problems.append("segments whose files differ from what their publisher recorded: %d, e.g. %s"
                        % (len(changed), changed[:3]))
    if lost_spans:
        problems.append("spans that left a hot store for a segment and are in no segment now: %d, e.g. %s"
                        % (len(lost_spans), lost_spans[:4]))
    # deleted traces must not be both deleted-and-applied partially: report how many are still there
    still = len({s.rsplit(".s", 1)[0] for s in where} & deleted_traces)
    R["deleted_traces_still_in_segments"] = still
    # (d) take-over at the end
    fin = next((e for e in ctl if e["ev"] == "final_first_ok"), None)
    if fin:
        R["final_takeover_ms_after_all_dead"] = fin["after_dead_ms"]
        exp = fin["lock"].get("lease_expires_unix_ms")
        if fin["after_dead_ms"] is None:
            problems.append("no compactor could publish after every worker was dead")
        else:
            if exp is not None and fin["lock"].get("owner") != "final-0":
                R["final_takeover_ms_after_lease_end"] = fin["first_ok_t1"] - exp
                if fin["first_ok_t1"] < exp - 1:
                    problems.append("the last compactor published %.1f ms before the dead owner's lease ended"
                                    % (exp - fin["first_ok_t1"]))
            # (how long the first pass then takes is work, not waiting: reported, not judged)
    # every attempt of the last compactor that began after the dead owner's lease ended must get the lock
    if fin and fin["lock"].get("lease_expires_unix_ms") is not None and fin["lock"].get("owner") != "final-0":
        exp = fin["lock"]["lease_expires_unix_ms"]
        attempts = [e for e in owners.get("final-0", []) if e["ev"] == "pass"]
        R["final_attempts_refused_before_lease_end"] = len([e for e in attempts if not e["ok"] and e["t1"] <= exp])
        late = [e for e in attempts if not e["ok"] and e["t0"] > exp + 1]
        R["final_attempts_refused_after_lease_end"] = len(late)
        if late:
            problems.append("the last compactor was refused after the dead owner's lease had ended: %s" % json.dumps(late[0])[:300])
        first_after = next((e for e in attempts if e["t0"] > exp), None)
        if first_after:
            R["final_first_attempt_after_lease_end_began_ms_after_it"] = first_after["t0"] - exp
    claim = next((e for e in takeovers if e["owner"] == "final-0"), None)
    if claim:
        R["final_lock_claim_seen_ms_after_lease_end"] = -claim["early_ms"]
    if any(e["ev"] == "sweeper_timeout" for e in ctl):
        problems.append("the last clean-up worker did not finish")
    R["problems"], R["notes"] = problems, notes
    json.dump(R, open(os.path.join(round_dir, "result.json"), "w"), indent=1)
    if not quiet:
        print(json.dumps(R, indent=1))
    return R


# ---------------------------------------------------------------- repro
def packs(ns):
    """Trace pack files of segment 1 in the directory, under their final or a staged name
    (not the object store's own upload files)."""
    return sorted(n for n in os.listdir(ns)
                  if n.startswith("segment-000001.tracepack") and "#" not in n)


def repro_overwrite(round_dir, stop_at="pack"):
    """B is stopped between two of its segment files for longer than its lease; A takes the
    directory over and publishes; B is continued."""
    data = os.path.join(round_dir, "data")
    ns = os.path.join(data, NS)
    logs = os.path.join(round_dir, "logs")
    os.makedirs(ns)
    os.makedirs(logs)
    lease = 400

    def worker(owner, env):
        e = dict(os.environ)
        e.update(env)
        err = open(os.path.join(logs, owner + ".err"), "w")
        return subprocess.Popen([BIN, "worker", data, owner, str(lease), os.path.join(logs, owner + ".jsonl")],
                                env=e, stdout=err, stderr=err)

    b = worker("B", {"STRESS_TRACES": "1", "STRESS_SPANS": "4000", "STRESS_PASSES": "1"})
    # "pack": B is stopped once its first segment file is there; "lock": once its lock file is
    # there, before it has written any segment file
    while not (packs(ns) if stop_at == "pack" else os.path.exists(os.path.join(ns, "manifest.lock"))):
        if b.poll() is not None:
            print("B ended before it wrote a file")
            return
    os.kill(b.pid, signal.SIGSTOP)
    time.sleep(0.05)
    print("B stopped; files it has written:", sorted(n for n in os.listdir(ns) if n.startswith("segment-")))
    time.sleep(lease / 1000.0 + 0.2)
    a = worker("A", {"STRESS_TRACES": "1", "STRESS_SPANS": "3", "STRESS_PASSES": "0", "STRESS_PAUSE_MS": "50"})
    a_log = os.path.join(logs, "A.jsonl")
    while not any(e.get("ev") == "pass" and e.get("ok") for e in jsonl(a_log)):
        time.sleep(0.01)
    time.sleep(0.2)
    manifest = json.loads(read_manifest_raw(data))
    print("A took over and published generation %d; bad files now: %s"
          % (manifest["generation"], check_files(data, manifest, {})))
    first_segment = manifest["segments"][0]
    os.kill(b.pid, signal.SIGCONT)
    b.wait()
    print("B continued and ended; its log:", [
        {k: e[k] for k in ("ok", "kind", "detail") if k in e} for e in jsonl(os.path.join(logs, "B.jsonl")) if e["ev"] == "pass"])
    time.sleep(0.3)
    manifest = json.loads(read_manifest_raw(data))
    bad = check_files(data, manifest, {})
    print("manifest generation %d, owner %s, %d segments; segment-000001 still recorded as A wrote it: %s"
          % (manifest["generation"], manifest["owner"], len(manifest["segments"]),
             manifest["segments"][0] == first_segment))
    print("files of the published manifest that no longer match it: %d" % len(bad))
    for path, what in bad:
        print("   ", path, "--", what)
    a.kill()
    a.wait()
    dump = subprocess.run([BIN, "dump", data], capture_output=True, text=True).stdout
    d = json.loads(dump)
    seg = d["segments"].get("segment-000001", {})
    print("segment-000001 pack now:", seg.get("error") or ("%d spans, first %s (manifest says %d spans)"
          % (len(seg["spans"]), seg["spans"][:1], seg["span_count"])))
    print("RESULT:", "REPRODUCED (published segment overwritten)" if bad else "not reproduced")


def repro_stale_publish(round_dir):
    """B is stopped after its first segment file for longer than its lease; A takes over, writes its
    own file of that name and is killed before it publishes; B is continued after A's lease ended
    and publishes."""
    data = os.path.join(round_dir, "data")
    ns = os.path.join(data, NS)
    logs = os.path.join(round_dir, "logs")
    os.makedirs(ns)
    os.makedirs(logs)
    lease = 400

    def worker(owner, env):
        e = dict(os.environ)
        e.update(env)
        err = open(os.path.join(logs, owner + ".err"), "w")
        return subprocess.Popen([BIN, "worker", data, owner, str(lease), os.path.join(logs, owner + ".jsonl")],
                                env=e, stdout=err, stderr=err)

    b = worker("B", {"STRESS_TRACES": "1", "STRESS_SPANS": "4000", "STRESS_PASSES": "3", "STRESS_PAUSE_MS": "50"})
    while not packs(ns):
        if b.poll() is not None:
            print("B ended before it wrote a file")
            return
    os.kill(b.pid, signal.SIGSTOP)
    time.sleep(0.05)
    b_packs = {n: os.stat(os.path.join(ns, n)).st_size for n in packs(ns)}
    print("B stopped; it has written:", sorted(n for n in os.listdir(ns) if n.startswith("segment-")),
          "pack size", list(b_packs.values()))
    time.sleep(lease / 1000.0 + 0.2)
    a = worker("A", {"STRESS_TRACES": "1", "STRESS_SPANS": "3", "STRESS_PASSES": "0"})
    while True:
        # A's pack is there: another file than B's, or B's name with another size
        now = {}
        for n in packs(ns):
            try:
                now[n] = os.stat(os.path.join(ns, n)).st_size
            except FileNotFoundError:
                pass
        if any(b_packs.get(n) != size for n, size in now.items()):
            break
    a.kill()
    a.wait()
    published = os.path.exists(os.path.join(ns, "manifest.json"))
    print("A took the lock over, wrote its pack (%s) and was killed; A published: %s"
          % ({n: s for n, s in now.items() if b_packs.get(n) != s}, published))
    if published:
        print("A was too fast for this run; try again")
        os.kill(b.pid, signal.SIGKILL)
        return
    time.sleep(lease / 1000.0 + 0.2)
    os.kill(b.pid, signal.SIGCONT)
    b.wait()
    print("B continued and ended; its passes:", [
        {k: (e[k] if k != "segments" else [s["id"] for s in e[k]]) for k in ("ok", "kind", "detail", "segments") if k in e}
        for e in jsonl(os.path.join(logs, "B.jsonl")) if e["ev"] == "pass"])
    raw = read_manifest_raw(data)
    if raw is None:
        print("RESULT: nothing was published")
        return
    manifest = json.loads(raw)
    bad = check_files(data, manifest, {})
    print("manifest generation %d, owner %s, %d segment(s)" % (manifest["generation"], manifest["owner"], len(manifest["segments"])))
    print("files of the published manifest that do not match it: %d" % len(bad))
    for path, what in bad:
        print("   ", path, "--", what)
    d = json.loads(subprocess.run([BIN, "dump", data], capture_output=True, text=True).stdout)
    seg = d["segments"].get("segment-000001", {})
    print("segment-000001 pack now:", seg.get("error") or ("%d spans, first %s (manifest says %d spans)"
          % (len(seg["spans"]), seg["spans"][:1], seg["span_count"])))
    print("files left in the directory that the manifest does not name:",
          sorted(n for n in os.listdir(ns) if n.startswith("segment-")
                 and n not in {os.path.basename(f["path"]) for s in manifest["segments"] for f in s["files"]}))
    print("RESULT:", "REPRODUCED (a publish reported success for a segment whose file is another compactor's)"
          if bad else "not reproduced")


def repro_kill_in_publish(round_dir, segment=1, tries=12):
    """A is killed inside a publish, after the first segment file got its final name and before
    the manifest was replaced. C then takes the directory over."""
    lease = 300
    stem = "segment-%06d." % segment
    for attempt in range(tries):
        base = os.path.join(round_dir, "try%d" % attempt)
        data = os.path.join(base, "data")
        ns = os.path.join(data, NS)
        logs = os.path.join(base, "logs")
        os.makedirs(ns)
        os.makedirs(logs)

        def worker(owner, env):
            e = dict(os.environ)
            e.update(env)
            err = open(os.path.join(logs, owner + ".err"), "w")
            return subprocess.Popen([BIN, "worker", data, owner, str(lease), os.path.join(logs, owner + ".jsonl")],
                                    env=e, stdout=err, stderr=err)

        def finals():
            return sorted(n for n in os.listdir(ns) if n.startswith(stem) and not n.endswith(".staged") and "#" not in n)

        def generation():
            raw = read_manifest_raw(data)
            return json.loads(raw)["generation"] if raw else 0

        a = worker("A", {"STRESS_TRACES": "2", "STRESS_SPANS": "50", "STRESS_PASSES": "0", "STRESS_PAUSE_MS": "50"})
        while not finals():
            if a.poll() is not None:
                break
        a.kill()
        a.wait()
        left = finals()
        gen = generation()
        named = set()
        if gen:
            named = {os.path.basename(f["path"]) for s in json.loads(read_manifest_raw(data))["segments"] for f in s["files"]}
        if not left or any(n in named for n in left):
            continue   # the kill came after the manifest was replaced: try again
        print("try %d: A killed inside the publish of %s: manifest generation %d names none of %s"
              % (attempt, stem[:-1], gen, left))
        time.sleep(lease / 1000.0 + 0.1)
        c = worker("C", {"STRESS_TRACES": "1", "STRESS_SPANS": "3", "STRESS_PASSES": "4", "STRESS_GRACE_MS": "100",
                         "STRESS_PAUSE_MS": "150"})
        c.wait()
        print("C's passes:", [
            {k: (e[k] if k != "segments" else [s["id"] for s in e[k]]) for k in ("ok", "kind", "detail", "segments") if k in e}
            for e in jsonl(os.path.join(logs, "C.jsonl")) if e["ev"] == "pass"])
        print("C's cleaner:", [{k: e.get(k) for k in ("deleted", "failed", "error")} for e in jsonl(os.path.join(logs, "C.jsonl"))
                               if e["ev"] in ("clean", "clean_error")])
        manifest = json.loads(read_manifest_raw(data))
        bad = check_files(data, manifest, {})
        named = {os.path.basename(f["path"]) for s in manifest["segments"] for f in s["files"]}
        d = json.loads(subprocess.run([BIN, "dump", data], capture_output=True, text=True).stdout)
        print("manifest generation %d, segments %s; files that do not match it: %d; files it does not name: %s"
              % (manifest["generation"], [s["segment_id"] for s in manifest["segments"]], len(bad),
                 sorted(n for n in os.listdir(ns) if n not in named and n not in KEEP)))
        for seg, v in d["segments"].items():
            print("   %s: %s" % (seg, v.get("error") or ("%d spans of %s (manifest says %d)" % (
                len(v["spans"]), sorted({s.split(".")[0] for s in v["spans"]}), v["span_count"]))))
        print("RESULT:", "PROBLEM" if bad or any("error" in v for v in d["segments"].values()) else "sound")
        return
    print("RESULT: the kill never landed inside a publish in %d tries" % tries)


def flock_holder(round_dir, lease=300, hold_s=3.0):
    """One worker runs; the directory's advisory lock is then held from outside for hold_s."""
    data = os.path.join(round_dir, "data")
    ns = os.path.join(data, NS)
    os.makedirs(ns)
    log_path = os.path.join(round_dir, "solo.jsonl")
    err = open(os.path.join(round_dir, "solo.err"), "w")
    p = subprocess.Popen([BIN, "worker", data, "solo", str(lease), log_path], stdout=err, stderr=err)
    lock_path = os.path.join(ns, "manifest.lock")
    while not any(e.get("ev") == "pass" and e.get("ok") for e in jsonl(log_path)):
        time.sleep(0.05)
    time.sleep(1.0)
    samples = []

    def sample_until(end):
        while time.time() < end:
            try:
                samples.append((now_ms(), json.load(open(lock_path))["lease_expires_unix_ms"]))
            except (OSError, ValueError):
                pass
            time.sleep(0.002)

    t_hold = now_ms()
    holder = subprocess.Popen(["flock", ns, "sleep", str(hold_s)])
    sample_until(time.time() + hold_s + 0.2)
    holder.wait()
    t_free = now_ms()
    sample_until(time.time() + 2.5)
    p.kill()
    p.wait()
    during = [exp - t for t, exp in samples if t_hold + 50 < t < t_free]
    after = [exp - t for t, exp in samples if t > t_free + 500]
    passes = [e for e in jsonl(log_path) if e["ev"] == "pass" and e["t1"] > t_hold]
    print(json.dumps({
        "lease_ms": lease, "lock_held_from_outside_ms": round(t_free - t_hold),
        "lease_left_while_held_ms": {"min": round(min(during)), "max": round(max(during))} if during else None,
        "samples_expired_while_held": len([d for d in during if d < 0]), "samples_while_held": len(during),
        "samples_expired_afterwards": len([d for d in after if d < 0]),
        "passes_overlapping_or_after": [
            {"ms": round(e["t1"] - e["t0"]), "result": "ok" if e["ok"] else e["kind"],
             "detail": None if e["ok"] else e["detail"]} for e in passes][:8]}, indent=1))


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("round_dir")
    r.add_argument("--workers", type=int, default=4)
    r.add_argument("--lease-ms", type=int, default=300)
    r.add_argument("--duration", type=float, default=60)
    r.add_argument("--event-mean-ms", type=float, default=200, help="0: no kills or stops")
    r.add_argument("--stop-prob", type=float, default=0.3)
    r.add_argument("--kill-all-prob", type=float, default=0.05)
    r.add_argument("--stop-min", type=float, default=0.3, help="shortest stop, in leases")
    r.add_argument("--stop-max", type=float, default=4.0, help="longest stop, in leases")
    r.add_argument("--grace-ms", type=int, default=None)
    r.add_argument("--delete-every", type=int, default=0)
    r.add_argument("--pause-ms", type=int, default=5)
    r.add_argument("--seed", type=int, default=1)
    c = sub.add_parser("check")
    c.add_argument("round_dir")
    w = sub.add_parser("watch")
    w.add_argument("ns_dir")
    w.add_argument("out")
    rd = sub.add_parser("read")
    rd.add_argument("data_dir")
    rd.add_argument("out")
    rp = sub.add_parser("repro-overwrite")
    rp.add_argument("round_dir")
    rp.add_argument("--stop-at", choices=["pack", "lock"], default="pack")
    kp = sub.add_parser("repro-kill-in-publish")
    kp.add_argument("round_dir")
    kp.add_argument("--segment", type=int, default=1)
    fh = sub.add_parser("flock-holder")
    fh.add_argument("round_dir")
    fh.add_argument("--lease-ms", type=int, default=300)
    fh.add_argument("--hold-s", type=float, default=3.0)
    rs = sub.add_parser("repro-stale-publish")
    rs.add_argument("round_dir")
    a = p.parse_args()
    if a.cmd == "watch":
        watch(a.ns_dir, a.out)
    elif a.cmd == "read":
        read(a.data_dir, a.out)
    elif a.cmd == "check":
        check(a.round_dir)
    elif a.cmd == "repro-kill-in-publish":
        repro_kill_in_publish(a.round_dir, a.segment)
    elif a.cmd == "flock-holder":
        flock_holder(a.round_dir, a.lease_ms, a.hold_s)
    elif a.cmd == "repro-stale-publish":
        repro_stale_publish(a.round_dir)
    elif a.cmd == "repro-overwrite":
        repro_overwrite(a.round_dir, a.stop_at)
    else:
        Controller(a.round_dir, a).run()
        R = check(a.round_dir, quiet=True)
        print(json.dumps(R, indent=1))


if __name__ == "__main__":
    main()
