// Starting, filling and stopping the tracelake-server processes of a test run.
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import type { Corpus } from "./corpora";
import { HOST, logDir, repoRoot, serverBin, serversPath } from "./paths";

/** One entry of servers.json: enough to find and stop a server later. */
export interface ServerRecord {
  name: string;
  pid: number;
  port: number;
  dataDir: string;
  /** The test run that started it. */
  runnerPid: number;
}

export interface ServerSpec {
  name: string;
  port: number;
  dataDir: string;
  /** Extra TRACELAKE_* settings: tokens, the viewer's folder. */
  env: Record<string, string>;
  /** Bearer token for writes and the readiness check, when the server wants one. */
  token?: string;
  corpora: Corpus<unknown>[];
}

export interface StartedServer extends ServerRecord {
  baseUrl: string;
  logFile: string;
  /** False when an already ingested data directory was reused. */
  ingested: boolean;
  timings: { startMs: number; ingestMs?: number; compactMs?: number };
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function readRecords(): ServerRecord[] {
  try {
    return JSON.parse(fs.readFileSync(serversPath, "utf8")) as ServerRecord[];
  } catch {
    return [];
  }
}

function writeRecords(records: ServerRecord[]): void {
  fs.mkdirSync(path.dirname(serversPath), { recursive: true });
  fs.writeFileSync(serversPath, `${JSON.stringify(records, null, 2)}\n`);
}

function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
  } catch {
    return false;
  }
  // A process that has exited but was not collected yet still answers signal 0.
  try {
    return fs.readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]?.[0] !== "Z";
  } catch {
    return true;
  }
}

/**
 * True only when `pid` is a tracelake-server that this harness started on
 * `dataDir`. A pid from an old servers.json may belong to anything by now,
 * so nothing is stopped without this check.
 */
function isOurServer(record: ServerRecord): boolean {
  if (!isAlive(record.pid)) return false;
  try {
    const environment = fs.readFileSync(`/proc/${record.pid}/environ`, "utf8").split("\0");
    return environment.includes(`TRACELAKE_DATA_DIR=${record.dataDir}`) && environment.includes(`TRACELAKE_ADDR=${HOST}:${record.port}`);
  } catch {
    // No /proc (not Linux): fall back to the command name.
    try {
      return execFileSync("ps", ["-p", String(record.pid), "-o", "comm="], { encoding: "utf8" }).includes("tracelake-serv");
    } catch {
      return false;
    }
  }
}

async function stopPid(pid: number): Promise<void> {
  try {
    process.kill(pid, "SIGTERM");
  } catch {
    return;
  }
  for (let waited = 0; waited < 10_000 && isAlive(pid); waited += 50) await sleep(50);
  if (isAlive(pid)) {
    process.kill(pid, "SIGKILL");
    for (let waited = 0; waited < 5_000 && isAlive(pid); waited += 50) await sleep(50);
  }
}

function commandLine(pid: number): string {
  try {
    return fs.readFileSync(`/proc/${pid}/cmdline`, "utf8").replaceAll("\0", " ");
  } catch {
    return "";
  }
}

/**
 * Before a run: stops the servers an earlier run left behind (it was killed
 * before its teardown) and clears the list. If the run that started them is
 * still going, nothing is touched and this run stops with an error, because
 * two runs cannot share one cache folder.
 */
export async function stopStaleServers(): Promise<ServerRecord[]> {
  const left = readRecords().filter(isOurServer);
  const busy = left.find(
    (record) => record.runnerPid !== process.pid && isAlive(record.runnerPid) && commandLine(record.runnerPid).includes("playwright"),
  );
  if (busy) {
    throw new Error(
      `Another test run (pid ${busy.runnerPid}) is using ${path.dirname(serversPath)} and port ${busy.port} right now. ` +
        "Wait for it to finish, or give this run its own E2E_CACHE_DIR, E2E_PORT and E2E_AUTH_PORT.",
    );
  }
  for (const record of left) await stopPid(record.pid);
  fs.rmSync(serversPath, { force: true });
  return left;
}

/** After a run: stops exactly the servers this run started. */
export async function stopOwnServers(): Promise<ServerRecord[]> {
  const records = readRecords();
  const own = records.filter((record) => record.runnerPid === process.pid && isOurServer(record));
  for (const record of own) await stopPid(record.pid);
  const others = records.filter((record) => record.runnerPid !== process.pid);
  if (others.length > 0) writeRecords(others);
  else fs.rmSync(serversPath, { force: true });
  return own;
}

function portInUse(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const socket = net.connect({ host: HOST, port });
    socket.once("connect", () => {
      socket.destroy();
      resolve(true);
    });
    socket.once("error", () => resolve(false));
  });
}

function logTail(logFile: string): string {
  try {
    return fs.readFileSync(logFile, "utf8").split("\n").slice(-15).join("\n");
  } catch {
    return "(no log)";
  }
}

function headers(token: string | undefined, json = false): Record<string, string> {
  return { ...(json ? { "content-type": "application/json" } : {}), ...(token ? { authorization: `Bearer ${token}` } : {}) };
}

async function launch(spec: ServerSpec): Promise<{ record: ServerRecord; baseUrl: string; logFile: string; startMs: number }> {
  if (await portInUse(spec.port)) {
    throw new Error(
      `Port ${spec.port} is already in use by a process this harness did not start. ` +
        `Stop it, or pick other ports with E2E_PORT and E2E_AUTH_PORT.`,
    );
  }
  fs.mkdirSync(logDir, { recursive: true });
  fs.mkdirSync(spec.dataDir, { recursive: true });
  const logFile = path.join(logDir, `server-${spec.name}.log`);
  const log = fs.openSync(logFile, "w");
  const started = performance.now();
  const child = spawn(serverBin, [], {
    cwd: repoRoot,
    env: {
      ...process.env,
      TRACELAKE_ADDR: `${HOST}:${spec.port}`,
      TRACELAKE_DATA_DIR: spec.dataDir,
      TRACELAKE_COMPACT_INTERVAL_MS: "0",
      ...spec.env,
    },
    stdio: ["ignore", log, log],
  });
  fs.closeSync(log);
  let exit: string | undefined;
  child.once("exit", (code, signal) => (exit = `exit code ${code}, signal ${signal}`));
  child.once("error", (error) => (exit = String(error)));
  child.unref();
  if (child.pid === undefined) throw new Error(`could not start ${serverBin}`);

  const record: ServerRecord = { name: spec.name, pid: child.pid, port: spec.port, dataDir: spec.dataDir, runnerPid: process.pid };
  writeRecords([...readRecords().filter((other) => other.name !== spec.name), record]);

  const baseUrl = `http://${HOST}:${spec.port}`;
  const deadline = Date.now() + 120_000;
  for (;;) {
    if (exit !== undefined) {
      throw new Error(`tracelake-server (${spec.name}) stopped while starting: ${exit}\n${logTail(logFile)}`);
    }
    try {
      const response = await fetch(`${baseUrl}/v1/namespaces`, { headers: headers(spec.token), signal: AbortSignal.timeout(30_000) });
      await response.arrayBuffer();
      if (response.ok) break;
    } catch {
      // Not listening yet.
    }
    if (Date.now() > deadline) {
      await stopPid(record.pid);
      throw new Error(`tracelake-server (${spec.name}) did not answer on ${baseUrl} within 120 s\n${logTail(logFile)}`);
    }
    await sleep(50);
  }
  return { record, baseUrl, logFile, startMs: Math.round(performance.now() - started) };
}

async function post(url: string, token: string | undefined, body?: string): Promise<unknown> {
  const response = await fetch(url, { method: "POST", headers: headers(token, body !== undefined), body });
  const text = await response.text();
  if (!response.ok) throw new Error(`POST ${url} answered ${response.status}: ${text.slice(0, 300)}`);
  return JSON.parse(text) as unknown;
}

async function ingest(baseUrl: string, token: string | undefined, corpora: Corpus<unknown>[]): Promise<void> {
  for (const corpus of corpora) {
    for (const batch of corpus.batches) {
      const body = fs.readFileSync(path.join(corpus.dir, batch.file), "utf8");
      const answer = (await post(`${baseUrl}/v1/spans`, token, body)) as { written?: number };
      if (answer.written !== batch.spans) {
        throw new Error(
          `${corpus.label} ${batch.file}: the server wrote ${answer.written} spans, expected ${batch.spans}`,
        );
      }
    }
  }
}

/**
 * Starts a server that holds exactly `spec.corpora`. A data directory that
 * was filled from the same corpora before is reused as it is; otherwise it is
 * wiped, the batches are posted, and the hot store is compacted.
 */
export async function startServer(spec: ServerSpec): Promise<StartedServer> {
  if (!fs.existsSync(serverBin)) {
    throw new Error(`${serverBin} is missing: run without E2E_SKIP_BUILD=1, or build it with cargo build --release -p tracelake-server`);
  }
  const marker = `${spec.dataDir}.complete.json`;
  const key = createHash("sha256")
    .update(JSON.stringify(spec.corpora.map((corpus) => [corpus.tenant, corpus.namespace, corpus.contentHash])))
    .digest("hex");
  let cachedKey: string | undefined;
  try {
    cachedKey = (JSON.parse(fs.readFileSync(marker, "utf8")) as { key?: string }).key;
  } catch {
    // No marker: the directory was never completely filled.
  }

  if (cachedKey === key && fs.existsSync(spec.dataDir)) {
    try {
      const { record, baseUrl, logFile, startMs } = await launch(spec);
      return { ...record, baseUrl, logFile, ingested: false, timings: { startMs } };
    } catch (error) {
      if (await portInUse(spec.port)) throw error;
      console.warn(`[e2e] ${spec.name}: the cached data directory did not start, filling it again (${String(error).split("\n")[0]})`);
    }
  }

  fs.rmSync(marker, { force: true });
  fs.rmSync(spec.dataDir, { recursive: true, force: true });
  const { record, baseUrl, logFile, startMs } = await launch(spec);
  try {
    const ingestStarted = performance.now();
    await ingest(baseUrl, spec.token, spec.corpora);
    const ingestMs = Math.round(performance.now() - ingestStarted);
    const compactStarted = performance.now();
    await post(`${baseUrl}/v1/compact`, spec.token);
    const compactMs = Math.round(performance.now() - compactStarted);
    fs.writeFileSync(marker, `${JSON.stringify({ key, completedAt: new Date().toISOString() })}\n`);
    return { ...record, baseUrl, logFile, ingested: true, timings: { startMs, ingestMs, compactMs } };
  } catch (error) {
    await stopPid(record.pid);
    throw error;
  }
}
