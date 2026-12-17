// Runs once before the tests: builds, prepares the corpora, starts both
// servers and writes e2e/.cache/state.json. See README.md in this folder.
import fs from "node:fs";
import path from "node:path";
import { buildRust, buildUi } from "./harness/build";
import { prepareCorpora } from "./harness/corpora";
import { ACME_READ_TOKEN, ACME_WRITE_TOKEN, ADMIN_TOKEN, authPort, cacheDir, dataDir, distDir, distDirOverride, mainPort, oddPort, repoRoot } from "./harness/paths";
import { startServer, stopOwnServers, stopStaleServers, type StartedServer } from "./harness/server";
import { writeState, type ServerInfo } from "./harness/state";

const timings: Record<string, number> = {};

async function timed<T>(name: string, work: () => Promise<T>): Promise<T> {
  const started = performance.now();
  try {
    return await work();
  } finally {
    timings[name] = Math.round(performance.now() - started);
    console.log(`[e2e] ${name}: ${(timings[name] / 1000).toFixed(1)} s`);
  }
}

function info(server: StartedServer): ServerInfo {
  return { baseUrl: server.baseUrl, port: server.port, pid: server.pid, dataDir: server.dataDir, logFile: server.logFile };
}

function noteTimings(server: StartedServer): void {
  timings[`${server.name}ServerStartMs`] = server.timings.startMs;
  if (server.timings.ingestMs !== undefined) timings[`${server.name}IngestMs`] = server.timings.ingestMs;
  if (server.timings.compactMs !== undefined) timings[`${server.name}CompactMs`] = server.timings.compactMs;
  console.log(
    server.ingested
      ? `[e2e]   ${server.name}: filled a fresh data directory (ingest ${server.timings.ingestMs} ms, compact ${server.timings.compactMs} ms)`
      : `[e2e]   ${server.name}: reused its data directory (up in ${server.timings.startMs} ms)`,
  );
}

async function uiIsServed(url: string): Promise<boolean> {
  const response = await fetch(url);
  const body = await response.text();
  return response.ok && (response.headers.get("content-type") ?? "").includes("text/html") && body.includes("<html");
}

function need<T>(value: T | undefined, what: string): T {
  if (value === undefined) throw new Error(`global setup: ${what} is missing from the corpus`);
  return value;
}

export default async function globalSetup(): Promise<void> {
  const started = performance.now();
  fs.mkdirSync(cacheDir, { recursive: true });

  const stale = await stopStaleServers();
  for (const server of stale) console.log(`[e2e] stopped ${server.name} server left by an earlier run (pid ${server.pid})`);

  if (process.env.E2E_SKIP_BUILD === "1") {
    console.log("[e2e] E2E_SKIP_BUILD=1: using the binaries and dist as they are");
  } else {
    console.log("[e2e] building the viewer and the release binaries (minutes after a change to the Rust sources; E2E_SKIP_BUILD=1 skips this)");
    if (distDirOverride === undefined) await timed("buildUi", buildUi);
    await timed("buildRust", buildRust);
  }
  if (distDirOverride !== undefined) console.log(`[e2e] E2E_DIST_DIR: serving the viewer from ${distDir}, as it is`);
  if (!fs.existsSync(path.join(distDir, "index.html"))) {
    throw new Error(
      distDirOverride !== undefined
        ? `E2E_DIST_DIR has no index.html: ${distDir}`
        : `${distDir}/index.html is missing: run "npm run build" in tracelake-ui, or drop E2E_SKIP_BUILD=1`,
    );
  }

  const corpora = await timed("corpora", prepareCorpora);
  for (const corpus of Object.values(corpora)) {
    const { traces, spans } = corpus.facts;
    console.log(`[e2e]   ${corpus.label}: ${traces} traces, ${spans} spans (${corpus.generated ? "generated" : "cached"})`);
  }

  try {
    const main = await timed("mainServer", () =>
      startServer({
        name: "main",
        port: mainPort,
        dataDir: path.join(dataDir, "main"),
        env: { TRACELAKE_UI_DIR: distDir },
        corpora: [corpora.synthetic, corpora.small, corpora.prod, corpora.edge, corpora.twins],
      }),
    );
    noteTimings(main);

    const auth = await timed("authServer", () =>
      startServer({
        name: "auth",
        port: authPort,
        dataDir: path.join(dataDir, "auth"),
        env: { TRACELAKE_UI_DIR: distDir, TRACELAKE_API_TOKEN: ADMIN_TOKEN, TRACELAKE_TENANT_TOKENS: `acme:${ACME_READ_TOKEN}:read,acme:${ACME_WRITE_TOKEN}` },
        token: ADMIN_TOKEN,
        corpora: [corpora.small, corpora.prod],
      }),
    );
    noteTimings(auth);

    const odd = await timed("oddServer", () =>
      startServer({
        name: "odd",
        port: oddPort,
        dataDir: path.join(dataDir, "odd"),
        env: { TRACELAKE_UI_DIR: distDir },
        corpora: [corpora.odd],
      }),
    );
    noteTimings(odd);

    const synthetic = corpora.synthetic.facts;
    const uiUrl = `${main.baseUrl}/ui/`;
    const served = await uiIsServed(uiUrl);
    if (!served) console.warn(`[e2e] ${uiUrl} does not answer with the viewer: this server binary does not serve /ui`);
    const modelName = "gpt-4o";
    const { term, matchingTraces } = synthetic.textTerm;
    if (matchingTraces === 0 || matchingTraces >= synthetic.traces) {
      throw new Error(`"${term}" is in ${matchingTraces} of ${synthetic.traces} traces; the specs need a word that is in some but not all`);
    }

    timings.totalMs = Math.round(performance.now() - started);
    writeState({
      createdAt: new Date().toISOString(),
      repoRoot,
      main: info(main),
      auth: {
        ...info(auth),
        adminToken: ADMIN_TOKEN,
        acmeReadToken: ACME_READ_TOKEN,
        acmeWriteToken: ACME_WRITE_TOKEN,
        namespaces: [corpora.small, corpora.prod].map(({ tenant, namespace }) => ({ tenant, namespace })),
      },
      odd: { ...info(odd), ...corpora.odd.facts },
      ui: { distDir, url: uiUrl, served },
      corpora: {
        synthetic,
        small: corpora.small.facts,
        prod: corpora.prod.facts,
        twins: corpora.twins.facts,
        edge: corpora.edge.facts,
      },
      search: {
        errorTraceId: need(synthetic.errorTraceIds[0], "a failed trace"),
        model: { name: modelName, matchingTraces: need(synthetic.tracesByModel[modelName], `model ${modelName}`) },
        text: synthetic.textTerm,
        timeRange: synthetic.timeSlice,
      },
      timings,
    });
    console.log(`[e2e] ready in ${(timings.totalMs / 1000).toFixed(1)} s: main ${main.baseUrl}, auth ${auth.baseUrl}, odd ${odd.baseUrl}`);
  } catch (error) {
    // Do not leave half of the servers behind.
    await stopOwnServers();
    throw error;
  }
}
