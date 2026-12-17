// Where everything lives, and which ports and browser the end-to-end run uses.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));

export const uiDir = path.resolve(here, "../..");
export const repoRoot = path.resolve(uiDir, "..");
export const e2eDir = path.join(uiDir, "e2e");
/**
 * The built viewer the main server serves at /ui. E2E_DIST_DIR points the run
 * at another build (for example a deliberately broken copy, to prove that a
 * test notices); that folder is then used as it is and not rebuilt.
 */
export const distDirOverride = process.env.E2E_DIST_DIR ? path.resolve(process.env.E2E_DIST_DIR) : undefined;
export const distDir = distDirOverride ?? path.join(uiDir, "dist");
/** Where snap() saves its pictures. E2E_SCREENSHOTS_DIR moves them, so a trial run leaves the real ones alone. */
export const screenshotsDir = path.resolve(process.env.E2E_SCREENSHOTS_DIR || path.join(e2eDir, "screenshots"));

/**
 * Everything the harness generates; safe to delete while no run is going.
 * E2E_CACHE_DIR moves it, which (with other ports) lets two runs go side by side.
 */
export const cacheDir = path.resolve(process.env.E2E_CACHE_DIR || path.join(e2eDir, ".cache"));
export const corporaDir = path.join(cacheDir, "corpora");
export const dataDir = path.join(cacheDir, "data");
export const logDir = path.join(cacheDir, "logs");
export const statePath = path.join(cacheDir, "state.json");
/** Written the moment a server starts, so a crashed run can be cleaned up. */
export const serversPath = path.join(cacheDir, "servers.json");

/** Cargo's output folder: CARGO_TARGET_DIR when set (as cargo itself reads it), else the workspace's target. */
const targetDir = process.env.CARGO_TARGET_DIR ? path.resolve(repoRoot, process.env.CARGO_TARGET_DIR) : path.join(repoRoot, "target");
/**
 * The binaries the run uses. E2E_SERVER_BIN and E2E_GEN_BIN name binaries
 * built elsewhere (for example from another branch); they are used as they
 * are and never rebuilt. Otherwise the release builds in the target folder.
 */
export const serverBinOverride = process.env.E2E_SERVER_BIN ? path.resolve(process.env.E2E_SERVER_BIN) : undefined;
export const genBinOverride = process.env.E2E_GEN_BIN ? path.resolve(process.env.E2E_GEN_BIN) : undefined;
export const serverBin = serverBinOverride ?? path.join(targetDir, "release/tracelake-server");
export const genBin = genBinOverride ?? path.join(targetDir, "release/tracelake-gen");

export const HOST = "127.0.0.1";
export const mainPort = portFromEnv("E2E_PORT", 18170);
export const authPort = portFromEnv("E2E_AUTH_PORT", 18171);
export const oddPort = portFromEnv("E2E_ODD_PORT", 18172);
export const mainBaseUrl = `http://${HOST}:${mainPort}`;
export const authBaseUrl = `http://${HOST}:${authPort}`;
export const oddBaseUrl = `http://${HOST}:${oddPort}`;

export const ADMIN_TOKEN = "e2e-admin-token";
export const ACME_READ_TOKEN = "e2e-acme-read";
/** May read and write tenant acme (and so delete its traces). */
export const ACME_WRITE_TOKEN = "e2e-acme-write";

/** Chrome needs these to start inside a container without a GPU. */
export const chromeArgs = ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage"];

function portFromEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const port = Number(raw);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`${name} must be a port number, got "${raw}"`);
  }
  return port;
}

/**
 * The Chrome already installed on this machine. Playwright's own browser
 * download is not used: CHROME_PATH wins, otherwise the newest Chrome in a
 * puppeteer cache is picked.
 */
export function chromePath(): string {
  const override = process.env.CHROME_PATH;
  if (override) {
    if (!fs.existsSync(override)) throw new Error(`CHROME_PATH does not exist: ${override}`);
    return override;
  }
  const roots = ["/home/claude/.cache/puppeteer/chrome", path.join(os.homedir(), ".cache/puppeteer/chrome")];
  const found: string[] = [];
  for (const root of roots) {
    if (!fs.existsSync(root)) continue;
    for (const version of fs.readdirSync(root)) {
      const candidate = path.join(root, version, "chrome-linux64", "chrome");
      if (fs.existsSync(candidate)) found.push(candidate);
    }
  }
  const newest = found.sort((a, b) => a.localeCompare(b, "en", { numeric: true })).at(-1);
  if (!newest) {
    throw new Error(
      `No installed Chrome found under ${roots.join(" or ")}. Set CHROME_PATH to a Chrome or Chromium binary.`,
    );
  }
  return newest;
}
