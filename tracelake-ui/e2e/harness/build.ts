// Builds what the tests run against: the viewer bundle and the two Rust binaries.
import { execFile } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { genBinOverride, repoRoot, serverBinOverride, uiDir } from "./paths";

const run = promisify(execFile);
const MAX_OUTPUT = 64 * 1024 * 1024;

async function step(what: string, command: string, args: string[], cwd: string, env: NodeJS.ProcessEnv = process.env): Promise<void> {
  try {
    await run(command, args, { cwd, env, maxBuffer: MAX_OUTPUT });
  } catch (error) {
    const { stdout = "", stderr = "" } = error as { stdout?: string; stderr?: string };
    const output = `${stdout}\n${stderr}`.trim().split("\n").slice(-60).join("\n");
    throw new Error(`${what} failed (${command} ${args.join(" ")} in ${cwd}):\n${output || String(error)}`);
  }
}

export async function buildUi(): Promise<void> {
  await step("Building the viewer", "npm", ["run", "build"], uiDir);
}

/** Builds the release binaries that E2E_SERVER_BIN and E2E_GEN_BIN do not name. */
export async function buildRust(): Promise<void> {
  // rustup's cargo first: a system cargo may be too old for this workspace.
  const cargoBin = path.join(os.homedir(), ".cargo", "bin");
  const env = { ...process.env, PATH: `${cargoBin}${path.delimiter}${process.env.PATH ?? ""}` };
  const packages = [...(serverBinOverride ? [] : ["tracelake-server"]), ...(genBinOverride ? [] : ["tracelake-gen"])];
  if (packages.length === 0) return;
  const args = ["build", "--release", ...packages.flatMap((name) => ["-p", name])];
  await step("Building tracelake-server and tracelake-gen", "cargo", args, repoRoot, env);
}
