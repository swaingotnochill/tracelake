// Runs once after the tests: stops the servers global-setup started and
// nothing else. The cache stays, so the next run starts quickly.
import { stopOwnServers } from "./harness/server";

export default async function globalTeardown(): Promise<void> {
  for (const server of await stopOwnServers()) {
    console.log(`[e2e] stopped ${server.name} server (pid ${server.pid})`);
  }
}
