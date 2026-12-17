import { defineConfig } from "@playwright/test";
import { chromeArgs, chromePath, mainBaseUrl } from "./e2e/harness/paths";

// End-to-end tests run the built viewer, served by a real tracelake-server,
// in the Chrome that is already installed on this machine. global-setup
// builds, generates the corpora and starts the servers; see e2e/README.md.
export default defineConfig({
  testDir: "e2e",
  testMatch: "**/*.spec.ts",
  globalSetup: "./e2e/global-setup.ts",
  globalTeardown: "./e2e/global-teardown.ts",
  outputDir: "test-results",
  timeout: 60_000,
  expect: { timeout: 10_000 },
  fullyParallel: false,
  workers: process.env.CI ? 1 : 2,
  forbidOnly: !!process.env.CI,
  reporter: [["list"], ["html", { open: "never" }]],
  use: {
    baseURL: mainBaseUrl,
    headless: true,
    viewport: { width: 1440, height: 900 },
    timezoneId: "UTC",
    locale: "en-US",
    screenshot: "only-on-failure",
    trace: "retain-on-failure",
  },
  projects: [
    {
      name: "chrome",
      use: {
        browserName: "chromium",
        launchOptions: { executablePath: chromePath(), args: chromeArgs },
      },
    },
  ],
});
