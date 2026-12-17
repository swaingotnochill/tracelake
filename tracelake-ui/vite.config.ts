import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// The server serves the built app under /ui, so every asset URL starts there.
// `npm run dev` proxies API calls to a running tracelake-server.
const api = process.env.TRACELAKE_API ?? "http://127.0.0.1:8080";

export default defineConfig({
  base: "/ui/",
  plugins: [react()],
  server: {
    proxy: { "/v1": api },
  },
  build: {
    outDir: "dist",
    // No source map in the served build: the server hands out everything in dist without a token.
    sourcemap: false,
  },
  test: {
    include: ["src/**/*.test.{ts,tsx}"],
  },
});
