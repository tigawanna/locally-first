import viteReact from "@vitejs/plugin-react";
import { resolve } from "node:path";
import { defineConfig } from "vite-plus";

// The app is built from library source, not `dist`, so a benchmark never needs
// `vp pack` (which rewrites the package's `exports`). BENCH_LIBRARY_SRC points
// at another copy of `src`, which is how two versions are compared.
const librarySource = resolve(
  import.meta.dirname,
  process.env.BENCH_LIBRARY_SRC ?? "../../packages/event-sourced-collection/src",
);

export default defineConfig({
  resolve: {
    alias: [
      {
        find: "event-sourced-collection/browser",
        replacement: resolve(librarySource, "browser.ts"),
      },
      {
        find: "event-sourced-collection/testing",
        replacement: resolve(librarySource, "testing.ts"),
      },
      { find: /^event-sourced-collection$/, replacement: resolve(librarySource, "index.ts") },
    ],
    // Library source and app must share one TanStack DB instance.
    dedupe: ["@tanstack/db", "@tanstack/db-sqlite-persistence-core", "react", "uuidv7"],
  },
  build: { outDir: process.env.BENCH_OUT_DIR ?? "dist", emptyOutDir: true, sourcemap: true },
  plugins: [viteReact()],
});
