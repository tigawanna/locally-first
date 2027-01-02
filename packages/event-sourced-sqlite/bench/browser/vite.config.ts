import viteReact from "@vitejs/plugin-react";
import { resolve } from "node:path";
import { defineConfig } from "vite-plus";

const collectionSource = resolve(import.meta.dirname, "../../../event-sourced-collection/src");

/** Another copy of this package's `src`, to compare two versions of it. */
const sqliteSource = resolve(import.meta.dirname, process.env.BENCH_SQLITE_SRC ?? "../../src");

export default defineConfig({
  root: import.meta.dirname,
  resolve: {
    alias: [
      { find: /^event-sourced-sqlite$/, replacement: resolve(sqliteSource, "index.ts") },
      { find: "event-sourced-sqlite/tanstack", replacement: resolve(sqliteSource, "tanstack.ts") },
      {
        find: "event-sourced-collection/browser",
        replacement: resolve(collectionSource, "browser.ts"),
      },
      {
        find: "event-sourced-collection/testing",
        replacement: resolve(collectionSource, "testing.ts"),
      },
      { find: /^event-sourced-collection$/, replacement: resolve(collectionSource, "index.ts") },
    ],
    dedupe: [
      "@tanstack/db",
      "@tanstack/react-db",
      "@tanstack/db-sqlite-persistence-core",
      "@tanstack/browser-db-sqlite-persistence",
      "react",
      "react-dom",
      "uuidv7",
    ],
  },
  build: { outDir: "dist", emptyOutDir: true },
  plugins: [viteReact()],
});
