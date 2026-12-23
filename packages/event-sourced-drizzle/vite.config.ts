import { defineConfig } from "vite-plus";

export default defineConfig({
  pack: {
    entry: ["src/index.ts", "src/sqlite.ts", "src/pg.ts", "src/react.ts", "src/testing.ts"],
    format: ["esm"],
    dts: true,
    clean: true,
    outDir: "dist",
    sourcemap: true,
    tsconfig: "./tsconfig.json",
    exports: true,
    deps: {
      neverBundle: ["better-sqlite3", "drizzle-orm", "uuidv7", "react"],
    },
  },
});
