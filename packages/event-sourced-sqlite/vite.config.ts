import { defineConfig } from "vite-plus";

export default defineConfig({
  test: {
    environment: "node",
    include: ["src/__tests__/**/*.test.ts"],
    exclude: ["**/node_modules/**", "**/dist/**"],
  },
  pack: {
    entry: ["src/index.ts", "src/drizzle.ts", "src/tanstack.ts"],
    format: ["esm"],
    dts: true,
    clean: true,
    outDir: "dist",
    sourcemap: true,
    tsconfig: "./tsconfig.json",
    exports: true,
    deps: {
      neverBundle: ["@tanstack/db", "drizzle-orm", "uuidv7"],
    },
  },
});
