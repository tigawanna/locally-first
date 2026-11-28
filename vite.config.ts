import { defineConfig } from "vite-plus";

export default defineConfig({
  fmt: {
    ignorePatterns: [],
  },
  staged: {
    "*": "vp check --fix",
  },
  // Type checking is workspace-specific (see each package's check-types script).
  // Enabling it at the monorepo root makes JSX files resolve without their
  // workspace tsconfig and produces false JSX.IntrinsicElements errors.
  lint: { options: { typeAware: true, typeCheck: false } },
});
