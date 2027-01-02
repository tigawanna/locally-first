import { runStep as runCollectionStep } from "../../../../apps/bench-web/src/run-step.tsx";
import { createBenchmarkDatabase } from "../../../../apps/bench-web/src/database.ts";
import { timeQueries } from "./query-steps.ts";
import { runSqliteQueries, runSqliteStep } from "./sqlite-steps.tsx";
import type { QueriesStep, VariantReport, VariantStep } from "./steps.ts";

declare global {
  interface Window {
    /** Written into the page by `run.ts`. `null` once every step has run. */
    variantStep?: VariantStep | null;
  }
}

async function report(result: VariantReport): Promise<void> {
  await fetch("/report", { method: "POST", body: JSON.stringify(result) });
  location.reload();
}

async function runCollectionQueries(step: QueriesStep) {
  const { handle } = createBenchmarkDatabase({
    databaseName: step.database,
    loading: step.loading,
  });
  const { items } = (await handle.ensureDb()).collections;
  return timeQueries(items as never, step.repeats);
}

function run({ variant, step }: VariantStep) {
  if (step.kind === "queries") {
    return variant === "sqlite" ? runSqliteQueries(step) : runCollectionQueries(step);
  }
  return variant === "sqlite" ? runSqliteStep(step) : runCollectionStep(step);
}

const variantStep = window.variantStep;
if (variantStep) {
  run(variantStep).then(
    (measurements) => report({ ...variantStep, measurements }),
    (error: unknown) =>
      report({
        ...variantStep,
        error: error instanceof Error ? (error.stack ?? error.message) : String(error),
      }),
  );
} else {
  document.body.textContent = "Every benchmark step has run.";
}
