import type { BenchmarkStep, StepReport } from "./benchmark-step.ts";
import { runStep } from "./run-step.tsx";

declare global {
  interface Window {
    /** Written into the page by `scripts/run-benchmark.ts`. `null` once every step has run. */
    benchmarkStep?: BenchmarkStep | null;
  }
}

async function report(result: StepReport): Promise<void> {
  await fetch("/report", { method: "POST", body: JSON.stringify(result) });
  location.reload();
}

const step = window.benchmarkStep;
if (step) {
  document.title = `${step.kind} at ${step.rows} rows`;
  runStep(step).then(
    (measurements) => report({ step, measurements }),
    (error: unknown) =>
      report({
        step,
        error: error instanceof Error ? (error.stack ?? error.message) : String(error),
      }),
  );
} else {
  document.body.textContent = "Every benchmark step has run. You can close this page.";
}
