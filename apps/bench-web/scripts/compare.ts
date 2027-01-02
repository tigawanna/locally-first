/**
 * Prints one table per scenario that sets saved results side by side.
 *
 *   node scripts/compare.ts "Before=baseline-open,baseline-write" "After=after-open,after-write"
 *
 * Each argument is a column name and the `--label`s of the runs that fill it.
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";

import type { StepReport } from "../src/benchmark-step.ts";
import { summarize, type MetricSummary } from "./summarize.ts";

const resultsDirectory = join(import.meta.dirname, "../results");
/** The figures worth comparing. The full list is in each run's own report. */
const comparedMetrics = [
  "reloadToReadyMs",
  "reloadToFirstRowsMs",
  "memoryMegabytes",
  "totalMs",
  "eventsReceivedByServer",
  "rowsApplied",
  "insertUiMs",
  "insertDiskMs",
  "updateUiMs",
  "updateDiskMs",
  "deleteUiMs",
  "deleteDiskMs",
];

const columns = process.argv.slice(2).map((argument) => {
  const [name, labels] = argument.split("=") as [string, string];
  const reports = labels
    .split(",")
    .flatMap(
      (label) =>
        JSON.parse(readFileSync(join(resultsDirectory, `${label}.json`), "utf8")) as StepReport[],
    );
  return { name, summaries: summarize(reports) };
});

function formatValue(value: number): string {
  return value.toLocaleString("en-US", { maximumFractionDigits: value < 100 ? 1 : 0 });
}

function formatCell(summary: MetricSummary | undefined): string {
  if (!summary) return "";
  return `${formatValue(summary.median)} / ${formatValue(summary.p95)} (${summary.runs})`;
}

const allSummaries = columns.flatMap((column) => column.summaries);
const scenarios = new Set(allSummaries.map((summary) => summary.scenario));
const sizes = [...new Set(allSummaries.map((summary) => summary.rows))].sort((a, b) => a - b);

console.log("Every cell is median / p95 (number of samples).\n");
for (const scenario of scenarios) {
  const lines: string[] = [];
  for (const metric of comparedMetrics) {
    for (const rows of sizes) {
      const cells = columns.map((column) =>
        formatCell(
          column.summaries.find(
            (summary) =>
              summary.scenario === scenario && summary.metric === metric && summary.rows === rows,
          ),
        ),
      );
      if (cells.some((cell) => cell !== "")) {
        lines.push(`| ${metric} | ${rows.toLocaleString("en-US")} | ${cells.join(" | ")} |`);
      }
    }
  }
  if (lines.length === 0) continue;
  console.log(`### ${scenario}\n`);
  console.log(`| Metric | Rows | ${columns.map((column) => column.name).join(" | ")} |`);
  console.log(`| --- | ---: | ${columns.map(() => "---:").join(" | ")} |`);
  console.log(`${lines.join("\n")}\n`);
}
