import type { StepReport } from "../src/benchmark-step.ts";

export type MetricSummary = {
  scenario: string;
  metric: string;
  rows: number;
  median: number;
  p95: number;
  runs: number;
};

/** Nearest-rank percentile, so every reported value is one that was measured. */
function percentile(sortedSamples: number[], fraction: number): number {
  const rank = Math.max(1, Math.ceil(sortedSamples.length * fraction));
  return sortedSamples[rank - 1]!;
}

export function median(samples: number[]): number {
  const sorted = [...samples].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[middle]! : (sorted[middle - 1]! + sorted[middle]!) / 2;
}

function scenarioOf(report: StepReport): string {
  const { step } = report;
  switch (step.kind) {
    case "open":
    case "push":
    case "pull":
      return step.label;
    case "openEachCollection":
      return `each collection loaded alone, history ${step.history}`;
    case "addRows":
      return step.mode === "oneCall" ? "add 100 rows, one call" : "add 100 rows, one by one";
    case "singleWrites":
      return "one write";
    default:
      return step.kind;
  }
}

function isSetupStep({ step }: StepReport): boolean {
  const isWarmUp = step.kind === "open" && step.label === "warm-up";
  return step.kind === "clearStorage" || step.kind === "writeFixture" || isWarmUp;
}

export function summarize(reports: StepReport[]): MetricSummary[] {
  const samplesByMetric = new Map<string, { summary: MetricSummary; samples: number[] }>();
  for (const report of reports) {
    if ("error" in report || isSetupStep(report)) continue;
    const scenario = scenarioOf(report);
    for (const [metric, value] of Object.entries(report.measurements)) {
      const id = JSON.stringify([scenario, metric, report.step.rows]);
      const entry = samplesByMetric.get(id) ?? {
        summary: { scenario, metric, rows: report.step.rows, median: 0, p95: 0, runs: 0 },
        samples: [],
      };
      entry.samples.push(...(Array.isArray(value) ? value : [value]));
      samplesByMetric.set(id, entry);
    }
  }
  return [...samplesByMetric.values()].map(({ summary, samples }) => {
    const sorted = [...samples].sort((left, right) => left - right);
    return {
      ...summary,
      median: median(sorted),
      p95: percentile(sorted, 0.95),
      runs: sorted.length,
    };
  });
}

export function formatNumber(value: number): string {
  if (value >= 100 || Number.isInteger(value)) return Math.round(value).toLocaleString("en-US");
  return value.toFixed(1);
}

/** One table per scenario: a line per metric and a column per size, as "median / p95 (runs)". */
export function toMarkdown(summaries: MetricSummary[]): string {
  const sizes = [...new Set(summaries.map((summary) => summary.rows))].sort((a, b) => a - b);
  const sections: string[] = [];
  for (const scenario of new Set(summaries.map((summary) => summary.scenario))) {
    const inScenario = summaries.filter((summary) => summary.scenario === scenario);
    const lines = [
      `### ${scenario}`,
      "",
      `| Metric | ${sizes.map((size) => `${formatNumber(size)} rows`).join(" | ")} |`,
      `| --- | ${sizes.map(() => "---:").join(" | ")} |`,
    ];
    for (const metric of new Set(inScenario.map((summary) => summary.metric))) {
      const cells = sizes.map((size) => {
        const found = inScenario.find(
          (summary) => summary.metric === metric && summary.rows === size,
        );
        if (!found) return "-";
        return `${formatNumber(found.median)} / ${formatNumber(found.p95)} (${found.runs})`;
      });
      lines.push(`| ${metric} | ${cells.join(" | ")} |`);
    }
    sections.push(lines.join("\n"));
  }
  return `Each cell is median / p95 (number of samples). Names ending in \`Ms\` are milliseconds.\n\n${sections.join("\n\n")}\n`;
}
