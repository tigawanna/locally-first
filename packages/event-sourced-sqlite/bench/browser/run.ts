/**
 * Runs the same steps against both packages in a real browser and prints a table.
 *
 *   pnpm --filter event-sourced-sqlite bench:browser
 *   pnpm --filter event-sourced-sqlite bench:browser -- --variants sqlite --scenarios open,push
 */
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { extname, join, normalize } from "node:path";
import { parseArgs } from "node:util";

import { launchBrowser } from "../../../../apps/bench-web/scripts/browser.ts";
import type { BenchmarkStep } from "../../../../apps/bench-web/src/benchmark-step.ts";
import type { QueriesStep, VariantReport, VariantStep } from "./steps.ts";

const { values: flags } = parseArgs({
  args: process.argv.slice(2).filter((argument) => argument !== "--"),
  options: {
    label: { type: "string", default: "latest" },
    variants: { type: "string", default: "collection,on-demand,sqlite" },
    scenarios: { type: "string", default: "open,query,write,push,pull,import" },
    rows: { type: "string", default: "10000" },
    opens: { type: "string", default: "5" },
    repeats: { type: "string", default: "10" },
  },
});
const rows = Number(flags.rows);
const scenarios = new Set(flags.scenarios.split(","));

/** `on-demand` is the current package with its history and items loaded on demand. */
function planVariant(name: string): VariantStep[] {
  const variant = name === "sqlite" ? "sqlite" : "collection";
  const isOnDemand = name === "on-demand";
  const loading = isOnDemand ? ("both" as const) : undefined;
  // That package answers a bare `limit` by reading every row, so it gets a range.
  const listQuery = isOnDemand ? ("range" as const) : undefined;
  const steps: VariantStep[] = [];
  const add = (label: string, step: BenchmarkStep | QueriesStep) =>
    steps.push({ variant, label: `${name}|${label}`, step });
  const clear = () => add("", { kind: "clearStorage", database: "", rows });
  const base = { rows, loading, listQuery };

  if (
    scenarios.has("open") ||
    scenarios.has("query") ||
    scenarios.has("write") ||
    scenarios.has("push")
  ) {
    const database = `pushed-${name}.sqlite`;
    clear();
    add("", { kind: "writeFixture", database, rows, history: "pushed" });
    add("", { ...base, kind: "open", label: "warm-up", database });
    if (scenarios.has("open")) {
      for (let run = 0; run < Number(flags.opens); run++) {
        add("open", { ...base, kind: "open", label: "open", database });
      }
      add("memory", { ...base, kind: "open", label: "memory", database, measureMemory: true });
    }
    if (scenarios.has("query")) {
      add("query", { kind: "queries", rows, loading, repeats: 5, database });
    }
    let offset = rows;
    const addHundred = (label: string) => {
      add(label, {
        ...base,
        kind: "addRows",
        count: 100,
        mode: "oneCall",
        offset,
        database,
      });
      offset += 100;
    };
    if (scenarios.has("write")) {
      for (let run = 0; run < 3; run++) addHundred("add 100");
      add("single", {
        ...base,
        kind: "singleWrites",
        repeats: Number(flags.repeats),
        offset: offset + 1_000,
        database,
      });
    }
    if (scenarios.has("push")) {
      const push = { ...base, kind: "push", batchSize: 100, budgetMs: 60_000, database } as const;
      add("", { ...push, label: "drain" });
      for (let run = 0; run < 3; run++) {
        addHundred("");
        add("push 100", { ...push, label: "push 100" });
      }
    }
  }
  if (scenarios.has("push") || scenarios.has("import")) {
    const database = `import-${name}.sqlite`;
    clear();
    add("import all", { ...base, kind: "import", batchSize: 500, database });
    add("first open after import", { ...base, kind: "open", label: "first", database });
    if (scenarios.has("push")) {
      add("push all", {
        ...base,
        kind: "push",
        label: "push all",
        batchSize: 100,
        budgetMs: 60_000,
        database,
      });
    }
  }
  if (scenarios.has("pull")) {
    const database = `pull-${name}.sqlite`;
    const pull = { ...base, kind: "pull", pageSize: 500, budgetMs: 60_000, database } as const;
    clear();
    add("pull all", { ...pull, label: "pull all", offset: 0, count: rows });
    for (let run = 0; run < 3; run++) {
      add("pull 100", { ...pull, label: "pull 100", offset: rows + run * 100, count: 100 });
    }
  }
  clear();
  return steps;
}

const directory = import.meta.dirname;
const buildDirectory = join(directory, "dist");
const build = spawnSync("vp", ["build", "--logLevel", "warn"], {
  cwd: directory,
  stdio: "inherit",
});
if (build.status !== 0) process.exit(build.status ?? 1);

const pendingSteps = flags.variants.split(",").flatMap(planVariant);
const reports: VariantReport[] = [];
const contentTypes: Record<string, string> = {
  ".html": "text/html",
  ".js": "text/javascript",
  ".wasm": "application/wasm",
};

await new Promise<void>((finish, fail) => {
  let stepTimer: NodeJS.Timeout | undefined;
  const watchStep = () => {
    clearTimeout(stepTimer);
    stepTimer = setTimeout(
      () => fail(new Error(`No report for 120 s: ${JSON.stringify(pendingSteps[0])}`)),
      120_000,
    );
  };
  const server = createServer(async (request, response) => {
    // Needed by measureUserAgentSpecificMemory().
    response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
    response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
    if (request.method === "POST") {
      let body = "";
      for await (const chunk of request) body += String(chunk);
      const report = JSON.parse(body) as VariantReport;
      reports.push(report);
      pendingSteps.shift();
      if (report.error) console.error(`${report.label || report.step.kind}: ${report.error}`);
      response.end();
      if (pendingSteps.length > 0) return watchStep();
      clearTimeout(stepTimer);
      server.close();
      server.closeAllConnections();
      return finish();
    }
    const { pathname } = new URL(request.url ?? "/", "http://localhost");
    const filePath = join(buildDirectory, normalize(pathname === "/" ? "/index.html" : pathname));
    try {
      const file = readFileSync(filePath);
      const contentType = contentTypes[extname(filePath)] ?? "application/octet-stream";
      response.setHeader("Content-Type", contentType);
      if (contentType !== "text/html") {
        response.setHeader("Cache-Control", "public, max-age=31536000, immutable");
        return response.end(file);
      }
      const step = JSON.stringify(pendingSteps[0] ?? null);
      response.end(
        file.toString().replace("<head>", `<head><script>window.variantStep = ${step};</script>`),
      );
    } catch {
      response.writeHead(404).end();
    }
  });
  server.listen(0, "127.0.0.1", () => {
    const { port } = server.address() as { port: number };
    const profileDirectory = join(directory, ".browser-profile");
    rmSync(profileDirectory, { recursive: true, force: true });
    const browser = launchBrowser(`http://localhost:${port}/`, profileDirectory);
    browser.on("error", fail);
    process.on("exit", () => browser.kill());
    watchStep();
  });
}).catch((error: Error) => {
  console.error(error.message);
  process.exitCode = 1;
});

function median(values: number[]): number {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)]!;
}

/** Medians by "scenario, metric", then by variant. */
const samples = new Map<string, Map<string, number[]>>();
for (const { label, measurements } of reports) {
  const [variant, scenario] = label.split("|") as [string, string];
  if (!scenario || !measurements) continue;
  for (const [metric, value] of Object.entries(measurements)) {
    const row = `${scenario}, ${metric}`;
    const byVariant = samples.get(row) ?? new Map<string, number[]>();
    samples.set(row, byVariant);
    byVariant.set(variant, [...(byVariant.get(variant) ?? []), ...[value].flat()]);
  }
}
const variants = flags.variants.split(",");
const lines = [
  `| ${rows} rows | ${variants.join(" | ")} |`,
  `| --- | ${variants.map(() => "---:").join(" | ")} |`,
];
for (const [row, byVariant] of samples) {
  const cells = variants.map((variant) => {
    const values = byVariant.get(variant);
    if (!values) return "";
    const digits = median(values) < 10 ? 1 : 0;
    return `${median(values).toFixed(digits)} (${values.length})`;
  });
  lines.push(`| ${row} | ${cells.join(" | ")} |`);
}
const resultsDirectory = join(directory, "../results");
mkdirSync(resultsDirectory, { recursive: true });
writeFileSync(join(resultsDirectory, `${flags.label}.json`), JSON.stringify(reports, null, 1));
writeFileSync(join(resultsDirectory, `${flags.label}.md`), `${lines.join("\n")}\n`);
console.log(lines.join("\n"));
process.exit();
