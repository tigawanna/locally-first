/**
 * Builds the page, serves it, runs every step in a real browser and prints the
 * results. `pnpm --filter bench-web bench --help` lists the options.
 */
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage } from "node:http";
import { extname, join, normalize, resolve } from "node:path";
import { parseArgs } from "node:util";

import type {
  BenchmarkStep,
  FixtureHistory,
  ListQuery,
  LoadingMode,
  StepReport,
} from "../src/benchmark-step.ts";
import { launchBrowser } from "./browser.ts";
import { attachCpuProfiler, type CpuProfiler } from "./cpu-profile.ts";
import { planBenchmark, scenarioNames, type ScenarioName } from "./plan.ts";
import { formatNumber, summarize, toMarkdown } from "./summarize.ts";

const usage = `Usage: pnpm --filter bench-web bench [options]

  --label NAME        Name of the result files in results/ (default "latest")
  --sizes LIST        Library sizes (default 100,1000,3000,10000)
  --scenarios LIST    Any of ${scenarioNames.join(",")} (default all)
  --opens N           Opens measured per size and state (default 10)
  --imports N         Imports measured per size (default 3)
  --import-batch N    Rows per insert call while importing (default 500)
  --library PATH      Benchmark another copy of the library's src folder
  --budget SECONDS    Stop one push or pull after this long (default 60)
  --loading MODE      Load on demand: history, items or both (default all: nothing on demand)
  --list QUERY        limit (default) or range: how the list asks for its newest 50 rows
  --histories LIST    unpushed, pushed, pulled: event histories the open scenario measures
  --profile           Save a CPU profile per step to results/ (slower; not for timings)
  --manual            Do not start a browser; open the printed URL yourself
  --timeout SECONDS   Give up when one step takes longer (default 600)`;

const { values: flags } = parseArgs({
  args: process.argv.slice(2).filter((argument) => argument !== "--"),
  options: {
    label: { type: "string", default: "latest" },
    sizes: { type: "string", default: "100,1000,3000,10000" },
    scenarios: { type: "string", default: scenarioNames.join(",") },
    opens: { type: "string", default: "10" },
    imports: { type: "string", default: "3" },
    "import-batch": { type: "string", default: "500" },
    budget: { type: "string", default: "60" },
    library: { type: "string" },
    loading: { type: "string" },
    list: { type: "string" },
    histories: { type: "string", default: "unpushed,pushed,pulled" },
    profile: { type: "boolean", default: false },
    manual: { type: "boolean", default: false },
    timeout: { type: "string", default: "600" },
    help: { type: "boolean", default: false },
  },
});
if (flags.help) {
  console.log(usage);
  process.exit(0);
}

const appDirectory = resolve(import.meta.dirname, "..");
const buildDirectory = join(appDirectory, "dist");
const profileDirectory = join(appDirectory, ".browser-profile");
const resultsDirectory = join(appDirectory, "results");

const buildArguments = ["build", "--logLevel", "warn"];
// Readable function names in the profile.
if (flags.profile) buildArguments.push("--minify", "false");
const build = spawnSync("vp", buildArguments, {
  cwd: appDirectory,
  stdio: "inherit",
  env: {
    ...process.env,
    ...(flags.library ? { BENCH_LIBRARY_SRC: resolve(flags.library) } : {}),
  },
});
if (build.status !== 0) process.exit(build.status ?? 1);

const pendingSteps: BenchmarkStep[] = planBenchmark({
  sizes: flags.sizes.split(",").map(Number),
  scenarios: flags.scenarios.split(",") as ScenarioName[],
  opens: Number(flags.opens),
  imports: Number(flags.imports),
  importBatchSize: Number(flags["import-batch"]),
  budgetMs: Number(flags.budget) * 1000,
  loading: flags.loading as LoadingMode | undefined,
  listQuery: flags.list as ListQuery | undefined,
  histories: flags.histories.split(",") as FixtureHistory[],
});
const totalSteps = pendingSteps.length;
const reports: StepReport[] = [];
const contentTypes: Record<string, string> = {
  ".html": "text/html",
  ".js": "text/javascript",
  ".wasm": "application/wasm",
  ".map": "application/json",
};

function serveFile(urlPath: string): { body: Buffer | string; contentType: string } | undefined {
  const filePath = join(buildDirectory, normalize(urlPath === "/" ? "/index.html" : urlPath));
  if (!filePath.startsWith(buildDirectory)) return undefined;
  try {
    const body = readFileSync(filePath);
    const contentType = contentTypes[extname(filePath)] ?? "application/octet-stream";
    if (extname(filePath) !== ".html") return { body, contentType };
    const step = JSON.stringify(pendingSteps[0] ?? null);
    const html = body
      .toString()
      .replace("<head>", `<head><script>window.benchmarkStep = ${step};</script>`);
    return { body: html, contentType };
  } catch {
    return undefined;
  }
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks).toString();
}

function describe(report: StepReport): string {
  const { step } = report;
  const label = "label" in step ? step.label : step.kind;
  const prefix = `[${reports.length}/${totalSteps}] ${step.rows} rows, ${label}`;
  if ("error" in report) return `${prefix}: FAILED ${report.error}`;
  const headline = report.measurements.reloadToReadyMs ?? report.measurements.totalMs;
  return typeof headline === "number" ? `${prefix}: ${formatNumber(headline)} ms` : prefix;
}

mkdirSync(resultsDirectory, { recursive: true });

await new Promise<void>((finish, fail) => {
  let stepTimer: NodeJS.Timeout | undefined;
  let profiler: Promise<CpuProfiler> | undefined;
  const watchStep = () => {
    clearTimeout(stepTimer);
    stepTimer = setTimeout(
      () => fail(new Error(`No report for ${flags.timeout} s: ${JSON.stringify(pendingSteps[0])}`)),
      Number(flags.timeout) * 1000,
    );
  };

  const server = createServer(async (request, response) => {
    // Cross-origin isolation is required by measureUserAgentSpecificMemory().
    response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
    response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
    if (request.method === "POST" && request.url === "/report") {
      const report = JSON.parse(await readBody(request)) as StepReport;
      reports.push(report);
      pendingSteps.shift();
      console.log(describe(report));
      if (profiler) {
        const profile = await (await profiler).takeProfile();
        writeFileSync(
          join(resultsDirectory, `${flags.label}-${reports.length}.cpuprofile`),
          profile,
        );
      }
      response.end();
      if (pendingSteps.length > 0) return watchStep();
      clearTimeout(stepTimer);
      server.close();
      server.closeAllConnections();
      return finish();
    }
    const file = serveFile(new URL(request.url ?? "/", "http://localhost").pathname);
    if (!file) return response.writeHead(404).end();
    response.setHeader("Content-Type", file.contentType);
    // Scripts come from the browser cache on every load but the first, as they do for a user.
    if (file.contentType !== "text/html") {
      response.setHeader("Cache-Control", "public, max-age=31536000, immutable");
    }
    response.end(file.body);
  });

  server.listen(0, "127.0.0.1", () => {
    const address = server.address() as { port: number };
    const url = `http://localhost:${address.port}/`;
    if (flags.manual) {
      console.log(`Open ${url} in a visible tab and leave it in front.`);
      return;
    }
    rmSync(profileDirectory, { recursive: true, force: true });
    const browserFlags = flags.profile ? ["--remote-debugging-port=0"] : [];
    const browser = launchBrowser(url, profileDirectory, browserFlags);
    if (flags.profile) profiler = attachCpuProfiler(profileDirectory);
    browser.on("error", fail);
    process.on("exit", () => browser.kill());
    watchStep();
  });
}).catch((error: Error) => {
  console.error(error.message);
  process.exitCode = 1;
});

const summaries = summarize(reports);
const markdown = toMarkdown(summaries);
writeFileSync(join(resultsDirectory, `${flags.label}.json`), JSON.stringify(reports, null, 1));
writeFileSync(join(resultsDirectory, `${flags.label}.md`), markdown);
console.log(`\n${markdown}`);
const failedCount = reports.filter((report) => "error" in report).length;
if (failedCount > 0) {
  console.error(`${failedCount} step(s) failed.`);
  process.exitCode = 1;
}
process.exit();
