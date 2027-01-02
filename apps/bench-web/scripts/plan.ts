import type {
  BenchmarkStep,
  FixtureHistory,
  ListQuery,
  LoadingMode,
} from "../src/benchmark-step.ts";

export const scenarioNames = ["open", "import", "add", "single", "push", "pull"] as const;
export type ScenarioName = (typeof scenarioNames)[number];

export type PlanOptions = {
  sizes: number[];
  scenarios: ScenarioName[];
  /** Normal opens measured per size and history. */
  opens: number;
  /** Fresh imports measured per size, and so also first opens after an import. */
  imports: number;
  importBatchSize: number;
  /** Longest one push or pull may run before it is cut off and reported as unfinished. */
  budgetMs: number;
  loading?: LoadingMode;
  listQuery?: ListQuery;
  /** Which starting histories the `open` scenario measures. */
  histories: FixtureHistory[];
};

/** The largest batch the library allows, so the server is asked as rarely as possible. */
const pushBatchSize = 100;
const pullPageSize = 500;

/** Every group starts from cleared storage, so scenarios do not affect each other. */
function planSize(rows: number, options: PlanOptions): BenchmarkStep[] {
  const { loading, listQuery, scenarios, budgetMs } = options;
  const steps: BenchmarkStep[] = [];
  const wants = (scenario: ScenarioName) => scenarios.includes(scenario);
  const clearStorage: BenchmarkStep = { kind: "clearStorage", database: "", rows };

  if (wants("open")) {
    for (const history of options.histories) {
      const database = `open-${history}-${rows}.sqlite`;
      const label = `open, history ${history}`;
      steps.push(clearStorage, { kind: "writeFixture", database, rows, history });
      // Not reported: the first open settles tables and indexes the fixture did not create.
      steps.push({ kind: "open", label: "warm-up", database, rows, loading });
      for (let run = 0; run < options.opens; run++) {
        steps.push({ kind: "open", label, database, rows, loading, listQuery });
      }
      const memoryLabel = `memory, history ${history}`;
      steps.push({
        kind: "open",
        label: memoryLabel,
        database,
        rows,
        loading,
        listQuery,
        measureMemory: true,
      });
      for (let run = 0; run < 3 && history !== "unpushed"; run++) {
        steps.push({ kind: "openEachCollection", history, database, rows });
      }
    }
  }

  if (wants("import")) {
    for (let run = 0; run < options.imports; run++) {
      const database = `import-${rows}-${run}.sqlite`;
      steps.push(clearStorage);
      steps.push({ kind: "import", database, rows, batchSize: options.importBatchSize });
      steps.push({ kind: "open", label: "first open after import", database, rows, loading });
    }
  }

  if (wants("add") || wants("single")) {
    const database = `write-${rows}.sqlite`;
    let offset = rows;
    steps.push(clearStorage, { kind: "writeFixture", database, rows, history: "pushed" });
    if (wants("add")) {
      for (let run = 0; run < 3; run++) {
        for (const mode of ["oneCall", "oneByOne"] as const) {
          steps.push({
            kind: "addRows",
            database,
            rows,
            loading,
            listQuery,
            count: 100,
            mode,
            offset,
          });
          offset += 100;
        }
      }
    }
    if (wants("single")) {
      steps.push({ kind: "singleWrites", database, rows, loading, listQuery, repeats: 20, offset });
    }
  }

  if (wants("push")) {
    const push = { kind: "push", rows, loading, batchSize: pushBatchSize, budgetMs } as const;
    let database = `push-new-${rows}.sqlite`;
    steps.push(clearStorage, { kind: "writeFixture", database, rows, history: "pushed" });
    for (let run = 0; run < 2; run++) {
      const offset = rows + run * 100;
      steps.push({ kind: "addRows", database, rows, count: 100, mode: "oneCall", offset });
      steps.push({ ...push, label: "push 100 new events", database });
    }
    database = `push-all-${rows}.sqlite`;
    steps.push(clearStorage, { kind: "writeFixture", database, rows, history: "unpushed" });
    steps.push({ ...push, label: "push every row", database });
  }

  if (wants("pull")) {
    const pull = { kind: "pull", rows, loading, pageSize: pullPageSize, budgetMs } as const;
    let database = `pull-new-${rows}.sqlite`;
    steps.push(clearStorage, { kind: "writeFixture", database, rows, history: "pulled" });
    for (let run = 0; run < 2; run++) {
      const offset = rows + run * 100;
      steps.push({ ...pull, label: "pull 100 new events", database, offset, count: 100 });
    }
    database = `pull-all-${rows}.sqlite`;
    steps.push(clearStorage);
    steps.push({ ...pull, label: "pull every row", database, offset: 0, count: rows });
  }
  steps.push(clearStorage);
  return steps;
}

export function planBenchmark(options: PlanOptions): BenchmarkStep[] {
  return options.sizes.flatMap((rows) => planSize(rows, options));
}
