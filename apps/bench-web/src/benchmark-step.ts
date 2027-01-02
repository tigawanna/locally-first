/** Which collections load on demand: neither, the event history, the user rows, or both. */
export type LoadingMode = "all" | "history" | "items" | "both";

/**
 * How the list asks for the newest rows: `limit` orders and limits, `range`
 * also filters on `createdAt`, which SQLite can answer without reading every row.
 */
export type ListQuery = "limit" | "range";

/**
 * Event history of a database written directly, without the library:
 * - `unpushed`: every row was written here and waits in the outbox.
 * - `pushed`: every row was written here and the server confirmed it.
 * - `pulled`: every row came from the server through the inbox.
 */
export type FixtureHistory = "unpushed" | "pushed" | "pulled";

type StepBase = {
  /** OPFS database file this step uses. */
  database: string;
  /** Library size, in rows, that the result is reported under. */
  rows: number;
  loading?: LoadingMode;
  listQuery?: ListQuery;
};

/**
 * One unit of work. The page runs exactly one step per load, so every step
 * starts from a cold JavaScript heap, like a real page reload.
 */
export type BenchmarkStep =
  | (StepBase & { kind: "clearStorage" })
  | (StepBase & { kind: "import"; batchSize: number })
  | (StepBase & { kind: "writeFixture"; history: FixtureHistory })
  | (StepBase & { kind: "open"; label: string; measureMemory?: boolean })
  | (StepBase & { kind: "openEachCollection"; history: FixtureHistory })
  | (StepBase & { kind: "addRows"; count: number; mode: "oneCall" | "oneByOne"; offset: number })
  | (StepBase & { kind: "singleWrites"; repeats: number; offset: number })
  | (StepBase & { kind: "push"; label: string; batchSize: number; budgetMs: number })
  | (StepBase & {
      kind: "pull";
      label: string;
      pageSize: number;
      budgetMs: number;
      /** Index of the first item to pull; everything before it is already on the device. */
      offset: number;
      count: number;
    });

/** Named timings (milliseconds) and counters produced by one step. */
export type StepMeasurements = Record<string, number | number[]>;

export type StepReport =
  | { step: BenchmarkStep; measurements: StepMeasurements }
  | { step: BenchmarkStep; error: string };
