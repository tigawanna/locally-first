import type { SqlRow, SqlValue } from "./driver";
import type { EventSourcedSqlite } from "./engine";

export type WatchedQuery = {
  sql: string;
  params?: ReadonlyArray<SqlValue>;
  /** Run again when one of these collections changes. */
  collections: ReadonlyArray<string>;
};

function throwLater(error: unknown): void {
  queueMicrotask(() => {
    throw error;
  });
}

/**
 * Runs your SQL now and again after every commit that changes one of the named
 * collections. Commits that arrive while it runs lead to one more run.
 *
 * @example
 * ```ts
 * const stop = watchQuery<{ status: string; total: number }>(
 *   engine,
 *   {
 *     sql: "SELECT json_extract(data, '$.status') AS status, COUNT(*) AS total FROM todos GROUP BY 1",
 *     collections: ["todos"],
 *   },
 *   (rows) => render(rows),
 * )
 * ```
 */
export function watchQuery<TRow extends object = SqlRow>(
  engine: EventSourcedSqlite<any>,
  query: WatchedQuery,
  onRows: (rows: TRow[]) => void,
  onError: (error: unknown) => void = throwLater,
): () => void {
  let isStopped = false;
  let isRunning = false;
  let mustRunAgain = false;

  async function run(): Promise<void> {
    if (isRunning) {
      mustRunAgain = true;
      return;
    }
    isRunning = true;
    try {
      do {
        mustRunAgain = false;
        const rows = await engine.query<TRow>(query.sql, query.params);
        if (!isStopped && !mustRunAgain) onRows(rows);
      } while (mustRunAgain && !isStopped);
    } catch (error) {
      if (!isStopped) onError(error);
    } finally {
      isRunning = false;
    }
  }

  const unsubscribe = engine.subscribe(({ collections }) => {
    if (collections === null || query.collections.some((id) => collections.has(id))) void run();
  });
  void run();
  return () => {
    isStopped = true;
    unsubscribe();
  };
}
