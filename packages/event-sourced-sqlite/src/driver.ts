export type SqlValue = string | number | null;
export type SqlRow = Record<string, SqlValue>;

export type SqlExecutor = {
  /** Runs one statement. Returns its rows, or an empty array when it has none. */
  execute: <TRow extends object = SqlRow>(
    sql: string,
    params?: ReadonlyArray<SqlValue>,
  ) => Promise<TRow[]>;
};

/**
 * Everything the engine needs from a SQLite library. An adapter for a library
 * with one async "run this SQL" call is {@link createQueuedDriver} plus a line.
 */
export type SqliteDriver = SqlExecutor & {
  /**
   * Runs `work` inside `BEGIN IMMEDIATE`. Commits when it resolves, rolls back
   * when it throws. Nothing else runs on the connection meanwhile.
   */
  transaction: <TResult>(work: (tx: SqlExecutor) => Promise<TResult>) => Promise<TResult>;
  close: () => Promise<void>;
};

/** Turns a bare "run this SQL" function into a driver, one caller at a time. */
export function createQueuedDriver(connection: {
  execute: (sql: string, params: ReadonlyArray<SqlValue>) => Promise<SqlRow[]> | SqlRow[];
  close: () => Promise<void> | void;
}): SqliteDriver {
  let queueTail: Promise<unknown> = Promise.resolve();

  function enqueue<TResult>(task: () => Promise<TResult>): Promise<TResult> {
    const result = queueTail.then(task);
    queueTail = result.catch(() => undefined);
    return result;
  }

  async function run<TRow extends object>(
    sql: string,
    params: ReadonlyArray<SqlValue> = [],
  ): Promise<TRow[]> {
    return (await connection.execute(sql, params)) as TRow[];
  }

  return {
    execute: (sql, params) => enqueue(() => run(sql, params)),
    transaction: (work) =>
      enqueue(async () => {
        let isOpen = true;
        const tx: SqlExecutor = {
          execute: (sql, params) => {
            if (!isOpen) return Promise.reject(new Error("This transaction has already ended."));
            return run(sql, params);
          },
        };
        await run("BEGIN IMMEDIATE");
        try {
          const result = await work(tx);
          isOpen = false;
          await run("COMMIT");
          return result;
        } catch (error) {
          isOpen = false;
          // SQLite may already have rolled back. The original error matters more.
          await run("ROLLBACK").catch(() => undefined);
          throw error;
        }
      }),
    close: () => enqueue(async () => connection.close()),
  };
}
