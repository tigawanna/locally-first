import { DatabaseBusyError } from "./errors";

export type SqlValue = string | number | null;
export type SqlRow = Record<string, SqlValue>;

export type Statement = { sql: string; params: ReadonlyArray<SqlValue> };

/**
 * Work inside one transaction, written as a generator that yields statements.
 * A synchronous library runs it without giving any other code a turn. An
 * asynchronous one awaits every statement. Both use the same code.
 */
export type Steps<TResult> = Generator<Statement, TResult, SqlRow[]>;

/** One statement inside {@link Steps}: `const rows = yield* run("SELECT …")`. */
export function* run<TRow extends object = SqlRow>(
  sql: string,
  params: ReadonlyArray<SqlValue> = [],
): Steps<TRow[]> {
  return (yield { sql, params }) as TRow[];
}

export type SqlExecutor = {
  /** Runs one statement. Returns its rows, or an empty array when it has none. */
  execute: <TRow extends object = SqlRow>(
    sql: string,
    params?: ReadonlyArray<SqlValue>,
  ) => Promise<TRow[]>;
};

/** What the event log needs from a SQLite library. The adapters create it. */
export type EventLogDatabase = SqlExecutor & {
  /** Runs `work` between `BEGIN IMMEDIATE` and `COMMIT`. Rolls back when it throws. */
  transaction: <TResult>(work: () => Steps<TResult>) => Promise<TResult>;
  /** The same for code of the app, on the app's own connection. */
  appTransaction: <TResult>(
    work: (app: SqlExecutor) => Promise<TResult>,
    around: { first: Statement; last: Statement },
  ) => Promise<TResult>;
  /** Closes what the adapter opened. The app's own connection stays open. */
  close: () => Promise<void>;
};

export type SyncConnection = {
  execute: (sql: string, params: ReadonlyArray<SqlValue>) => SqlRow[];
  close?: () => void;
};

const LONGEST_LOCK_WAIT_MS = 10_000;

/**
 * How long transactions may keep the thread before the app gets a turn, for
 * example to answer a touch. Awaiting a promise is not a turn, so a sync with a
 * fast server would otherwise freeze the app until it ends.
 */
const LONGEST_TURN_MS = 8;

function isBusy(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error);
  return /database is locked|SQLITE_BUSY|within a transaction/i.test(message);
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

/** Calls `begin` until the write lock is free, then `work` in the same turn. */
async function startWhenUnlocked<TResult>(
  begin: () => void,
  work: () => TResult,
): Promise<Awaited<TResult>> {
  const deadline = Date.now() + LONGEST_LOCK_WAIT_MS;
  for (let delay = 1; ; delay = Math.min(50, delay * 2)) {
    try {
      begin();
    } catch (error) {
      if (!isBusy(error)) throw error;
      if (Date.now() > deadline) throw new DatabaseBusyError(error);
      // Waiting inside SQLite would block the code that holds the lock.
      await sleep(delay);
      continue;
    }
    return await work();
  }
}

/**
 * For libraries that can run SQL synchronously. `engine` should be a second
 * connection to the same file, so that the app's own statements never become
 * part of an engine transaction.
 */
export function createSyncDatabase(connections: {
  engine: SyncConnection;
  app: SyncConnection;
}): EventLogDatabase {
  const { engine, app } = connections;
  let appQueueTail: Promise<unknown> = Promise.resolve();
  let workedMs = 0;

  async function giveAppATurn(): Promise<void> {
    if (workedMs < LONGEST_TURN_MS) return;
    workedMs = 0;
    await sleep(0);
  }

  function runSteps<TResult>(steps: Steps<TResult>): TResult {
    let current = steps.next();
    while (!current.done) {
      let rows: SqlRow[];
      try {
        rows = engine.execute(current.value.sql, current.value.params);
      } catch (error) {
        current = steps.throw(error);
        continue;
      }
      current = steps.next(rows);
    }
    return current.value;
  }

  function rollBack(connection: SyncConnection): void {
    try {
      connection.execute("ROLLBACK", []);
    } catch {
      // SQLite may already have rolled back. The original error matters more.
    }
  }

  const appExecutor: SqlExecutor = {
    execute: async <TRow extends object>(sql: string, params: ReadonlyArray<SqlValue> = []) =>
      app.execute(sql, params) as TRow[],
  };

  return {
    execute: async <TRow extends object>(sql: string, params: ReadonlyArray<SqlValue> = []) =>
      engine.execute(sql, params) as TRow[],
    transaction: async (work) => {
      await giveAppATurn();
      return startWhenUnlocked(
        () => void engine.execute("BEGIN IMMEDIATE", []),
        () => {
          const startedAt = Date.now();
          try {
            const result = runSteps(work());
            engine.execute("COMMIT", []);
            return result;
          } catch (error) {
            rollBack(engine);
            throw error;
          } finally {
            workedMs += Date.now() - startedAt;
          }
        },
      );
    },
    appTransaction: (work, { first, last }) => {
      const result = appQueueTail.then(() =>
        startWhenUnlocked(
          () => void app.execute("BEGIN IMMEDIATE", []),
          async () => {
            try {
              app.execute(first.sql, first.params);
              const value = await work(appExecutor);
              app.execute(last.sql, last.params);
              app.execute("COMMIT", []);
              return value;
            } catch (error) {
              rollBack(app);
              throw error;
            }
          },
        ),
      );
      appQueueTail = result.catch(() => undefined);
      return result as ReturnType<typeof work>;
    },
    close: async () => engine.close?.(),
  };
}

/**
 * For libraries with only an asynchronous call and one connection, such as
 * SQLite in a browser worker. The app must run its own SQL through the returned
 * object too, because a transaction then spans several calls.
 */
export function createQueuedDatabase(connection: {
  execute: (sql: string, params: ReadonlyArray<SqlValue>) => Promise<SqlRow[]> | SqlRow[];
  close?: () => Promise<void> | void;
}): EventLogDatabase {
  let queueTail: Promise<unknown> = Promise.resolve();

  function enqueue<TResult>(task: () => Promise<TResult>): Promise<TResult> {
    const result = queueTail.then(task);
    queueTail = result.catch(() => undefined);
    return result;
  }

  async function runSteps<TResult>(steps: Steps<TResult>): Promise<TResult> {
    let current = steps.next();
    while (!current.done) {
      let rows: SqlRow[];
      try {
        rows = await connection.execute(current.value.sql, current.value.params);
      } catch (error) {
        current = steps.throw(error);
        continue;
      }
      current = steps.next(rows);
    }
    return current.value;
  }

  async function commitOrRollBack<TResult>(work: () => Promise<TResult>): Promise<TResult> {
    await connection.execute("BEGIN IMMEDIATE", []);
    try {
      const result = await work();
      await connection.execute("COMMIT", []);
      return result;
    } catch (error) {
      try {
        await connection.execute("ROLLBACK", []);
      } catch {
        // SQLite may already have rolled back. The original error matters more.
      }
      throw error;
    }
  }

  return {
    execute: <TRow extends object>(sql: string, params: ReadonlyArray<SqlValue> = []) =>
      enqueue(async () => (await connection.execute(sql, params)) as TRow[]),
    transaction: (work) => enqueue(() => commitOrRollBack(() => runSteps(work()))),
    appTransaction: (work, { first, last }) =>
      enqueue(() =>
        commitOrRollBack(async () => {
          let isOpen = true;
          const app: SqlExecutor = {
            execute: async <TRow extends object>(
              sql: string,
              params: ReadonlyArray<SqlValue> = [],
            ) => {
              if (!isOpen) throw new Error("This transaction has already ended.");
              return (await connection.execute(sql, params)) as TRow[];
            },
          };
          await connection.execute(first.sql, first.params);
          try {
            const value = await work(app);
            await connection.execute(last.sql, last.params);
            return value;
          } finally {
            isOpen = false;
          }
        }),
      ),
    close: () => enqueue(async () => connection.close?.()),
  };
}
