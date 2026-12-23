import {
  BTreeIndex,
  type CollectionConfig,
  compileSingleRowExpression,
  type IR,
  type LoadSubsetOptions,
  makeComparator,
  toBooleanPredicate,
  type UtilsRecord,
} from "@tanstack/db";

import type { SqlValue } from "./driver";
import type { EventSourcedSqlite } from "./engine";
import { rowKeyOf } from "./local-write";
import { rowTable } from "./schema";
import { compileFilter, compileOrderBy, compileSortFields } from "./sql-expressions";
import type { CommittedChanges, JsonRow, Mutation, RowKey } from "./types";

export type SqliteCollectionConfig<TRow extends object> = {
  engine: EventSourcedSqlite<any>;
  /** The name the collection was declared under when the engine was opened. */
  collectionId: string;
  /** TypeScript only: the row type. */
  rowType?: TRow;
  /** How long rows no query asks for any more stay in memory. Default 5 seconds. */
  evictAfterMs?: number;
};

type Row = JsonRow;

/** One region of the table some live query asked for. */
type Subset = {
  options: LoadSubsetOptions;
  matches: (row: Row) => boolean;
  /** Rows this subset keeps in memory. */
  keys: Set<RowKey>;
};

/**
 * Options for a TanStack DB collection that reads from the engine's SQLite
 * tables. A live query loads only the rows it needs: `where`, `orderBy` and
 * `limit` become SQL.
 *
 * Strings sort by character code here, not by locale, because that is how SQLite
 * sorts them. A query that asks for a locale still gets it, but slower: its
 * matching rows are read and sorted in JavaScript.
 *
 * @example
 * ```ts
 * const todos = createCollection(sqliteCollectionOptions<Todo>({ engine, collectionId: "todos" }))
 * ```
 */
export function sqliteCollectionOptions<TRow extends object, TKey extends RowKey = string>(
  config: SqliteCollectionConfig<TRow>,
): CollectionConfig<TRow, TKey, never, UtilsRecord> & { schema?: never } {
  const { engine, collectionId } = config;
  const evictAfterMs = config.evictAfterMs ?? 5_000;
  const definition = engine.collections[collectionId];
  if (!definition) throw new Error(`"${collectionId}" is not a declared collection.`);
  const compileOptions = {
    keyField: typeof definition.key === "string" ? definition.key : null,
  };
  const table = rowTable(collectionId);
  const keyOf = (row: object) => rowKeyOf(engine.collections, collectionId, row);

  /**
   * The `data` column of a query, parsed. It crosses from SQLite as one string,
   * which is much cheaper than one object per row when a worker is in between.
   */
  async function readJson<TItem>(sql: string, params: ReadonlyArray<SqlValue>): Promise<TItem[]> {
    const [result] = await engine.query<{ items: string | null }>(
      `SELECT group_concat(data, ',') AS items FROM (${sql})`,
      params,
    );
    return JSON.parse(`[${result?.items ?? ""}]`) as TItem[];
  }
  const readRows = readJson<Row>;

  /** Rows of one region, straight from SQL when SQL can express it. */
  async function selectRows(request: {
    conditions: ReadonlyArray<LoadSubsetOptions["where"]>;
    orderBy?: LoadSubsetOptions["orderBy"];
    limit?: number;
  }): Promise<Row[]> {
    const { orderBy = [], limit } = request;
    const conditions = request.conditions.filter((condition) => condition !== undefined);
    const filters = conditions.map((condition) => compileFilter(condition, compileOptions));
    const params: SqlValue[] = filters.flatMap((filter) => filter.params);
    let source = `FROM ${table} WHERE data IS NOT NULL`;
    for (const filter of filters) source += ` AND ${filter.sql}`;

    if (limit === undefined) return readRows(`SELECT data ${source}`, params);

    const isExact = filters.every((filter) => filter.isExact);
    const orderSql = compileOrderBy(orderBy, compileOptions);
    if (isExact && orderSql !== null) {
      const orderTerms = orderSql === "" ? "key" : `${orderSql}, key`;
      return readRows(`SELECT data ${source} ORDER BY ${orderTerms} LIMIT ?`, [...params, limit]);
    }

    // SQL cannot say which rows come first, so decide here and keep only those.
    // When only the order is the problem, the sorted fields are enough to decide.
    const sortPairs = isExact ? compileSortFields(orderBy, compileOptions) : null;
    if (sortPairs !== null) {
      const entries = await readJson<[RowKey, ...unknown[]]>(
        `SELECT json_array(key, ${sortPairs.join(", ")}) AS data ${source}`,
        params,
      );
      const firstKeys = entries
        .sort(compareBy(orderBy, (entry, index) => entry[index + 1]))
        .slice(0, limit)
        .map(([key]) => key);
      return readRows(
        `SELECT r.data FROM json_each(?) wanted CROSS JOIN ${table} r ON r.key = wanted.value
         WHERE r.data IS NOT NULL`,
        [JSON.stringify(firstKeys)],
      );
    }
    const predicates = conditions.map((condition) => compileSingleRowExpression(condition));
    const valueReaders = orderBy.map(({ expression }) => compileSingleRowExpression(expression));
    const candidates = await readRows(`SELECT data ${source}`, params);
    return candidates
      .filter((row) => predicates.every((matches) => toBooleanPredicate(matches(row) as boolean)))
      .map((row) => ({ row, sortValues: valueReaders.map((valueOf) => valueOf(row) as unknown) }))
      .sort(compareBy(orderBy, (entry, index) => entry.sortValues[index]))
      .slice(0, limit)
      .map(({ row }) => row);
  }

  async function selectSubset(options: LoadSubsetOptions): Promise<Row[]> {
    const { where, orderBy, limit, cursor, offset = 0 } = options;
    if (limit === undefined) return selectRows({ conditions: [where] });
    // Without a cursor the page is read together with everything before it.
    if (!cursor) return selectRows({ conditions: [where], orderBy, limit: offset + limit });
    const [ties, page] = await Promise.all([
      selectRows({ conditions: [where, cursor.whereCurrent] }),
      selectRows({ conditions: [where, cursor.whereFrom], orderBy, limit }),
    ]);
    return [...ties, ...page];
  }

  const persistMutations = async ({ transaction }: { transaction: MutationSource }) => {
    await engine.mutate(toEngineMutations(transaction, () => collectionId));
  };

  const options: CollectionConfig<Row, RowKey, never, UtilsRecord> = {
    id: collectionId,
    getKey: keyOf,
    syncMode: "on-demand",
    defaultStringCollation: { stringSort: "lexical" },
    // Without an index in memory, a window that runs short asks for the whole table.
    autoIndex: "eager",
    defaultIndexType: BTreeIndex,
    onInsert: persistMutations,
    onUpdate: persistMutations,
    onDelete: persistMutations,
    sync: {
      rowUpdateMode: "full",
      sync: ({ begin, write, commit, markReady }) => {
        const subsets = new Map<LoadSubsetOptions, Subset>();
        const loadedKeys = new Set<RowKey>();
        // Commits not shown yet. Only the newest state of a row matters.
        let waitingChanges = new Map<RowKey, Row | null>();
        let mustReloadAll = false;
        let isStopped = false;
        let evictionTimer: ReturnType<typeof setTimeout> | undefined;
        // One task at a time, so an older read never replaces a newer row.
        let taskTail: Promise<unknown> = Promise.resolve();

        function enqueue<TResult>(task: () => Promise<TResult>): Promise<TResult> {
          const result = taskTail.then(task);
          taskTail = result.catch(() => undefined);
          return result;
        }

        function publish(writes: ReadonlyMap<RowKey, Row | null>): true | Promise<void> {
          if (isStopped || writes.size === 0) return true;
          begin();
          for (const [key, row] of writes) {
            if (row === null) {
              if (loadedKeys.delete(key)) write({ type: "delete", key });
            } else if (loadedKeys.has(key)) {
              write({ type: "update", value: row });
            } else {
              loadedKeys.add(key);
              write({ type: "insert", value: row });
            }
          }
          return commit();
        }

        async function readSubset(subset: Subset, writes: Map<RowKey, Row | null>): Promise<void> {
          for (const row of await selectSubset(subset.options)) {
            const key = keyOf(row);
            subset.keys.add(key);
            writes.set(key, row);
          }
        }

        async function showWaitingChanges(): Promise<void> {
          if (mustReloadAll) {
            mustReloadAll = false;
            waitingChanges = new Map();
            const writes = new Map<RowKey, Row | null>();
            for (const key of loadedKeys) writes.set(key, null);
            for (const subset of subsets.values()) {
              subset.keys.clear();
              await readSubset(subset, writes);
            }
            void publish(writes);
            return;
          }
          if (waitingChanges.size === 0) return;
          const changes = waitingChanges;
          waitingChanges = new Map();

          const writes = new Map<RowKey, Row | null>();
          for (const [key, row] of changes) {
            if (loadedKeys.has(key)) writes.set(key, row);
          }
          for (const subset of subsets.values()) {
            const isLimited = subset.options.limit !== undefined;
            let isTouched = false;
            for (const [key, row] of changes) {
              const isMatch = row !== null && subset.matches(row);
              if (isLimited) {
                isTouched ||= isMatch || subset.keys.has(key);
              } else if (isMatch) {
                subset.keys.add(key);
                writes.set(key, row);
              }
            }
            // A row entered or left the window. Its neighbours decide what it shows now.
            if (isTouched) await readSubset(subset, writes);
          }
          void publish(writes);
        }

        function evictUnusedRows(): void {
          evictionTimer = undefined;
          void enqueue(async () => {
            const evicted = new Map<RowKey, null>();
            for (const key of loadedKeys) {
              const isUsed = [...subsets.values()].some((subset) => subset.keys.has(key));
              if (!isUsed) evicted.set(key, null);
            }
            void publish(evicted);
          });
        }

        const unsubscribe = engine.subscribe((committed: CommittedChanges) => {
          if (committed.collections === null) {
            mustReloadAll = true;
          } else {
            const changes = committed.collections.get(collectionId);
            if (!changes) return undefined;
            for (const { key, row } of changes) waitingChanges.set(key, row);
          }
          return enqueue(showWaitingChanges);
        });

        markReady();

        return {
          cleanup: () => {
            isStopped = true;
            clearTimeout(evictionTimer);
            unsubscribe();
          },
          loadSubset: (subsetOptions) => {
            const { where } = subsetOptions;
            let matches: Subset["matches"] = () => true;
            if (where) {
              const evaluate = compileSingleRowExpression(where);
              matches = (row) => toBooleanPredicate(evaluate(row) as boolean);
            }
            const subset: Subset = { options: subsetOptions, matches, keys: new Set() };
            subsets.set(subsetOptions, subset);
            return enqueue(async () => {
              // Released while it waited for its turn.
              if (isStopped || subsets.get(subsetOptions) !== subset) return;
              const writes = new Map<RowKey, Row | null>();
              await readSubset(subset, writes);
              await publish(writes);
            });
          },
          unloadSubset: (subsetOptions) => {
            if (!subsets.delete(subsetOptions) || isStopped) return;
            evictionTimer ??= setTimeout(evictUnusedRows, evictAfterMs);
          },
        };
      },
    },
  };
  return options as unknown as CollectionConfig<TRow, TKey, never, UtilsRecord>;
}

type MutationSource = {
  mutations: ReadonlyArray<{
    type: "insert" | "update" | "delete";
    key: unknown;
    modified: object;
    changes: object;
    collection: { id: string };
  }>;
};

function toEngineMutations(
  transaction: MutationSource,
  collectionIdOf: (mutation: MutationSource["mutations"][number]) => string,
): Mutation[] {
  return transaction.mutations.map((mutation): Mutation => {
    const collectionId = collectionIdOf(mutation);
    const key = mutation.key as RowKey;
    if (mutation.type === "insert") return { type: "insert", collectionId, row: mutation.modified };
    if (mutation.type === "delete") return { type: "delete", collectionId, key };
    return { type: "update", collectionId, key, changes: mutation.changes };
  });
}

/**
 * A `mutationFn` for `createTransaction`, for edits that span several
 * collections. They commit in one SQLite transaction and sync as one.
 */
export function createEngineMutationFn(engine: EventSourcedSqlite<any>) {
  return async ({ transaction }: { transaction: MutationSource }): Promise<void> => {
    await engine.mutate(toEngineMutations(transaction, ({ collection }) => collection.id));
  };
}

/** Compares two items the way the query asks, given how to read their sort values. */
function compareBy<TItem>(
  orderBy: IR.OrderBy,
  sortValueOf: (item: TItem, index: number) => unknown,
): (left: TItem, right: TItem) => number {
  const comparators = orderBy.map(({ compareOptions }) => makeComparator(compareOptions));
  return (left, right) => {
    for (const [index, compare] of comparators.entries()) {
      const order = compare(sortValueOf(left, index), sortValueOf(right, index));
      if (order !== 0) return order;
    }
    return 0;
  };
}
