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

import type { SqlExecutor, SqlValue } from "./database";
import type { EventLog } from "./event-log";
import { compileFilter, compileOrderBy } from "./sql-conditions";
import { quoteIdentifier } from "./sql-text";
import { rowAsJsonSql, storedKey, storedValueSql, type SyncedTable } from "./tables";
import type { CommittedChanges, JsonRow, RowKey } from "./types";

export type SyncedCollectionConfig<TRow extends object> = {
  events: EventLog;
  /** The name the table was declared under in `openEventLog`. */
  collectionId: string;
  /** TypeScript only: the row type. */
  rowType?: TRow;
  /** How long rows no query asks for any more stay in memory. Default 5 seconds. */
  evictAfterMs?: number;
  /**
   * What to do with a condition or order that SQLite cannot run. By default the
   * query fails with an `UnsupportedQueryError`. With `true`, the rows that the
   * rest of the query selects are loaded and checked in JavaScript.
   */
  allowJavaScriptFilters?: boolean;
};

/** A query needs something SQLite cannot do the way TanStack DB defines it. */
export class UnsupportedQueryError extends Error {
  constructor(collectionId: string, parts: ReadonlyArray<string>) {
    super(
      `This query of "${collectionId}" cannot run in SQLite: ${parts.join("; ")}. ` +
        `Query the table directly, or set allowJavaScriptFilters to load and check rows in memory.`,
    );
    this.name = "UnsupportedQueryError";
  }
}

type Row = JsonRow;

/** One region of the table some live query asked for. */
type Subset = {
  options: LoadSubsetOptions;
  matches: (row: Row) => boolean;
  /** Rows this subset keeps in memory. */
  keys: Set<RowKey>;
};

function requireTable(events: EventLog, collectionId: string): SyncedTable {
  const table = events.tables.get(collectionId);
  if (!table) throw new Error(`"${collectionId}" is not a declared table.`);
  return table;
}

/**
 * Options for a TanStack DB collection over one of your synced tables. A live
 * query loads only the rows it needs: `where`, `orderBy` and `limit` become SQL
 * on your columns and use your indexes.
 *
 * Fields have the names used in events. Strings sort by character code, not by
 * locale, because that is how SQLite sorts them.
 *
 * @example
 * ```ts
 * const todoCollection = createCollection(
 *   syncedCollectionOptions<Todo>({ events, collectionId: "todos" }),
 * )
 * ```
 */
export function syncedCollectionOptions<TRow extends object, TKey extends RowKey = string>(
  config: SyncedCollectionConfig<TRow>,
): CollectionConfig<TRow, TKey, never, UtilsRecord> & { schema?: never } {
  const { events, collectionId, allowJavaScriptFilters = false } = config;
  const evictAfterMs = config.evictAfterMs ?? 5_000;
  const table = requireTable(events, collectionId);
  const keyField = table.columns.find((column) => column.name === table.key)!.field;
  const keyOf = (row: object) => (row as Record<string, RowKey>)[keyField]!;
  const keyColumn = `r.${quoteIdentifier(table.key)}`;
  const source = `FROM ${quoteIdentifier(table.table)} r`;

  /**
   * The rows cross from SQLite as one string, which is much cheaper than one
   * object per row when a worker is in between.
   */
  async function readRows(rest: string, params: ReadonlyArray<SqlValue>): Promise<Row[]> {
    const [result] = await events.db.execute<{ items: string | null }>(
      `SELECT group_concat(data, ',') AS items FROM (SELECT ${rowAsJsonSql(table, "r")} AS data ${rest})`,
      params,
    );
    return JSON.parse(`[${result?.items ?? ""}]`) as Row[];
  }

  async function readChangedRows(keys: Iterable<RowKey>): Promise<Map<RowKey, Row | null>> {
    const changes = new Map<RowKey, Row | null>();
    for (const key of keys) changes.set(key, null);
    const rows = await readRows(
      `FROM json_each(?) wanted CROSS JOIN ${quoteIdentifier(table.table)} r
       ON ${keyColumn} = wanted.value`,
      [JSON.stringify([...changes.keys()])],
    );
    for (const row of rows) changes.set(keyOf(row), row);
    return changes;
  }

  async function selectRows(request: {
    conditions: ReadonlyArray<LoadSubsetOptions["where"]>;
    orderBy?: LoadSubsetOptions["orderBy"];
    limit?: number;
  }): Promise<Row[]> {
    const { orderBy = [], limit } = request;
    const conditions = request.conditions.filter((condition) => condition !== undefined);
    const filters = conditions.map((condition) => compileFilter(condition, table));
    const order = compileOrderBy(limit === undefined ? [] : orderBy, table);
    const unsupported = [...filters.flatMap((filter) => filter.unsupported), ...order.unsupported];
    if (unsupported.length > 0 && !allowJavaScriptFilters) {
      throw new UnsupportedQueryError(collectionId, unsupported);
    }

    const params: SqlValue[] = filters.flatMap((filter) => filter.params);
    const selected = `${source} WHERE ${["true", ...filters.map(({ sql }) => sql)].join(" AND ")}`;
    // Without a limit TanStack DB sorts and checks the rows itself.
    if (limit === undefined) return readRows(selected, params);
    if (unsupported.length === 0) {
      return readRows(`${selected} ORDER BY ${order.sql} LIMIT ?`, [...params, limit]);
    }

    // SQL cannot say which rows come first, so decide here and keep only those.
    const predicates = conditions.map((condition) => compileSingleRowExpression(condition));
    const valueReaders = orderBy.map(({ expression }) => compileSingleRowExpression(expression));
    const candidates = await readRows(selected, params);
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
    await writeMutations(events, transaction, () => collectionId);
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
        // Rows with commits that are not shown yet.
        let waitingKeys = new Set<RowKey>();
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
          if (waitingKeys.size === 0 || (loadedKeys.size === 0 && subsets.size === 0)) return;
          const changedKeys = waitingKeys;
          waitingKeys = new Set();
          const changes = await readChangedRows(changedKeys);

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

        const unsubscribe = events.subscribe(({ collections }: CommittedChanges) => {
          const keys = collections.get(collectionId);
          if (!keys) return undefined;
          for (const key of keys) waitingKeys.add(key);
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
            const loaded = enqueue(async () => {
              // Released while it waited for its turn.
              if (isStopped || subsets.get(subsetOptions) !== subset) return undefined;
              const writes = new Map<RowKey, Row | null>();
              await readSubset(subset, writes);
              return { shown: publish(writes) };
            });
            // TanStack DB shows rows only after a running edit is saved, and saving
            // needs a turn in this queue. So the queue must not wait for it.
            return loaded.then(async (result) => {
              await result?.shown;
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

type CollectionMutation = MutationSource["mutations"][number];

/** The changed fields of a mutation, checked against the columns of its table. */
function toPayload(table: SyncedTable, mutation: CollectionMutation): JsonRow {
  const fields = mutation.type === "insert" ? mutation.modified : mutation.changes;
  const payload: JsonRow = {};
  for (const [field, value] of Object.entries(fields)) {
    if (!table.columns.some((column) => column.field === field)) {
      throw new Error(`"${table.collectionId}" has no synced column for "${field}".`);
    }
    if (value instanceof Date) {
      throw new Error(`"${field}" is a Date. Use the number or text that the column stores.`);
    }
    // Leaving a field out of an insert gives the column its default value.
    if (value === undefined && mutation.type === "insert") continue;
    payload[field] = value ?? null;
  }
  return payload;
}

async function insertRows(
  app: SqlExecutor,
  table: SyncedTable,
  payloads: ReadonlyArray<JsonRow>,
): Promise<void> {
  const columns = table.columns.filter(({ field }) => Object.hasOwn(payloads[0]!, field));
  const names = columns.map((column) => quoteIdentifier(column.name));
  await app.execute(
    `INSERT INTO ${quoteIdentifier(table.table)}(${names.join(", ")})
     SELECT ${columns.map(storedValueSql).join(", ")} FROM json_each(?) AS item`,
    [JSON.stringify(payloads.map((payload) => ({ p: payload })))],
  );
}

async function updateRow(
  app: SqlExecutor,
  table: SyncedTable,
  key: RowKey,
  payload: JsonRow,
): Promise<void> {
  const columns = table.columns.filter(({ field }) => Object.hasOwn(payload, field));
  if (columns.length === 0) return;
  const name = quoteIdentifier(table.table);
  const updates = columns.map(
    (column) => `${quoteIdentifier(column.name)} = ${storedValueSql(column)}`,
  );
  const updated = await app.execute(
    `UPDATE ${name} SET ${updates.join(", ")} FROM json_each(?) AS item
     WHERE ${name}.${quoteIdentifier(table.key)} = ? RETURNING 1`,
    [JSON.stringify([{ p: payload }]), key],
  );
  if (updated.length === 0) {
    throw new Error(`"${table.collectionId}" has no row "${key}" to update.`);
  }
}

async function writeMutations(
  events: EventLog,
  transaction: MutationSource,
  collectionIdOf: (mutation: CollectionMutation) => string,
): Promise<void> {
  // Checked before anything is written. Inserts in a row become one statement.
  const steps: Array<{
    type: CollectionMutation["type"];
    table: SyncedTable;
    key: RowKey;
    payloads: JsonRow[];
    fields: string;
  }> = [];
  for (const mutation of transaction.mutations) {
    const table = requireTable(events, collectionIdOf(mutation));
    const key = storedKey(table, mutation.key as RowKey);
    const payload = mutation.type === "delete" ? {} : toPayload(table, mutation);
    const fields = Object.keys(payload).sort().join("\n");
    const last = steps.at(-1);
    const isSameInsert = last?.type === "insert" && last.table === table && last.fields === fields;
    if (mutation.type === "insert" && isSameInsert) last.payloads.push(payload);
    else steps.push({ type: mutation.type, table, key, payloads: [payload], fields });
  }

  await events.transaction(async (app) => {
    for (const { type, table, key, payloads } of steps) {
      if (type === "insert") {
        await insertRows(app, table, payloads);
      } else if (type === "update") {
        await updateRow(app, table, key, payloads[0]!);
      } else {
        await app.execute(
          `DELETE FROM ${quoteIdentifier(table.table)} WHERE ${quoteIdentifier(table.key)} = ?`,
          [key],
        );
      }
    }
  });
}

/**
 * A `mutationFn` for `createTransaction`, for edits that span several synced
 * collections. They commit in one SQLite transaction and sync as one.
 */
export function createSyncedMutationFn(events: EventLog) {
  return ({ transaction }: { transaction: MutationSource }): Promise<void> =>
    writeMutations(events, transaction, ({ collection }) => collection.id);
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
