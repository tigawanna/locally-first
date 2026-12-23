import type { Collection } from "@tanstack/db";

import { generateEventId } from "../utils/uuid";
import type { AcceptMutationsCollection, ReplayMutation } from "./types";

type RowKey = string | number;
type Row = Record<string, unknown>;

/** The one adapter method used here, from TanStack's `PersistenceAdapter`. */
type SnapshotAdapter = {
  loadResumeSnapshot(
    target: { kind: "eager"; collectionId: string },
    context: { includeRows: true; rowKeys?: ReadonlyArray<RowKey> },
  ): Promise<{ rows: ReadonlyArray<{ key: RowKey; value: Row }> }>;
};

/**
 * Reads rows of collections loaded on demand straight from disk: user
 * collections with `loading: "onDemand"`, and the event history with
 * `eventHistory: "onDemand"`.
 *
 * Such a collection holds only what active queries asked for, so a row missing
 * from memory may well exist. Every place in the library that would act on
 * "this row does not exist" has to ask here instead of asking the collection.
 */
export type StoredRows = {
  /** True when the in-memory collection may be missing rows. */
  isOnDemand(collectionId: string): boolean;
  readRows(collectionId: string, keys: ReadonlyArray<RowKey>): Promise<Map<RowKey, Row>>;
  readAllRows(collectionId: string): Promise<Map<RowKey, Row>>;
  /**
   * Remembers a local write until it is on disk (or rolled back). Until then
   * the disk still shows the row as it was before the write.
   */
  trackWrite(settled: Promise<unknown>): void;
  /** Resolves once every write tracked so far has reached the disk or failed. */
  waitForWrites(): Promise<void>;
};

/** Looks one row up, in memory or in rows read from disk beforehand. */
export type RowLookup<TEntry> = (id: string) => TEntry | undefined;

/**
 * Prepares lookups of internal rows (watermarks, settled events) by id. When
 * the collection is fully loaded this is its live `get`. When it is loaded on
 * demand the rows are read from disk now, so call it right before using them.
 */
export async function lookUpRows<TEntry extends object>(
  collection: Collection<TEntry, string>,
  ids: ReadonlyArray<string>,
  storedRows: StoredRows | undefined,
): Promise<RowLookup<TEntry>> {
  if (!storedRows?.isOnDemand(collection.id)) return (id) => collection.get(id);
  const rows = await storedRows.readRows(collection.id, ids);
  return (id) => rows.get(id) as TEntry | undefined;
}

/**
 * Deletes internal rows by id in one write. Rows of an on-demand collection may
 * not be in memory, where TanStack's `delete` would refuse them.
 */
export async function deleteRowsById<TEntry extends object>(
  collection: Collection<TEntry, string>,
  ids: ReadonlyArray<string>,
  storedRows: StoredRows | undefined,
): Promise<void> {
  if (ids.length === 0) return;
  if (!storedRows?.isOnDemand(collection.id)) {
    await collection.delete([...ids]).when("settled");
    return;
  }
  const target = collection as unknown as AcceptMutationsCollection;
  await target.utils.acceptMutations!({ mutations: deleteMutations(target, ids) });
}

/** Deletes every stored row of an internal collection in one write. */
export async function deleteAllRows<TEntry extends object>(
  collection: Collection<TEntry, string>,
  storedRows: StoredRows,
): Promise<void> {
  let ids = [...collection.keys()];
  if (storedRows.isOnDemand(collection.id)) {
    ids = [...(await storedRows.readAllRows(collection.id)).keys()].map(String);
  }
  await deleteRowsById(collection, ids, storedRows);
}

function deleteMutations(
  target: AcceptMutationsCollection,
  keys: ReadonlyArray<RowKey>,
): ReplayMutation[] {
  return keys.map((key) => ({
    mutationId: generateEventId(),
    type: "delete" as const,
    key,
    modified: {},
    original: {},
    changes: {},
    collection: target,
  }));
}

export type StoredRowsRegistry = StoredRows & {
  register(collectionId: string, collectionOptions: unknown): void;
};

function findSnapshotAdapter(collectionOptions: unknown): SnapshotAdapter | null {
  const { persistence } = collectionOptions as {
    persistence?: { adapter?: Partial<SnapshotAdapter> };
  };
  if (typeof persistence?.adapter?.loadResumeSnapshot !== "function") return null;
  return persistence.adapter as SnapshotAdapter;
}

export function createStoredRows(): StoredRowsRegistry {
  const adapters = new Map<string, SnapshotAdapter>();
  const writesInProgress = new Set<Promise<void>>();

  async function read(
    collectionId: string,
    rowKeys: ReadonlyArray<RowKey> | undefined,
  ): Promise<Map<RowKey, Row>> {
    const adapter = adapters.get(collectionId);
    if (!adapter) throw new Error(`Collection "${collectionId}" is not loaded on demand`);
    const { rows } = await adapter.loadResumeSnapshot(
      { kind: "eager", collectionId },
      { includeRows: true, rowKeys },
    );
    return new Map(rows.map((row) => [row.key, row.value]));
  }

  return {
    register(collectionId, collectionOptions) {
      // The resolved options carry the adapter for this exact collection and
      // schema version. Another adapter could treat the table as outdated.
      const adapter = findSnapshotAdapter(collectionOptions);
      if (!adapter) {
        throw new Error(
          `Collection "${collectionId}" is set to load on demand, but its persistence cannot read rows by key.`,
        );
      }
      adapters.set(collectionId, adapter);
    },
    isOnDemand: (collectionId) => adapters.has(collectionId),
    async readRows(collectionId, keys) {
      if (keys.length === 0) return new Map();
      const wanted = new Set(keys);
      const rows = await read(collectionId, [...wanted]);
      // The adapter treats the keys as a hint and may return more.
      for (const key of rows.keys()) {
        if (!wanted.has(key)) rows.delete(key);
      }
      return rows;
    },
    readAllRows: (collectionId) => read(collectionId, undefined),
    trackWrite(settled) {
      const write: Promise<void> = settled.then(
        () => {},
        () => {},
      );
      writesInProgress.add(write);
      void write.then(() => writesInProgress.delete(write));
    },
    async waitForWrites() {
      await Promise.all(writesInProgress);
    },
  };
}

/**
 * Deletes every row of the synced collections through the replay path, so no
 * delete event is authored. Includes rows that were never loaded.
 */
export async function removeSyncedRows(
  syncedCollections: ReadonlyArray<{
    collectionId: string;
    collection: Collection<Row, RowKey>;
  }>,
  replayTargets: Record<string, AcceptMutationsCollection>,
  storedRows: StoredRows,
): Promise<number> {
  let removedRows = 0;
  await storedRows.waitForWrites();
  for (const { collectionId, collection } of syncedCollections) {
    const target = replayTargets[collectionId];
    if (!target?.utils.acceptMutations) continue;

    let rows: ReadonlyArray<readonly [RowKey, Row]> = [...collection.entries()];
    if (storedRows.isOnDemand(collectionId)) {
      rows = [...(await storedRows.readAllRows(collectionId))];
    }
    if (rows.length === 0) continue;

    await target.utils.acceptMutations({
      mutations: rows.map(([key, row]) => ({
        mutationId: generateEventId(),
        type: "delete" as const,
        key,
        modified: row,
        original: row,
        changes: row,
        collection: target,
      })),
    });
    removedRows += rows.length;
  }
  return removedRows;
}
