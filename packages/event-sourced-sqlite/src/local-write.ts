import { uuidv7 } from "uuidv7";

import type { SqlExecutor } from "./driver";
import {
  RowAlreadyExistsError,
  RowNotFoundError,
  RowNotJsonError,
  UnknownCollectionError,
} from "./errors";
import { foldableTail, foldedOrigin } from "./fold";
import {
  type ChangeRecorder,
  type Collections,
  insertOutboxEvents,
  type NewOutboxEvent,
  outboxEventFromRecord,
  parseRow,
  readStoredRows,
  selectOutbox,
  type StoredRow,
  writeStoredRows,
} from "./store";
import { chunksOf, ROWS_PER_STATEMENT, selectForMany } from "./sql-batches";
import type { JsonRow, Mutation, OutboxEvent, RowKey } from "./types";

export type LocalWriteContext = {
  collections: Collections;
  eventSchemaVersion: number;
  foldPendingUpdates: boolean;
  isBeingSent: (eventId: string) => boolean;
  now: () => number;
  changes: ChangeRecorder;
};

export function assertValidKey(key: unknown): asserts key is RowKey {
  if (typeof key === "string" || (typeof key === "number" && Number.isFinite(key))) return;
  throw new TypeError(`A row key must be a string or a finite number, not ${String(key)}.`);
}

/** Rejects values JSON would change or drop. `undefined` fields are fine: they mean "no field". */
export function assertJsonValue(value: unknown, path: string): void {
  if (value === null || typeof value === "string" || typeof value === "boolean") return;
  if (typeof value === "number" && Number.isFinite(value)) return;
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      assertJsonValue(value[index], `${path}[${index}]`);
    }
    return;
  }
  if (typeof value === "object") {
    const prototype = Object.getPrototypeOf(value) as unknown;
    if (prototype === Object.prototype || prototype === null) {
      for (const [field, fieldValue] of Object.entries(value)) {
        if (fieldValue !== undefined) assertJsonValue(fieldValue, `${path}.${field}`);
      }
      return;
    }
  }
  throw new RowNotJsonError(path);
}

type TouchedRow = {
  key: RowKey;
  stored: StoredRow | undefined;
  /** JSON of the row before this call, and as it stands now. */
  before: string | null;
  after: string | null;
};

/** Reads the key a row declares, through the collection's key field or function. */
export function rowKeyOf(collections: Collections, collectionId: string, row: object): RowKey {
  const definition = collections[collectionId];
  if (!definition) throw new UnknownCollectionError(collectionId);
  let key: unknown;
  if (typeof definition.key === "function") key = definition.key(row);
  else key = (row as JsonRow)[definition.key];
  assertValidKey(key);
  return key;
}

/** Applies the mutations in memory, on top of what is stored. */
async function readAndApply(
  tx: SqlExecutor,
  context: LocalWriteContext,
  mutations: ReadonlyArray<Mutation>,
): Promise<Map<string, Map<RowKey, TouchedRow>>> {
  const { collections } = context;
  const keysByCollection = new Map<string, Set<RowKey>>();
  const mutationKeys: RowKey[] = [];
  for (const mutation of mutations) {
    if (!Object.hasOwn(collections, mutation.collectionId)) {
      throw new UnknownCollectionError(mutation.collectionId);
    }
    let key: RowKey;
    if (mutation.type === "insert") {
      key = rowKeyOf(collections, mutation.collectionId, mutation.row);
    } else {
      key = mutation.key;
      assertValidKey(key);
    }
    mutationKeys.push(key);
    const keys = keysByCollection.get(mutation.collectionId) ?? new Set();
    keysByCollection.set(mutation.collectionId, keys.add(key));
  }

  const touchedByCollection = new Map<string, Map<RowKey, TouchedRow>>();
  for (const [collectionId, keys] of keysByCollection) {
    const storedRows = await readStoredRows(tx, collectionId, [...keys]);
    const touchedRows = new Map<RowKey, TouchedRow>();
    for (const key of keys) {
      const stored = storedRows.get(key);
      const data = stored?.data ?? null;
      touchedRows.set(key, { key, stored, before: data, after: data });
    }
    touchedByCollection.set(collectionId, touchedRows);
  }

  for (const [index, mutation] of mutations.entries()) {
    const { collectionId } = mutation;
    const key = mutationKeys[index]!;
    const touched = touchedByCollection.get(collectionId)!.get(key)!;
    if (mutation.type === "delete") {
      touched.after = null;
      continue;
    }
    if (mutation.type === "insert") {
      if (touched.after !== null) throw new RowAlreadyExistsError(collectionId, key);
      assertJsonValue(mutation.row, "row");
      touched.after = JSON.stringify(mutation.row);
      continue;
    }
    if (touched.after === null) throw new RowNotFoundError(collectionId, key);
    assertJsonValue(mutation.changes, "changes");
    const next = { ...parseRow(touched.after), ...mutation.changes };
    if (rowKeyOf(collections, collectionId, next) !== key) {
      throw new Error(`An update cannot change the key ${JSON.stringify(key)}.`);
    }
    touched.after = JSON.stringify(next);
  }
  return touchedByCollection;
}

async function readPendingByKey(
  tx: SqlExecutor,
  collectionId: string,
  keys: ReadonlyArray<RowKey>,
): Promise<Map<RowKey, OutboxEvent[]>> {
  const pendingByKey = new Map<RowKey, OutboxEvent[]>();
  if (keys.length === 0) return pendingByKey;
  const records = await selectForMany<Parameters<typeof outboxEventFromRecord>[0]>(
    tx,
    `SELECT o.* FROM wanted CROSS JOIN es_outbox o INDEXED BY es_outbox_pending_row
     ON o.collection_id = ? AND o.key = wanted.value AND o.is_synced = 0
     ORDER BY o.local_seq`,
    keys,
    [collectionId],
  );
  for (const record of records) {
    const event = outboxEventFromRecord(record);
    const events = pendingByKey.get(event.key);
    if (events) events.push(event);
    else pendingByKey.set(event.key, [event]);
  }
  return pendingByKey;
}

/**
 * The event whose place in the queue the replacement takes: the newest one that
 * was written together with other rows, else the oldest. Taking an earlier
 * place would send this row's later edit apart from the rows it was made with.
 */
async function chooseAnchor(
  tx: SqlExecutor,
  tail: ReadonlyArray<OutboxEvent>,
): Promise<OutboxEvent> {
  if (tail.length === 1) return tail[0]!;
  for (const event of [...tail].reverse()) {
    const others = await selectOutbox(
      tx,
      `is_synced = 0 AND tx_id = ? AND NOT (collection_id = ? AND key = ?) LIMIT 1`,
      [event.txId, event.collectionId, event.key],
    );
    if (others.length > 0) return event;
  }
  return tail[0]!;
}

/** Writes rows and their events. Must run inside one transaction. */
export async function writeLocally(
  tx: SqlExecutor,
  context: LocalWriteContext,
  mutations: ReadonlyArray<Mutation>,
): Promise<void> {
  const touchedByCollection = await readAndApply(tx, context, mutations);

  const syncedChanges: Array<{ collectionId: string; touched: TouchedRow }> = [];
  for (const [collectionId, touchedRows] of touchedByCollection) {
    const changed = [...touchedRows.values()].filter(({ before, after }) => before !== after);
    if (context.collections[collectionId]!.localOnly) {
      await writeStoredRows(
        tx,
        collectionId,
        changed.map(({ key, after }) => ({ key, data: after, version: null, global_seq: null })),
      );
      recordChanges(context, collectionId, changed);
      continue;
    }
    for (const touched of changed) syncedChanges.push({ collectionId, touched });
  }
  if (syncedChanges.length === 0) return;

  const [counters] = await tx.execute<{ client_id: string; next_local_seq: number }>(
    `UPDATE es_syncmeta SET next_local_seq = next_local_seq + ? WHERE id = 1
     RETURNING client_id, next_local_seq`,
    [syncedChanges.length],
  );
  if (!counters) throw new Error("The database is not open.");
  let nextLocalSeq = counters.next_local_seq - syncedChanges.length;
  const txId = uuidv7();
  const timestamp = context.now();
  // Several rows written together stay one transaction, so none of them may
  // take the place of an older event.
  const keepsPlace = syncedChanges.length === 1;

  const events: NewOutboxEvent[] = [];
  const replacedSeqs: number[] = [];
  for (const [collectionId, touchedRows] of touchedByCollection) {
    if (context.collections[collectionId]!.localOnly) continue;
    const changed = [...touchedRows.values()].filter(({ before, after }) => before !== after);
    const updatedKeys = changed
      .filter(({ before, after }) => before !== null && after !== null)
      .map(({ key }) => key);
    const pendingByKey = await readPendingByKey(
      tx,
      collectionId,
      context.foldPendingUpdates ? updatedKeys : [],
    );

    const rows: StoredRow[] = [];
    for (const { key, before, after, stored } of changed) {
      let type: OutboxEvent["type"] = "update";
      if (before === null) type = "insert";
      else if (after === null) type = "delete";

      const event: NewOutboxEvent = {
        eventId: uuidv7(),
        collectionId,
        type,
        key,
        // A delete carries the deleted row.
        payload: (after ?? before)!,
        previous: before,
        txId,
        clientId: counters.client_id,
        schemaVersion: context.eventSchemaVersion,
        baseVersion: stored?.version ?? null,
        timestamp,
        localSeq: nextLocalSeq,
        compactedAt: null,
      };
      nextLocalSeq += 1;

      const tail = foldableTail(pendingByKey.get(key) ?? [], context.isBeingSent);
      if (tail.length > 0) {
        const origin = foldedOrigin(tail);
        event.type = origin.type;
        event.previous = origin.previous === null ? null : JSON.stringify(origin.previous);
        event.baseVersion = origin.baseVersion;
        event.compactedAt = timestamp;
        if (keepsPlace) {
          const anchor = await chooseAnchor(tx, tail);
          event.txId = anchor.txId;
          event.timestamp = anchor.timestamp;
          event.localSeq = anchor.localSeq;
        }
        for (const replaced of tail) replacedSeqs.push(replaced.localSeq);
      }
      events.push(event);
      rows.push({
        key,
        data: after,
        version: event.eventId,
        // Kept: it still says which server events this row already contains.
        global_seq: stored?.global_seq ?? null,
      });
    }
    await writeStoredRows(tx, collectionId, rows);
    recordChanges(context, collectionId, changed);
  }

  for (const chunk of chunksOf(replacedSeqs, ROWS_PER_STATEMENT)) {
    await tx.execute(`DELETE FROM es_outbox WHERE local_seq IN (SELECT value FROM json_each(?))`, [
      JSON.stringify(chunk),
    ]);
  }
  await insertOutboxEvents(tx, events);
}

function recordChanges(
  context: LocalWriteContext,
  collectionId: string,
  changed: ReadonlyArray<TouchedRow>,
): void {
  for (const { key, after } of changed) {
    context.changes.add(collectionId, { key, row: after === null ? null : parseRow(after) });
  }
}
