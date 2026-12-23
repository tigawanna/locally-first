import type { SqlExecutor } from "./driver";
import { insertMany, selectForMany } from "./sql-batches";
import {
  type ChangeRecorder,
  type Collections,
  parseRow,
  readKeysWithPendingEvents,
  readStoredRows,
  type StoredRow,
  writeStoredRows,
} from "./store";
import type { JsonRow, ParkedReason, RowKey, ServerEvent } from "./types";

export type ApplyContext = {
  collections: Collections;
  eventSchemaVersion: number;
  /** Turns an event written by an older app version into the current row shape. */
  upcast?: (event: ServerEvent) => JsonRow;
  now: () => number;
  changes: ChangeRecorder;
};

export type ApplyCounts = { applied: number; parked: number; deadLettered: number };

type RowState = StoredRow & { isDirty: boolean; isRowChanged: boolean };

type CollectionState = { rows: Map<RowKey, RowState>; pendingKeys: Set<RowKey> };

async function readCollectionStates(
  tx: SqlExecutor,
  collections: Collections,
  events: ReadonlyArray<ServerEvent>,
): Promise<Map<string, CollectionState>> {
  const keysByCollection = new Map<string, Set<RowKey>>();
  for (const { collectionId, key } of events) {
    if (!Object.hasOwn(collections, collectionId)) continue;
    const keys = keysByCollection.get(collectionId);
    if (keys) keys.add(key);
    else keysByCollection.set(collectionId, new Set([key]));
  }

  const states = new Map<string, CollectionState>();
  for (const [collectionId, keySet] of keysByCollection) {
    const keys = [...keySet];
    const stored = await readStoredRows(tx, collectionId, keys);
    const rows = new Map<RowKey, RowState>();
    for (const [key, row] of stored) {
      rows.set(key, { ...row, isDirty: false, isRowChanged: false });
    }
    const pendingKeys = await readKeysWithPendingEvents(tx, collectionId, keys);
    states.set(collectionId, { rows, pendingKeys });
  }
  return states;
}

/** Own events that reached the server although this device never got the answer. */
async function confirmOwnEvents(
  tx: SqlExecutor,
  events: ReadonlyArray<ServerEvent>,
): Promise<void> {
  const globalSeqById = new Map(events.map((event) => [event.eventId, event.globalSeq]));
  const unconfirmed = await selectForMany<{ event_id: string }>(
    tx,
    `SELECT o.event_id FROM wanted CROSS JOIN es_outbox o ON o.event_id = wanted.value
     WHERE o.is_synced = 0`,
    [...globalSeqById.keys()],
  );
  if (unconfirmed.length === 0) return;
  await markSynced(
    tx,
    unconfirmed.map(({ event_id }) => ({
      eventId: event_id,
      globalSeq: globalSeqById.get(event_id)!,
    })),
  );
}

export async function markSynced(
  tx: SqlExecutor,
  confirmations: ReadonlyArray<{ eventId: string; globalSeq: number }>,
): Promise<void> {
  await tx.execute(
    `UPDATE es_outbox SET is_synced = 1, global_seq = confirmed.global_seq,
       next_attempt_at = NULL, last_error = NULL
     FROM (
       SELECT json_extract(value, '$[0]') AS event_id, json_extract(value, '$[1]') AS global_seq
       FROM json_each(?)
     ) AS confirmed
     WHERE es_outbox.event_id = confirmed.event_id`,
    [JSON.stringify(confirmations.map(({ eventId, globalSeq }) => [eventId, globalSeq]))],
  );
}

/**
 * Applies server events in order, inside the caller's transaction.
 *
 * A row with unconfirmed local events keeps showing them: the server will order
 * them after everything it has now. The remote event waits in `es_inbox` in case
 * the server refuses the local one.
 */
export async function applyServerEvents(
  tx: SqlExecutor,
  context: ApplyContext,
  events: ReadonlyArray<ServerEvent>,
): Promise<ApplyCounts> {
  const counts: ApplyCounts = { applied: 0, parked: 0, deadLettered: 0 };
  if (events.length === 0) return counts;

  await confirmOwnEvents(tx, events);
  const states = await readCollectionStates(tx, context.collections, events);
  const [identity] = await tx.execute<{ client_id: string }>(`SELECT client_id FROM es_syncmeta`);
  const parked: Array<[ServerEvent, ParkedReason]> = [];

  for (const event of events) {
    const definition = Object.hasOwn(context.collections, event.collectionId)
      ? context.collections[event.collectionId]
      : undefined;
    if (!definition) {
      parked.push([event, "unknownCollection"]);
      continue;
    }
    if (definition.localOnly) continue;

    const state = states.get(event.collectionId)!;
    let row = state.rows.get(event.key);
    if (row?.global_seq != null && row.global_seq >= event.globalSeq) continue;

    if (state.pendingKeys.has(event.key)) {
      // An older edit of this device. The newer one is already in the row.
      if (event.clientId === identity!.client_id) {
        if (row) {
          row.global_seq = event.globalSeq;
          row.isDirty = true;
        }
        continue;
      }
      parked.push([event, "pendingLocal"]);
      continue;
    }

    const schemaVersion = event.schemaVersion ?? 1;
    if (schemaVersion > context.eventSchemaVersion) {
      parked.push([event, "newerSchema"]);
      continue;
    }
    let payload = event.payload;
    if (schemaVersion < context.eventSchemaVersion && context.upcast) {
      try {
        payload = context.upcast(event);
      } catch (error) {
        await insertInboundDeadLetter(tx, event, error, context.now());
        counts.deadLettered += 1;
        continue;
      }
    }

    if (!row) {
      row = {
        key: event.key,
        data: null,
        version: null,
        global_seq: null,
        isDirty: true,
        isRowChanged: false,
      };
      state.rows.set(event.key, row);
    }
    row.isDirty = true;
    row.global_seq = event.globalSeq;
    // The row already shows this device's own event.
    if (row.version === event.eventId) continue;
    row.version = event.eventId;
    row.data = event.type === "delete" ? null : JSON.stringify(payload);
    row.isRowChanged = true;
  }

  for (const [collectionId, { rows }] of states) {
    const dirtyRows = [...rows.values()].filter((row) => row.isDirty);
    await writeStoredRows(tx, collectionId, dirtyRows);
    for (const { key, data, isRowChanged } of dirtyRows) {
      if (!isRowChanged) continue;
      counts.applied += 1;
      context.changes.add(collectionId, { key, row: data === null ? null : parseRow(data) });
    }
  }

  counts.parked = parked.length;
  await insertMany(
    tx,
    "es_inbox(global_seq, event_id, collection_id, key, reason, event)",
    parked.map(([event, reason]) => [
      event.globalSeq,
      event.eventId,
      event.collectionId,
      event.key,
      reason,
      JSON.stringify(event),
    ]),
    `ON CONFLICT(global_seq) DO UPDATE SET reason = excluded.reason`,
  );
  return counts;
}

/**
 * Applies parked events that nothing holds back any more. The watermark drops
 * those that a confirmed local event has overtaken.
 */
export async function applyReadyParkedEvents(
  tx: SqlExecutor,
  context: ApplyContext,
  reason: ParkedReason,
): Promise<ApplyCounts> {
  let condition = `i.reason = ?`;
  const params: Array<string | number> = [reason];
  if (reason === "pendingLocal") {
    condition += ` AND NOT EXISTS (
      SELECT 1 FROM es_outbox o INDEXED BY es_outbox_pending_row
      WHERE o.collection_id = i.collection_id AND o.key = i.key AND o.is_synced = 0)`;
  }
  const ready = await tx.execute<{ global_seq: number; event: string }>(
    `SELECT i.global_seq, i.event FROM es_inbox i WHERE ${condition} ORDER BY i.global_seq`,
    params,
  );
  if (ready.length === 0) return { applied: 0, parked: 0, deadLettered: 0 };
  await tx.execute(`DELETE FROM es_inbox WHERE global_seq IN (SELECT value FROM json_each(?))`, [
    JSON.stringify(ready.map((row) => row.global_seq)),
  ]);
  return applyServerEvents(
    tx,
    context,
    ready.map((row) => JSON.parse(row.event) as ServerEvent),
  );
}

async function insertInboundDeadLetter(
  tx: SqlExecutor,
  event: ServerEvent,
  error: unknown,
  now: number,
): Promise<void> {
  const message = error instanceof Error ? error.message : String(error);
  await tx.execute(
    `INSERT INTO es_deadletter(event_id, direction, reason, message, code, failed_at, attempt_count, event)
     VALUES (?, 'inbound', 'replayFailed', ?, NULL, ?, 1, ?)
     ON CONFLICT(event_id) DO UPDATE SET message = excluded.message,
       failed_at = excluded.failed_at, attempt_count = attempt_count + 1`,
    [event.eventId, message, now, JSON.stringify(event)],
  );
}
