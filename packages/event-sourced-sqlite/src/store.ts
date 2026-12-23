import type { SqlExecutor, SqlValue } from "./driver";
import { rowTable } from "./schema";
import { insertMany, selectForMany } from "./sql-batches";
import type {
  CollectionDefinition,
  CommittedChanges,
  JsonRow,
  MutationType,
  OutboxEvent,
  RowChange,
  RowKey,
} from "./types";

export type Collections = Readonly<Record<string, CollectionDefinition<any>>>;

/** The stored state of one row. `data` is `null` for a deleted row that still has its watermark. */
export type StoredRow = {
  key: RowKey;
  data: string | null;
  version: string | null;
  global_seq: number | null;
};

type OutboxRecord = {
  local_seq: number;
  event_id: string;
  collection_id: string;
  type: MutationType;
  key: RowKey;
  payload: string;
  previous: string | null;
  tx_id: string;
  client_id: string;
  schema_version: number;
  base_version: string | null;
  timestamp: number;
  global_seq: number | null;
  is_synced: number;
  maybe_sent: number;
  attempt_count: number;
  next_attempt_at: number | null;
  last_error: string | null;
  compacted_at: number | null;
};

const outboxColumns =
  "local_seq, event_id, collection_id, type, key, payload, previous, tx_id, client_id, " +
  "schema_version, base_version, timestamp, compacted_at";

export function parseRow(json: string): JsonRow {
  return JSON.parse(json) as JsonRow;
}

export function outboxEventFromRecord(record: OutboxRecord): OutboxEvent {
  return {
    eventId: record.event_id,
    collectionId: record.collection_id,
    type: record.type,
    key: record.key,
    payload: parseRow(record.payload),
    previous: record.previous === null ? null : parseRow(record.previous),
    txId: record.tx_id,
    clientId: record.client_id,
    schemaVersion: record.schema_version,
    baseVersion: record.base_version,
    timestamp: record.timestamp,
    localSeq: record.local_seq,
    globalSeq: record.global_seq,
    isSynced: record.is_synced === 1,
    maybeSent: record.maybe_sent === 1,
    attemptCount: record.attempt_count,
    nextAttemptAt: record.next_attempt_at,
    lastError: record.last_error,
    compactedAt: record.compacted_at,
  };
}

export async function selectOutbox(
  tx: SqlExecutor,
  condition: string,
  params: ReadonlyArray<SqlValue> = [],
): Promise<OutboxEvent[]> {
  const records = await tx.execute<OutboxRecord>(
    `SELECT * FROM es_outbox WHERE ${condition}`,
    params,
  );
  return records.map(outboxEventFromRecord);
}

/** An outbox event before it is stored. Payloads are already JSON, so rows are serialised once. */
export type NewOutboxEvent = Omit<
  OutboxEvent,
  | "payload"
  | "previous"
  | "isSynced"
  | "maybeSent"
  | "globalSeq"
  | "attemptCount"
  | "nextAttemptAt"
  | "lastError"
> & { payload: string; previous: string | null };

export async function insertOutboxEvents(
  tx: SqlExecutor,
  events: ReadonlyArray<NewOutboxEvent>,
): Promise<void> {
  await insertMany(
    tx,
    `es_outbox(${outboxColumns})`,
    events.map((event) => [
      event.localSeq,
      event.eventId,
      event.collectionId,
      event.type,
      event.key,
      event.payload,
      event.previous,
      event.txId,
      event.clientId,
      event.schemaVersion,
      event.baseVersion,
      event.timestamp,
      event.compactedAt,
    ]),
  );
}

export async function readStoredRows(
  tx: SqlExecutor,
  collectionId: string,
  keys: ReadonlyArray<RowKey>,
): Promise<Map<RowKey, StoredRow>> {
  const rows = await selectForMany<StoredRow>(
    tx,
    `SELECT r.key, r.data, r.version, r.global_seq
     FROM wanted CROSS JOIN ${rowTable(collectionId)} r ON r.key = wanted.value`,
    keys,
  );
  return new Map(rows.map((row) => [row.key, row]));
}

export async function writeStoredRows(
  tx: SqlExecutor,
  collectionId: string,
  rows: ReadonlyArray<StoredRow>,
): Promise<void> {
  await insertMany(
    tx,
    `${rowTable(collectionId)}(key, data, version, global_seq)`,
    rows.map((row) => [row.key, row.data, row.version, row.global_seq]),
    `ON CONFLICT(key) DO UPDATE SET
      data = excluded.data, version = excluded.version, global_seq = excluded.global_seq`,
  );
}

/** Which of these rows have local events the server has not confirmed. */
export async function readKeysWithPendingEvents(
  tx: SqlExecutor,
  collectionId: string,
  keys: ReadonlyArray<RowKey>,
): Promise<Set<RowKey>> {
  const rows = await selectForMany<{ key: RowKey }>(
    tx,
    `SELECT DISTINCT o.key FROM wanted CROSS JOIN es_outbox o INDEXED BY es_outbox_pending_row
     ON o.collection_id = ? AND o.key = wanted.value AND o.is_synced = 0`,
    keys,
    [collectionId],
  );
  return new Set(rows.map((row) => row.key));
}

/** Collects row changes of one transaction, to announce once it has committed. */
export class ChangeRecorder {
  private readonly changesByCollection = new Map<string, RowChange[]>();

  add(collectionId: string, change: RowChange): void {
    const changes = this.changesByCollection.get(collectionId);
    if (changes) changes.push(change);
    else this.changesByCollection.set(collectionId, [change]);
  }

  toCommitted(origin: CommittedChanges["origin"]): CommittedChanges | null {
    if (this.changesByCollection.size === 0) return null;
    return { origin, collections: this.changesByCollection };
  }
}
