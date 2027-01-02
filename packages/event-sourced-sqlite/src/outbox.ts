import { run, type SqlExecutor, type SqlValue, type Steps } from "./database";
import type { CreateId } from "./event-ids";
import { chunksOf, nowInMilliseconds, quoteIdentifier, quoteText } from "./sql-text";
import { rowAsJsonSql, type SyncedTable } from "./tables";
import type { JsonRow, MutationType, OutboxEvent, PendingEvent, RowKey } from "./types";

type OutboxRecord = {
  local_seq: number;
  event_id: string | null;
  collection_id: string;
  type: MutationType;
  key: RowKey;
  payload: string;
  previous: string | null;
  tx_id: string | null;
  schema_version: number;
  base_version: string | null;
  timestamp: number;
  attempt_count: number;
  next_attempt_at: number | null;
  last_error: string | null;
  compacted_at: number | null;
};

function eventFromRecord(record: OutboxRecord): PendingEvent {
  return {
    eventId: record.event_id,
    collectionId: record.collection_id,
    type: record.type,
    key: record.key,
    payload: JSON.parse(record.payload) as JsonRow,
    previous: record.previous === null ? null : (JSON.parse(record.previous) as JsonRow),
    txId: record.tx_id,
    schemaVersion: record.schema_version,
    baseVersion: record.base_version,
    timestamp: record.timestamp,
    localSeq: record.local_seq,
    attemptCount: record.attempt_count,
    nextAttemptAt: record.next_attempt_at,
    lastError: record.last_error,
    compactedAt: record.compacted_at,
  };
}

export async function readPendingEvents(database: SqlExecutor): Promise<PendingEvent[]> {
  const records = await database.execute<OutboxRecord>(
    `SELECT * FROM es_outbox WHERE is_synced = 0 ORDER BY local_seq`,
  );
  return records.map(eventFromRecord);
}

function* selectPending(condition: string, params: ReadonlyArray<SqlValue>): Steps<PendingEvent[]> {
  const records = yield* run<OutboxRecord>(
    `SELECT * FROM es_outbox WHERE is_synced = 0 AND ${condition}`,
    params,
  );
  return records.map(eventFromRecord);
}

/**
 * Replaces edits that were never sent by the newest one of their row. An event
 * with an id may have reached the server, so it always stays.
 *
 * Every row keeps its place where other rows can depend on it: an update moves to the newest
 * place, where everything it refers to exists, and an insert only takes in an
 * update that directly follows it. Events of one `transaction()` stay together.
 */
export function* foldUnsentEvents(keepPrevious: boolean): Steps<void> {
  const [repeated] = yield* run(
    `SELECT 1 FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL
     GROUP BY collection_id, key HAVING COUNT(*) > 1 LIMIT 1`,
  );
  if (!repeated) return;

  // `run_id` counts up wherever an update cannot replace the event before it.
  yield* run(`DROP TABLE IF EXISTS temp.es_folding`);
  yield* run(
    `CREATE TEMP TABLE es_folding AS
     SELECT local_seq, collection_id, key,
       SUM(CASE WHEN type = 'update' AND earlier_type = 'update'
             AND (earlier_tx_id IS NULL OR earlier_tx_id IS tx_id) THEN 0 ELSE 1 END)
         OVER (PARTITION BY collection_id, key ORDER BY local_seq) AS run_id
     FROM (
       SELECT local_seq, collection_id, key, type, tx_id,
         LAG(type) OVER row_events AS earlier_type, LAG(tx_id) OVER row_events AS earlier_tx_id
       FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL
       WINDOW row_events AS (PARTITION BY collection_id, key ORDER BY local_seq)
     )`,
  );
  yield* run(
    `CREATE TEMP TABLE es_folded AS
     SELECT MAX(local_seq) AS newest_seq, MIN(local_seq) AS oldest_seq
     FROM temp.es_folding GROUP BY collection_id, key, run_id HAVING COUNT(*) > 1`,
  );
  if (keepPrevious) {
    yield* run(
      `UPDATE es_outbox SET previous = (
         SELECT oldest.previous FROM temp.es_folded folded
         JOIN es_outbox oldest ON oldest.local_seq = folded.oldest_seq
         WHERE folded.newest_seq = es_outbox.local_seq)
       WHERE local_seq IN (SELECT newest_seq FROM temp.es_folded)`,
    );
  }
  yield* run(
    `UPDATE es_outbox SET compacted_at = ${nowInMilliseconds}
     WHERE local_seq IN (SELECT newest_seq FROM temp.es_folded)`,
  );
  yield* run(
    `DELETE FROM es_outbox WHERE local_seq IN (
       SELECT local_seq FROM temp.es_folding
       EXCEPT SELECT MAX(local_seq) FROM temp.es_folding GROUP BY collection_id, key, run_id)`,
  );
  yield* run(`DROP TABLE temp.es_folding`);
  yield* run(`DROP TABLE temp.es_folded`);

  const pairs = yield* run<{ insert_seq: number; update_seq: number }>(
    `SELECT local_seq AS insert_seq, next_seq AS update_seq FROM (
       SELECT local_seq, type, tx_id, event_id, collection_id, key,
         LEAD(local_seq) OVER queue AS next_seq, LEAD(type) OVER queue AS next_type,
         LEAD(tx_id) OVER queue AS next_tx_id, LEAD(collection_id) OVER queue AS next_collection_id,
         LEAD(key) OVER queue AS next_key
       FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL
       WINDOW queue AS (ORDER BY local_seq)
     )
     WHERE type = 'insert' AND next_type = 'update' AND collection_id = next_collection_id
       AND key IS next_key AND (tx_id IS NULL OR tx_id IS next_tx_id)`,
  );
  for (const chunk of chunksOf(pairs, 500)) {
    const updateSeqs = JSON.stringify(chunk.map((pair) => pair.update_seq));
    const insertSeqs = JSON.stringify(chunk.map((pair) => pair.insert_seq));
    yield* run(
      `UPDATE es_outbox SET type = 'insert', previous = NULL, compacted_at = ${nowInMilliseconds}
       WHERE local_seq IN (SELECT value FROM json_each(?))`,
      [updateSeqs],
    );
    yield* run(`DELETE FROM es_outbox WHERE local_seq IN (SELECT value FROM json_each(?))`, [
      insertSeqs,
    ]);
  }
}

const QUEUE_WINDOW = 500;

/**
 * The next part of the queue, ending at a transaction boundary. Events that are
 * about to be sent for the first time get their id here, in the same commit.
 */
export function* takeQueueWindow(
  range: { after: number; upTo: number },
  options: { conflictDetection: boolean; createId: CreateId },
): Steps<OutboxEvent[]> {
  const events = yield* selectPending(
    `local_seq > ? AND local_seq <= ? ORDER BY local_seq LIMIT ?`,
    [range.after, range.upTo, QUEUE_WINDOW],
  );
  const last = events.at(-1);
  if (last && last.txId !== null && events.length === QUEUE_WINDOW) {
    const rest = yield* selectPending(`local_seq > ? AND tx_id = ? ORDER BY local_seq`, [
      last.localSeq,
      last.txId,
    ]);
    events.push(...rest);
  }

  const newEvents = events.filter((event) => event.eventId === null);
  if (newEvents.length === 0) return events as OutboxEvent[];
  for (const event of newEvents) {
    event.eventId = options.createId();
    event.txId ??= event.eventId;
  }
  yield* run(
    `UPDATE es_outbox SET event_id = item.value ->> '$[1]', tx_id = item.value ->> '$[2]'
     FROM json_each(?) AS item WHERE es_outbox.local_seq = item.value ->> '$[0]'`,
    [JSON.stringify(newEvents.map((event) => [event.localSeq, event.eventId, event.txId]))],
  );
  if (options.conflictDetection) {
    // Pulled events wait while a row has unsent edits, so what the row was based
    // on when it was edited is still what is stored now.
    const based = yield* run<{ local_seq: number; base_version: string | null }>(
      `UPDATE es_outbox SET base_version = COALESCE(
         (SELECT earlier.event_id FROM es_outbox earlier
          WHERE earlier.is_synced = 0 AND earlier.collection_id = es_outbox.collection_id
            AND earlier.key = es_outbox.key AND earlier.local_seq < es_outbox.local_seq
          ORDER BY earlier.local_seq DESC LIMIT 1),
         (SELECT version FROM es_rowversions r
          WHERE r.collection_id = es_outbox.collection_id AND r.key = es_outbox.key))
       WHERE local_seq IN (SELECT value FROM json_each(?))
       RETURNING local_seq, base_version`,
      [JSON.stringify(newEvents.map((event) => event.localSeq))],
    );
    const baseBySeq = new Map(based.map((row) => [row.local_seq, row.base_version]));
    for (const event of newEvents) event.baseVersion = baseBySeq.get(event.localSeq) ?? null;
  }
  return events as OutboxEvent[];
}

/** Marks events as confirmed, and records that their rows contain them. */
export function* confirmEvents(
  confirmations: ReadonlyArray<{ eventId: string; globalSeq: number }>,
): Steps<void> {
  if (confirmations.length === 0) return;
  const items = JSON.stringify(confirmations.map(({ eventId, globalSeq }) => [eventId, globalSeq]));
  yield* run(
    `INSERT INTO es_rowversions(collection_id, key, version, global_seq)
     SELECT o.collection_id, o.key, o.event_id, item.value ->> '$[1]'
     FROM json_each(?) AS item CROSS JOIN es_outbox o ON o.event_id = item.value ->> '$[0]'
     WHERE true
     ON CONFLICT(collection_id, key) DO UPDATE SET
       version = excluded.version, global_seq = excluded.global_seq
     WHERE excluded.global_seq > es_rowversions.global_seq`,
    [items],
  );
  yield* run(
    `UPDATE es_outbox SET is_synced = 1, global_seq = item.value ->> '$[1]',
       next_attempt_at = NULL, last_error = NULL
     FROM json_each(?) AS item WHERE es_outbox.event_id = item.value ->> '$[0]'`,
    [items],
  );
}

/** Queues rows that exist in the table but that no event has ever mentioned. */
export function* logRowsWithoutEvents(
  table: SyncedTable,
  eventSchemaVersion: number,
): Steps<number> {
  const collectionId = quoteText(table.collectionId);
  const key = `r.${quoteIdentifier(table.key)}`;
  const logged = yield* run(
    `INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
     SELECT ${collectionId}, 'insert', ${key}, ${rowAsJsonSql(table, "r")}, ?, ${nowInMilliseconds}
     FROM ${quoteIdentifier(table.table)} r
     WHERE ${key} IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM es_rowversions v
         WHERE v.collection_id = ${collectionId} AND v.key = ${key})
       AND NOT EXISTS (SELECT 1 FROM es_outbox o
         WHERE o.collection_id = ${collectionId} AND o.key = ${key} AND o.is_synced = 0)
     RETURNING 1`,
    [eventSchemaVersion],
  );
  return logged.length;
}
