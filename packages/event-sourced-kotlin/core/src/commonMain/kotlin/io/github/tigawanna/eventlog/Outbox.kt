package io.github.tigawanna.eventlog

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject

/** An event with an id, which may have reached the server. */
internal data class OutboxEvent(val pending: PendingEvent, val eventId: String, val txId: String) {
    val localSeq: Long get() = pending.localSeq
    val row: Pair<String, RowKey> get() = pending.collectionId to pending.key
}

private fun parseObject(text: String): JsonObject = Json.decodeFromString(JsonObject.serializer(), text)

private fun eventFromRow(row: SqlRow) = PendingEvent(
    eventId = row.textOrNull("event_id"),
    collectionId = row.text("collection_id"),
    type = MutationType.fromSql(row.text("type")),
    key = RowKey.fromSql(row["key"]),
    payload = parseObject(row.text("payload")),
    previous = row.textOrNull("previous")?.let(::parseObject),
    txId = row.textOrNull("tx_id"),
    schemaVersion = row.long("schema_version").toInt(),
    baseVersion = row.textOrNull("base_version"),
    timestamp = row.long("timestamp"),
    localSeq = row.long("local_seq"),
    attemptCount = row.long("attempt_count").toInt(),
    nextAttemptAt = row.longOrNull("next_attempt_at"),
    lastError = row.textOrNull("last_error"),
    compactedAt = row.longOrNull("compacted_at"),
)

internal suspend fun SqlExecutor.readPendingEvents(
    condition: String = "true ORDER BY local_seq",
    vararg params: Any?,
): List<PendingEvent> =
    execute("SELECT * FROM es_outbox WHERE is_synced = 0 AND $condition", *params).map(::eventFromRow)

/**
 * Replaces edits that were never sent by the newest one of their row. An event with an id may have
 * reached the server, so it always stays.
 *
 * Every row keeps its place where other rows can depend on it: an update moves to the newest place,
 * where everything it refers to exists, and an insert only takes in an update that directly follows
 * it. Events of one `transaction()` stay together.
 */
internal suspend fun SqlExecutor.foldUnsentEvents(keepPrevious: Boolean) {
    val repeated = execute(
        """SELECT 1 FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL
           GROUP BY collection_id, key HAVING COUNT(*) > 1 LIMIT 1""",
    )
    if (repeated.isEmpty()) return

    // `run_id` counts up wherever an update cannot replace the event before it.
    execute("DROP TABLE IF EXISTS temp.es_folding")
    execute("DROP TABLE IF EXISTS temp.es_folded")
    execute(
        """CREATE TEMP TABLE es_folding AS
           SELECT local_seq, collection_id, key,
             SUM(CASE WHEN type = 'update' AND earlier_type = 'update'
                   AND (earlier_tx_id IS NULL OR earlier_tx_id IS tx_id) THEN 0 ELSE 1 END)
               OVER (PARTITION BY collection_id, key ORDER BY local_seq) AS run_id
           FROM (
             SELECT local_seq, collection_id, key, type, tx_id,
               LAG(type) OVER row_events AS earlier_type, LAG(tx_id) OVER row_events AS earlier_tx_id
             FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL
             WINDOW row_events AS (PARTITION BY collection_id, key ORDER BY local_seq)
           )""",
    )
    execute(
        """CREATE TEMP TABLE es_folded AS
           SELECT MAX(local_seq) AS newest_seq, MIN(local_seq) AS oldest_seq
           FROM temp.es_folding GROUP BY collection_id, key, run_id HAVING COUNT(*) > 1""",
    )
    if (keepPrevious) {
        execute(
            """UPDATE es_outbox SET previous = (
                 SELECT oldest.previous FROM temp.es_folded folded
                 JOIN es_outbox oldest ON oldest.local_seq = folded.oldest_seq
                 WHERE folded.newest_seq = es_outbox.local_seq)
               WHERE local_seq IN (SELECT newest_seq FROM temp.es_folded)""",
        )
    }
    execute(
        """UPDATE es_outbox SET compacted_at = $NOW_IN_MILLISECONDS
           WHERE local_seq IN (SELECT newest_seq FROM temp.es_folded)""",
    )
    execute(
        """DELETE FROM es_outbox WHERE local_seq IN (
             SELECT local_seq FROM temp.es_folding
             EXCEPT SELECT MAX(local_seq) FROM temp.es_folding GROUP BY collection_id, key, run_id)""",
    )
    execute("DROP TABLE temp.es_folding")
    execute("DROP TABLE temp.es_folded")

    val pairs = execute(
        """SELECT local_seq AS insert_seq, next_seq AS update_seq FROM (
             SELECT local_seq, type, tx_id, event_id, collection_id, key,
               LEAD(local_seq) OVER queue AS next_seq, LEAD(type) OVER queue AS next_type,
               LEAD(tx_id) OVER queue AS next_tx_id, LEAD(collection_id) OVER queue AS next_collection_id,
               LEAD(key) OVER queue AS next_key
             FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL
             WINDOW queue AS (ORDER BY local_seq)
           )
           WHERE type = 'insert' AND next_type = 'update' AND collection_id = next_collection_id
             AND key IS next_key AND (tx_id IS NULL OR tx_id IS next_tx_id)""",
    )
    for (chunk in pairs.chunked(500)) {
        execute(
            """UPDATE es_outbox SET type = 'insert', previous = NULL, compacted_at = $NOW_IN_MILLISECONDS
               WHERE local_seq IN (SELECT value FROM json_each(?))""",
            jsonItem(*chunk.map { it.long("update_seq") }.toTypedArray()).toString(),
        )
        execute(
            "DELETE FROM es_outbox WHERE local_seq IN (SELECT value FROM json_each(?))",
            jsonItem(*chunk.map { it.long("insert_seq") }.toTypedArray()).toString(),
        )
    }
}

private const val QUEUE_WINDOW = 500

/**
 * The next part of the queue, ending at a transaction boundary. Events that are about to be sent
 * for the first time get their id here, in the same commit.
 */
internal suspend fun SqlExecutor.takeQueueWindow(
    after: Long,
    upTo: Long,
    conflictDetection: Boolean,
): List<OutboxEvent> {
    var events = readPendingEvents(
        "local_seq > ? AND local_seq <= ? ORDER BY local_seq LIMIT ?",
        after,
        upTo,
        QUEUE_WINDOW,
    )
    val last = events.lastOrNull()
    if (last?.txId != null && events.size == QUEUE_WINDOW) {
        events = events +
            readPendingEvents("local_seq > ? AND tx_id = ? ORDER BY local_seq", last.localSeq, last.txId)
    }

    val newEvents = mutableListOf<OutboxEvent>()
    val queued = events.map { event ->
        if (event.eventId != null) {
            return@map OutboxEvent(event, event.eventId, event.txId ?: event.eventId)
        }
        val eventId = createId()
        OutboxEvent(event, eventId, event.txId ?: eventId).also { newEvents += it }
    }
    if (newEvents.isEmpty()) return queued
    execute(
        """UPDATE es_outbox SET event_id = item.value ->> '$[1]', tx_id = item.value ->> '$[2]'
           FROM json_each(?) AS item WHERE es_outbox.local_seq = item.value ->> '$[0]'""",
        JsonArray(newEvents.map { jsonItem(it.localSeq, it.eventId, it.txId) }).toString(),
    )
    if (!conflictDetection) return queued

    // Pulled events wait while a row has unsent edits, so what the row was based on when it was
    // edited is still what is stored now.
    val based = execute(
        """UPDATE es_outbox SET base_version = COALESCE(
             (SELECT earlier.event_id FROM es_outbox earlier
              WHERE earlier.is_synced = 0 AND earlier.collection_id = es_outbox.collection_id
                AND earlier.key = es_outbox.key AND earlier.local_seq < es_outbox.local_seq
              ORDER BY earlier.local_seq DESC LIMIT 1),
             (SELECT version FROM es_rowversions r
              WHERE r.collection_id = es_outbox.collection_id AND r.key = es_outbox.key))
           WHERE local_seq IN (SELECT value FROM json_each(?))
           RETURNING local_seq, base_version""",
        jsonItem(*newEvents.map { it.localSeq }.toTypedArray()).toString(),
    )
    val baseBySeq = based.associate { it.long("local_seq") to it.textOrNull("base_version") }
    return queued.map { event ->
        if (event.localSeq !in baseBySeq) return@map event
        event.copy(pending = event.pending.copy(baseVersion = baseBySeq[event.localSeq]))
    }
}

/** Marks events as confirmed, and records that their rows contain them. */
internal suspend fun SqlExecutor.confirmEvents(confirmations: List<PushConfirmation>) {
    if (confirmations.isEmpty()) return
    val items = JsonArray(confirmations.map { jsonItem(it.eventId, it.globalSeq) }).toString()
    execute(
        """INSERT INTO es_rowversions(collection_id, key, version, global_seq)
           SELECT o.collection_id, o.key, o.event_id, item.value ->> '$[1]'
           FROM json_each(?) AS item CROSS JOIN es_outbox o ON o.event_id = item.value ->> '$[0]'
           WHERE true
           ON CONFLICT(collection_id, key) DO UPDATE SET
             version = excluded.version, global_seq = excluded.global_seq
           WHERE excluded.global_seq > es_rowversions.global_seq""",
        items,
    )
    execute(
        """UPDATE es_outbox SET is_synced = 1, global_seq = item.value ->> '$[1]',
             next_attempt_at = NULL, last_error = NULL
           FROM json_each(?) AS item WHERE es_outbox.event_id = item.value ->> '$[0]'""",
        items,
    )
}

/** Queues rows that exist in the table but that no event has ever mentioned. Returns how many. */
internal suspend fun SqlExecutor.logRowsWithoutEvents(table: SyncedTable, eventSchemaVersion: Int): Int {
    val collectionId = quoteText(table.collectionId)
    val key = "r.${quoteIdentifier(table.key)}"
    return execute(
        """INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
           SELECT $collectionId, 'insert', $key, ${table.rowAsJsonSql("r")}, ?, $NOW_IN_MILLISECONDS
           FROM ${quoteIdentifier(table.table)} r
           WHERE $key IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM es_rowversions v
               WHERE v.collection_id = $collectionId AND v.key = $key)
             AND NOT EXISTS (SELECT 1 FROM es_outbox o
               WHERE o.collection_id = $collectionId AND o.key = $key AND o.is_synced = 0)
           RETURNING 1""",
        eventSchemaVersion,
    ).size
}

/** What the dead letter table keeps of an event, with the field names of the TypeScript engine. */
internal fun OutboxEvent.toStoredJson(): String = Json.encodeToString(
    PendingEvent.serializer(),
    pending.copy(eventId = eventId, txId = txId),
)
