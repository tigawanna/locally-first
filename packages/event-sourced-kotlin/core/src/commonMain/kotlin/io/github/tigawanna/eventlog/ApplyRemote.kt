package io.github.tigawanna.eventlog

import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject

internal class ApplyContext(
    val database: EventLogDatabase,
    /** By collection id. */
    val tables: Map<String, SyncedTable>,
    val eventSchemaVersion: Int,
    val upcast: ((ServerEvent) -> JsonObject)?,
    val now: () -> Long,
)

internal class ApplyResult(
    val rows: Map<String, List<RowKey>> = emptyMap(),
    val heldBack: Int = 0,
    val deadLettered: Int = 0,
) {
    val rowCount: Int get() = rows.values.sumOf { it.size }
}

/** What the events of one row come down to. */
private class RowPlan(
    val table: SyncedTable,
    val key: RowKey,
    /** The newest event, which the row contains once it is written. */
    val event: ServerEvent,
    /** `null` deletes the row. */
    val payload: JsonObject?,
)

private class HeldBack(
    val event: ServerEvent,
    /** As the table stores it, when this app has the table. */
    val key: RowKey,
    val reason: HeldBackReason,
    val message: String? = null,
)

/**
 * How rows are written. `Bulk` writes all rows of a table at once and leaves foreign keys to the
 * commit. When SQLite refuses that, `RowByRow` finds the rows to hold back. `Checked` also looks for
 * broken references after every row, for foreign keys that are only enforced at commit.
 */
private enum class WriteMode { Bulk, RowByRow, Checked }

private fun isConstraintError(error: Throwable): Boolean =
    error.message?.contains("constraint", ignoreCase = true) == true

/** An error of a statement that writes the app's rows, so it can be tried another way. */
private class RowsRefusedException(cause: Exception) : Exception(cause.message, cause)

/** Own events that reached the server although this device never got the answer. */
private suspend fun SqlExecutor.confirmOwnEvents(events: List<ServerEvent>) {
    val globalSeqById = events.associate { it.eventId to it.globalSeq }
    val unconfirmed = selectForMany(
        """SELECT o.event_id FROM wanted CROSS JOIN es_outbox o ON o.event_id = wanted.value
           WHERE o.is_synced = 0""",
        jsonItem(*globalSeqById.keys.toTypedArray()),
    )
    confirmEvents(
        unconfirmed.map { row ->
            val eventId = row.text("event_id")
            PushConfirmation(eventId, globalSeqById.getValue(eventId))
        },
    )
}

private class RowStates(
    /** The newest server event each row contains. */
    val watermarks: MutableMap<RowKey, Long>,
    /** Rows with local events the server has not confirmed. */
    val pendingKeys: Set<RowKey>,
)

private suspend fun SqlExecutor.readRowStates(collectionId: String, keys: Set<RowKey>): RowStates {
    val wantedKeys = keys.map { it.json }
    val versions = selectForMany(
        """SELECT v.key, v.global_seq FROM wanted
           CROSS JOIN es_rowversions v ON v.collection_id = ? AND v.key = wanted.value""",
        wantedKeys,
        collectionId,
    )
    val pending = selectForMany(
        """SELECT DISTINCT o.key FROM wanted CROSS JOIN es_outbox o INDEXED BY es_outbox_pending
           ON o.collection_id = ? AND o.key = wanted.value AND o.is_synced = 0""",
        wantedKeys,
        collectionId,
    )
    return RowStates(
        watermarks = versions.associateTo(mutableMapOf()) { RowKey.fromSql(it["key"]) to it.long("global_seq") },
        pendingKeys = pending.mapTo(mutableSetOf()) { RowKey.fromSql(it["key"]) },
    )
}

private class ChunkPlan(val rows: List<RowPlan>, val heldBack: List<HeldBack>, val deadLettered: Int)

/**
 * Decides what each event does. A row with unconfirmed local events keeps showing them: the server
 * will order them after everything it has now. The remote event waits in `es_inbox` in case the
 * server refuses the local one.
 */
private suspend fun SqlExecutor.planEvents(context: ApplyContext, events: List<ServerEvent>): ChunkPlan {
    val statesByCollection = events
        .filter { it.collectionId in context.tables }
        .groupBy { it.collectionId }
        .mapValues { (collectionId, collectionEvents) ->
            val table = context.tables.getValue(collectionId)
            readRowStates(collectionId, collectionEvents.mapTo(mutableSetOf()) { table.storedKey(it.key) })
        }

    val plans = LinkedHashMap<Pair<String, RowKey>, RowPlan>()
    val heldBack = mutableListOf<HeldBack>()
    var deadLettered = 0
    for (event in events) {
        val table = context.tables[event.collectionId]
        if (table == null) {
            heldBack += HeldBack(event, event.key, HeldBackReason.UnknownCollection)
            continue
        }
        val key = table.storedKey(event.key)
        val states = statesByCollection.getValue(event.collectionId)
        if ((states.watermarks[key] ?: 0) >= event.globalSeq) continue
        if (key in states.pendingKeys) {
            heldBack += HeldBack(event, key, HeldBackReason.PendingLocal)
            continue
        }
        val schemaVersion = event.schemaVersion ?: 1
        if (schemaVersion > context.eventSchemaVersion) {
            heldBack += HeldBack(event, key, HeldBackReason.NewerSchema)
            continue
        }

        var payload = event.payload
        if (schemaVersion < context.eventSchemaVersion && context.upcast != null) {
            try {
                payload = context.upcast.invoke(event)
            } catch (error: Exception) {
                storeInboundDeadLetter(event, error, context.now())
                deadLettered += 1
                continue
            }
        }
        val row = event.collectionId to key
        if (event.type == MutationType.Delete) {
            plans[row] = RowPlan(table, key, event, payload = null)
        } else {
            // A field that an event does not mention keeps its value, also between two events.
            val merged = plans[row]?.payload.orEmpty() + payload
            plans[row] = RowPlan(table, key, event, JsonObject(merged))
        }
        states.watermarks[key] = event.globalSeq
    }
    return ChunkPlan(plans.values.toList(), heldBack, deadLettered)
}

private suspend fun SqlExecutor.storeInboundDeadLetter(event: ServerEvent, error: Exception, now: Long) {
    execute(
        """INSERT INTO es_deadletter(event_id, direction, reason, message, code, failed_at, attempt_count, event)
           VALUES (?, 'inbound', 'replayFailed', ?, NULL, ?, 1, ?)
           ON CONFLICT(event_id) DO UPDATE SET message = excluded.message,
             failed_at = excluded.failed_at, attempt_count = attempt_count + 1""",
        event.eventId,
        error.message ?: error.toString(),
        now,
        Json.encodeToString(ServerEvent.serializer(), event),
    )
}

/**
 * Keeps the triggers from logging these rows as edits of the app. Rows SQLite changes on its own,
 * such as children it deletes with their parent, are still logged: other devices have to learn
 * about them.
 */
internal suspend fun SqlExecutor.whileApplying(
    rows: List<Pair<SyncedTable, RowKey>>,
    write: suspend () -> Unit,
) {
    execute(
        """INSERT OR IGNORE INTO es_applying(collection_id, key)
           SELECT item.value ->> '$[0]', item.value ->> '$[1]' FROM json_each(?) AS item""",
        JsonArray(rows.map { (table, key) -> jsonItem(table.collectionId, key) }).toString(),
    )
    write()
    execute("DELETE FROM es_applying")
}

/** Inserts or updates rows of one table whose payloads have the same fields. */
internal suspend fun SqlExecutor.upsertRows(table: SyncedTable, rows: List<Pair<RowKey, JsonObject>>) {
    if (rows.isEmpty()) return
    val items = JsonArray(
        rows.map { (key, payload) ->
            buildJsonObject {
                put("k", key.json)
                put("p", payload)
            }
        },
    ).toString()
    val fields = rows.first().second.keys
    val name = quoteIdentifier(table.table)
    val keyName = quoteIdentifier(table.key)
    val itemKey = "item.value ->> '$.k'"
    val others = table.columns.filter { it.name != table.key }
    val given = others.filter { it.field in fields }
    val givenNames = given.map { quoteIdentifier(it.name) }
    val names = (listOf(keyName) + givenNames).joinToString(", ")
    val values = (listOf(itemKey) + given.map { it.storedValueSql() }).joinToString(", ")

    if (given.size == others.size) {
        var onConflict = "NOTHING"
        if (givenNames.isNotEmpty()) {
            onConflict = "UPDATE SET " + givenNames.joinToString(", ") { "$it = excluded.$it" }
        }
        execute(
            """INSERT INTO $name($names) SELECT $values FROM json_each(?) AS item WHERE true
               ON CONFLICT($keyName) DO $onConflict""",
            items,
        )
        return
    }
    // Only some fields. An upsert would check the missing ones against `NOT NULL` although the
    // stored row has them.
    if (given.isNotEmpty()) {
        val updates = given.joinToString(", ") { "${quoteIdentifier(it.name)} = ${it.storedValueSql()}" }
        execute(
            "UPDATE $name SET $updates FROM json_each(?) AS item WHERE $name.$keyName = $itemKey",
            items,
        )
    }
    execute(
        """INSERT INTO $name($names) SELECT $values FROM json_each(?) AS item
           WHERE NOT EXISTS (SELECT 1 FROM $name stored WHERE stored.$keyName = $itemKey)""",
        items,
    )
}

internal suspend fun SqlExecutor.deleteRows(table: SyncedTable, keys: List<RowKey>) {
    execute(
        """DELETE FROM ${quoteIdentifier(table.table)}
           WHERE ${quoteIdentifier(table.key)} IN (SELECT value FROM json_each(?))""",
        jsonItem(*keys.toTypedArray()).toString(),
    )
}

private suspend fun SqlExecutor.writeInBulk(rows: List<RowPlan>) {
    // A child may come before its parent. Only the commit has to find both.
    execute("PRAGMA defer_foreign_keys = ON")
    val (upserts, deletes) = rows.partition { it.payload != null }
    if (upserts.isNotEmpty()) {
        val sameShape = upserts.groupBy { row ->
            row.table to row.table.columns.map { it.field in row.payload!! }
        }
        whileApplying(upserts.map { it.table to it.key }) {
            for ((shape, group) in sameShape) upsertRows(shape.first, group.map { it.key to it.payload!! })
        }
    }
    if (deletes.isNotEmpty()) {
        whileApplying(deletes.map { it.table to it.key }) {
            for ((table, group) in deletes.groupBy { it.table }) deleteRows(table, group.map { it.key })
        }
    }
}

private suspend fun SqlExecutor.countBrokenReferences(): Long =
    execute("SELECT COUNT(*) AS total FROM pragma_foreign_key_check")[0].long("total")

private class RefusedRow(val row: RowPlan, val message: String)

/** Writes what SQLite accepts, in any order that works, and returns the rest. */
private suspend fun SqlExecutor.writeRowByRow(rows: List<RowPlan>, isChecked: Boolean): List<RefusedRow> {
    var brokenReferences = if (isChecked) countBrokenReferences() else 0
    var refused = rows.map { RefusedRow(it, "") }
    while (true) {
        val refusedAgain = mutableListOf<RefusedRow>()
        for (row in refused.map { it.row }) {
            execute("SAVEPOINT es_row")
            var message: String? = null
            try {
                whileApplying(listOf(row.table to row.key)) {
                    if (row.payload != null) upsertRows(row.table, listOf(row.key to row.payload))
                    else deleteRows(row.table, listOf(row.key))
                }
                if (isChecked) {
                    val brokenNow = countBrokenReferences()
                    if (brokenNow > brokenReferences) message = "FOREIGN KEY constraint failed"
                    else brokenReferences = brokenNow
                }
            } catch (error: CancellationException) {
                throw error
            } catch (error: Exception) {
                message = error.message ?: error.toString()
            }
            if (message != null) {
                execute("ROLLBACK TO es_row")
                refusedAgain += RefusedRow(row, message)
            }
            execute("RELEASE es_row")
        }
        // A row can become possible once another one is there.
        if (refusedAgain.isEmpty() || refusedAgain.size == refused.size) return refusedAgain
        refused = refusedAgain
    }
}

private suspend fun SqlExecutor.holdBack(events: List<HeldBack>) {
    if (events.isEmpty()) return
    val items = events.map { held ->
        jsonItem(
            held.event.globalSeq,
            held.event.collectionId,
            held.key,
            held.reason.sqlName,
            held.message,
            Json.encodeToString(ServerEvent.serializer(), held.event),
        )
    }
    execute(
        """INSERT INTO es_inbox(global_seq, collection_id, key, reason, message, event)
           SELECT item.value ->> '$[0]', item.value ->> '$[1]', item.value ->> '$[2]',
             item.value ->> '$[3]', item.value ->> '$[4]', item.value ->> '$[5]'
           FROM json_each(?) AS item WHERE true
           ON CONFLICT(global_seq) DO UPDATE SET reason = excluded.reason, message = excluded.message""",
        JsonArray(items).toString(),
    )
}

private suspend fun SqlExecutor.applyChunk(
    context: ApplyContext,
    events: List<ServerEvent>,
    mode: WriteMode,
): ApplyResult {
    confirmOwnEvents(events)
    val plan = planEvents(context, events)
    var written = plan.rows
    val heldBack = plan.heldBack.toMutableList()
    if (mode == WriteMode.Bulk) {
        try {
            if (written.isNotEmpty()) writeInBulk(written)
        } catch (error: CancellationException) {
            throw error
        } catch (error: Exception) {
            throw RowsRefusedException(error)
        }
    } else {
        val refused = writeRowByRow(written, isChecked = mode == WriteMode.Checked)
        val refusedRows = refused.mapTo(mutableSetOf()) { it.row }
        written = written.filter { it !in refusedRows }
        for (refusal in refused) {
            val row = refusal.row
            // The merged payload, so that no field of an earlier event is lost.
            val event = row.event.copy(payload = row.payload ?: row.event.payload)
            heldBack += HeldBack(event, row.key, HeldBackReason.Constraint, refusal.message)
        }
    }
    if (written.isNotEmpty()) {
        execute(
            """INSERT INTO es_rowversions(collection_id, key, version, global_seq)
               SELECT item.value ->> '$[0]', item.value ->> '$[1]', item.value ->> '$[2]',
                 item.value ->> '$[3]'
               FROM json_each(?) AS item WHERE true
               ON CONFLICT(collection_id, key) DO UPDATE SET
                 version = excluded.version, global_seq = excluded.global_seq""",
            JsonArray(
                written.map { jsonItem(it.table.collectionId, it.key, it.event.eventId, it.event.globalSeq) },
            ).toString(),
        )
    }
    holdBack(heldBack)
    return ApplyResult(
        rows = written.groupBy({ it.table.collectionId }, { it.key }),
        heldBack = heldBack.size,
        deadLettered = plan.deadLettered,
    )
}

/** Held back events that get another chance. */
internal sealed interface HeldBackRetry {
    /** Those of the rows that the applied events are about. */
    data object SameRows : HeldBackRetry

    data class WithReason(val reason: HeldBackReason) : HeldBackRetry
}

/** Takes held back events that may work now out of `es_inbox`. */
private suspend fun SqlExecutor.takeHeldBack(
    context: ApplyContext,
    events: List<ServerEvent>,
    retry: HeldBackRetry,
): List<ServerEvent> {
    val taken = mutableListOf<SqlRow>()
    when (retry) {
        HeldBackRetry.SameRows -> {
            // A newer event of the row may only carry some fields, so the older one goes first.
            val waiting = execute("SELECT 1 FROM es_inbox WHERE reason = 'constraint' LIMIT 1")
            if (waiting.isEmpty()) return emptyList()
            for ((collectionId, group) in events.groupBy { it.collectionId }) {
                val table = context.tables[collectionId]
                taken += selectForMany(
                    """DELETE FROM es_inbox WHERE reason = 'constraint' AND collection_id = ?
                         AND key IN (SELECT value FROM wanted) RETURNING event""",
                    group.map { (table?.storedKey(it.key) ?: it.key).json },
                    collectionId,
                )
            }
        }

        is HeldBackRetry.WithReason -> {
            var isReady = "reason = ${quoteText(retry.reason.sqlName)}"
            if (retry.reason == HeldBackReason.PendingLocal) {
                isReady += """ AND NOT EXISTS (SELECT 1 FROM es_outbox o INDEXED BY es_outbox_pending
                    WHERE o.collection_id = es_inbox.collection_id AND o.key = es_inbox.key AND o.is_synced = 0)"""
            }
            taken += execute("DELETE FROM es_inbox WHERE $isReady RETURNING event")
        }
    }
    return taken.map { SyncJson.decodeFromString(ServerEvent.serializer(), it.text("event")) }
}

/**
 * Applies server events in one transaction. When SQLite refuses a row, the transaction is run again
 * more carefully, and only that row is held back.
 *
 * @param before Runs first in the same transaction, for example to check that this sync may still
 *   write. Like the whole transaction it can run more than once.
 * @param after Runs last in the same transaction, for example to move the cursor.
 */
internal suspend fun applyServerEvents(
    context: ApplyContext,
    events: List<ServerEvent>,
    retry: HeldBackRetry? = null,
    before: suspend SqlExecutor.() -> Unit = {},
    after: suspend SqlExecutor.() -> Unit = {},
): ApplyResult {
    for (mode in WriteMode.entries) {
        try {
            return context.database.transaction {
                before()
                var ready = events
                if (retry != null) {
                    val retried = takeHeldBack(context, events, retry)
                    if (retried.isNotEmpty()) {
                        ready = (retried + events).associateBy { it.globalSeq }.values.sortedBy { it.globalSeq }
                    }
                }
                var result = ApplyResult()
                if (ready.isNotEmpty()) result = applyChunk(context, ready, mode)
                after()
                result
            }
        } catch (error: Exception) {
            // A constraint error without the wrapper is a foreign key that is checked at the commit.
            val isRefusedRow = error is RowsRefusedException || isConstraintError(error)
            if (mode == WriteMode.Checked || !isRefusedRow) throw error
        }
    }
    error("The last way of writing rows always returns or throws.")
}

private const val EVENTS_PER_COMMIT = 250

/**
 * Splits pulled events into commits that keep the app responsive. One transaction of another device
 * stays whole, and an event that follows a delete of the same row starts a new commit, so it does
 * not inherit its fields.
 */
internal fun splitIntoCommits(events: List<ServerEvent>): List<List<ServerEvent>> {
    val commits = mutableListOf<List<ServerEvent>>()
    var commit = mutableListOf<ServerEvent>()
    var deletedRows = mutableSetOf<Pair<String, String>>()
    for (event in events) {
        val row = event.collectionId to event.key.toString()
        val previous = commit.lastOrNull()
        val isSameTransaction = event.txId != null && previous?.txId == event.txId
        val isFull = commit.size >= EVENTS_PER_COMMIT && !isSameTransaction
        if (previous != null && (isFull || row in deletedRows)) {
            commits += commit
            commit = mutableListOf()
            deletedRows = mutableSetOf()
        }
        commit += event
        if (event.type == MutationType.Delete) deletedRows += row
    }
    if (commit.isNotEmpty()) commits += commit
    return commits
}
