import androidx.sqlite.SQLiteConnection
import androidx.sqlite.SQLiteStatement
import androidx.sqlite.execSQL
import java.util.UUID
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long

/** Sends JSON to the sync server and returns the decoded answer. */
interface SyncTransport {
    suspend fun push(events: List<JsonObject>): JsonObject
    suspend fun pull(since: Long): JsonObject
}

class BackendMismatchException : Exception("The sync server is not the one this data came from")

data class Edit(val collection: String, val key: String, val row: JsonObject?)

private class QueuedEvent(
    val localSeq: Long,
    val eventId: String,
    val collection: String,
    val key: String,
    val type: String,
    val payload: String,
    val baseVersion: String?,
    val txId: String,
    val timestamp: Long,
    val lastAttemptAt: Long?,
)

private class Head(val version: String, val globalSeq: Long?, val appliedGlobalSeq: Long)

class EventStore(
    private val db: SQLiteConnection,
    private val transport: SyncTransport,
    schemaSql: String,
) {
    /** Held for a transaction, never across a request to the server. */
    private val dbLock = Mutex()
    private val syncLock = Mutex()
    private val changes = MutableSharedFlow<Set<String>>(extraBufferCapacity = 64)

    init {
        db.execSQL("PRAGMA journal_mode = WAL")
        db.execSQL("PRAGMA synchronous = NORMAL")
        schemaSql.split(";").filter { it.isNotBlank() }.forEach(db::execSQL)
        run("INSERT OR IGNORE INTO sync_meta (id, client_id) VALUES (1, ?)", newId())
    }

    // Reading

    suspend fun readAll(collection: String): Map<String, JsonObject> = dbLock.withLock {
        query("SELECT key, data FROM rows WHERE collection_id = ? ORDER BY key", collection) {
            it.getText(0) to Json.parseToJsonElement(it.getText(1)).jsonObject
        }.toMap()
    }

    /** The rows now, and again after every commit that touched the collection. */
    fun watchAll(collection: String): Flow<Map<String, JsonObject>> =
        changes
            .onSubscription { emit(setOf(collection)) }
            .filter { collection in it }
            .map { readAll(collection) }

    // Writing

    suspend fun put(collection: String, key: String, row: JsonObject) =
        write(listOf(Edit(collection, key, row)))

    suspend fun remove(collection: String, key: String) = write(listOf(Edit(collection, key, null)))

    /** All edits commit together and reach the server together. A null row deletes. */
    suspend fun write(edits: List<Edit>) {
        val txId = newId()
        transaction {
            edits.forEach { writeOne(it, txId, canFold = edits.size == 1) }
        }
        changes.emit(edits.map { it.collection }.toSet())
    }

    private fun writeOne(edit: Edit, txId: String, canFold: Boolean) {
        val (collection, key, row) = edit
        val stored = query("SELECT data FROM rows WHERE collection_id = ? AND key = ?", collection, key) {
            it.getText(0)
        }.firstOrNull()
        if (row == null && stored == null) return

        val eventId = newId()
        val payload = row?.toString() ?: stored!!
        val queued = events(
            "WHERE collection_id = ? AND key = ? ORDER BY local_seq DESC LIMIT 1", collection, key,
        ).firstOrNull()

        if (canFold && row != null && queued != null && isFoldable(queued)) {
            run("UPDATE outbox SET event_id = ?, payload = ? WHERE local_seq = ?", eventId, payload, queued.localSeq)
        } else {
            val type = when {
                row == null -> "delete"
                stored == null -> "insert"
                else -> "update"
            }
            run(
                "INSERT INTO outbox (event_id, collection_id, key, type, payload, base_version, tx_id, timestamp) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                eventId, collection, key, type, payload, head(collection, key)?.version, txId,
                System.currentTimeMillis(),
            )
        }
        setRow(collection, key, row)
        // applied_global_seq stays as it is: the row still contains those events.
        run(
            "INSERT INTO row_versions (collection_id, key, version) VALUES (?, ?, ?) " +
                "ON CONFLICT DO UPDATE SET version = excluded.version, global_seq = NULL",
            collection, key, eventId,
        )
    }

    /**
     * Only an event that never left the device, and shares its transaction with
     * no other row, may be rewritten.
     */
    private fun isFoldable(queued: QueuedEvent): Boolean {
        if (queued.type == "delete" || queued.lastAttemptAt != null) return false
        return query("SELECT count(*) FROM outbox WHERE tx_id = ?", queued.txId) { it.getLong(0) }.first() == 1L
    }

    private fun head(collection: String, key: String): Head? = query(
        "SELECT version, global_seq, applied_global_seq FROM row_versions WHERE collection_id = ? AND key = ?",
        collection, key,
    ) { Head(it.getText(0), it.longOrNull(1), it.getLong(2)) }.firstOrNull()

    /** The whole row is replaced, so a removed field is really gone. */
    private fun setRow(collection: String, key: String, row: JsonObject?) {
        if (row == null) {
            run("DELETE FROM rows WHERE collection_id = ? AND key = ?", collection, key)
            return
        }
        run(
            "INSERT INTO rows (collection_id, key, data) VALUES (?, ?, ?) " +
                "ON CONFLICT DO UPDATE SET data = excluded.data",
            collection, key, row.toString(),
        )
    }

    // Syncing

    /** Pushes, then pulls. Only one sync runs at a time. */
    suspend fun sync() = syncLock.withLock {
        if (transaction { nextBatch() }.isNotEmpty()) {
            requireKnownBackend(transport.pull(pullCursor()))
        }
        while (pushBatch()) Unit
        while (pullPage()) Unit
    }

    private suspend fun pullCursor(): Long = transaction {
        query("SELECT pull_cursor FROM sync_meta") { it.getLong(0) }.first()
    }

    private suspend fun requireKnownBackend(answer: JsonObject) = transaction {
        val received = answer["backendId"]?.jsonPrimitive?.contentOrNull
        val known = query("SELECT backend_id FROM sync_meta") { it.textOrNull(0) }.first()
        if (known != null && received != known) throw BackendMismatchException()
        if (known == null && received != null) run("UPDATE sync_meta SET backend_id = ?", received)
    }

    /** At least 50 events when there are that many, and never half a transaction. */
    private fun nextBatch(): List<QueuedEvent> = events(
        "WHERE tx_id IN (SELECT tx_id FROM outbox ORDER BY local_seq LIMIT 50) ORDER BY local_seq",
    )

    private suspend fun pushBatch(): Boolean {
        var clientId = ""
        val batch = transaction {
            clientId = query("SELECT client_id FROM sync_meta") { it.getText(0) }.first()
            // Written before sending. From here on the server may have these events.
            nextBatch().onEach {
                run("UPDATE outbox SET last_attempt_at = ? WHERE local_seq = ?", System.currentTimeMillis(), it.localSeq)
            }
        }
        if (batch.isEmpty()) return false

        val answer = transport.push(batch.map { it.toWire(clientId) })
        val sent = batch.associateBy { it.eventId }
        val confirmed = answer["confirmed"]?.jsonArray.orEmpty().map { it.jsonObject }
        val failed = answer["failed"]?.jsonArray.orEmpty().map { it.jsonObject }
        var mustWait = confirmed.isEmpty() && failed.isEmpty()
        transaction {
            for (confirmation in confirmed) {
                val event = sent[confirmation.text("eventId")] ?: continue
                confirm(event, confirmation.getValue("globalSeq").jsonPrimitive.long)
            }
            val failureById = failed.associateBy { it.text("eventId") }
            for (event in batch) {
                val failure = failureById[event.eventId] ?: continue
                if (failure["retryable"]?.jsonPrimitive?.booleanOrNull == true) mustWait = true else park(event, failure)
            }
        }
        changes.emit(batch.map { it.collection }.toSet())
        return !mustWait
    }

    private fun confirm(event: QueuedEvent, globalSeq: Long) {
        run("DELETE FROM outbox WHERE event_id = ?", event.eventId)
        val head = head(event.collection, event.key)
        if (head != null && head.version != event.eventId && head.globalSeq == null) {
            // The row shows a newer edit that was built on this one.
            raiseApplied(event.collection, event.key, globalSeq)
        } else if (head == null || head.version == event.eventId || globalSeq > head.appliedGlobalSeq) {
            // A pulled event may have covered this edit meanwhile. The edit is newer.
            applyServerVersion(event.collection, event.key, event.type, event.payload, event.eventId, globalSeq)
        }
    }

    private fun applyServerVersion(
        collection: String, key: String, type: String, payload: String, eventId: String, globalSeq: Long,
    ) {
        setRow(collection, key, if (type == "delete") null else Json.parseToJsonElement(payload).jsonObject)
        run(
            "INSERT INTO row_versions (collection_id, key, version, global_seq, applied_global_seq) " +
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET version = excluded.version, " +
                "global_seq = excluded.global_seq, applied_global_seq = excluded.applied_global_seq",
            collection, key, eventId, globalSeq, globalSeq,
        )
    }

    private fun raiseApplied(collection: String, key: String, globalSeq: Long) = run(
        "UPDATE row_versions SET applied_global_seq = max(applied_global_seq, ?) WHERE collection_id = ? AND key = ?",
        globalSeq, collection, key,
    )

    /** The server refused the event for good. The app decides what to do with it. */
    private fun park(event: QueuedEvent, failure: JsonObject) {
        val queued = events("WHERE event_id = ?", event.eventId).firstOrNull()
        // Refused for being based on an event that was refused in this same answer.
        // It has a new base by now and is sent again.
        if (queued != null && queued.baseVersion != event.baseVersion) return

        run("DELETE FROM outbox WHERE event_id = ?", event.eventId)
        run(
            "INSERT OR REPLACE INTO dead_letters VALUES (?, ?, ?, ?, ?, ?, ?)",
            event.eventId, event.collection, event.key, event.type, event.payload,
            failure.text("message") ?: "rejected", failure.text("code"),
        )
        // No edit, queued or still to come, may be based on an event the server never took.
        run(
            "UPDATE outbox SET base_version = ? WHERE collection_id = ? AND key = ? AND base_version = ?",
            event.baseVersion, event.collection, event.key, event.eventId,
        )
        if (event.baseVersion == null) {
            run(
                "DELETE FROM row_versions WHERE collection_id = ? AND key = ? AND version = ?",
                event.collection, event.key, event.eventId,
            )
        } else {
            run(
                "UPDATE row_versions SET version = ? WHERE collection_id = ? AND key = ? AND version = ?",
                event.baseVersion, event.collection, event.key, event.eventId,
            )
        }
    }

    private suspend fun pullPage(): Boolean {
        val page = transport.pull(pullCursor())
        requireKnownBackend(page)
        val events = page.getValue("events").jsonArray.map { it.jsonObject }.sortedBy { it.globalSeq() }
        if (events.isEmpty()) return false
        transaction {
            events.forEach(::applyPulled)
            // Rows and cursor commit together, so a crash repeats the page or skips it.
            run("UPDATE sync_meta SET pull_cursor = ?", events.last().globalSeq())
        }
        changes.emit(events.mapNotNull { it.text("collectionId") }.toSet())
        return page["hasMore"]?.jsonPrimitive?.booleanOrNull == true
    }

    private fun applyPulled(event: JsonObject) {
        val collection = event.text("collectionId")!!
        val key = event.text("key")!!
        val eventId = event.text("eventId")!!
        val globalSeq = event.globalSeq()
        val head = head(collection, key)
        if (head != null && globalSeq <= head.appliedGlobalSeq) return

        val isQueuedHere = events("WHERE event_id = ?", eventId).isNotEmpty()
        val hasNewerEdit = head != null && head.globalSeq == null && head.version != eventId
        if (isQueuedHere && hasNewerEdit) {
            // Our own event came back because its push answer was lost. The row
            // already shows a newer edit that was built on it.
            raiseApplied(collection, key, globalSeq)
            return
        }
        applyServerVersion(collection, key, event.text("type")!!, event.getValue("payload").toString(), eventId, globalSeq)
    }

    // SQLite

    private suspend fun <T> transaction(body: () -> T): T {
        dbLock.withLock {
            db.execSQL("BEGIN IMMEDIATE")
            try {
                val result = body()
                db.execSQL("COMMIT")
                return result
            } catch (error: Throwable) {
                db.execSQL("ROLLBACK")
                throw error
            }
        }
    }

    private fun events(where: String, vararg values: Any?): List<QueuedEvent> = query(
        "SELECT local_seq, event_id, collection_id, key, type, payload, base_version, tx_id, timestamp, " +
            "last_attempt_at FROM outbox $where",
        *values,
    ) {
        QueuedEvent(
            it.getLong(0), it.getText(1), it.getText(2), it.getText(3), it.getText(4), it.getText(5),
            it.textOrNull(6), it.getText(7), it.getLong(8), it.longOrNull(9),
        )
    }

    private fun run(sql: String, vararg values: Any?) {
        query(sql, *values) {}
    }

    private fun <T> query(sql: String, vararg values: Any?, read: (SQLiteStatement) -> T): List<T> =
        db.prepare(sql).use { statement ->
            values.forEachIndexed { index, value ->
                when (value) {
                    null -> statement.bindNull(index + 1)
                    is Long -> statement.bindLong(index + 1, value)
                    else -> statement.bindText(index + 1, value.toString())
                }
            }
            buildList { while (statement.step()) add(read(statement)) }
        }

    private fun newId() = UUID.randomUUID().toString()
}

private fun SQLiteStatement.textOrNull(column: Int) = if (isNull(column)) null else getText(column)

private fun SQLiteStatement.longOrNull(column: Int) = if (isNull(column)) null else getLong(column)

private fun JsonObject.text(name: String): String? = get(name)?.jsonPrimitive?.contentOrNull

private fun JsonObject.globalSeq(): Long = getValue("globalSeq").jsonPrimitive.long

private fun QueuedEvent.toWire(clientId: String) = JsonObject(
    mapOf<String, JsonElement>(
        "eventId" to JsonPrimitive(eventId),
        "collectionId" to JsonPrimitive(collection),
        "type" to JsonPrimitive(type),
        "key" to JsonPrimitive(key),
        "payload" to Json.parseToJsonElement(payload),
        "baseVersion" to (baseVersion?.let(::JsonPrimitive) ?: JsonNull),
        "txId" to JsonPrimitive(txId),
        "clientId" to JsonPrimitive(clientId),
        "schemaVersion" to JsonPrimitive(1),
        "timestamp" to JsonPrimitive(timestamp),
    ),
)
