package io.github.tigawanna.eventlog

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive

/**
 * The app owns its tables. The event log only adds triggers to them and keeps its own state here:
 *
 * - `es_outbox`: every local change, in order. `event_id` is `NULL` until the event is about to be
 *   sent. `is_synced = 1` once the server confirmed it.
 * - `es_rowversions`: the newest server event each row already contains.
 * - `es_inbox`: pulled events that cannot be applied yet. Normally empty.
 * - `es_deadletter`: events that will not make progress by themselves.
 * - `es_syncmeta`: one row with identity, cursor, and which sync is running.
 * - `es_applying`: the rows the engine is writing right now. The triggers skip them. Only filled
 *   inside a transaction, so no other connection sees it.
 * - `es_transaction`: the id shared by the events of `events.transaction()`.
 *
 * These tables, the triggers and the fingerprint are the same as in `event-sourced-sqlite`, so that
 * an app that moves from React Native to Kotlin can keep its database file. Change both or none.
 */
private val engineTables = listOf(
    """CREATE TABLE IF NOT EXISTS es_outbox (
    local_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    collection_id TEXT NOT NULL,
    type TEXT NOT NULL,
    key NOT NULL,
    payload TEXT NOT NULL,
    previous TEXT,
    tx_id TEXT,
    schema_version INTEGER NOT NULL,
    base_version TEXT,
    timestamp INTEGER NOT NULL,
    global_seq INTEGER,
    is_synced INTEGER NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER,
    last_error TEXT,
    compacted_at INTEGER
  )""",
    """CREATE UNIQUE INDEX IF NOT EXISTS es_outbox_event ON es_outbox(event_id)
    WHERE event_id IS NOT NULL""",
    """CREATE INDEX IF NOT EXISTS es_outbox_pending ON es_outbox(collection_id, key, local_seq)
    WHERE is_synced = 0""",
    """CREATE TABLE IF NOT EXISTS es_rowversions (
    collection_id TEXT NOT NULL,
    key NOT NULL,
    version TEXT NOT NULL,
    global_seq INTEGER NOT NULL,
    PRIMARY KEY (collection_id, key)
  ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS es_inbox (
    global_seq INTEGER PRIMARY KEY,
    collection_id TEXT NOT NULL,
    key NOT NULL,
    reason TEXT NOT NULL,
    message TEXT,
    event TEXT NOT NULL
  )""",
    "CREATE INDEX IF NOT EXISTS es_inbox_row ON es_inbox(collection_id, key)",
    """CREATE TABLE IF NOT EXISTS es_deadletter (
    event_id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    reason TEXT NOT NULL,
    message TEXT NOT NULL,
    code TEXT,
    failed_at INTEGER NOT NULL,
    attempt_count INTEGER NOT NULL,
    event TEXT NOT NULL
  )""",
    """CREATE TABLE IF NOT EXISTS es_applying (
    collection_id TEXT NOT NULL,
    key NOT NULL,
    PRIMARY KEY (collection_id, key)
  ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS es_transaction (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    tx_id TEXT
  )""",
    "INSERT OR IGNORE INTO es_transaction(id) VALUES (1)",
    """CREATE TABLE IF NOT EXISTS es_syncmeta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    client_id TEXT NOT NULL,
    backend_id TEXT,
    pull_cursor INTEGER NOT NULL DEFAULT 0,
    last_sync_at INTEGER,
    needs_upload INTEGER NOT NULL DEFAULT 0,
    lock_owner TEXT,
    lock_until INTEGER NOT NULL DEFAULT 0
  )""",
    """CREATE TABLE IF NOT EXISTS es_schema (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    fingerprint TEXT NOT NULL,
    migration_version TEXT
  )""",
)

/** Version 1 was the JSON layout of `event-sourced-sqlite` 0.1, which never existed in Kotlin. */
internal const val LAYOUT_VERSION: Int = 2

/** Every trigger of the event log starts with this. */
public const val TRIGGER_PREFIX: String = "es_log_"

internal data class LogFormat(val eventSchemaVersion: Int, val keepPrevious: Boolean)

internal data class Trigger(val name: String, val sql: String)

/** The triggers that turn every write to a table into an event, whoever makes it. */
internal fun triggersFor(table: SyncedTable, format: LogFormat): List<Trigger> {
    val collectionId = quoteText(table.collectionId)
    val keyColumn = quoteIdentifier(table.key)

    fun isAppWrite(source: String): String =
        "NOT EXISTS (SELECT 1 FROM es_applying WHERE collection_id = $collectionId " +
            "AND key = $source.$keyColumn)"

    fun logEvent(type: MutationType, source: String): String {
        val payload = table.rowAsJsonSql(source)
        var previous = "NULL"
        if (format.keepPrevious && type == MutationType.Update) {
            previous = table.rowAsJsonSql("OLD")
        } else if (format.keepPrevious && type == MutationType.Delete) {
            previous = payload
        }
        return "INSERT INTO es_outbox(collection_id, type, key, payload, previous, tx_id, schema_version, timestamp) " +
            "VALUES ($collectionId, '${type.sqlName}', $source.$keyColumn, $payload, $previous, " +
            "(SELECT tx_id FROM es_transaction), ${format.eventSchemaVersion}, $NOW_IN_MILLISECONDS);"
    }

    fun trigger(name: String, event: String, condition: String, body: String): Trigger {
        val triggerName = "$TRIGGER_PREFIX${table.table}_$name"
        return Trigger(
            triggerName,
            "CREATE TRIGGER ${quoteIdentifier(triggerName)} AFTER $event ON ${quoteIdentifier(table.table)} " +
                "WHEN $condition BEGIN $body END",
        )
    }

    val isSameKey = "OLD.$keyColumn IS NEW.$keyColumn"
    val isChanged = table.columns.joinToString(" OR ") { (name) ->
        "OLD.${quoteIdentifier(name)} IS NOT NEW.${quoteIdentifier(name)}"
    }
    return listOf(
        trigger("insert", "INSERT", isAppWrite("NEW"), logEvent(MutationType.Insert, "NEW")),
        trigger(
            "update",
            "UPDATE",
            "$isSameKey AND ($isChanged) AND ${isAppWrite("NEW")}",
            logEvent(MutationType.Update, "NEW"),
        ),
        // A row under another key is another row.
        trigger(
            "rekey",
            "UPDATE",
            "NOT ($isSameKey) AND ${isAppWrite("NEW")}",
            "${logEvent(MutationType.Delete, "OLD")} ${logEvent(MutationType.Insert, "NEW")}",
        ),
        trigger("delete", "DELETE", isAppWrite("OLD"), logEvent(MutationType.Delete, "OLD")),
    )
}

internal data class StoredSchema(val fingerprint: String, val migrationVersion: String?)

/** `null` for a file the event log has never opened. */
internal suspend fun SqlExecutor.readStoredSchema(): StoredSchema? {
    val tables = execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'es_schema'")
    if (tables.isEmpty()) return null
    val stored = execute("SELECT * FROM es_schema WHERE id = 1").firstOrNull() ?: return null
    val fingerprint = stored.text("fingerprint")
    val layoutVersion = Json.parseToJsonElement(fingerprint).jsonArray[0].jsonPrimitive.int
    if (layoutVersion != LAYOUT_VERSION) throw UnknownLayoutException(layoutVersion)
    return StoredSchema(fingerprint, stored.textOrNull("migration_version"))
}

internal suspend fun SqlExecutor.readTriggers(): List<Trigger> = execute(
    "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND substr(name, 1, ?) = ?",
    TRIGGER_PREFIX.length,
    TRIGGER_PREFIX,
).map { Trigger(it.text("name"), it.text("sql")) }

private suspend fun SqlExecutor.dropTriggers(triggers: List<Trigger>) {
    for ((name) in triggers) execute("DROP TRIGGER ${quoteIdentifier(name)}")
}

/** Runs migrations while the triggers are gone. [installSchema] puts them back. */
internal suspend fun EventLogDatabase.runWithoutTriggers(migrate: suspend () -> Unit) {
    val triggers = readTriggers()
    if (triggers.isNotEmpty()) transaction { dropTriggers(triggers) }
    try {
        migrate()
    } catch (error: Throwable) {
        // The app may carry on with its old tables, and its edits must not get lost.
        for ((_, sql) in triggers) {
            try {
                transaction { execute(sql) }
            } catch (_: Exception) {
                // The migration got far enough to change this table.
            }
        }
        throw error
    }
}

/** Makes tables and triggers match this version of the app. Usually there is nothing to write. */
internal suspend fun EventLogDatabase.installSchema(
    tables: Collection<SyncedTable>,
    format: LogFormat,
    stored: StoredSchema?,
    migrationVersion: String?,
) {
    val triggers = tables.flatMap { triggersFor(it, format) }
    val fingerprint = JsonArray(
        listOf(
            JsonPrimitive(LAYOUT_VERSION),
            JsonPrimitive(format.eventSchemaVersion),
            JsonArray(triggers.map { JsonPrimitive(it.sql) }),
        ),
    ).toString()
    val installed = readTriggers()
    // A migration that rebuilds a table removes its triggers without a word.
    val areTriggersCurrent = installed.size == triggers.size && installed.toSet() == triggers.toSet()
    val isCurrent = stored == StoredSchema(fingerprint, migrationVersion) && areTriggersCurrent
    if (isCurrent) return

    transaction {
        for (statement in engineTables) execute(statement)
        execute("INSERT OR IGNORE INTO es_syncmeta(id, client_id) VALUES (1, ?)", createId())
        dropTriggers(readTriggers())
        for (trigger in triggers) execute(trigger.sql)
        execute(
            """INSERT INTO es_schema(id, fingerprint, migration_version) VALUES (1, ?, ?)
               ON CONFLICT(id) DO UPDATE SET fingerprint = excluded.fingerprint,
                 migration_version = excluded.migration_version""",
            fingerprint,
            migrationVersion,
        )
    }
}
