package io.github.tigawanna.eventlog

import kotlinx.coroutines.flow.Flow
import kotlinx.serialization.json.JsonObject
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

public enum class BackendMismatchPolicy {
    /** Stop before anything is sent or applied. */
    Fail,

    /**
     * Keep every row and move this device to the new server: its own edits are sent again, then
     * rows the server does not have.
     */
    ResetCursor,

    /** Carry on with the old cursor. */
    Ignore,
}

public data class EventLogConfig(
    /** Events per push request, 1 to 100. Transactions are never split. */
    val pushBatchSize: Int = 20,
    val retry: RetryPolicy = RetryPolicy(),
    /** Reads this many already seen sequence numbers again on every pull. */
    val pullOverlap: Long = 0,
    val maxPullPages: Int = 1_000,
    val onBackendMismatch: BackendMismatchPolicy = BackendMismatchPolicy.Fail,
    /** Send only the newest of several unsent edits of a row. */
    val foldPendingUpdates: Boolean = true,
    /** Send `baseVersion`, so the server can refuse edits of an outdated row. */
    val conflictDetection: Boolean = false,
    /** Record and send the row as it was before each edit. */
    val sendPrevious: Boolean = false,
    /** Version of the row shapes this app writes. */
    val eventSchemaVersion: Int = 1,
    /** Turns an event of an older app version into the current row shape. */
    val upcast: ((ServerEvent) -> JsonObject)? = null,
    /** How long a sync that was killed keeps the next one waiting. */
    val syncLockExpiresAfter: Duration = 15.seconds,
    val now: () -> Long = ::currentTimeMillis,
) {
    internal val batchSize: Int get() = pushBatchSize.coerceIn(1, 100)
}

/**
 * Creates or changes the app's tables. [run] is only called when [version] differs from the one of
 * the last successful run. Writes made during a migration are not recorded.
 */
public class Migrate(public val version: String, public val run: suspend () -> Unit)

public interface EventLog {
    /**
     * Push, then pull. Everything written before the call has been offered to the server when it
     * returns: a call made during a sync waits for one more, which it shares with other waiting
     * calls. When every caller is cancelled, so is the sync.
     *
     * @param wait How long to wait for a sync of another process before [SyncBusyException]. With
     *   zero, a call made during a sync of this process joins that one.
     */
    public suspend fun sync(wait: Duration = 30.seconds): SyncResult

    /**
     * Runs your writes in one transaction whose events also reach the server together. With Room,
     * call your DAOs inside. Do not wait for anything else in there.
     */
    public suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T

    /**
     * The rows that a sync or a [transaction] of this event log changed. For all other writes, call
     * [announceWrites]. With Room you rarely need this: its own flows notice synced rows.
     */
    public val changes: Flow<CommittedChanges>

    /** Reports rows that changed since the last time to [changes], whoever wrote them. */
    public suspend fun announceWrites()

    /**
     * Queues rows that were in a table before it was synced. Returns how many. Do not call it for
     * rows that every device creates by itself.
     */
    public suspend fun logExistingRows(collectionId: String): Int

    public suspend fun pendingEvents(): List<PendingEvent>

    /** Pulled events that could not be applied yet, and why. */
    public suspend fun heldBackEvents(): List<HeldBackEvent>

    public suspend fun deadLetters(): List<DeadLetter>

    /** Makes an outbound event the newest local edit again, or applies an inbound one again. */
    public suspend fun retryDeadLetter(eventId: String)

    public suspend fun discardDeadLetter(eventId: String)

    /**
     * Removes confirmed events, and what is remembered of deleted rows the server cannot send
     * again. The latter stays when `conflictDetection` is on.
     */
    public suspend fun prune(): PruneResult

    public suspend fun state(): SyncState

    /** Stops a running sync and closes the database it was given. */
    public suspend fun close()
}

/**
 * Adds an event log to a SQLite database. The tables, migrations, indexes and queries stay yours.
 * Triggers record every write to a declared table, whoever makes it, and `sync` sends those events
 * and writes the events of other devices into the same tables.
 *
 * With Room, use `openWithEventLog` of the Room module instead.
 *
 * ```
 * val database = SqliteDatabase.open(BundledSQLiteDriver(), path)
 * val events = openEventLog(
 *     database = database,
 *     migrate = Migrate("1") { database.execute("CREATE TABLE todos (id TEXT PRIMARY KEY, title TEXT)") },
 *     tables = listOf(TableDefinition("todos")),
 *     transport = transport,
 * )
 * database.execute("INSERT INTO todos VALUES (?, ?)", "1", "Pack")
 * events.sync()
 * ```
 *
 * @param tables The tables to sync. Other tables stay on this device.
 * @param migrate Runs your migrations. The event log removes its triggers first and puts them back
 *   afterwards: SQLite refuses to drop a column that a trigger mentions, and what a migration does
 *   to the rows should not be synced.
 */
public suspend fun openEventLog(
    database: EventLogDatabase,
    tables: List<TableDefinition>,
    transport: SyncTransport? = null,
    config: EventLogConfig = EventLogConfig(),
    migrate: Migrate? = null,
): EventLog {
    val tablesByCollection = database.prepare(tables, config, migrate)
    val eventLog = SqliteEventLog(database, tablesByCollection, transport, config)
    eventLog.start()
    return eventLog
}

/** Runs the migrations, then makes engine tables and triggers match this version of the app. */
private suspend fun EventLogDatabase.prepare(
    definitions: List<TableDefinition>,
    config: EventLogConfig,
    migrate: Migrate?,
): Map<String, SyncedTable> {
    requireVersion(minimum = 38, neededFor = "the event log")
    val stored = readStoredSchema()
    if (migrate == null || migrate.version == stored?.migrationVersion) {
        return install(definitions, config, stored, stored?.migrationVersion)
    }

    suspend fun migrateAndInstall(): Map<String, SyncedTable> {
        // Another process may have done the same migration meanwhile.
        val current = readStoredSchema()
        if (migrate.version != current?.migrationVersion) runWithoutTriggers(migrate.run)
        return install(definitions, config, current, migrate.version)
    }
    if (stored == null) return migrateAndInstall()
    return withSyncLock(expiresAfter = 15.seconds, wait = 30.seconds) { migrateAndInstall() }
}

private suspend fun EventLogDatabase.install(
    definitions: List<TableDefinition>,
    config: EventLogConfig,
    stored: StoredSchema?,
    migrationVersion: String?,
): Map<String, SyncedTable> {
    val tables = definitions.map { describeTable(it) }.associateBy { it.collectionId }
    require(tables.size == definitions.size) { "Two tables use the same collectionId." }
    if (tables.values.any { table -> table.columns.any { it.kind == ColumnKind.Blob } }) {
        requireVersion(minimum = 41, neededFor = "syncing BLOB columns")
    }
    val format = LogFormat(config.eventSchemaVersion, config.sendPrevious)
    installSchema(tables.values, format, stored, migrationVersion)
    return tables
}

private suspend fun SqlExecutor.requireVersion(minimum: Int, neededFor: String) {
    val version = execute("SELECT sqlite_version() AS version")[0].text("version")
    val (major, minor) = version.split(".").map { it.toInt() }
    if (major > 3 || minor >= minimum) return
    throw EventLogException(
        "SQLite $version is too old for $neededFor, which needs 3.$minimum. Use BundledSQLiteDriver.",
    )
}
