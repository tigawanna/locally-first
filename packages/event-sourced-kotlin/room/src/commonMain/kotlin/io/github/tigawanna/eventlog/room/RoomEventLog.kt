package io.github.tigawanna.eventlog.room

import androidx.room3.PooledConnection
import androidx.room3.RoomDatabase
import androidx.room3.useReaderConnection
import androidx.room3.withWriteTransaction
import androidx.sqlite.SQLiteConnection
import androidx.sqlite.SQLiteDriver
import io.github.tigawanna.eventlog.EventLog
import io.github.tigawanna.eventlog.EventLogConfig
import io.github.tigawanna.eventlog.EventLogDatabase
import io.github.tigawanna.eventlog.EventLogException
import io.github.tigawanna.eventlog.SqlExecutor
import io.github.tigawanna.eventlog.SqlRow
import io.github.tigawanna.eventlog.SyncTransport
import io.github.tigawanna.eventlog.TRIGGER_PREFIX
import io.github.tigawanna.eventlog.TableDefinition
import io.github.tigawanna.eventlog.openEventLog
import io.github.tigawanna.eventlog.runWith

/** A Room database and the event log of its tables. */
public class RoomWithEventLog<T : RoomDatabase>(
    public val database: T,
    public val events: EventLog,
)

/**
 * Builds the database with an event log on it. Your entities, DAOs, migrations and flows stay as
 * they are: writes through Room are recorded, and `events.sync()` writes the rows of other devices
 * through Room too, so flows notice them.
 *
 * Use this instead of `build()`, and keep one instance per process. Room has to open through here:
 * the triggers of the event log must be gone before a migration changes the tables.
 *
 * ```
 * const val DATABASE_VERSION = 3
 *
 * val app = Room.databaseBuilder<AppDatabase>(context, "app.db")
 *     .addMigrations(MIGRATION_2_3)
 *     .openWithEventLog(
 *         driver = BundledSQLiteDriver(),
 *         version = DATABASE_VERSION,
 *         tables = listOf(TableDefinition("lists"), TableDefinition("todos")),
 *         transport = transport,
 *     )
 * app.database.todoDao().insert(todo)
 * app.events.sync()
 * ```
 *
 * @param driver `BundledSQLiteDriver()`. The SQLite of older Android versions is too old.
 * @param version The same as in `@Database(version = …)`. Share a constant.
 */
public suspend fun <T : RoomDatabase> RoomDatabase.Builder<T>.openWithEventLog(
    driver: SQLiteDriver,
    version: Int,
    tables: List<TableDefinition>,
    transport: SyncTransport? = null,
    config: EventLogConfig = EventLogConfig(),
): RoomWithEventLog<T> {
    val room = setDriver(TriggerRemovingDriver(driver, version)).build()
    try {
        val database = RoomEventLogDatabase(room)
        // The first statement makes Room open the file and run its migrations.
        val openedVersion = room.withWriteTransaction { query("PRAGMA user_version") }[0].long("user_version")
        if (openedVersion != version.toLong()) {
            throw EventLogException(
                "openWithEventLog got version $version, but @Database has version $openedVersion. " +
                    "Use one constant for both.",
            )
        }
        return RoomWithEventLog(room, openEventLog(database, tables, transport, config))
    } catch (error: Throwable) {
        room.close()
        throw error
    }
}

/**
 * Removes the triggers of the event log when Room is about to migrate the file. SQLite refuses to
 * drop a column that a trigger mentions, and edits by a migration would be sent to other devices
 * that run the same migration themselves. The event log puts the triggers back once Room is open.
 */
private class TriggerRemovingDriver(
    private val delegate: SQLiteDriver,
    private val version: Int,
) : SQLiteDriver by delegate {
    override fun open(fileName: String): SQLiteConnection {
        val connection = delegate.open(fileName)
        try {
            if (needsMigration(connection)) removeTriggers(connection)
        } catch (error: Throwable) {
            connection.close()
            throw error
        }
        return connection
    }

    private fun needsMigration(connection: SQLiteConnection): Boolean {
        val stored = connection.run("PRAGMA user_version")[0].long("user_version")
        return stored != version.toLong()
    }

    private fun removeTriggers(connection: SQLiteConnection) {
        connection.run("PRAGMA busy_timeout = $BUSY_TIMEOUT_MS")
        connection.run("BEGIN IMMEDIATE")
        try {
            // Another process may have migrated the file while this one waited.
            if (needsMigration(connection)) {
                val triggers = connection.run(
                    "SELECT name FROM sqlite_master WHERE type = 'trigger' AND substr(name, 1, ?) = ?",
                    TRIGGER_PREFIX.length,
                    TRIGGER_PREFIX,
                )
                for (trigger in triggers) {
                    connection.run("DROP TRIGGER \"${trigger.text("name").replace("\"", "\"\"")}\"")
                }
            }
            connection.run("COMMIT")
        } catch (error: Throwable) {
            connection.run("ROLLBACK")
            throw error
        }
    }

    private companion object {
        const val BUSY_TIMEOUT_MS = 10_000
    }
}

private fun SQLiteConnection.run(sql: String, vararg params: Any?): List<SqlRow> {
    val statement = prepare(sql)
    try {
        return statement.runWith(params)
    } finally {
        statement.close()
    }
}

private suspend fun PooledConnection.query(sql: String, vararg params: Any?): List<SqlRow> =
    usePrepared(sql) { it.runWith(params) }

/** Uses Room's own connections, so that its flows notice what the event log writes. */
private class RoomEventLogDatabase(private val room: RoomDatabase) : EventLogDatabase {
    override suspend fun execute(sql: String, vararg params: Any?): List<SqlRow> =
        room.useReaderConnection { it.query(sql, *params) }

    override suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T =
        room.withWriteTransaction {
            val connection: PooledConnection = this
            val executor = object : SqlExecutor {
                override suspend fun execute(sql: String, vararg params: Any?): List<SqlRow> =
                    connection.query(sql, *params)
            }
            executor.work()
        }

    override suspend fun close() {
        room.close()
    }
}
