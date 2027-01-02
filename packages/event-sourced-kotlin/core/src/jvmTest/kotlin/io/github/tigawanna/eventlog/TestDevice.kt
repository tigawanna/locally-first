package io.github.tigawanna.eventlog

import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.ExperimentalPathApi
import kotlin.io.path.deleteRecursively
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration

val bundledDriver = BundledSQLiteDriver()

val appTables = listOf(
    "CREATE TABLE IF NOT EXISTS lists (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
    """CREATE TABLE IF NOT EXISTS todos (
         id TEXT PRIMARY KEY,
         list_id TEXT REFERENCES lists(id) ON DELETE CASCADE,
         title TEXT NOT NULL,
         done BOOLEAN NOT NULL DEFAULT 0,
         rank INTEGER,
         tags JSON
       )""",
)

val appDefinitions = listOf(
    TableDefinition("lists"),
    TableDefinition("todos", columns = mapOf("list_id" to ColumnDefinition(field = "listId"))),
)

val instantRetry = RetryPolicy(baseDelay = Duration.ZERO, maxDelay = Duration.ZERO)

fun MockBackend.log(): List<String> = events.map { "${it.type.sqlName}:${it.key}" }

/** A device of an app that has `lists` and `todos`. */
class TestDevice(val database: SqliteDatabase, val events: EventLog) {
    suspend fun run(sql: String, vararg params: Any?): List<SqlRow> = database.execute(sql, *params)

    suspend fun rows(table: String): List<Map<String, Any?>> =
        run("SELECT * FROM $table ORDER BY 1").map { row ->
            row.toMap().mapValues { (_, value) -> if (value is ByteArray) value.toHexString() else value }
        }

    suspend fun titles(): Map<Any?, Any?> = rows("todos").associate { it["id"] to it["title"] }

    /** What the event log has recorded and not sent, for example `"update:t1"`. */
    suspend fun queue(): List<String> = events.pendingEvents().map { "${it.type.sqlName}:${it.key}" }

    suspend fun addTodo(id: String, title: String) {
        run("INSERT INTO todos(id, title) VALUES (?, ?)", id, title)
    }

    suspend fun setTitle(id: String, title: String) {
        run("UPDATE todos SET title = ? WHERE id = ?", title, id)
    }
}

class TestScope(private val directory: Path, scope: CoroutineScope) : CoroutineScope by scope {
    private val databases = mutableListOf<SqliteDatabase>()
    private var fileCount = 0

    fun createFile(): String = directory.resolve("app-${fileCount++}.db").toString()

    suspend fun connect(path: String = ":memory:"): SqliteDatabase =
        SqliteDatabase.open(bundledDriver, path).also { databases += it }

    suspend fun openDevice(
        transport: SyncTransport? = null,
        database: SqliteDatabase? = null,
        tables: List<TableDefinition> = appDefinitions,
        schema: List<String> = appTables,
        config: EventLogConfig = EventLogConfig(retry = instantRetry),
        migrate: (SqliteDatabase) -> Migrate? = { connection ->
            Migrate("1") { schema.forEach { connection.execute(it) } }
        },
    ): TestDevice {
        val connection = database ?: connect()
        return TestDevice(connection, openEventLog(connection, tables, transport, config, migrate(connection)))
    }

    suspend fun closeAll() {
        databases.forEach { it.close() }
    }
}

@OptIn(ExperimentalPathApi::class)
fun deviceTest(timeout: Duration = 1.minutes, test: suspend TestScope.() -> Unit) {
    val directory = Files.createTempDirectory("event-log-")
    try {
        runBlocking {
            withTimeout(timeout) {
                val scope = TestScope(directory, this)
                scope.test()
                scope.closeAll()
            }
        }
    } finally {
        directory.deleteRecursively()
    }
}
