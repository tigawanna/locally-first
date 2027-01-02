package io.github.tigawanna.eventlog

import androidx.sqlite.SQLiteConnection
import androidx.sqlite.SQLiteDriver
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

internal expect val blockingDispatcher: CoroutineDispatcher

/**
 * A database file without Room. It has a connection of its own, which your code can use too:
 * through [execute] and [transaction], or `events.transaction`. Writes of other connections to the
 * same file are recorded as well, as long as they use the same SQLite library. Two libraries on one
 * file, such as Android's own and the bundled one, can damage it.
 */
public class SqliteDatabase private constructor(
    private val connection: SQLiteConnection,
    private val dispatcher: CoroutineDispatcher,
) : EventLogDatabase {
    private val mutex = Mutex()

    /** Says that this coroutine is inside [transaction], so its statements belong to it. */
    private class OpenTransaction(val database: SqliteDatabase, val depth: Int) :
        AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<OpenTransaction>
    }

    private suspend fun openTransaction(): OpenTransaction? =
        currentCoroutineContext()[OpenTransaction]?.takeIf { it.database === this }

    private fun run(sql: String, params: Array<out Any?> = emptyArray()): List<SqlRow> {
        val statement = connection.prepare(sql)
        try {
            return statement.runWith(params)
        } finally {
            statement.close()
        }
    }

    override suspend fun execute(sql: String, vararg params: Any?): List<SqlRow> {
        if (openTransaction() != null) return withContext(dispatcher) { run(sql, params) }
        return mutex.withLock { withContext(dispatcher) { run(sql, params) } }
    }

    override suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T {
        val outer = openTransaction()
        if (outer != null) {
            val savepoint = "es_nested_${outer.depth}"
            return runBetween(
                depth = outer.depth + 1,
                begin = "SAVEPOINT $savepoint",
                commit = listOf("RELEASE $savepoint"),
                rollBack = listOf("ROLLBACK TO $savepoint", "RELEASE $savepoint"),
                work,
            )
        }
        return mutex.withLock {
            runBetween(
                depth = 1,
                begin = "BEGIN IMMEDIATE",
                commit = listOf("COMMIT"),
                rollBack = listOf("ROLLBACK"),
                work,
            )
        }
    }

    private suspend fun <T> runBetween(
        depth: Int,
        begin: String,
        commit: List<String>,
        rollBack: List<String>,
        work: suspend SqlExecutor.() -> T,
    ): T = withContext(dispatcher + OpenTransaction(this, depth)) {
        run(begin)
        try {
            val result = work(this@SqliteDatabase)
            commit.forEach { run(it) }
            result
        } catch (error: Throwable) {
            try {
                rollBack.forEach { run(it) }
            } catch (_: Exception) {
                // SQLite may already have rolled back. The original error matters more.
            }
            throw error
        }
    }

    override suspend fun close() {
        mutex.withLock { withContext(dispatcher) { connection.close() } }
    }

    public companion object {
        private const val BUSY_TIMEOUT_MS = 10_000

        /**
         * Opens the file, in WAL mode and with foreign keys enforced. Use `BundledSQLiteDriver`:
         * the SQLite of older Android versions is too old.
         */
        public suspend fun open(
            driver: SQLiteDriver,
            path: String,
            dispatcher: CoroutineDispatcher = blockingDispatcher,
        ): SqliteDatabase = withContext(dispatcher) {
            val database = SqliteDatabase(driver.open(path), dispatcher)
            try {
                database.run("PRAGMA busy_timeout = $BUSY_TIMEOUT_MS")
                database.run("PRAGMA journal_mode = WAL")
                database.run("PRAGMA foreign_keys = ON")
            } catch (error: Throwable) {
                database.connection.close()
                throw error
            }
            database
        }
    }
}
