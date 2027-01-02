package io.github.tigawanna.eventlog.room

import androidx.room3.Room
import androidx.room3.RoomDatabase
import androidx.room3.migration.Migration
import androidx.room3.withWriteTransaction
import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import androidx.sqlite.execSQL
import io.github.tigawanna.eventlog.EventLog
import io.github.tigawanna.eventlog.EventLogException
import io.github.tigawanna.eventlog.HeldBackReason
import io.github.tigawanna.eventlog.MockBackend
import io.github.tigawanna.eventlog.MutationType
import io.github.tigawanna.eventlog.SyncTransport
import io.github.tigawanna.eventlog.json
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.ExperimentalPathApi
import kotlin.io.path.deleteRecursively
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

class RoomEventLogTest {
    private class Devices(private val directory: Path, scope: CoroutineScope) : CoroutineScope by scope {
        private val opened = mutableListOf<EventLog>()
        private var fileCount = 0

        fun createFile(): String = directory.resolve("room-${fileCount++}.db").toString()

        suspend fun <T : RoomDatabase> RoomDatabase.Builder<T>.open(
            transport: SyncTransport? = null,
            version: Int = APP_VERSION,
        ): RoomWithEventLog<T> =
            openWithEventLog(BundledSQLiteDriver(), version, appTables, transport).also { opened += it.events }

        suspend fun openDevice(transport: SyncTransport? = null, path: String = createFile()) =
            Room.databaseBuilder<AppDatabase>(path).open(transport)

        suspend fun closeAll() {
            opened.forEach { it.close() }
        }
    }

    @OptIn(ExperimentalPathApi::class)
    private fun roomTest(test: suspend Devices.() -> Unit) {
        val directory = Files.createTempDirectory("room-event-log-")
        try {
            runBlocking {
                withTimeout(1.minutes) {
                    val devices = Devices(directory, this)
                    devices.test()
                    devices.closeAll()
                }
            }
        } finally {
            directory.deleteRecursively()
        }
    }

    private suspend fun EventLog.queue(): List<String> =
        pendingEvents().map { "${it.type.name.lowercase()}:${it.key}" }

    @Test
    fun `syncs what DAOs write and flows notice it on the other device`() = roomTest {
        val backend = MockBackend()
        val phone = openDevice(backend)
        val laptop = openDevice(backend)
        val seen = MutableStateFlow<List<Todo>?>(null)
        val watcher = launch { laptop.database.todos().watchAll().collect { seen.value = it } }
        withTimeout(10.seconds) { seen.first { it == emptyList<Todo>() } }

        val todo = Todo("t1", "Pack", "l1", isDone = true, tags = listOf("a", "b"))
        phone.database.todos().insertListWithTodo(TodoList("l1", "Trip"), todo)
        assertEquals(
            json("""{"id":"t1","title":"Pack","listId":"l1","isDone":true,"tags":["a","b"]}"""),
            phone.events.pendingEvents().last().payload,
        )
        phone.events.sync()
        laptop.events.sync()
        withTimeout(10.seconds) { seen.first { it == listOf(todo) } }
        assertEquals(listOf(todo), laptop.database.todos().all())
        assertEquals(emptyList(), laptop.events.queue())

        phone.database.todos().deleteList("l1")
        phone.events.sync()
        laptop.events.sync()
        withTimeout(10.seconds) { seen.first { it == emptyList<Todo>() } }
        assertEquals(emptyList(), laptop.database.todos().lists())
        watcher.cancel()
    }

    @Test
    fun `records DAO writes inside a transaction as one commit`() = roomTest {
        val device = openDevice()
        val todos = device.database.todos()
        device.events.transaction {
            todos.insertList(TodoList("l1", "Trip"))
            todos.insert(Todo("t1", "Pack", "l1"))
            assertEquals(1, execute("SELECT * FROM todos").size)
        }
        val ids = device.events.pendingEvents().map { it.txId }
        assertNotNull(ids.first())
        assertEquals(1, ids.distinct().size)

        assertFailsWith<IllegalStateException> {
            device.events.transaction {
                todos.insert(Todo("t2", "Lost"))
                error("the app changed its mind")
            }
        }
        todos.insert(Todo("t3", "Alone"))
        assertEquals(listOf("insert:l1", "insert:t1", "insert:t3"), device.events.queue())
        assertNull(device.events.pendingEvents().last().txId)

        device.database.withWriteTransaction {
            todos.insert(Todo("t4", "One"))
            device.events.transaction { todos.insert(Todo("t5", "Two")) }
        }
        assertEquals(5, device.events.queue().size)
    }

    @Test
    fun `records an upsert as an update and a replace as a delete and an insert`() = roomTest {
        val device = openDevice()
        val todos = device.database.todos()
        todos.upsert(Todo("t1", "one"))
        todos.upsert(Todo("t1", "two"))
        todos.update(Todo("t1", "two"))
        assertEquals(listOf("insert:t1", "update:t1"), device.events.queue())
        todos.insertOrReplace(Todo("t1", "three"))
        assertEquals(listOf("insert:t1", "update:t1", "delete:t1", "insert:t1"), device.events.queue())
    }

    @Test
    fun `does not record a migration and records what comes after it`() = roomTest {
        val path = createFile()
        val backend = MockBackend()
        val old = Room.databaseBuilder<OldAppDatabase>(path).open(backend, version = 1)
        old.database.todos().insertList(TodoList("l1", "Trip"))
        old.database.todos().insert(TodoWithPriority("t1", "sent", "l1", priority = 3))
        old.events.sync()
        old.database.todos().insert(TodoWithPriority("t2", "unsent", "l1", priority = 3))
        old.events.close()

        val migration = Migration(1, 2) { connection ->
            connection.execSQL("ALTER TABLE todos DROP COLUMN priority")
            connection.execSQL("UPDATE todos SET title = title || '!'")
            connection.execSQL("CREATE TABLE new_lists (id TEXT NOT NULL PRIMARY KEY, name TEXT NOT NULL)")
            connection.execSQL("INSERT INTO new_lists SELECT id, name FROM lists")
            connection.execSQL("DROP TABLE lists")
            connection.execSQL("ALTER TABLE new_lists RENAME TO lists")
        }
        val app = Room.databaseBuilder<AppDatabase>(path).addMigrations(migration).open(backend)
        assertEquals(listOf("sent!", "unsent!"), app.database.todos().all().map { it.title })
        assertEquals(listOf("insert:t2"), app.events.queue())
        app.database.todos().upsert(Todo("t1", "after", "l1"))
        app.database.todos().upsertAll(listOf(Todo("t3", "new", "l1")))
        assertEquals(listOf("insert:t2", "update:t1", "insert:t3"), app.events.queue())
        app.events.sync()
        assertEquals(setOf("l1", "t1", "t2", "t3"), backend.events.map { "${it.key}" }.toSet())
    }

    @Test
    fun `a migration that fails leaves the file usable for the old version`() = roomTest {
        val path = createFile()
        Room.databaseBuilder<OldAppDatabase>(path).open(version = 1).events.close()
        val migration = Migration(1, 2) { error("broken migration") }
        assertFailsWith<IllegalStateException> {
            Room.databaseBuilder<AppDatabase>(path).addMigrations(migration).open()
        }
        val old = Room.databaseBuilder<OldAppDatabase>(path).open(version = 1)
        old.database.todos().insertList(TodoList("l1", "Trip"))
        assertEquals(listOf("insert:l1"), old.events.queue())
    }

    @Test
    fun `refuses a version that is not the one of the database`() = roomTest {
        val path = createFile()
        val error = assertFailsWith<EventLogException> {
            Room.databaseBuilder<AppDatabase>(path).open(version = 7)
        }
        assertContains(error.message!!, "@Database has version 2")
        openDevice(path = path).database.todos().insert(Todo("t1", "still works"))
    }

    @Test
    fun `keeps the queue when the app starts again`() = roomTest {
        val path = createFile()
        val backend = MockBackend()
        val first = openDevice(backend, path)
        first.database.todos().insert(Todo("t1", "one"))
        first.events.sync()
        first.database.todos().insert(Todo("t2", "two"))
        val before = first.events.state()
        first.events.close()
        val second = openDevice(backend, path)
        assertEquals(before, second.events.state())
        assertEquals(listOf("insert:t2"), second.events.queue())
        second.events.sync()
        assertEquals(2, backend.events.size)
    }

    @Test
    fun `holds back a row whose parent is missing until the parent arrives`() = roomTest {
        // The key of `todos` is checked at once, the one of `notes` only when the transaction commits.
        for ((collection, id) in listOf("todos" to "\"t1\"", "notes" to "1")) {
            val backend = MockBackend()
            val device = openDevice(backend)
            backend.seed(
                collection,
                id.trim('"'),
                """{"id":$id,"title":"Pack","listId":"l1","isDone":false,"tags":[]}""",
            )
            device.events.sync()
            assertEquals(listOf(HeldBackReason.Constraint), device.events.heldBackEvents().map { it.reason }, collection)
            // The connection must not be stuck in the failed transaction.
            device.database.todos().insert(Todo("own", "written meanwhile"))
            backend.seed("lists", "l1", """{"id":"l1","name":"Trip"}""")
            device.events.sync()
            assertEquals(emptyList(), device.events.heldBackEvents(), collection)
            val stored = device.database.todos().all().map { it.id } +
                device.database.todos().notes().map { "note ${it.id}" }
            assertEquals(if (collection == "todos") listOf("own", "t1") else listOf("own", "note 1"), stored)
        }
    }

    @Test
    fun `works with a database in memory`() = roomTest {
        val backend = MockBackend()
        val device = Room.inMemoryDatabaseBuilder<AppDatabase>().open(backend)
        device.database.todos().insert(Todo("t1", "one"))
        backend.seed("todos", "t2", """{"id":"t2","title":"two","isDone":false,"tags":[]}""")
        device.events.sync()
        assertEquals(listOf("t1", "t2"), device.database.todos().all().map { it.id })
        assertEquals(1, backend.events.count { it.key.toString() == "t1" })
    }

    @Test
    fun `loses nothing when DAOs write while it syncs`() = roomTest {
        val backend = MockBackend(pageSize = 7)
        val devices = List(2) { openDevice(backend) }
        List(4) { writer ->
            async(Dispatchers.Default) {
                val device = devices[writer % 2]
                for (step in 1..50) {
                    device.database.todos().upsert(Todo("t${step % 10}", "$writer/$step"))
                    device.database.todos().insert(Todo("own-$writer-$step", "$step"))
                    if (step % 10 == 0) device.events.sync()
                }
            }
        }.awaitAll()
        repeat(2) { devices.forEach { it.events.sync() } }
        val (first, second) = devices.map { it.database.todos().all() }
        assertEquals(first, second)
        assertEquals(210, first.size)
        assertEquals(emptyList(), devices.flatMap { it.events.queue() })
        assertEquals(0, backend.events.count { it.type == MutationType.Delete })
    }
}
