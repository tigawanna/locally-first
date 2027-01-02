package io.github.tigawanna.eventlog

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

class PullTest {
    @Test
    fun `applies pages, keeps fields an event leaves out, and reports changes`() = deviceTest {
        val backend = MockBackend(pageSize = 2)
        val device = openDevice(backend)
        val heard = mutableListOf<String>()
        val collector = launch(start = CoroutineStart.UNDISPATCHED) {
            device.events.changes.collect { heard += "${it.origin} ${it.collections}" }
        }
        for (id in listOf("a", "b", "c")) {
            backend.seed("todos", id, """{"id":"$id","title":"$id","done":true}""")
        }
        backend.seed("todos", "a", """{"title":"new"}""", MutationType.Update)
        val result = device.events.sync()
        assertEquals(4 to 0, result.pulled to result.heldBack)
        assertEquals(mapOf<Any?, Any?>("a" to "new", "b" to "b", "c" to "c"), device.titles())
        assertEquals(listOf<Any?>(1L, 1L, 1L), device.rows("todos").map { it["done"] })
        device.addTodo("mine", "one")
        device.events.announceWrites()
        delay(50)
        collector.cancel()
        assertEquals(
            listOf("Remote {todos=[a, b]}", "Remote {todos=[c, a]}", "Local {todos=[mine]}"),
            heard,
        )
    }

    @Test
    fun `merges events of one row that each carry some fields`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend)
        backend.seed("todos", "a", """{"id":"a","title":"one","rank":1}""")
        backend.seed("todos", "a", """{"rank":2}""", MutationType.Update)
        backend.seed("todos", "a", """{"done":true}""", MutationType.Update)
        assertEquals(0, device.events.sync().heldBack)
        val row = device.rows("todos").single()
        assertEquals(listOf<Any?>("one", 2L, 1L), listOf(row["title"], row["rank"], row["done"]))
    }

    @Test
    fun `an event after a delete does not inherit fields of the deleted row`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend)
        backend.seed("todos", "a", """{"id":"a","title":"old","rank":7}""")
        device.events.sync()
        backend.seed("todos", "a", "{}", MutationType.Delete)
        backend.seed("todos", "a", """{"id":"a","title":"new"}""")
        device.events.sync()
        assertEquals("new" to null, device.rows("todos").single().let { it["title"] to it["rank"] })
    }

    @Test
    fun `sends on what SQLite deletes because of a pulled event`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend)
        device.run("INSERT INTO lists VALUES ('l1', 'Trip')")
        device.run("INSERT INTO todos(id, list_id, title) VALUES ('t1', 'l1', 'Pack')")
        device.events.sync()
        backend.seed("lists", "l1", """{"id":"l1"}""", MutationType.Delete)
        device.events.sync()
        assertEquals(emptyList(), device.rows("todos"))
        assertEquals(listOf("insert:l1", "insert:t1", "delete:l1", "delete:t1"), backend.log())
        assertEquals(emptyList(), device.queue())
    }

    @Test
    fun `accepts a child that arrives before its parent`() = deviceTest {
        for (pageSize in listOf(1, 100)) {
            val backend = MockBackend(pageSize = pageSize)
            for (id in listOf("t1", "t2")) {
                backend.seed("todos", id, """{"id":"$id","listId":"l1","title":"Pack","done":false}""")
            }
            backend.seed("lists", "l1", """{"id":"l1","name":"Trip"}""")
            val device = openDevice(backend)
            device.events.sync()
            assertEquals(2, device.rows("todos").size)
            assertEquals(emptyList(), device.events.heldBackEvents())
            assertEquals(emptyList(), device.queue())
        }
    }

    @Test
    fun `sets a refused row aside and applies the rest`() = deviceTest {
        for (deferred in listOf("", "DEFERRABLE INITIALLY DEFERRED")) {
            val schema = listOf(
                "CREATE TABLE lists (id TEXT PRIMARY KEY, name TEXT UNIQUE)",
                """CREATE TABLE todos (id TEXT PRIMARY KEY, title TEXT NOT NULL,
                     list_id TEXT REFERENCES lists(id) $deferred)""",
            )
            val backend = MockBackend()
            val device = openDevice(backend, schema = schema)
            device.run("INSERT INTO lists VALUES ('mine', 'Trip')")
            device.events.sync()
            backend.seed("lists", "theirs", """{"id":"theirs","name":"Trip"}""") // The name is taken.
            backend.seed("todos", "orphan", """{"id":"orphan","title":"Pack","listId":"theirs"}""")
            backend.seed("todos", "untitled", """{"id":"untitled","title":null,"listId":null}""")
            backend.seed("todos", "fine", """{"id":"fine","title":"Book","listId":"mine"}""")
            assertEquals(4, device.events.sync().pulled)
            assertEquals(mapOf<Any?, Any?>("fine" to "Book"), device.titles())
            val held = device.events.heldBackEvents()
            assertEquals(listOf("theirs", "orphan", "untitled"), held.map { "${it.event.key}" })
            assertEquals(setOf(HeldBackReason.Constraint), held.map { it.reason }.toSet())
            assertContains(held[0].message!!, "UNIQUE")
            assertContains(held[1].message!!, "FOREIGN KEY")
            assertContains(held[2].message!!, "NOT NULL")

            // Making room is enough. The rows appear with the next sync.
            device.run("UPDATE lists SET name = 'My trip'")
            backend.seed("todos", "untitled", """{"id":"untitled","title":"Titled","listId":null}""")
            device.events.sync()
            assertEquals(
                mapOf<Any?, Any?>("fine" to "Book", "orphan" to "Pack", "untitled" to "Titled"),
                device.titles(),
            )
            assertEquals(emptyList(), device.events.heldBackEvents())
        }
    }

    @Test
    fun `keeps events of unknown tables and newer versions until the app is updated`() = deviceTest {
        val database = connect()
        val backend = MockBackend()
        val todosOnly = listOf(
            TableDefinition("todos", columns = mapOf("list_id" to ColumnDefinition(isSynced = false))),
        )
        val old = openDevice(backend, database, tables = todosOnly)
        backend.seed("lists", "l1", """{"id":"l1","name":"Trip"}""")
        backend.seed("todos", "t1", """{"id":"t1","title":"v2","done":false}""", schemaVersion = 2)
        old.events.sync()
        assertEquals(
            listOf(HeldBackReason.UnknownCollection, HeldBackReason.NewerSchema),
            old.events.heldBackEvents().map { it.reason },
        )
        val updated = openDevice(backend, database, config = EventLogConfig(eventSchemaVersion = 2))
        assertEquals(1, updated.rows("lists").size)
        assertEquals(mapOf<Any?, Any?>("t1" to "v2"), updated.titles())
        assertEquals(emptyList(), updated.queue())
    }

    @Test
    fun `upcasts older events and keeps one that cannot be upcast as a dead letter`() = deviceTest {
        val backend = MockBackend()
        backend.seed("todos", "a", """{"id":"a","name":"old"}""")
        backend.seed("todos", "b", """{"id":"b"}""")
        var accepts = false
        val config = EventLogConfig(
            eventSchemaVersion = 2,
            upcast = { event ->
                val name = event.payload.text("name")
                check(accepts || name != null) { "no name" }
                json("""{"id":"${event.key}","title":"${name ?: "none"}","done":false}""")
            },
        )
        val device = openDevice(backend, config = config)
        val result = device.events.sync()
        assertEquals(1 to 1, result.applied to result.deadLettered)
        accepts = true
        device.events.retryDeadLetter(device.events.deadLetters().single().eventId)
        assertEquals(mapOf<Any?, Any?>("a" to "old", "b" to "none"), device.titles())
    }

    @Test
    fun `prunes what the server cannot send again`() = deviceTest {
        val device = openDevice(MockBackend())
        device.addTodo("a", "one")
        device.addTodo("b", "one")
        device.events.sync()
        device.run("DELETE FROM todos WHERE id = 'a'")
        device.events.sync()
        assertEquals(PruneResult(events = 3, deletedRows = 1), device.events.prune())
        assertEquals(PruneResult(events = 0, deletedRows = 0), device.events.prune())
        device.events.sync()
        assertEquals(mapOf<Any?, Any?>("b" to "one"), device.titles())
    }

    @Test
    fun `another server gets nothing under the default policy`() = deviceTest {
        val backend = MockBackend(backendId = "home")
        val device = openDevice(backend)
        device.addTodo("a", "one")
        device.events.sync()
        device.setTitle("a", "two")
        val requestCount = backend.batches.size
        backend.backendId = "elsewhere"
        assertFailsWith<BackendMismatchException> { device.events.sync() }
        assertEquals(requestCount, backend.batches.size)
        assertEquals(listOf("update:a"), device.queue())
        backend.backendId = "home"
        device.events.sync()
        assertEquals(emptyList(), device.queue())
        assertEquals(mapOf<Any?, Any?>("a" to "two"), device.titles())
    }

    @Test
    fun `another server gets every row with ResetCursor and no row is lost`() = deviceTest {
        var backend = MockBackend(backendId = "old")
        val server = object : SyncTransport {
            override suspend fun push(events: List<OutboundEvent>) = backend.push(events)

            override suspend fun pull(since: Long) = backend.pull(since)
        }
        val config = EventLogConfig(onBackendMismatch = BackendMismatchPolicy.ResetCursor)
        val device = openDevice(server, config = config)
        device.run("INSERT INTO lists VALUES ('l1', 'Trip')")
        device.run("INSERT INTO todos(id, list_id, title) VALUES ('a', 'l1', 'one'), ('b', NULL, 'x')")
        device.run("DELETE FROM todos WHERE id = 'b'")
        device.events.sync()
        backend.seed("todos", "r", """{"id":"r","title":"from another device","done":false}""")
        backend.seed("todos", "s", """{"id":"s","title":"old server","done":false}""")
        device.events.sync()
        device.events.prune()

        val before = device.events.state()
        backend = MockBackend(backendId = "new")
        backend.seed("todos", "s", """{"id":"s","title":"new server","done":false}""")
        device.setTitle("a", "two")
        device.events.sync()
        assertNotEquals(before.clientId, device.events.state().clientId)
        assertEquals(
            mapOf<Any?, Any?>("a" to "two", "r" to "from another device", "s" to "new server"),
            device.titles(),
        )
        assertEquals(emptyList(), device.queue())
        val other = openDevice(server)
        other.events.sync()
        assertEquals(device.rows("todos"), other.rows("todos"))
        assertEquals(device.rows("lists"), other.rows("lists"))
    }

    // Two processes: two event logs, each with a connection of its own.

    private suspend fun TestScope.openTwice(
        transport: SyncTransport,
        config: EventLogConfig = EventLogConfig(retry = instantRetry),
    ): Pair<TestDevice, TestDevice> {
        val path = createFile()
        val app = openDevice(transport, connect(path), config = config)
        return app to openDevice(transport, connect(path), config = config)
    }

    @Test
    fun `two processes never send an event twice, also when the app edits meanwhile`() = deviceTest {
        val backend = MockBackend()
        val (app, task) = openTwice(Interceptor(backend, onPush = { delay(15); push(it) }))
        repeat(60) { app.addTodo("t$it", "one") }
        val syncs = listOf(app, task).map { async { it.events.sync() } }
        delay(20)
        app.setTitle("t0", "two")
        app.addTodo("late", "one")
        syncs.awaitAll()
        task.events.sync()
        val sentIds = backend.batches.flatten().map { it.eventId }
        assertEquals(sentIds.distinct(), sentIds)
        assertEquals("two", backend.events.last { it.key == RowKey("t0") }.payload.text("title"))
        assertEquals(61, backend.events.map { it.key }.distinct().size)
        assertEquals(emptyList(), app.queue())
    }

    @Test
    fun `says so when the other process does not finish in time`() = deviceTest {
        val isPulling = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val (app, task) = openTwice(
            Interceptor(MockBackend(), onPull = { isPulling.complete(Unit); release.await(); pull(it) }),
        )
        val running = async { app.events.sync() }
        isPulling.await()
        assertFailsWith<SyncBusyException> { task.events.sync(wait = Duration.ZERO) }
        release.complete(Unit)
        running.await()
    }

    @Test
    fun `a sync that was frozen stops when it wakes up after another took over`() = deviceTest {
        for (refusesLate in listOf(false, true)) {
            val backend = MockBackend()
            val isFrozen = CompletableDeferred<Unit>()
            val thaw = CompletableDeferred<Unit>()
            val server = Interceptor(backend)
            server.onPush = { events ->
                server.onPush = { push(it) }
                var answer = PushResponse(emptyList(), listOf(PushFailure(events[0].eventId, "outdated")))
                if (!refusesLate) answer = push(events)
                isFrozen.complete(Unit)
                thaw.await()
                answer
            }
            // A long expiry, so that no heartbeat notices before the process "wakes up".
            val (app, task) = openTwice(server)
            app.addTodo("a", "one")
            val frozen = async { runCatching { app.events.sync() } }
            isFrozen.await()
            task.run("UPDATE es_syncmeta SET lock_owner = 'gone', lock_until = 1")
            assertEquals(1, task.events.sync().pushed)
            thaw.complete(Unit)
            assertIs<SyncLockLostException>(frozen.await().exceptionOrNull())
            assertEquals(1, backend.events.size)
            assertEquals(emptyList(), app.queue())
            assertEquals(emptyList(), app.events.deadLetters())
        }
    }

    @Test
    fun `a slow server does not cost a sync its lock`() = deviceTest {
        val config = EventLogConfig(syncLockExpiresAfter = 150.milliseconds)
        val (app, task) = openTwice(Interceptor(MockBackend(), onPull = { delay(500); pull(it) }), config)
        val running = async { app.events.sync() }
        delay(300)
        assertFailsWith<SyncBusyException> { task.events.sync(wait = Duration.ZERO) }
        running.await()
    }

    @Test
    fun `a long transaction of the app stays apart from a sync`() = deviceTest {
        val backend = MockBackend()
        val (app, task) = openTwice(backend)
        backend.seed("todos", "r", """{"id":"r","title":"x","done":true}""")
        val started = CompletableDeferred<Unit>()
        val sync = async {
            started.await()
            task.events.sync()
        }
        app.events.transaction {
            app.addTodo("a", "one")
            started.complete(Unit)
            delay(50)
            app.addTodo("b", "one")
        }
        sync.await()
        app.events.sync()
        assertEquals(mapOf<Any?, Any?>("a" to "one", "b" to "one", "r" to "x"), app.titles())
        val (first, second) = backend.events.drop(1)
        assertEquals(first.txId, second.txId)
    }
}
