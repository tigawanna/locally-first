package io.github.tigawanna.eventlog

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.minutes

/**
 * Plays random edits, outages, lost answers and restarts. `HISTORIES_MULTIPLIER=20` searches longer.
 * A failure names its seed: put that in [firstSeed] with one run to play it again.
 */
class RandomHistoryTest {
    private val multiplier = System.getenv("HISTORIES_MULTIPLIER")?.toInt() ?: 1
    private val firstSeed = 1

    private fun playHistories(count: Int, play: suspend TestScope.(Random) -> Unit) {
        for (seed in firstSeed until firstSeed + count * multiplier) {
            try {
                deviceTest(timeout = 1.minutes) { play(Random(seed)) }
            } catch (error: Throwable) {
                throw AssertionError("The history of seed $seed failed: ${error.message}", error)
            }
        }
    }

    private class Failing(private val backend: MockBackend) : SyncTransport {
        var nextPush: String? = null

        override suspend fun push(events: List<OutboundEvent>): PushResponse {
            val failure = nextPush
            nextPush = null
            if (failure == "offline") throw OfflineException()
            val answer = backend.push(events)
            if (failure == "lost answer") throw OfflineException("lost answer")
            return answer
        }

        override suspend fun pull(since: Long) = backend.pull(since)
    }

    @Test
    fun `a device never conflicts with itself`() = playHistories(300) { random ->
        val backend = conflictCheckingBackend()
        val server = Failing(backend)
        val config = EventLogConfig(conflictDetection = true, retry = instantRetry)
        var device = openDevice(server, config = config)
        repeat(random.nextInt(25)) {
            val key = "k${random.nextInt(2)}"
            when (random.nextInt(6)) {
                0, 1, 2 -> device.run(
                    """INSERT INTO todos(id, title, rank) VALUES (?, 'x', ?)
                       ON CONFLICT(id) DO UPDATE SET rank = excluded.rank""",
                    key,
                    random.nextInt(99),
                )
                3 -> device.run("DELETE FROM todos WHERE id = ?", key)
                4 -> {
                    server.nextPush = listOf(null, "lost answer", "offline").random(random)
                    device.events.sync()
                }
                else -> {
                    if (random.nextBoolean()) device.events.prune()
                    else device = openDevice(server, device.database, config = config)
                }
            }
        }
        server.nextPush = null
        device.events.sync()
        assertEquals(emptyList(), device.events.deadLetters())
        assertEquals(emptyList(), device.queue())
    }

    // Every todo belongs to a list, so deletes cascade and children can arrive without parents.
    @Test
    fun `three devices end with the same rows whatever fails on the way`() = playHistories(300) { random ->
        val backend = MockBackend(backendId = "one", pageSize = 3)
        val servers = List(3) { Failing(backend) }
        suspend fun open(index: Int, database: SqliteDatabase? = null) = openDevice(
            servers[index],
            database,
            config = EventLogConfig(pushBatchSize = 2, pullOverlap = index.toLong(), retry = instantRetry),
        )
        val devices = MutableList(3) { open(it) }
        repeat(random.nextInt(40)) {
            val index = random.nextInt(3)
            val device = devices[index]
            val key = "k${random.nextInt(4)}"
            val list = "l${random.nextInt(2)}"
            val rank = random.nextInt(99)
            suspend fun writeRow() {
                device.run("INSERT OR IGNORE INTO lists VALUES (?, 'List')", list)
                device.run(
                    """INSERT INTO todos(id, list_id, title, rank) VALUES (?, ?, 'x', ?)
                       ON CONFLICT(id) DO UPDATE SET rank = excluded.rank, list_id = excluded.list_id""",
                    key,
                    list,
                    rank,
                )
            }
            when (random.nextInt(25)) {
                in 0..5 -> writeRow()
                in 6..8 -> device.run("DELETE FROM todos WHERE id = ?", key)
                in 9..11 -> device.run("DELETE FROM lists WHERE id = ?", list)
                in 12..14 -> device.events.transaction { writeRow() }
                in 15..20 -> {
                    servers[index].nextPush = listOf(null, null, "lost answer", "offline").random(random)
                    device.events.sync()
                }
                in 21..22 -> devices[index] = open(index, device.database)
                else -> device.events.prune()
            }
        }
        servers.forEach { it.nextPush = null }
        repeat(4) { devices.forEach { it.events.sync() } }

        val expected = mutableMapOf<String, ServerEvent>()
        for (event in backend.events) {
            val name = "${event.collectionId}/${event.key}"
            if (event.type == MutationType.Delete) expected.remove(name) else expected[name] = event
        }
        val heldBack = devices.map { device ->
            device.events.heldBackEvents().map { "${it.event.collectionId}/${it.event.key}" }.sorted()
        }
        assertEquals(1, heldBack.distinct().size, "the devices hold back different rows: $heldBack")
        for ((index, device) in devices.withIndex()) {
            assertEquals(emptyList(), device.queue(), "queue of device $index")
            val todos = device.rows("todos")
            val stored = device.rows("lists").map { "lists/${it["id"]}" } + todos.map { "todos/${it["id"]}" }
            assertEquals((expected.keys - heldBack[index].toSet()).sorted(), stored.sorted(), "device $index")
            for (row in todos) {
                val payload = expected.getValue("todos/${row["id"]}").payload
                assertEquals(payload.text("rank"), "${row["rank"]}", "rank of todos/${row["id"]}")
                assertEquals<Any?>(payload.text("listId"), row["list_id"], "list of todos/${row["id"]}")
            }
        }
    }

    /**
     * Kills a device at every commit of its last step and opens what is on disk. The edit is there
     * completely or not at all, and the next syncs bring both sides together.
     */
    @Test
    fun `a crash costs at most the running edit`() = playHistories(40) { random ->
        val backend = conflictCheckingBackend()
        val config = EventLogConfig(conflictDetection = true, retry = instantRetry)
        val database = connect(createFile())
        val crashing = CrashingDatabase(database)
        suspend fun openCrashing(): EventLog = openEventLog(crashing, appDefinitions, backend, config)
        openDevice(backend, database, config = config)
        var events = openCrashing()
        repeat(12) { step ->
            val key = "k${random.nextInt(3)}"
            val before = database.execute("SELECT id, title FROM todos ORDER BY id").map { it.toMap() }
            crashing.commitsLeft = random.nextInt(8)
            val isSync = random.nextInt(3) == 0
            try {
                if (isSync) {
                    events.sync()
                } else {
                    events.transaction {
                        execute("INSERT OR IGNORE INTO todos(id, title) VALUES (?, '')", key)
                        execute("UPDATE todos SET title = ? WHERE id = ?", "step $step", key)
                    }
                }
            } catch (_: CrashedException) {
                // The process is gone.
            }
            crashing.commitsLeft = Int.MAX_VALUE
            // A killed sync leaves its lock behind. Waiting for it is covered elsewhere.
            database.execute("UPDATE es_syncmeta SET lock_owner = NULL")
            val rows = database.execute("SELECT id, title FROM todos ORDER BY id").map { it.toMap() }
            if (isSync) assertEquals(before, rows)
            val title = rows.find { it["id"] == key }?.get("title")
            val titleBefore = before.find { it["id"] == key }?.get("title")
            assertEquals(true, title == titleBefore || title == "step $step", "half an edit: $title")
            events = openCrashing()
        }
        events.sync()
        assertEquals(emptyList(), events.pendingEvents())
        assertEquals(emptyList(), events.deadLetters())
        val onServer = backend.events.associate { "${it.key}" to it.payload.text("title") }
        val onDevice = database.execute("SELECT id, title FROM todos").associate { it.text("id") to it.textOrNull("title") }
        assertEquals(onServer, onDevice)
    }

    private class CrashedException : Exception("killed")

    /** Fails everything after a number of commits, as if the process had ended there. */
    private class CrashingDatabase(private val database: SqliteDatabase) : EventLogDatabase {
        var commitsLeft = Int.MAX_VALUE

        override suspend fun execute(sql: String, vararg params: Any?): List<SqlRow> {
            if (commitsLeft <= 0) throw CrashedException()
            return database.execute(sql, *params)
        }

        override suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T {
            if (commitsLeft <= 0) throw CrashedException()
            return database.transaction(work).also { commitsLeft -= 1 }
        }

        override suspend fun close() = Unit
    }
}
