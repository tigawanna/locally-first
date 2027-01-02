package io.github.tigawanna.eventlog

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

class PushTest {
    @Test
    fun `sends an edit that was made during a push afterwards`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend)
        val device = openDevice(server)
        device.addTodo("a", "one")
        var mustEdit = true
        server.onPush = { events ->
            if (mustEdit) device.setTitle("a", "two")
            mustEdit = false
            push(events)
        }
        device.events.sync()
        device.events.sync()
        assertEquals(listOf<String?>("one", "two"), backend.titles())
        assertEquals(mapOf<Any?, Any?>("a" to "two"), device.titles())
        assertEquals(emptyList(), device.queue())
    }

    @Test
    fun `ends although the app keeps writing`() = deviceTest {
        val server = Interceptor(MockBackend())
        val device = openDevice(server)
        var edits = 0
        server.onPush = { events ->
            if (edits < 500) device.setTitle("a", "edit ${++edits}")
            push(events)
        }
        device.addTodo("a", "one")
        device.events.sync()
        assertTrue(edits < 5)
        device.events.sync()
        assertEquals(mapOf<Any?, Any?>("a" to "edit $edits"), device.titles())
    }

    @Test
    fun `a call during a sync waits for one more, which callers share`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend)
        val device = openDevice(server)
        val isPulling = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        server.onPull = { since ->
            pull(since).also {
                isPulling.complete(Unit)
                release.await()
            }
        }
        val running = async { device.events.sync() }
        isPulling.await()
        device.addTodo("a", "written during the sync")
        val joined = async(start = CoroutineStart.UNDISPATCHED) { device.events.sync(wait = Duration.ZERO) }
        val waiting = List(3) { async(start = CoroutineStart.UNDISPATCHED) { device.events.sync() } }
        delay(20)
        release.complete(Unit)
        assertEquals(running.await(), joined.await())
        assertEquals(1, waiting.awaitAll().distinct().size)
        assertEquals(emptyList(), device.queue())
        // The first sync, then the shared one, which asked who the server is before pushing.
        assertTrue(backend.pullCalls <= 4, "${backend.pullCalls} pulls")
    }

    @Test
    fun `runs a waiting call although the sync before it failed`() = deviceTest {
        val server = Interceptor(MockBackend())
        val device = openDevice(server)
        val isPulling = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        server.onPull = {
            isPulling.complete(Unit)
            release.await()
            throw OfflineException("server down")
        }
        val first = async { runCatching { device.events.sync() } }
        isPulling.await()
        val second = async(start = CoroutineStart.UNDISPATCHED) { device.events.sync() }
        delay(20)
        server.onPull = { pull(it) }
        release.complete(Unit)
        assertIs<OfflineException>(first.await().exceptionOrNull())
        assertEquals(0, second.await().pulled)
    }

    @Test
    fun `is cancelled with its last caller and lets the next one start at once`() = deviceTest {
        val server = Interceptor(MockBackend())
        val device = openDevice(server)
        val isPulling = CompletableDeferred<Unit>()
        var wasCancelled = false
        server.onPull = {
            isPulling.complete(Unit)
            try {
                delay(60_000)
            } catch (error: Throwable) {
                wasCancelled = true
                throw error
            }
            pull(it)
        }
        val impatient = launch { device.events.sync() }
        val other = async { device.events.sync(wait = Duration.ZERO) }
        isPulling.await()
        delay(20)
        impatient.cancelAndJoin()
        delay(20)
        assertEquals(false, wasCancelled, "the other caller still waits")
        other.cancelAndJoin()
        server.onPull = { pull(it) }
        withTimeout(2_000) { device.events.sync() }
        assertTrue(wasCancelled)
    }

    @Test
    fun `a request that times out is an error and not a cancellation`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend)
        val device = openDevice(server)
        device.addTodo("a", "one")
        server.onPush = { withTimeout(10) { awaitCancellation() } }
        assertIs<SyncTimeoutException>(device.events.sync().pushError)
        server.onPull = { withTimeout(10) { awaitCancellation() } }
        assertFailsWith<SyncTimeoutException> { device.events.sync() }
        server.onPush = { push(it) }
        server.onPull = { pull(it) }
        assertEquals(1, device.events.sync().pushed)
    }

    @Test
    fun `says that it is closed`() = deviceTest {
        val server = Interceptor(MockBackend())
        val device = openDevice(server, database = SqliteDatabase.open(bundledDriver, createFile()))
        server.onPull = { awaitCancellation() }
        val sync = async { runCatching { device.events.sync() } }
        delay(50)
        device.events.close()
        assertIs<EventLogClosedException>(sync.await().exceptionOrNull())
        assertFailsWith<EventLogClosedException> { device.events.sync() }
    }

    @Test
    fun `sends only the newest of several edits, and every edit when told to`() = deviceTest {
        for (foldPendingUpdates in listOf(true, false)) {
            val backend = MockBackend()
            val device = openDevice(backend, config = EventLogConfig(foldPendingUpdates = foldPendingUpdates))
            device.addTodo("a", "one")
            device.setTitle("a", "two")
            device.setTitle("a", "three")
            device.events.sync()
            val expected = if (foldPendingUpdates) listOf("three") else listOf("one", "two", "three")
            assertEquals<List<String?>>(expected, backend.titles())
        }
    }

    @Test
    fun `never puts two events of one row in one request`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend, config = EventLogConfig(pushBatchSize = 2))
        device.events.transaction { for (id in listOf("a", "b", "c")) device.addTodo(id, "1") }
        device.run("DELETE FROM todos WHERE id = 'a'")
        device.addTodo("a", "2")
        device.events.sync()
        assertEquals(
            listOf(listOf("insert:a", "insert:b", "insert:c"), listOf("delete:a"), listOf("insert:a")),
            backend.batches.map { batch -> batch.map { "${it.type.sqlName}:${it.key}" } },
        )
    }

    @Test
    fun `sends a transaction that is longer than the queue window in one request`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend)
        device.events.transaction { repeat(1_100) { device.addTodo("t$it", "one") } }
        device.addTodo("last", "one")
        device.events.sync()
        assertEquals(listOf(1_100, 1), backend.batches.map { it.size })
    }

    @Test
    fun `holds back later events of a row whose earlier event waits for a retry`() = deviceTest {
        var clock = 1_000L
        var isDown = true
        val backend = MockBackend(
            reject = { event ->
                if (event.key == RowKey("a") && isDown) PushFailure(event.eventId, "busy", retryable = true)
                else null
            },
        )
        val device = openDevice(backend, config = EventLogConfig(now = { clock }))
        device.addTodo("a", "one")
        device.events.sync()
        device.run("DELETE FROM todos WHERE id = 'a'")
        device.addTodo("b", "other")
        device.events.sync()
        assertEquals(listOf("insert:b"), backend.log())

        isDown = false
        clock += 60_000
        device.events.sync()
        assertEquals(listOf("insert:b", "insert:a", "delete:a"), backend.log())
    }

    @Test
    fun `does not count an unreachable server as an attempt, and an HTTP error does`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend)
        val device = openDevice(server, config = EventLogConfig(retry = instantRetry.copy(maxAttempts = 2)))
        device.addTodo("a", "one")
        backend.failNextPushes(3)
        repeat(3) { assertIs<OfflineException>(device.events.sync().pushError) }
        server.onPush = { throw HttpStatusException(503) }
        assertEquals(0, device.events.sync().deadLettered)
        assertEquals(1, device.events.sync().deadLettered)
        assertEquals(DeadLetterReason.MaxAttemptsExceeded, device.events.deadLetters().single().reason)
    }

    @Test
    fun `splits a request the server calls too large`() = deviceTest {
        val server = Interceptor(MockBackend())
        val device = openDevice(server)
        server.onPush = { events ->
            if (events.size > 1 || events[0].key == RowKey("huge")) throw HttpStatusException(413)
            push(events)
        }
        for (id in listOf("a", "huge", "b")) device.addTodo(id, id)
        val result = device.events.sync()
        assertEquals(2 to 1, result.pushed to result.deadLettered)
        val letter = device.events.deadLetters().single()
        assertEquals("huge" to PAYLOAD_TOO_LARGE_CODE, letter.key.toString() to letter.code)
    }

    @Test
    fun `queues a refused edit again`() = deviceTest {
        for (type in MutationType.entries) {
            var refuses = false
            val backend = MockBackend(reject = { if (refuses) PushFailure(it.eventId, "no") else null })
            val device = openDevice(backend)
            if (type != MutationType.Insert) {
                device.addTodo("a", "before")
                device.events.sync()
            }
            refuses = true
            when (type) {
                MutationType.Insert -> device.addTodo("a", "refused")
                MutationType.Update -> device.setTitle("a", "refused")
                MutationType.Delete -> device.run("DELETE FROM todos")
            }
            device.events.sync()
            refuses = false
            backend.seed("todos", "a", """{"id":"a","title":"remote"}""")
            device.events.sync()
            assertEquals(mapOf<Any?, Any?>("a" to "remote"), device.titles())

            device.events.retryDeadLetter(device.events.deadLetters().single().eventId)
            val isDelete = type == MutationType.Delete
            val expected: Map<Any?, Any?> = if (isDelete) emptyMap() else mapOf("a" to "refused")
            assertEquals(expected, device.titles())
            device.events.sync()
            val newest = backend.events.last()
            assertEquals(if (isDelete) MutationType.Delete else MutationType.Update, newest.type)
            if (!isDelete) assertEquals("refused", newest.payload.text("title"))
            assertEquals(emptyList(), device.events.deadLetters())
            assertEquals(emptyList(), device.queue())
        }
    }

    @Test
    fun `shows the row of the server once the edit on top of it was refused`() = deviceTest {
        val backend = MockBackend(reject = { PushFailure(it.eventId, "no") })
        val device = openDevice(backend)
        device.addTodo("a", "mine")
        backend.failNextPushes(1)
        backend.seed("todos", "a", """{"id":"a","title":"theirs","done":false}""")
        device.events.sync()
        assertEquals(mapOf<Any?, Any?>("a" to "mine"), device.titles())
        assertEquals(listOf(HeldBackReason.PendingLocal), device.events.heldBackEvents().map { it.reason })
        device.events.sync()
        assertEquals(mapOf<Any?, Any?>("a" to "theirs"), device.titles())
        assertEquals(emptyList(), device.events.heldBackEvents())
    }

    @Test
    fun `only learns the sequence when an older event of its own comes back`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend)
        val device = openDevice(server)
        server.onPush = { events ->
            push(events)
            server.onPush = { push(it) }
            server.onPull = { since ->
                // The edit happens after the push, before its echo arrives.
                server.onPull = { pull(it) }
                device.setTitle("a", "two")
                pull(since)
            }
            throw OfflineException("lost answer")
        }
        device.addTodo("a", "one")
        device.events.sync()
        assertEquals(mapOf<Any?, Any?>("a" to "two"), device.titles())
        device.events.sync()
        assertEquals(listOf<String?>("one", "two"), backend.titles())
        assertEquals(mapOf<Any?, Any?>("a" to "two"), device.titles())
    }

    @Test
    fun `sends no later event of a row while the server is silent about an earlier one`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend)
        val device = openDevice(server, config = EventLogConfig(foldPendingUpdates = false, retry = instantRetry))
        device.addTodo("a", "one")
        device.setTitle("a", "two")
        server.onPush = { _ ->
            server.onPush = { push(it) }
            PushResponse(emptyList())
        }
        device.events.sync()
        assertEquals(emptyList(), backend.titles())
        device.events.sync()
        assertEquals(listOf<String?>("one", "two"), backend.titles())
        assertEquals(mapOf<Any?, Any?>("a" to "two"), device.titles())
    }

    @Test
    fun `the pull makes up for a lost answer`() = deviceTest {
        val backend = MockBackend()
        val server = Interceptor(backend, onPush = { push(it); throw OfflineException("lost answer") })
        val device = openDevice(server)
        device.addTodo("a", "one")
        device.events.sync()
        assertEquals(emptyList(), device.queue())
        device.events.sync()
        assertEquals(1, backend.batches.size)
    }

    @Test
    fun `keeps the event that may have arrived apart from later edits`() = deviceTest {
        val backend = conflictCheckingBackend()
        val server = Interceptor(backend)
        val device = openDevice(server, config = EventLogConfig(conflictDetection = true, retry = instantRetry))
        device.addTodo("a", "one")
        device.events.sync()
        server.onPush = { push(it); throw OfflineException("cut off") }
        // The first pull asks who the server is, the second one comes after the push.
        var pulls = 0
        server.onPull = { if (++pulls > 0 && backend.events.size > 1) throw OfflineException("cut off") else pull(it) }
        device.setTitle("a", "two")
        assertFailsWith<OfflineException> { device.events.sync() }
        server.onPush = { push(it) }
        server.onPull = { pull(it) }
        device.setTitle("a", "three")
        device.setTitle("a", "four")
        device.events.sync()
        assertEquals(listOf<String?>("one", "two", "four"), backend.titles())
        assertEquals(emptyList(), device.events.deadLetters())
    }

    @Test
    fun `no longer builds on an event the server refused`() = deviceTest {
        val backend = conflictCheckingBackend()
        val server = Interceptor(backend)
        server.onPush = { events ->
            server.onPush = { push(it) }
            PushResponse(emptyList(), listOf(PushFailure(events[0].eventId, "bad title")))
        }
        val config = EventLogConfig(conflictDetection = true, foldPendingUpdates = false, retry = instantRetry)
        val device = openDevice(server, config = config)
        device.addTodo("a", "bad")
        device.setTitle("a", "good")
        device.events.sync()
        assertEquals(listOf("bad title"), device.events.deadLetters().map { it.message })
        assertEquals(listOf<String?>("good"), backend.titles())
    }

    @Test
    fun `waits longer after every attempt`() {
        val retry = RetryPolicy(baseDelay = 100.milliseconds, maxDelay = 1_000.milliseconds)
        assertEquals(
            listOf(100, 200, 400, 800, 1_000, 1_000),
            listOf(1, 2, 3, 4, 5, 500).map { retry.delayAfter(it).inWholeMilliseconds.toInt() },
        )
    }
}
