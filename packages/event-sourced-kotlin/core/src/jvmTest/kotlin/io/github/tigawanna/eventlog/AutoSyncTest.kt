package io.github.tigawanna.eventlog

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope as CoroutineTestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

private val quarters = SyncSlots(15.minutes)

private fun at(time: String): Long = Instant.parse("2026-12-24T${time}Z").toEpochMilliseconds()

/** Only the parts that the schedule uses. */
private class FakeEventLog(
    private val lastSyncAt: Long? = null,
    private val onSync: suspend () -> SyncResult = { SyncResult() },
) : EventLog {
    var syncCount = 0

    override suspend fun sync(wait: Duration): SyncResult {
        syncCount += 1
        return onSync()
    }

    override suspend fun state() = SyncState("", null, 0, lastSyncAt)

    override val changes get() = throw NotImplementedError()

    override suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T = throw NotImplementedError()

    override suspend fun announceWrites() = throw NotImplementedError()

    override suspend fun logExistingRows(collectionId: String) = throw NotImplementedError()

    override suspend fun pendingEvents() = throw NotImplementedError()

    override suspend fun heldBackEvents() = throw NotImplementedError()

    override suspend fun deadLetters() = throw NotImplementedError()

    override suspend fun retryDeadLetter(eventId: String) = throw NotImplementedError()

    override suspend fun discardDeadLetter(eventId: String) = throw NotImplementedError()

    override suspend fun prune() = throw NotImplementedError()

    override suspend fun close() = throw NotImplementedError()
}

@OptIn(ExperimentalCoroutinesApi::class)
class AutoSyncTest {
    /** The wall clock of a test, which starts at 12:07. */
    private class TestClock(private val scope: CoroutineTestScope) {
        private var start = at("12:07:00")

        fun now(): Long = start + scope.currentTime

        fun set(time: Long) {
            start = time - scope.currentTime
        }
    }

    @Test
    fun `finds the next slot`() {
        val cases = listOf(
            Triple("12:14:59", Duration.ZERO, "12:15:00"),
            Triple("12:15:00", Duration.ZERO, "12:30:00"),
            Triple("12:15:00.001", Duration.ZERO, "12:30:00"),
            Triple("12:59:59", Duration.ZERO, "13:00:00"),
            Triple("12:14:00", 2.minutes, "12:17:00"),
            Triple("12:14:00", 17.minutes, "12:17:00"),
            Triple("12:14:00", (-1).minutes, "12:29:00"),
        )
        for ((now, offset, expected) in cases) {
            assertEquals(at(expected), quarters.copy(offset = offset).next(at(now)), "$now with $offset")
        }
        assertFailsWith<IllegalArgumentException> { SyncSlots(Duration.ZERO) }
    }

    @Test
    fun `syncs at the start and then once per slot at the same time on every device`() = runTest {
        val clock = TestClock(this)
        val times = mutableListOf<String>()
        val events = FakeEventLog {
            times += Instant.fromEpochMilliseconds(clock.now()).toString().substring(11, 19)
            SyncResult()
        }
        val first = events.startAutoSync(this, quarters, now = clock::now)
        advanceTimeBy(4.minutes)
        val second = events.startAutoSync(this, quarters, now = clock::now)
        advanceTimeBy(20.minutes)
        assertEquals(listOf("12:07:00", "12:11:00", "12:15:00", "12:15:00", "12:30:00", "12:30:00"), times)
        first.stop()
        second.stop()
        advanceTimeBy(60.minutes)
        assertEquals(6, times.size)
    }

    @Test
    fun `spreads runs over the jitter and never runs twice in a slot`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog()
        val autoSync = events.startAutoSync(this, quarters, jitter = 30.seconds, now = clock::now)
        runCurrent()
        for (slot in 1..20) {
            val late = autoSync.nextRunAt - quarters.next(clock.now())
            assertTrue(late in 0..30_000, "$late ms late")
            advanceTimeBy(autoSync.nextRunAt - clock.now())
            runCurrent()
            assertEquals(1 + slot, events.syncCount)
        }
        autoSync.stop()
    }

    @Test
    fun `syncNow starts a run of its own, a slot does not, and stop cancels both`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog { CompletableDeferred<SyncResult>().await() }
        val autoSync = events.startAutoSync(this, quarters, now = clock::now)
        runCurrent()
        val asked = async { autoSync.syncNow() }
        runCurrent()
        assertEquals(2, events.syncCount)
        advanceTimeBy(10.minutes)
        assertEquals(2, events.syncCount)
        autoSync.stop()
        assertNull(asked.await())
        assertNull(autoSync.syncNow())
    }

    @Test
    fun `waits for the next slot after a failure`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog { throw OfflineException("server down") }
        val errors = mutableListOf<String?>()
        val autoSync = events.startAutoSync(this, quarters, onError = { errors += it.message }, now = clock::now)
        advanceTimeBy(7.minutes)
        assertEquals(1, events.syncCount)
        assertEquals(listOf<String?>("server down"), errors)
        advanceTimeBy(2.minutes)
        assertEquals(2, events.syncCount)
        assertFailsWith<OfflineException> { autoSync.syncNow() }
        autoSync.stop()
    }

    @Test
    fun `is quiet when another process is syncing`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog { throw SyncBusyException() }
        val autoSync = events.startAutoSync(this, quarters, onError = { throw it }, now = clock::now)
        advanceTimeBy(20.minutes)
        assertEquals(2, events.syncCount)
        autoSync.stop()
    }

    @Test
    fun `asks canSync before every run`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog()
        var isSignedIn = false
        val autoSync = events.startAutoSync(this, quarters, canSync = { isSignedIn }, now = clock::now)
        advanceTimeBy(10.minutes)
        assertNull(autoSync.syncNow())
        assertEquals(0, events.syncCount)
        isSignedIn = true
        assertNotNull(autoSync.syncNow())
        autoSync.stop()
    }

    @Test
    fun `catches up on a missed slot after a sleep once`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog()
        val autoSync = events.startAutoSync(this, quarters, now = clock::now)
        runCurrent()
        clock.set(at("14:40:00"))
        autoSync.recheck()
        runCurrent()
        autoSync.recheck()
        runCurrent()
        assertEquals(2, events.syncCount)
        assertEquals(at("14:45:00"), autoSync.nextRunAt)
        clock.set(at("09:01:00"))
        autoSync.recheck()
        runCurrent()
        assertEquals(at("09:15:00"), autoSync.nextRunAt)
        autoSync.stop()
    }

    @Test
    fun `ends with the scope it was started in`() = runTest {
        val clock = TestClock(this)
        val events = FakeEventLog()
        val screen = launch { events.startAutoSync(this, quarters, now = clock::now) }
        advanceTimeBy(20.minutes)
        screen.cancel()
        advanceTimeBy(60.minutes)
        assertEquals(2, events.syncCount)
    }

    @Test
    fun `syncIfDue syncs once per slot however often it is called`() = deviceTest {
        val device = openDevice(MockBackend())
        assertNotNull(device.events.syncIfDue(SyncSlots(1.days)))
        assertNull(device.events.syncIfDue(SyncSlots(1.days)))
    }

    @Test
    fun `syncIfDue keeps devices in the window unless one missed a slot`() = runTest {
        val slot = at("12:00:00")
        suspend fun isDue(minutesIntoSlot: Int, minutesSinceSync: Int?): Boolean {
            val now = slot + minutesIntoSlot * 60_000L
            val events = FakeEventLog(lastSyncAt = minutesSinceSync?.let { now - it * 60_000L })
            return events.syncIfDue(SyncSlots(1.hours), window = 20.minutes, now = { now }) != null
        }
        assertEquals(true, isDue(20, 50), "in the window, synced before the slot")
        assertEquals(false, isDue(20, 10), "in the window, synced since the slot")
        assertEquals(false, isDue(40, 50), "after the window, synced in the previous slot")
        assertEquals(true, isDue(40, 101), "after the window, missed the previous slot too")
        assertEquals(true, isDue(40, null), "after the window, never synced")
        assertEquals(true, isDue(40, -5), "the clock was set back")
    }

    @Test
    fun `syncIfDue does nothing while another process syncs and reports real failures`() = runTest {
        assertNull(FakeEventLog { throw SyncBusyException() }.syncIfDue(quarters))
        assertFailsWith<OfflineException> { FakeEventLog { throw OfflineException() }.syncIfDue(quarters) }
    }
}
