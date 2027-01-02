package io.github.tigawanna.eventlog

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.plus
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * Fixed times at which every device syncs: multiples of [every] since the Unix epoch, which are the
 * same moments in every time zone. A server that sleeps when idle then wakes up once for all devices.
 */
public data class SyncSlots(
    /** `15.minutes` means :00, :15, :30 and :45. */
    val every: Duration,
    /** Moves every slot by this much. */
    val offset: Duration = Duration.ZERO,
) {
    init {
        require(every >= 1.milliseconds) { "Sync slots need `every` of at least a millisecond." }
    }

    /** The newest slot at or before [now], in milliseconds since the epoch. */
    public fun current(now: Long = currentTimeMillis()): Long {
        val length = every.inWholeMilliseconds
        val shift = offset.inWholeMilliseconds % length
        return (now - shift).floorDiv(length) * length + shift
    }

    /** The first slot after [now]. */
    public fun next(now: Long = currentTimeMillis()): Long = current(now) + every.inWholeMilliseconds
}

/** Timers of a sleeping device fire late, so the clock is compared at least this often. */
private val LONGEST_TIMER = 1.minutes

/** A running schedule, made by [startAutoSync]. */
public class AutoSync internal constructor(
    private val events: EventLog,
    parentScope: CoroutineScope,
    private val slots: SyncSlots,
    private val jitter: Duration,
    private val canSync: suspend () -> Boolean,
    private val onResult: (SyncResult) -> Unit,
    private val onError: (Exception) -> Unit,
    private val now: () -> Long,
) {
    private val scope = parentScope + SupervisorJob(parentScope.coroutineContext.job)
    private val recheckRequests = Channel<Unit>(Channel.CONFLATED)
    private val runningCount = MutableStateFlow(0)
    private val runAt = MutableStateFlow(pickRunTime())

    /** When the next run is planned, in milliseconds since the epoch. */
    public val nextRunAt: Long get() = runAt.value

    init {
        runInBackground()
        scope.launch {
            while (true) {
                val untilRun = (runAt.value - now()).milliseconds
                withTimeoutOrNull(minOf(untilRun, LONGEST_TIMER)) { recheckRequests.receive() }
                if (now() >= runAt.value) {
                    runAt.value = pickRunTime()
                    runInBackground()
                } else if ((runAt.value - now()).milliseconds > slots.every + jitter) {
                    // The clock was set back.
                    runAt.value = pickRunTime()
                }
            }
        }
    }

    private fun pickRunTime(): Long =
        slots.next(now()) + Random.nextLong(jitter.inWholeMilliseconds.coerceAtLeast(0) + 1)

    private suspend fun syncWhenAllowed(wait: Duration): SyncResult? {
        if (!canSync()) return null
        val result = events.sync(wait)
        onResult(result)
        result.pushError?.let(onError)
        return result
    }

    private fun start(wait: Duration): Deferred<SyncResult?> {
        runningCount.update { it + 1 }
        val run = scope.async { syncWhenAllowed(wait) }
        run.invokeOnCompletion { runningCount.update { it - 1 } }
        return run
    }

    private fun runInBackground() {
        if (runningCount.value > 0) return
        val run = start(wait = Duration.ZERO)
        scope.launch {
            try {
                run.await()
            } catch (error: CancellationException) {
                throw error
            } catch (_: SyncBusyException) {
                // Another process is syncing this file, which is just as good.
            } catch (error: Exception) {
                onError(error)
            }
        }
    }

    /**
     * Does not wait for a slot, and sends everything written before the call. `null` when `canSync`
     * says no or the schedule was stopped.
     */
    public suspend fun syncNow(): SyncResult? {
        try {
            return start(wait = 30.seconds).await()
        } catch (_: CancellationException) {
            currentCoroutineContext().ensureActive()
            return null
        }
    }

    /**
     * Runs a slot that passed while the app was asleep. Call it when the app comes to the
     * foreground, because timers do not run while the phone sleeps.
     */
    public fun recheck() {
        recheckRequests.trySend(Unit)
    }

    /** Stops the schedule and a running sync. Call it before `events.close()`. */
    public suspend fun stop() {
        scope.coroutineContext.job.cancelAndJoin()
    }
}

/**
 * Syncs once at the start and then at every slot, until [scope] ends. Edits wait for the next slot,
 * and so does the retry of a failed sync.
 *
 * @param jitter Starts each run up to this long after its slot, so devices do not all arrive at once.
 * @param canSync Checked before every run, for example whether someone is signed in.
 */
public fun EventLog.startAutoSync(
    scope: CoroutineScope,
    slots: SyncSlots,
    jitter: Duration = Duration.ZERO,
    canSync: suspend () -> Boolean = { true },
    onResult: (SyncResult) -> Unit = {},
    onError: (Exception) -> Unit = {},
    now: () -> Long = ::currentTimeMillis,
): AutoSync = AutoSync(this, scope, slots, jitter, canSync, onResult, onError, now)

/**
 * For background work such as a `CoroutineWorker`, which the system starts whenever it likes: syncs
 * unless this device already did since the last slot. Returns `null` when it is not due, or when
 * another process is syncing right now.
 *
 * @param window Only syncs this soon after a slot. Without one, the devices spread over the whole
 *   time between slots. A device that missed the previous slot too syncs at any time: some phones run
 *   background work so rarely that it might never hit the window.
 */
public suspend fun EventLog.syncIfDue(
    slots: SyncSlots,
    window: Duration = Duration.INFINITE,
    wait: Duration = Duration.ZERO,
    now: () -> Long = ::currentTimeMillis,
): SyncResult? {
    val time = now()
    val slot = slots.current(time)
    val lastSyncAt = state().lastSyncAt
    val isInWindow = (time - slot).milliseconds <= window
    val oldestAllowed = if (isInWindow) slot else slot - slots.every.inWholeMilliseconds
    // A time in the future means that the clock was set back.
    if (lastSyncAt != null && lastSyncAt in oldestAllowed..time) return null
    return try {
        sync(wait)
    } catch (_: SyncBusyException) {
        null
    }
}
