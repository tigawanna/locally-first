package io.github.tigawanna.eventlog

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes

private val POLL_INTERVAL = 100.milliseconds

/**
 * Lets one sync of a database file run at a time, also when two processes have it open. The lock is
 * a row with an expiry time, so a process that was killed blocks others for a short while only.
 */
internal class SyncLock(private val owner: String, private val expiresAfter: Duration) {
    /** Fails when another sync took over, and extends the lock otherwise. */
    suspend fun assertHeld(executor: SqlExecutor) {
        val held = executor.execute(
            "UPDATE es_syncmeta SET lock_until = ? WHERE id = 1 AND lock_owner = ? RETURNING 1",
            currentTimeMillis() + expiresAfter.inWholeMilliseconds,
            owner,
        )
        if (held.isEmpty()) throw SyncLockLostException()
    }
}

/**
 * Runs [work] while holding the lock.
 *
 * @param expiresAfter How long a sync that shows no sign of life keeps others out.
 * @param wait How long to wait for another sync to finish.
 */
internal suspend fun <T> EventLogDatabase.withSyncLock(
    expiresAfter: Duration,
    wait: Duration,
    work: suspend (SyncLock) -> T,
): T {
    val owner = createId()
    val lock = SyncLock(owner, expiresAfter)
    try {
        val deadline = currentTimeMillis() + wait.inWholeMilliseconds
        while (!takeLock(owner, expiresAfter)) {
            if (currentTimeMillis() >= deadline) throw SyncBusyException()
            delay(minOf(POLL_INTERVAL, expiresAfter))
        }
        return coroutineScope {
            // Waiting for the server can take longer than the lock lasts.
            val heartbeat = launch {
                while (true) {
                    delay(expiresAfter / 3)
                    try {
                        transaction { lock.assertHeld(this) }
                    } catch (error: CancellationException) {
                        throw error
                    } catch (_: Exception) {
                        // The next commit of this sync finds out and stops.
                    }
                }
            }
            try {
                work(lock)
            } finally {
                withContext(NonCancellable) { heartbeat.cancelAndJoin() }
            }
        }
    } finally {
        // Also when this was cancelled right after the lock was taken.
        withContext(NonCancellable) {
            transaction {
                execute("UPDATE es_syncmeta SET lock_owner = NULL WHERE id = 1 AND lock_owner = ?", owner)
            }
        }
    }
}

private suspend fun EventLogDatabase.takeLock(owner: String, expiresAfter: Duration): Boolean {
    val now = currentTimeMillis()
    val taken = transaction {
        execute(
            // An expiry far in the future means that the clock was set back.
            """UPDATE es_syncmeta SET lock_owner = ?, lock_until = ?
               WHERE id = 1 AND (lock_owner IS NULL OR lock_until < ? OR lock_until > ?) RETURNING 1""",
            owner,
            now + expiresAfter.inWholeMilliseconds,
            now,
            now + 10.minutes.inWholeMilliseconds,
        )
    }
    return taken.isNotEmpty()
}
