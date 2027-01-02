package io.github.tigawanna.eventlog

import kotlinx.coroutines.CancellationException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

public const val PAYLOAD_TOO_LARGE_CODE: String = "PAYLOAD_TOO_LARGE"
public const val CONFLICT_CODE: String = "CONFLICT"

public data class RetryPolicy(
    /** Answers from the server before an event is dead-lettered. */
    val maxAttempts: Int = 8,
    val baseDelay: Duration = 1.seconds,
    val maxDelay: Duration = 5.minutes,
) {
    internal fun delayAfter(attemptCount: Int): Duration {
        // Doubling further would only overflow.
        val doublings = (attemptCount - 1).coerceIn(0, 30)
        return minOf(maxDelay, baseDelay * (1 shl doublings))
    }
}

internal class PushContext(
    val apply: ApplyContext,
    val clientId: String,
    val send: suspend (List<OutboundEvent>) -> PushResponse,
    val config: EventLogConfig,
    /** Fails when another sync took over. Runs first in every transaction. */
    val assertLock: suspend SqlExecutor.() -> Unit,
    /** Rows that changed because the server refused a local edit of them. */
    val onApplied: (ApplyResult) -> Unit,
)

internal class PushOutcome(val pushed: Int, val deadLettered: Int, val error: Exception?)

private typealias TransactionGroup = List<OutboxEvent>

internal fun OutboxEvent.toOutbound(clientId: String, config: EventLogConfig) = OutboundEvent(
    eventId = eventId,
    collectionId = pending.collectionId,
    type = pending.type,
    key = pending.key,
    payload = pending.payload,
    txId = txId,
    clientId = clientId,
    schemaVersion = pending.schemaVersion,
    baseVersion = if (config.conflictDetection) pending.baseVersion else null,
    timestamp = pending.timestamp,
    previous = if (config.sendPrevious) pending.previous else null,
    compaction = pending.compactedAt != null,
    compactedAt = pending.compactedAt,
)

/** Events written together are neighbours in the queue. */
private fun groupByTransaction(events: List<OutboxEvent>): List<TransactionGroup> {
    val groups = mutableListOf<MutableList<OutboxEvent>>()
    for (event in events) {
        val lastGroup = groups.lastOrNull()
        if (lastGroup != null && lastGroup[0].txId == event.txId) lastGroup += event
        else groups += mutableListOf(event)
    }
    return groups
}

/**
 * Packs whole transactions into requests of about [size] events, and never puts two events of one
 * row in the same request.
 */
private fun packBatches(groups: List<TransactionGroup>, size: Int): List<List<TransactionGroup>> {
    val batches = mutableListOf<List<TransactionGroup>>()
    var batch = mutableListOf<TransactionGroup>()
    var rowsInBatch = mutableSetOf<Pair<String, RowKey>>()
    var eventCount = 0
    for (group in groups) {
        val isFull = eventCount + group.size > size
        if (batch.isNotEmpty() && (isFull || group.any { it.row in rowsInBatch })) {
            batches += batch
            batch = mutableListOf()
            rowsInBatch = mutableSetOf()
            eventCount = 0
        }
        batch += group
        eventCount += group.size
        group.mapTo(rowsInBatch) { it.row }
    }
    if (batch.isNotEmpty()) batches += batch
    return batches
}

/** Drops transactions that wait for a retry, and everything that must stay behind them. */
private fun selectDueGroups(
    events: List<OutboxEvent>,
    blockedRows: MutableSet<Pair<String, RowKey>>,
    now: Long,
): List<TransactionGroup> = groupByTransaction(events).filter { group ->
    val isWaiting = group.any { (it.pending.nextAttemptAt ?: 0) > now }
    val isBlocked = isWaiting || group.any { it.row in blockedRows }
    if (isBlocked) group.mapTo(blockedRows) { it.row }
    !isBlocked
}

private class SendResult(
    val confirmed: List<PushConfirmation> = emptyList(),
    val failed: List<PushFailure> = emptyList(),
    val tooLarge: List<OutboxEvent> = emptyList(),
    val error: Exception? = null,
)

/** Sends one request. On HTTP 413 it is halved, down to a single transaction. */
private suspend fun sendGroups(context: PushContext, groups: List<TransactionGroup>): SendResult {
    val events = groups.flatten()
    try {
        val response = context.send(events.map { it.toOutbound(context.clientId, context.config) })
        return SendResult(response.confirmed, response.failed)
    } catch (error: Exception) {
        if (error is CancellationException) throw error
        if ((error as? HttpStatusException)?.status != 413) return SendResult(error = error)
    }
    if (groups.size == 1) return SendResult(tooLarge = events)
    val middle = (groups.size + 1) / 2
    val first = sendGroups(context, groups.take(middle))
    if (first.error != null) return first
    val second = sendGroups(context, groups.drop(middle))
    return SendResult(
        confirmed = first.confirmed + second.confirmed,
        failed = first.failed + second.failed,
        tooLarge = first.tooLarge + second.tooLarge,
        error = second.error,
    )
}

private suspend fun SqlExecutor.moveToDeadLetters(
    event: OutboxEvent,
    reason: DeadLetterReason,
    message: String,
    code: String?,
    now: Long,
) {
    execute(
        """INSERT INTO es_deadletter(event_id, direction, reason, message, code, failed_at, attempt_count, event)
           VALUES (?, 'outbound', ?, ?, ?, ?, ?, ?)
           ON CONFLICT(event_id) DO UPDATE SET reason = excluded.reason, message = excluded.message,
             code = excluded.code, failed_at = excluded.failed_at""",
        event.eventId,
        reason.sqlName,
        message,
        code,
        now,
        event.pending.attemptCount + 1,
        event.toStoredJson(),
    )
    execute("DELETE FROM es_outbox WHERE event_id = ?", event.eventId)
    // The server never got this version, so an edit that already has its id and waits behind it may
    // not claim to build on it.
    execute(
        """UPDATE es_outbox SET base_version = ?
           WHERE collection_id = ? AND key = ? AND is_synced = 0 AND base_version = ?""",
        event.pending.baseVersion,
        event.pending.collectionId,
        event.pending.key,
        event.eventId,
    )
}

private class RecordedAnswer(val pushed: Int, val deadLettered: Int, val mustStop: Boolean)

/** Stores the server's answer to one request in one transaction. */
private suspend fun recordAnswer(
    context: PushContext,
    sentEvents: List<OutboxEvent>,
    answer: SendResult,
): RecordedAnswer {
    val retry = context.config.retry
    val now = context.config.now()
    val eventById = sentEvents.associateBy { it.eventId }
    val confirmed = answer.confirmed.filter { it.eventId in eventById }
    val failures = answer.failed.filter { it.eventId in eventById }.toMutableList()
    if (answer.error is HttpStatusException) {
        // The server answered, so this counts as an attempt for what it did not confirm.
        val settled = confirmed.map { it.eventId } + failures.map { it.eventId } +
            answer.tooLarge.map { it.eventId }
        for (eventId in eventById.keys - settled.toSet()) {
            failures += PushFailure(eventId, answer.error.message.orEmpty(), retryable = true)
        }
    }

    // An event the server did not mention is still pending. Sending a later event of the same row
    // first would let the older one win when it is sent again.
    val mentionedCount = confirmed.size + failures.size + answer.tooLarge.size
    val isIncomplete = answer.error != null || mentionedCount < sentEvents.size
    var mustStop = isIncomplete
    var deadLettered = 0

    val applied = applyServerEvents(
        context.apply,
        events = emptyList(),
        retry = HeldBackRetry.WithReason(HeldBackReason.PendingLocal),
        before = {
            context.assertLock(this)
            // The transaction can run more than once, so the counts start here.
            mustStop = isIncomplete
            deadLettered = 0
            confirmEvents(confirmed)
            for (failure in failures) {
                val event = eventById.getValue(failure.eventId)
                val attemptCount = event.pending.attemptCount + 1
                if (failure.retryable && attemptCount < retry.maxAttempts) {
                    execute(
                        """UPDATE es_outbox SET attempt_count = ?, next_attempt_at = ?, last_error = ?
                           WHERE event_id = ?""",
                        attemptCount,
                        now + retry.delayAfter(attemptCount).inWholeMilliseconds,
                        failure.message,
                        event.eventId,
                    )
                    mustStop = true
                    continue
                }
                var reason = DeadLetterReason.Rejected
                if (failure.retryable) reason = DeadLetterReason.MaxAttemptsExceeded
                else if (failure.code == CONFLICT_CODE) reason = DeadLetterReason.Conflict
                moveToDeadLetters(event, reason, failure.message, failure.code, now)
                deadLettered += 1
            }
            for (event in answer.tooLarge) {
                val message = "The server refused this transaction as too large."
                moveToDeadLetters(event, DeadLetterReason.Rejected, message, PAYLOAD_TOO_LARGE_CODE, now)
                deadLettered += 1
            }
        },
    )
    context.onApplied(applied)
    return RecordedAnswer(confirmed.size, deadLettered, mustStop)
}

/**
 * Sends everything that is due, oldest first. Edits made meanwhile are left for the next time: an
 * app that writes faster than it can send would otherwise never see the end of a sync.
 */
internal suspend fun pushPending(context: PushContext): PushOutcome {
    val database = context.apply.database
    var pushed = 0
    var deadLettered = 0
    val blockedRows = mutableSetOf<Pair<String, RowKey>>()
    val upTo = database.execute("SELECT MAX(local_seq) AS local_seq FROM es_outbox")[0].longOrNull("local_seq") ?: 0
    var afterLocalSeq = 0L
    while (true) {
        val queued = database.transaction {
            context.assertLock(this)
            takeQueueWindow(afterLocalSeq, upTo, context.config.conflictDetection)
        }
        if (queued.isEmpty()) return PushOutcome(pushed, deadLettered, error = null)
        afterLocalSeq = queued.last().localSeq
        val dueGroups = selectDueGroups(queued, blockedRows, context.config.now())
        for (batch in packBatches(dueGroups, context.config.batchSize)) {
            val events = batch.flatten()
            val answer = sendGroups(context, batch)
            val recorded = recordAnswer(context, events, answer)
            pushed += recorded.pushed
            deadLettered += recorded.deadLettered
            if (recorded.mustStop) return PushOutcome(pushed, deadLettered, answer.error)
            if (recorded.deadLettered > 0) {
                // Later events of the refused rows now build on another version. Read them again.
                afterLocalSeq = events.last().localSeq
                break
            }
        }
    }
}
