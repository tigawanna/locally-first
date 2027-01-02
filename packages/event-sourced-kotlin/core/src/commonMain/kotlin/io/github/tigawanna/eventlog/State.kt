package io.github.tigawanna.eventlog

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject

/** The keys of the rows one commit changed, by collection. */
public data class CommittedChanges(
    val origin: Origin,
    val collections: Map<String, List<RowKey>>,
) {
    public enum class Origin { Local, Remote }
}

/** A local change the server has not confirmed. */
@Serializable
public data class PendingEvent(
    /** Given when the event is about to be sent for the first time. */
    val eventId: String?,
    val collectionId: String,
    val type: MutationType,
    val key: RowKey,
    val payload: JsonObject,
    val previous: JsonObject?,
    val txId: String?,
    val schemaVersion: Int,
    val baseVersion: String?,
    val timestamp: Long,
    val localSeq: Long,
    val attemptCount: Int,
    val nextAttemptAt: Long?,
    val lastError: String?,
    val compactedAt: Long?,
)

public enum class DeadLetterDirection(internal val sqlName: String) {
    Outbound("outbound"),
    Inbound("inbound"),
}

public enum class DeadLetterReason(internal val sqlName: String) {
    Rejected("rejected"),

    /** The edit was made on top of an outdated row. */
    Conflict("conflict"),
    MaxAttemptsExceeded("maxAttemptsExceeded"),

    /** `upcast` failed for a pulled event. */
    ReplayFailed("replayFailed"),
}

/** An event that will not make progress by itself. */
public data class DeadLetter(
    val eventId: String,
    val direction: DeadLetterDirection,
    val reason: DeadLetterReason,
    val message: String,
    val code: String?,
    val failedAt: Long,
    val attemptCount: Int,
    val collectionId: String,
    val type: MutationType,
    val key: RowKey,
    val payload: JsonObject,
    val previous: JsonObject?,
    val baseVersion: String?,
    val timestamp: Long,
    val globalSeq: Long?,
)

/** Why a pulled event is stored but not applied yet. */
public enum class HeldBackReason(internal val sqlName: String) {
    /** The row has a local edit the server has not confirmed. */
    PendingLocal("pendingLocal"),
    UnknownCollection("unknownCollection"),

    /** Written by a newer version of the app. */
    NewerSchema("newerSchema"),

    /** SQLite refused the row, for example because its parent has not arrived. */
    Constraint("constraint"),
}

public data class HeldBackEvent(
    val reason: HeldBackReason,
    /** What SQLite said, for [HeldBackReason.Constraint]. */
    val message: String?,
    val event: ServerEvent,
)

public data class SyncResult(
    /** Events the server confirmed. */
    val pushed: Int = 0,
    /** Events received from the server, own echoes included. */
    val pulled: Int = 0,
    /** Rows changed by pulled events. */
    val applied: Int = 0,
    /** Pulled events that wait: see [EventLog.heldBackEvents]. */
    val heldBack: Int = 0,
    val deadLettered: Int = 0,
    /** A push that could not reach the server. The pull still ran. */
    val pushError: Exception? = null,
)

public data class PruneResult(val events: Int, val deletedRows: Int)

public data class SyncState(
    val clientId: String,
    val backendId: String?,
    val pullCursor: Long,
    val lastSyncAt: Long?,
)
