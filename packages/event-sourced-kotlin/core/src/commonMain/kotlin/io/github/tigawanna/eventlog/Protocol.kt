package io.github.tigawanna.eventlog

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject

/** What is sent and received. The same JSON as `event-sourced-collection` and `event-sourced-sqlite`. */
@Serializable
public enum class MutationType(internal val sqlName: String) {
    @SerialName("insert")
    Insert("insert"),

    @SerialName("update")
    Update("update"),

    @SerialName("delete")
    Delete("delete"),
    ;

    internal companion object {
        fun fromSql(name: String): MutationType = entries.first { it.sqlName == name }
    }
}

/** A local change on its way to the server. `payload` is the whole row after the change. */
@Serializable
public data class OutboundEvent(
    val eventId: String,
    val collectionId: String,
    val type: MutationType,
    val key: RowKey,
    val payload: JsonObject,
    val txId: String,
    val clientId: String,
    val schemaVersion: Int,
    /** `null` unless conflict detection is on. Always part of the JSON. */
    val baseVersion: String?,
    val timestamp: Long,
    val previous: JsonObject? = null,
    val compaction: Boolean = false,
    val compactedAt: Long? = null,
)

/** A change the server has accepted, in the order of `globalSeq`. */
@Serializable
public data class ServerEvent(
    val globalSeq: Long,
    val eventId: String,
    val collectionId: String,
    val type: MutationType,
    val key: RowKey,
    val payload: JsonObject = JsonObject(emptyMap()),
    val previous: JsonObject? = null,
    val txId: String? = null,
    val clientId: String? = null,
    val schemaVersion: Int? = null,
    val timestamp: Long = 0,
    val cursor: String = "",
)

@Serializable
public data class PushConfirmation(val eventId: String, val globalSeq: Long)

@Serializable
public data class PushFailure(
    val eventId: String,
    val message: String = "",
    /** `CONFLICT` marks an edit of an outdated row. */
    val code: String? = null,
    val retryable: Boolean = false,
)

@Serializable
public data class PushResponse(
    val confirmed: List<PushConfirmation>,
    val failed: List<PushFailure> = emptyList(),
    val backendId: String? = null,
)

@Serializable
public data class PullResponse(
    val events: List<ServerEvent>,
    val cursor: String = "",
    val hasMore: Boolean = false,
    val backendId: String? = null,
)

/** Your two requests to the server. Cancelling a sync cancels the one that is running. */
public interface SyncTransport {
    /**
     * Sends events that belong in the log in this order. Throw [HttpStatusException] when the
     * server answered with an error, and anything else when it could not be reached.
     */
    public suspend fun push(events: List<OutboundEvent>): PushResponse

    /** Events strictly after `since`, oldest first. */
    public suspend fun pull(since: Long): PullResponse
}

/** Reads and writes the types above as the server expects them. */
public val SyncJson: Json = Json {
    ignoreUnknownKeys = true
    coerceInputValues = true
}
