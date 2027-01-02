package io.github.tigawanna.eventlog

import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull

class OfflineException(message: String = "offline") : Exception(message)

/** The in-memory server of `event-sourced-collection`, with the same answers. */
open class MockBackend(
    var backendId: String? = null,
    private val pageSize: Int = Int.MAX_VALUE,
    /** Return `null` to accept an event. */
    var reject: MockBackend.(OutboundEvent) -> PushFailure? = { null },
) : SyncTransport {
    val events = mutableListOf<ServerEvent>()
    val batches = mutableListOf<List<OutboundEvent>>()
    var pullCalls = 0
    private var failingPushes = 0

    fun failNextPushes(count: Int) {
        failingPushes = count
    }

    private fun append(event: ServerEvent): ServerEvent {
        events.find { it.eventId == event.eventId }?.let { return it }
        val globalSeq = events.size + 1L
        return event.copy(globalSeq = globalSeq, cursor = "$globalSeq").also { events += it }
    }

    override suspend fun push(events: List<OutboundEvent>): PushResponse = synchronized(this) {
        batches += events
        if (failingPushes > 0) {
            failingPushes -= 1
            throw OfflineException("mock transport failure")
        }
        val confirmed = mutableListOf<PushConfirmation>()
        val failed = mutableListOf<PushFailure>()
        for (event in events) {
            val failure = reject(event)
            if (failure != null) {
                failed += failure
                continue
            }
            val stored = append(
                ServerEvent(
                    globalSeq = 0,
                    eventId = event.eventId,
                    collectionId = event.collectionId,
                    type = event.type,
                    key = event.key,
                    payload = event.payload,
                    previous = event.previous,
                    txId = event.txId,
                    clientId = event.clientId,
                    schemaVersion = event.schemaVersion,
                    timestamp = event.timestamp,
                ),
            )
            confirmed += PushConfirmation(stored.eventId, stored.globalSeq)
        }
        PushResponse(confirmed, failed)
    }

    override suspend fun pull(since: Long): PullResponse = synchronized(this) {
        pullCalls += 1
        val newer = events.filter { it.globalSeq > since }
        val page = newer.take(pageSize)
        PullResponse(page, page.lastOrNull()?.cursor ?: "$since", page.size < newer.size, backendId)
    }

    /** An event of another device. */
    fun seed(
        collectionId: String,
        key: String,
        payload: String,
        type: MutationType = MutationType.Insert,
        schemaVersion: Int? = null,
    ): ServerEvent = append(
        ServerEvent(
            globalSeq = 0,
            eventId = "mock-${events.size + 1}",
            collectionId = collectionId,
            type = type,
            key = RowKey(key),
            payload = json(payload),
            schemaVersion = schemaVersion,
        ),
    )

    fun titles(): List<String?> = events.map { it.payload.text("title") }
}

/** Refuses edits that were not made on top of the newest accepted one. */
fun conflictCheckingBackend() = MockBackend(
    reject = { event ->
        val isKnown = events.any { it.eventId == event.eventId }
        val head = events.lastOrNull { it.key == event.key }
        if (isKnown || head?.eventId == event.baseVersion) null
        else PushFailure(event.eventId, "stale base", CONFLICT_CODE, retryable = false)
    },
)

/** A server whose next answer can be replaced, for example by an outage. */
class Interceptor(
    private val backend: SyncTransport,
    var onPush: suspend SyncTransport.(List<OutboundEvent>) -> PushResponse = { push(it) },
    var onPull: suspend SyncTransport.(Long) -> PullResponse = { pull(it) },
) : SyncTransport {
    override suspend fun push(events: List<OutboundEvent>): PushResponse = backend.onPush(events)

    override suspend fun pull(since: Long): PullResponse = backend.onPull(since)
}

fun json(text: String): JsonObject = SyncJson.decodeFromString(JsonObject.serializer(), text)

fun JsonObject.text(field: String): String? = (get(field) as? JsonPrimitive)?.contentOrNull
