package io.github.tigawanna.eventlog

import kotlin.test.Test
import kotlin.test.assertEquals

class ProtocolTest {
    @Test
    fun `an event is written as the server expects it`() {
        val event = OutboundEvent(
            eventId = "e1",
            collectionId = "todos",
            type = MutationType.Insert,
            key = RowKey(7),
            payload = json("""{"id":7}"""),
            txId = "x1",
            clientId = "c1",
            schemaVersion = 1,
            baseVersion = null,
            timestamp = 5,
        )
        assertEquals(
            """{"eventId":"e1","collectionId":"todos","type":"insert","key":7,"payload":{"id":7},""" +
                """"txId":"x1","clientId":"c1","schemaVersion":1,"baseVersion":null,"timestamp":5}""",
            SyncJson.encodeToString(OutboundEvent.serializer(), event),
        )
    }

    @Test
    fun `an answer may hold unknown fields and leave out optional ones`() {
        val answer = SyncJson.decodeFromString(
            PullResponse.serializer(),
            """{"events":[{"globalSeq":3,"eventId":"e","collectionId":"todos","type":"delete","key":"a",
                "payload":null,"schemaVersion":null,"extra":{"x":1}}],"cursor":"3","hasMore":false}""",
        )
        assertEquals(json("{}"), answer.events.single().payload)
        val refused = SyncJson.decodeFromString(
            PushResponse.serializer(),
            """{"confirmed":[],"failed":[{"eventId":"e","message":"no"}]}""",
        )
        assertEquals(PushFailure("e", "no"), refused.failed.single())
    }

    @Test
    fun `a number names the same key however it is written`() {
        val keys = listOf("1", "1.0", "1e0").map { SyncJson.decodeFromString(RowKeySerializer, it) }
        assertEquals(setOf(RowKey(1)), keys.toSet())
        assertEquals("1.5", SyncJson.decodeFromString(RowKeySerializer, "1.5").toString())
    }
}
