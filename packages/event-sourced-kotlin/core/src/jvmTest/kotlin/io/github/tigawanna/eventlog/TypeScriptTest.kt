package io.github.tigawanna.eventlog

import kotlinx.coroutines.future.await
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.put
import org.junit.Assume.assumeTrue
import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

private val packages = File("../..").canonicalFile

/** Needs `vp install` in the repository. Without it, these tests are skipped. */
private val tsx = packages.resolve("event-sourced-sqlite/node_modules/tsx/dist/cli.mjs")

private val typeScriptTables = json("""{"lists":{},"todos":{"columns":{"list_id":{"field":"listId"}}}}""")

/** The server and the device of `device-server.ts`. */
private class TypeScript : SyncTransport, AutoCloseable {
    private val process = ProcessBuilder("node", "$tsx", File("src/jvmTest/typescript/device-server.ts").absolutePath)
        .redirectError(ProcessBuilder.Redirect.INHERIT)
        .start()
    private val address = "http://127.0.0.1:${process.inputStream.bufferedReader().readLine()}"
    private val client = HttpClient.newHttpClient()

    suspend fun call(command: String, body: JsonElement = json("{}")): JsonElement {
        val request = HttpRequest.newBuilder(URI("$address/$command"))
            .POST(HttpRequest.BodyPublishers.ofString("$body"))
            .build()
        val response = client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
        check(response.statusCode() == 200) { response.body() }
        return SyncJson.parseToJsonElement(response.body())
    }

    override suspend fun push(events: List<OutboundEvent>): PushResponse =
        SyncJson.decodeFromJsonElement(call("push", SyncJson.encodeToJsonElement(events)))

    override suspend fun pull(since: Long): PullResponse =
        SyncJson.decodeFromJsonElement(call("pull", buildJsonObject { put("since", since) }))

    suspend fun open(path: String) = call(
        "open",
        buildJsonObject {
            put("path", path)
            put("schema", appTables.joinToString(";"))
            put("tables", typeScriptTables)
        },
    )

    suspend fun run(sql: String): JsonArray = call("run", buildJsonObject { put("sql", sql) }) as JsonArray

    override fun close() {
        process.outputStream.close()
        process.waitFor()
    }
}

/** Compares as text, so that both languages read the values the same way. */
private const val ROWS = """SELECT id, list_id, title, done, quote(rank) AS rank, typeof(rank) AS type, tags
    FROM todos ORDER BY id"""

private const val SCHEMA = "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"

class TypeScriptTest {
    private fun typeScriptTest(test: suspend TestScope.(TypeScript) -> Unit) {
        assumeTrue("the TypeScript packages are not installed", tsx.exists())
        TypeScript().use { typeScript -> deviceTest { test(typeScript) } }
    }

    private fun List<SqlRow>.asText(): List<Map<String, String>> =
        map { row -> row.toMap().mapValues { (_, value) -> "$value" } }

    private fun JsonArray.asText(): List<Map<String, String>> =
        map { row -> (row as Map<*, *>).entries.associate { "${it.key}" to "${it.value}".unquoted() } }

    private fun String.unquoted(): String =
        if (startsWith('"')) SyncJson.decodeFromString<String>(this) else this

    @Test
    fun `a Kotlin and a TypeScript device end up with the same rows`() = typeScriptTest { typeScript ->
        val device = openDevice(typeScript)
        typeScript.open(createFile())
        val random = Random(7)
        val titles = listOf("plain", "it''s", "\"quoted\" \\ back", "emoji 👩🏽‍🚀 é ẞ", "line\nbreak", "", "\$.p")
        val ranks = listOf("NULL", "0", "-7", "1.5", "1e300", "9007199254740991", "0.1")
        // As `JSON.stringify` writes them. Other spellings stay as they are on the device that wrote them.
        val tags = listOf("NULL", "'[]'", """'{"a":[1,2.5,null,true],"é":"ü"}'""", "'\"text\"'")
        for (round in 1..25) {
            for (run in listOf<suspend (String) -> Any?>({ device.run(it) }, { typeScript.run(it) })) {
                val key = "t${random.nextInt(8)}"
                if (random.nextInt(5) == 0) {
                    run("DELETE FROM todos WHERE id = '$key'")
                    continue
                }
                run("INSERT OR IGNORE INTO lists VALUES ('l${random.nextInt(3)}', 'list')")
                run(
                    """INSERT INTO todos VALUES ('$key', (SELECT MIN(id) FROM lists), '${titles.random(random)}',
                         ${random.nextInt(2)}, ${ranks.random(random)}, ${tags.random(random)})
                       ON CONFLICT(id) DO UPDATE SET title = excluded.title, done = excluded.done,
                         rank = excluded.rank, tags = excluded.tags""",
                )
            }
            if (random.nextBoolean()) device.events.sync()
            if (random.nextBoolean()) typeScript.call("sync")
        }
        repeat(2) {
            device.events.sync()
            typeScript.call("sync")
        }
        val rows = device.run(ROWS).asText()
        assertNotEquals(emptyList(), rows)
        assertEquals(typeScript.run(ROWS).asText(), rows)
        assertEquals(emptyList(), device.queue())
        assertEquals(emptyList(), device.events.heldBackEvents())
    }

    @Test
    fun `either language opens the file of the other without changing it`() = typeScriptTest { typeScript ->
        val path = createFile()
        typeScript.open(path)
        typeScript.run("INSERT INTO todos(id, title) VALUES ('t1', 'sent')")
        typeScript.call("sync")
        typeScript.run("INSERT INTO todos(id, title, tags) VALUES ('t2', 'unsent', '[1]')")
        typeScript.run("UPDATE todos SET done = 1 WHERE id = 't1'")
        val schema = typeScript.run(SCHEMA).asText()
        val version = typeScript.run("PRAGMA schema_version").asText()
        val state = typeScript.run("SELECT * FROM es_syncmeta").asText()
        typeScript.call("close")

        val database = connect(path)
        val device = openDevice(typeScript, database)
        assertEquals(schema, device.run(SCHEMA).asText())
        assertEquals(version, device.run("PRAGMA schema_version").asText())
        assertEquals(state, device.run("SELECT * FROM es_syncmeta").asText())
        assertEquals(listOf("insert:t2", "update:t1"), device.queue())
        device.events.sync()
        device.addTodo("t3", "from Kotlin")
        device.events.close()

        typeScript.open(path)
        assertEquals(version, typeScript.run("PRAGMA schema_version").asText())
        typeScript.call("sync")
        val server = typeScript.pull(0).events
        assertEquals(listOf("insert:t1", "insert:t2", "update:t1", "insert:t3"), server.map { "${it.type.sqlName}:${it.key}" })
        assertEquals(1, server.map { it.clientId }.distinct().size)
        assertEquals(emptyList(), typeScript.run("SELECT * FROM es_outbox WHERE is_synced = 0").toList())
    }
}
