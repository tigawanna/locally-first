import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import java.io.File
import java.io.IOException
import kotlin.random.Random
import kotlin.system.exitProcess
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.*

/** An in-memory sync server that can refuse, lose answers and go offline. */
class FakeServer(private val strict: Boolean = false) : SyncTransport {
    val events = mutableListOf<JsonObject>()
    var backendId = "server-1"
    var loseAnswer = false
    var refusePush = false
    var cutOffAfterPush = false
    var acceptOnly: Int? = null
    var isInvalid: (JsonObject) -> Boolean = { false }
    var duringPush: (suspend () -> Unit)? = null
    private var isCutOff = false

    fun recover() {
        loseAnswer = false; refusePush = false; cutOffAfterPush = false
        acceptOnly = null; duringPush = null; isCutOff = false
    }

    override suspend fun push(events: List<JsonObject>): JsonObject {
        if (refusePush) { refusePush = false; throw IOException("refused") }
        val confirmed = mutableListOf<JsonObject>()
        val failed = mutableListOf<JsonObject>()
        events.forEachIndexed { index, event ->
            val limit = acceptOnly
            if (limit != null && index >= limit) {
                failed += buildJsonObject { put("eventId", event["eventId"]!!); put("retryable", true) }
                return@forEachIndexed
            }
            val known = this.events.firstOrNull { it["eventId"] == event["eventId"] }
            val head = this.events.lastOrNull { it["key"] == event["key"] }
            val base = event["baseVersion"]!!
            if (known == null && strict && base !is JsonNull && head?.get("eventId") != base) {
                failed += buildJsonObject {
                    put("eventId", event["eventId"]!!); put("code", "CONFLICT"); put("retryable", false)
                }
                return@forEachIndexed
            }
            if (known == null && isInvalid(event.getValue("payload").jsonObject)) {
                failed += buildJsonObject { put("eventId", event["eventId"]!!); put("retryable", false) }
                return@forEachIndexed
            }
            val stored = known ?: JsonObject(event - "clientId" + ("globalSeq" to JsonPrimitive(this.events.size + 1)))
            if (known == null) this.events += stored
            confirmed += buildJsonObject { put("eventId", stored["eventId"]!!); put("globalSeq", stored["globalSeq"]!!) }
        }
        duringPush?.invoke()
        duringPush = null
        isCutOff = cutOffAfterPush
        if (loseAnswer) { loseAnswer = false; throw IOException("answer lost") }
        return buildJsonObject { put("confirmed", JsonArray(confirmed)); put("failed", JsonArray(failed)) }
    }

    override suspend fun pull(since: Long): JsonObject {
        if (isCutOff) throw IOException("offline")
        val rest = events.filter { it["globalSeq"]!!.jsonPrimitive.long > since }
        return buildJsonObject {
            put("events", JsonArray(rest.take(2))); put("hasMore", rest.size > 2); put("backendId", backendId)
        }
    }
}

var failures = 0
fun check(name: String, actual: Any?, expected: Any?) {
    val ok = actual == expected
    if (!ok) failures++
    println(if (ok) "ok   $name" else "FAIL $name: $actual, expected $expected")
}

suspend fun trySync(store: EventStore) = try { store.sync() } catch (_: IOException) {}

fun main(): Unit = runBlocking {
    val schema = File("../schema.sql").readText()
    val driver = BundledSQLiteDriver()
    val open = { server: FakeServer -> EventStore(driver.open(":memory:"), server, schema) }
    fun note(title: String, color: String? = null) = buildJsonObject { put("title", title); color?.let { put("color", it) } }

    var server = FakeServer()
    var a = open(server)
    val b = open(server)
    a.put("notes", "a", note("old", "blue"))
    server.duringPush = { a.put("notes", "a", note("new", "blue")) }
    a.sync()
    check("edit during a push stays", a.readAll("notes")["a"], note("new", "blue"))
    b.sync()
    check("and reaches the other device", b.readAll("notes")["a"], note("new", "blue"))
    a.put("notes", "a", note("new")); a.sync(); b.sync()
    check("a removed field is gone everywhere", b.readAll("notes")["a"], note("new"))
    a.remove("notes", "a"); a.sync(); b.sync()
    check("a delete arrives", b.readAll("notes").size, 0)
    a.put("notes", "p", note("from a")); a.sync(); b.sync()
    b.put("notes", "p", note("edited by b")); b.remove("notes", "p"); b.sync(); a.sync()
    check("so does a delete of a row the other device wrote", a.readAll("notes").size, 0)

    server = FakeServer(strict = true)
    a = open(server)
    a.put("notes", "a", note("zero")); a.sync()
    a.put("notes", "a", note("one"))
    server.loseAnswer = true
    trySync(a)
    a.put("notes", "a", note("two")); a.sync()
    check("edit after a lost answer stays", a.readAll("notes")["a"], note("two"))
    check("and does not conflict with itself", server.events.last()["payload"], note("two"))
    server.isInvalid = { it["title"]?.jsonPrimitive?.content == "invalid" }
    a.put("notes", "a", note("invalid"))
    server.duringPush = { a.put("notes", "a", note("valid")) }
    a.sync(); a.sync()
    check("edit during a rejection arrives", server.events.last()["payload"], note("valid"))
    a.put("notes", "a", note("invalid"))
    a.write(listOf(Edit("notes", "a", note("valid again")), Edit("notes", "b", note("other row"))))
    a.sync()
    val newest = server.events.last { it["key"]!!.jsonPrimitive.content == "a" }
    check("so does an edit queued behind it", newest["payload"], note("valid again"))
    server.backendId = "other"
    a.put("notes", "a", note("three"))
    val before = server.events.size
    val refused = try { a.sync(); false } catch (_: BackendMismatchException) { true }
    check("another server gets nothing", refused to server.events.size, true to before)

    var bad = 0
    val runs = 2500
    for (seed in 1..runs) {
        val random = Random(seed)
        val shared = FakeServer(strict = seed % 2 == 0)
        val devices = listOf(open(shared), open(shared))
        val log = mutableListOf<String>()
        repeat(14) { step ->
            val which = random.nextInt(2)
            val device = devices[which]
            // Each device owns its own rows, so every edit must survive.
            val key = "$which-${random.nextInt(2)}"
            val hasExtra = random.nextBoolean()
            val row = buildJsonObject { put("step", step); if (hasExtra) put("extra", step) }
            val action = random.nextInt(8)
            when {
                action < 3 -> device.put("notes", key, row)
                action == 3 -> device.remove("notes", key)
                action == 4 -> device.write(listOf(Edit("notes", "$which-0", row), Edit("notes", "$which-1", row)))
                else -> {
                    shared.loseAnswer = action == 5
                    shared.refusePush = action == 6
                    if (action == 7) shared.acceptOnly = random.nextInt(2)
                    shared.cutOffAfterPush = random.nextInt(3) == 0
                    if (random.nextInt(3) == 0) shared.duringPush = { device.put("notes", key, row) }
                    trySync(device)
                    shared.recover()
                }
            }
            log += "$which:$action:$key"
        }
        val owed = devices.flatMapIndexed { i, d -> d.readAll("notes").filterKeys { it.startsWith("$i-") }.toList() }.toMap()
        repeat(3) { devices.forEach { it.sync() } }
        val wrong = devices.map { it.readAll("notes") }.firstOrNull { it != owed }
        if (wrong != null && ++bad <= 1) println("seed $seed $log\n  device shows $wrong, owed $owed")
    }
    check("$runs random histories, failures", bad, 0)
    if (failures > 0) exitProcess(1)
}
