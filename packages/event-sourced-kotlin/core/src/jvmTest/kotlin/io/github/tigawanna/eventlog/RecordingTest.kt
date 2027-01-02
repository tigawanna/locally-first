package io.github.tigawanna.eventlog

import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class RecordingTest {
    @Test
    fun `records what the app writes and nothing that it writes itself`() = deviceTest {
        val backend = MockBackend()
        val phone = openDevice(backend)
        val laptop = openDevice(backend)
        phone.run("INSERT INTO lists VALUES ('l1', 'Trip')")
        phone.run("""INSERT INTO todos(id, list_id, title, tags) VALUES ('t1', 'l1', 'Pack', '["a",1]')""")
        assertEquals(
            listOf(
                json("""{"id":"l1","name":"Trip"}"""),
                json("""{"id":"t1","listId":"l1","title":"Pack","done":false,"rank":null,"tags":["a",1]}"""),
            ),
            phone.events.pendingEvents().map { it.payload },
        )
        phone.events.sync()
        laptop.events.sync()
        assertEquals(phone.rows("todos"), laptop.rows("todos"))
        assertEquals(emptyList(), laptop.queue())

        laptop.run("UPDATE todos SET done = 1, rank = 3 WHERE title LIKE 'P%'")
        laptop.events.sync()
        phone.events.sync()
        assertEquals(
            listOf<Map<String, Any?>>(
                mapOf(
                    "id" to "t1",
                    "list_id" to "l1",
                    "title" to "Pack",
                    "done" to 1L,
                    "rank" to 3L,
                    "tags" to """["a",1]""",
                ),
            ),
            phone.rows("todos"),
        )
    }

    @Test
    fun `records every kind of write`() = deviceTest {
        val device = openDevice()
        device.run("INSERT INTO todos(id, title) VALUES ('a', 'one'), ('b', 'one'), ('c', 'one')")
        device.run("UPDATE todos SET title = 'two' WHERE id IN ('a', 'b')")
        device.run("UPDATE todos SET title = 'two' WHERE id = 'a'") // Changes nothing.
        device.run(
            """INSERT INTO todos(id, title) VALUES ('a', 'three')
               ON CONFLICT(id) DO UPDATE SET title = excluded.title""",
        )
        device.run("UPDATE todos SET id = 'd' WHERE id = 'c'")
        device.run("DELETE FROM todos WHERE id = 'b'")
        assertEquals(
            listOf(
                "insert:a", "insert:b", "insert:c", "update:a", "update:b", "update:a",
                "delete:c", "insert:d", "delete:b",
            ),
            device.queue(),
        )
    }

    @Test
    fun `records rows that SQLite deletes together with their parent`() = deviceTest {
        val device = openDevice(MockBackend())
        device.run("INSERT INTO lists VALUES ('l1', 'Trip')")
        device.run("INSERT INTO todos(id, list_id, title) VALUES ('t1', 'l1', 'Pack')")
        device.events.sync()
        device.run("DELETE FROM lists")
        assertEquals(listOf("delete:l1", "delete:t1"), device.queue().sorted())
    }

    @Test
    fun `records writes of any other connection to the file`() = deviceTest {
        val path = createFile()
        val device = openDevice(database = connect(path))
        connect(path).execute("INSERT INTO todos(id, title) VALUES ('a', 'from elsewhere')")
        assertEquals(listOf("insert:a"), device.queue())
    }

    @Test
    fun `gives the writes of one transaction a shared id and undoes them together`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend, config = EventLogConfig(pushBatchSize = 1))
        device.events.transaction {
            execute("INSERT INTO todos(id, title) VALUES ('a', 'one')")
            // Through the database itself it is the same transaction.
            device.addTodo("b", "one")
            device.events.transaction { device.addTodo("nested", "one") }
            runCatching {
                device.events.transaction {
                    device.addTodo("undone", "one")
                    error("only the inner part")
                }
            }
            device.addTodo("after", "one")
        }
        device.addTodo("c", "alone")
        val failure = assertFailsWith<IllegalStateException> {
            device.events.transaction {
                execute("INSERT INTO todos(id, title) VALUES ('d', 'one')")
                error("changed my mind")
            }
        }
        assertEquals("changed my mind", failure.message)
        assertEquals(
            listOf("insert:a", "insert:b", "insert:nested", "insert:after", "insert:c"),
            device.queue(),
        )
        device.events.sync()
        assertEquals(
            listOf(listOf("a", "b", "nested", "after"), listOf("c")),
            backend.batches.map { batch -> batch.map { "${it.key}" } },
        )
    }

    private val thingsSchema = listOf(
        """CREATE TABLE things (
             id INTEGER PRIMARY KEY, flag BOOLEAN, data JSON, photo BLOB, price REAL, note TEXT,
             secret TEXT, "odd ""name" TEXT, shout TEXT GENERATED ALWAYS AS (upper(note)) VIRTUAL
           )""",
    )
    private val things = listOf(
        TableDefinition(
            "things",
            columns = mapOf(
                "secret" to ColumnDefinition(isSynced = false),
                "note" to ColumnDefinition(field = "remark"),
            ),
        ),
    )

    @Test
    fun `values arrive as they were stored`() = deviceTest {
        val backend = MockBackend()
        val phone = openDevice(backend, schema = thingsSchema, tables = things)
        val laptop = openDevice(backend, schema = thingsSchema, tables = things)
        phone.run(
            """INSERT INTO things(id, flag, data, photo, price, note, secret, "odd ""name") VALUES
                (1, 1, '{"a":[1,null,"x"]}', x'00FF10', 1.5, 'it''s "quoted" ü 🎬', 'mine', 'z'),
                (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                (3, 0, 'null', x'', -0.25, '', NULL, '{"not":"json"}'),
                (9007199254740993, 0, NULL, NULL, 1e300, NULL, NULL, NULL)""",
        )
        phone.events.sync()
        assertEquals(
            json(
                """{"id":1,"flag":true,"data":{"a":[1,null,"x"]},"photo":"00FF10","price":1.5,
                    "remark":"it's \"quoted\" ü 🎬","odd \"name":"z"}""",
            ),
            backend.events[0].payload,
        )
        laptop.events.sync()
        // A JSON column that says `null` arrives without a value. Both mean the same.
        phone.run("UPDATE things SET data = NULL WHERE id = 3")
        phone.run("UPDATE things SET secret = NULL")
        assertEquals(phone.rows("things"), laptop.rows("things"))
    }

    @Test
    fun `does not refuse a write because text in a JSON column is not JSON`() = deviceTest {
        val device = openDevice(schema = thingsSchema, tables = things)
        device.run("INSERT INTO things(id, data) VALUES (1, 'oops')")
        assertEquals("oops", device.events.pendingEvents()[0].payload.text("data"))
    }

    @Test
    fun `does not record a change of a column that stays on the device`() = deviceTest {
        val device = openDevice(schema = thingsSchema, tables = things)
        device.run("INSERT INTO things(id) VALUES (1)")
        device.run("UPDATE things SET secret = 'x'")
        assertEquals(listOf("insert:1"), device.queue())
    }

    @Test
    fun `handles a table with very many columns`() = deviceTest {
        val names = List(130) { "c$it" }.joinToString(", ")
        val schema = listOf("CREATE TABLE wide (id TEXT PRIMARY KEY, $names)")
        val backend = MockBackend()
        val phone = openDevice(backend, schema = schema, tables = listOf(TableDefinition("wide")))
        val laptop = openDevice(backend, schema = schema, tables = listOf(TableDefinition("wide")))
        phone.run("INSERT INTO wide(id, c0, c77, c129) VALUES ('a', 'x', 7, 'z')")
        phone.events.sync()
        laptop.events.sync()
        assertEquals(phone.rows("wide"), laptop.rows("wide"))
    }

    @Test
    fun `sends the row as it was when asked to, also after edits were combined`() = deviceTest {
        val backend = MockBackend()
        val device = openDevice(backend, config = EventLogConfig(sendPrevious = true))
        device.addTodo("a", "one")
        device.events.sync()
        for (title in listOf("two", "three", "four")) device.setTitle("a", title)
        device.events.sync()
        assertEquals(
            listOf(null to "one", "one" to "four"),
            backend.batches.flatten().map { it.previous?.text("title") to it.payload.text("title") },
        )
    }

    @Test
    fun `opening writes nothing when neither the app nor its migrations changed`() = deviceTest {
        val database = connect()
        openDevice(database = database)
        suspend fun snapshot() = listOf(
            database.execute("SELECT total_changes() AS total")[0].long("total"),
            database.execute("PRAGMA schema_version")[0].long("schema_version"),
        )
        val before = snapshot()
        var runs = 0
        openDevice(database = database, migrate = { Migrate("1") { runs += 1 } })
        assertEquals(before, snapshot())
        assertEquals(0, runs)
    }

    @Test
    fun `keeps recording after migrations that rebuild a table or drop a column`() = deviceTest {
        val database = connect()
        openDevice(database = database)
            .run("INSERT INTO todos(id, title, rank) VALUES ('a', 'one', 1)")
        val device = openDevice(
            database = database,
            migrate = {
                Migrate("2") {
                    for (statement in listOf(
                        "ALTER TABLE todos DROP COLUMN rank",
                        "UPDATE todos SET title = upper(title)",
                        "CREATE TABLE new_lists (id TEXT PRIMARY KEY, name TEXT NOT NULL, color TEXT)",
                        "INSERT INTO new_lists(id, name) SELECT * FROM lists",
                        "DROP TABLE lists",
                        "ALTER TABLE new_lists RENAME TO lists",
                    )) database.execute(statement)
                }
            },
        )
        // The migration itself is not an edit.
        assertEquals(listOf("insert:a"), device.queue())
        device.run("INSERT INTO lists VALUES ('l1', 'Trip', 'red')")
        device.setTitle("a", "two")
        assertEquals(
            listOf(
                json("""{"id":"l1","name":"Trip","color":"red"}"""),
                json("""{"id":"a","listId":null,"title":"two","done":false,"tags":null}"""),
            ),
            device.events.pendingEvents().drop(1).map { it.payload },
        )
    }

    @Test
    fun `notices triggers that a migration outside of it removed`() = deviceTest {
        val database = connect()
        openDevice(database = database)
        database.execute("DROP TABLE todos")
        appTables.forEach { database.execute(it) }
        val device = openDevice(database = database)
        device.addTodo("a", "one")
        assertEquals(listOf("insert:a"), device.queue())
    }

    @Test
    fun `migrates once when two processes start together`() = deviceTest {
        val path = createFile()
        openDevice(database = connect(path))
        var runs = 0
        val devices = List(2) {
            async {
                openDevice(
                    database = connect(path),
                    migrate = { connection ->
                        Migrate("2") {
                            runs += 1
                            delay(20)
                            connection.execute("ALTER TABLE todos DROP COLUMN rank")
                        }
                    },
                )
            }
        }.awaitAll()
        devices[0].addTodo("a", "one")
        devices[1].addTodo("b", "one")
        assertEquals(1, runs)
        assertEquals(listOf("insert:a", "insert:b"), devices[0].queue())
    }

    @Test
    fun `goes on recording when a migration fails`() = deviceTest {
        val database = connect()
        val device = openDevice(database = database)
        assertFailsWith<IllegalStateException> {
            openDevice(database = database, migrate = { Migrate("2") { error("bad migration") } })
        }
        device.addTodo("a", "one")
        assertEquals(listOf("insert:a"), device.queue())
    }

    @Test
    fun `stops recording a table that is no longer declared`() = deviceTest {
        val database = connect()
        openDevice(database = database)
        val device = openDevice(database = database, tables = listOf(TableDefinition("lists")))
        device.addTodo("a", "one")
        assertEquals(emptyList(), device.queue())
    }

    @Test
    fun `explains what is wrong with a table`() = deviceTest {
        val schema = listOf(
            "CREATE TABLE pair (a TEXT, b TEXT, PRIMARY KEY (a, b))",
            "CREATE TABLE loose (code TEXT, name TEXT)",
            "CREATE TABLE coded (code TEXT UNIQUE, name TEXT)",
        )
        suspend fun problemOf(definition: TableDefinition): String =
            assertFailsWith<TableSetupException> {
                openDevice(schema = schema, tables = listOf(definition))
            }.message!!
        assertContains(problemOf(TableDefinition("missing")), "does not exist")
        assertContains(problemOf(TableDefinition("pair")), "one key column")
        assertContains(problemOf(TableDefinition("loose", key = "code")), "unique index")
        val coded = TableDefinition("coded", key = "code")
        assertContains(problemOf(coded.copy(columns = mapOf("nope" to ColumnDefinition()))), "nope")
        val localKey = mapOf("code" to ColumnDefinition(isSynced = false))
        assertContains(problemOf(coded.copy(columns = localKey)), "key")
        val device = openDevice(schema = schema, tables = listOf(coded))
        device.run("INSERT INTO coded VALUES ('x', 'one')")
        assertEquals(listOf("insert:x"), device.queue())
    }

    @Test
    fun `leaves a file with another layout alone`() = deviceTest {
        val database = connect()
        database.execute("CREATE TABLE es_schema (id INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL)")
        database.execute("INSERT INTO es_schema VALUES (1, '[1,1,[],[]]')")
        assertFailsWith<UnknownLayoutException> { openEventLog(database, emptyList()) }
    }

    @Test
    fun `queues rows from before the table was synced once`() = deviceTest {
        val database = connect()
        appTables.forEach { database.execute(it) }
        database.execute("INSERT INTO lists VALUES ('l1', 'Old')")
        val device = openDevice(MockBackend(), database)
        assertEquals(emptyList(), device.queue())
        assertEquals(1, device.events.logExistingRows("lists"))
        assertEquals(0, device.events.logExistingRows("lists"))
        device.events.sync()
        assertEquals(0, device.events.logExistingRows("lists"))
    }
}
