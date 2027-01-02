# event-sourced-kotlin (experiment)

Adds local-first sync to a Room or SQLite database you already have. It is
[`event-sourced-sqlite`](../event-sourced-sqlite) for Kotlin: your app keeps its own tables,
migrations, indexes and queries, and this library handles the event log.

- Triggers record every write to a synced table, in the same transaction as the write.
- `sync()` sends those events, and writes the events of other devices into the same tables.

It speaks the same push/pull protocol, so Kotlin and TypeScript apps can share a server. It also
keeps the same tables in the file, so a Kotlin app can open the database of an app that used the
TypeScript package, and carry on with its unsent edits.

**Status: experimental, and not published yet.** It has run on the JVM and in an Android runtime on
a computer, never on a real phone. Read [Known limits](#known-limits) first.

## Install

| Module                                          | For                       |
| ----------------------------------------------- | ------------------------- |
| `io.github.tigawanna:event-sourced-kotlin-room` | Room 3 (`androidx.room3`) |
| `io.github.tigawanna:event-sourced-kotlin`      | Plain SQL, without Room   |

Put them in your local Maven repository from this folder:

```bash
./gradlew publishToMavenLocal
```

Then add `mavenLocal()` to the repositories of your app, and:

```kotlin
dependencies {
    implementation("io.github.tigawanna:event-sourced-kotlin-room:0.1.0")
    implementation("androidx.sqlite:sqlite-bundled:2.7.1")
}
```

It needs Android 6 (API 23) or a JVM, and SQLite 3.38, or 3.41 to sync `BLOB` columns. Android's own
SQLite is often older, so use `BundledSQLiteDriver`.

## Use with Room

Entities, DAOs, migrations and flows stay as they are. Replace `build()`:

```kotlin
const val DATABASE_VERSION = 3

@Database([TodoList::class, Todo::class], version = DATABASE_VERSION)
abstract class AppDatabase : RoomDatabase() {
    abstract fun todos(): TodoDao
}

val app = Room.databaseBuilder<AppDatabase>(context, "app.db")
    .addMigrations(MIGRATION_2_3)
    .openWithEventLog(
        driver = BundledSQLiteDriver(),
        version = DATABASE_VERSION,
        tables = listOf(
            TableDefinition("lists"),
            TableDefinition(
                "todos",
                columns = mapOf(
                    "isDone" to ColumnDefinition(kind = ColumnKind.Boolean),
                    "tags" to ColumnDefinition(kind = ColumnKind.Json),
                    "draft" to ColumnDefinition(isSynced = false), // stays on this device
                ),
            ),
        ),
        transport = transport,
    )
```

From here on it is ordinary Room:

```kotlin
app.database.todos().upsert(Todo(id = Uuid.random().toString(), title = "Pack"))
app.events.sync()
```

`sync()` writes through Room too, so a `Flow` of a DAO also emits when rows of other devices arrive.

- **Name the kind of booleans and converted values.** Room declares them as `INTEGER` and `TEXT`, so
  they would be sent as `1` and as text. `ColumnKind.Json` is for a type converter that writes JSON.
- **Share one constant for the version.** The triggers must be gone before Room migrates, and Room
  does not say when it will. Opening fails when the two versions differ.
- **Use `@Upsert`, not `@Insert(onConflict = REPLACE)`.** SQLite replaces a row by deleting it, which
  is sent as a delete and an insert, and takes the children of the row with it.
- **Keep one instance per process,** as Room asks for anyway.
- **`fallbackToDestructiveMigration` also drops the event log,** and with it every edit that was not
  sent yet. Write migrations.

## Use without Room

```kotlin
val database = SqliteDatabase.open(BundledSQLiteDriver(), path)
val events = openEventLog(
    database = database,
    migrate = Migrate("3") { runMyMigrations(database) },
    tables = listOf(
        TableDefinition("todos", columns = mapOf("list_id" to ColumnDefinition(field = "listId"))),
    ),
    transport = transport,
)

database.execute("INSERT INTO todos(id, title) VALUES (?, ?)", id, "Pack")
events.announceWrites() // tells collectors of `events.changes`
```

`BOOLEAN`, `JSON` and `BLOB` columns are recognised by their declared type. Run migrations inside
`Migrate`, not before: SQLite refuses to drop a column that a trigger mentions, and a rebuilt table
silently loses its triggers. `run` is called when the version changed.

Any library can sit on top if you implement `EventLogDatabase` for it, which has three functions.

## The transport

Two requests, with your own HTTP client. [sync.md](../event-sourced-collection/docs/sync.md) describes
the server.

```kotlin
class AppTransport(private val http: AppHttp) : SyncTransport {
    override suspend fun push(events: List<OutboundEvent>): PushResponse {
        val answer = http.post("/api/sync/events", SyncJson.encodeToString(events))
        if (answer.status !in 200..299) throw HttpStatusException(answer.status)
        return SyncJson.decodeFromString(answer.body)
    }

    override suspend fun pull(since: Long): PullResponse {
        val answer = http.get("/api/sync/events?since=$since")
        if (answer.status !in 200..299) throw HttpStatusException(answer.status)
        return SyncJson.decodeFromString(answer.body)
    }
}
```

Use `SyncJson`, which ignores fields that a newer server adds. Throw `HttpStatusException` when the
server answered with an error, so that it counts as an attempt. Anything else means that the server
was not reached, and the edits wait as long as it takes.

## Writes that belong together

Each statement or transaction is saved with its events, or not at all. To have the server receive
several rows together as well:

```kotlin
app.events.transaction {
    app.database.todos().insertList(list)
    app.database.todos().insertAll(firstTodos)
}
```

Do not wait for anything else in there, such as a request.

## When to sync

`startAutoSync` syncs at fixed moments, the same on every device, so an idle server wakes up once for
all of them:

```kotlin
val autoSync = app.events.startAutoSync(
    scope = applicationScope,
    slots = SyncSlots(every = 15.minutes), // :00, :15, :30 and :45
    jitter = 30.seconds,
    canSync = { session.isSignedIn },
    onError = ::reportSyncError,
)
```

- It syncs once when it starts, so opening the app shows new rows.
- Edits wait for the next slot, and so does the retry of a failed sync.
- `autoSync.syncNow()` does not wait. Use it for pull-to-refresh.
- Call `autoSync.recheck()` when the app comes to the foreground. Timers stand still while a phone
  sleeps.
- It ends with its scope, or with `autoSync.stop()`.

For WorkManager there is `syncIfDue`, which syncs at most once per slot:

```kotlin
class SyncWorker(context: Context, params: WorkerParameters) : CoroutineWorker(context, params) {
    override suspend fun doWork(): Result = try {
        val events = openAppDatabase(applicationContext).events // the instance the app uses
        events.syncIfDue(SyncSlots(1.hours), window = 20.minutes)
        Result.success()
    } catch (error: CancellationException) {
        throw error
    } catch (_: Exception) {
        Result.retry() // the edits stay queued
    }
}
```

**Do not count on background work.** Some phone makers freeze closed apps. Sync when the app opens, and
treat the worker as an extra.

Cancelling the coroutine that called `sync()` cancels its request, unless someone else waits for the
same sync. What was already applied stays.

## When something cannot be applied

- **The server refuses an edit.** It moves to `events.deadLetters()`, and the row keeps showing it
  until the server sends a newer version. `retryDeadLetter` sends it again as the newest edit.
- **SQLite refuses a pulled row,** because of a `UNIQUE`, `NOT NULL` or foreign key constraint. It waits in
  `events.heldBackEvents()` with SQLite's message, the others are applied, and each sync tries again.
- **Another server answers.** By default nothing is sent or applied. With
  `BackendMismatchPolicy.ResetCursor`, the device uploads its rows to the new server and keeps them.
- **An older app version sent an event.** Raise `eventSchemaVersion` when the shape of a row changes,
  and turn old events into the new shape with `upcast`. Events of a newer version wait for the update.

How it works inside is described in the
[README of `event-sourced-sqlite`](../event-sourced-sqlite/README.md#how-it-works).

## Moving an app from TypeScript

Open the same file, with the same `collectionId`s, field names and column kinds. The event log then
changes nothing in it: the queue, the client id and the pull position carry over.

With Room, two things are yours to solve. Room wants the tables to look exactly as its entities declare
them, and it reads the version from `PRAGMA user_version`, which drizzle-kit does not set. Plan a
migration for that, and try it on a copy of a real file. Only the version without Room has been tested
on a file of the TypeScript package.

## Known limits

- **No real phone yet.** WorkManager, process death and slow storage have not been tried.
- **No iOS target.** The code is common Kotlin without Android or JVM parts, except for one dispatcher,
  but the targets are not set up.
- **One key column per table.** Automatic integer keys clash between devices. Use UUIDs.
- **Rows from before the event log** are not sent until you call `events.logExistingRows("todos")`.
- **Use one SQLite library per file.** Opening it with Android's own SQLite and the bundled one at the
  same time can corrupt it.

## Development

```bash
./gradlew jvmTest
```

It needs JDK 21 and the Android SDK. `TypeScriptTest` syncs with the TypeScript package and needs its
dependencies (`vp install` in the repository); it is skipped without them. `HISTORIES_MULTIPLIER=10`
runs ten times as many random histories.
