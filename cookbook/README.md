# The same sync engine in Dart, Kotlin and Swift

Each folder holds a small engine that talks to the same server as
`event-sourced-collection`. It keeps the rows, the queue of unsent changes and
the sync position in one SQLite file. Copy it and make it yours; these are
recipes, not published packages.

These recipes store each row as JSON, like `event-sourced-sqlite` 0.1. That package now records
writes to your own tables with triggers instead. The recipes have not been moved to that design yet.
For Kotlin, [`event-sourced-kotlin`](../packages/event-sourced-kotlin) has the new design.

| Language | SQLite library                                                                                | Watching rows                    | Checked here                                             |
| -------- | --------------------------------------------------------------------------------------------- | -------------------------------- | -------------------------------------------------------- |
| Dart     | [`sqlite3`](https://pub.dev/packages/sqlite3) 3.9, which bundles SQLite                       | `Stream`, from the engine itself | Runs, 2,500 random histories pass                        |
| Kotlin   | [`androidx.sqlite`](https://developer.android.com/kotlin/multiplatform/sqlite) 2.7.1, bundled | `Flow`, from the engine itself   | Runs on the JVM, 2,500 random histories pass; no Android |
| Swift    | [GRDB](https://github.com/groue/GRDB.swift) 7.12, which needs Swift 6.1                       | GRDB's `ValueObservation`        | **Never compiled.** Expect to fix small things           |

The protocol is described in
[sync.md](../packages/event-sourced-collection/docs/sync.md).

## How it works

Everything rests on [one schema](./schema.sql) and four steps.

1. **Edit.** One transaction writes the row, adds an event to `outbox`, and
   points `row_versions` at that event. A crash keeps all three or none.
2. **Push.** Mark a batch as attempted, send it, then handle the answer in a
   second transaction. Never keep a transaction open during a request.
3. **Pull.** Apply a page of events and move `pull_cursor` in one transaction.
4. **Notify.** After a commit, tell watchers which collections changed. They
   read the rows again.

There is no journal and no "prepared" state as in the TypeScript library. That
library needs them because TanStack DB commits each collection separately. Here
one transaction covers everything.

## Use it

You bring the transport: two functions that send JSON over HTTP.

**Dart**

```dart
final store = EventStore(sqlite3.open('app.db'), transport, schemaSql);
store.put('todos', 'task-1', {'id': 'task-1', 'title': 'Call the bank'});
store.watchAll('todos').listen((rows) => print(rows));
await store.sync();
```

**Kotlin**

```kotlin
val store = EventStore(BundledSQLiteDriver().open(path), transport, schemaSql)
store.put("todos", "task-1", buildJsonObject { put("title", "Call the bank") })
scope.launch { store.watchAll("todos").collect { rows -> render(rows) } }
store.sync()
```

**Swift**

```swift
let store = try EventStore(path: path, transport: transport, schemaSQL: schema)
try await store.put("todos", "task-1", ["title": .string("Call the bank")])
Task { for try await rows in store.watchAll("todos") { render(rows) } }
try await store.sync()
```

## Rules that are easy to get wrong

Random testing found each of these mistakes in the TypeScript library, where
they lost or undid edits. Every engine needs all of them.

| Rule                                                                                                    | What happens otherwise                                        |
| ------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| A local edit keeps `applied_global_seq`                                                                 | An older event comes back from the server and undoes the edit |
| An own event that returns in a pull does not replace a newer queued edit                                | Same, after the answer to a push was lost                     |
| A confirmation for an older edit only raises `applied_global_seq` when a newer one is queued            | The edit made during a push disappears                        |
| `last_attempt_at` is saved before sending, and such an event is never rewritten or dropped              | The server has one version, the device believes another       |
| A delete is dropped only together with its own unsent insert                                            | The row stays on the server and on every other device         |
| Events that share a `tx_id` are sent together and never folded into one another                         | Other devices see half an edit                                |
| A payload is the whole row and replaces the whole row                                                   | A field removed on one device stays on the others             |
| After a final rejection, `row_versions` and queued edits go back to the rejected event's `base_version` | Every later edit of that row is rejected too                  |
| The server's `backendId` is checked before the first push                                               | Changes go to the wrong server and are marked as sent         |
| A retryable failure stops the push                                                                      | A later edit of the same row can overtake an earlier one      |

## Check your copy

The Dart and Kotlin folders contain a program that plays random edits, lost
answers and outages on two devices, then compares both with what was written:

```bash
cd cookbook/dart && dart pub get && dart run bin/conformance.dart
```

```bash
cd cookbook/kotlin && gradle -q installDist && build/install/cookbook/bin/cookbook
```

It does catch mistakes: breaking the first, second or fourth rule on purpose made it fail
in both languages. Port it first when you start another language. It
does not cover crashes in the middle of a commit, which is SQLite's job, or two
devices editing the same row.

## What is left out

- **Retry timing.** `sync()` throws when the server cannot be reached. Call it
  again later, with growing pauses.
- **Big payloads.** Split a batch in half when the server answers 413.
- **Conflicts.** A rejected event moves to `dead_letters` and the row keeps
  showing the rejected edit until it changes again.
- **`schemaVersion`.** Always 1. Raise it when your rows change shape, and
  convert older events before applying them.
- **Large collections.** `watchAll` reads the whole collection after each change.
  For big ones, add your own `SELECT` with an index, for example
  `CREATE INDEX todo_due ON rows (json_extract(data, '$.due')) WHERE collection_id = 'todos'`.

## Per language

- **Dart:** `sqlite3` is synchronous, so nothing can slip in between `BEGIN` and
  `COMMIT`, but a big write blocks the interface. In Flutter, run the store in a
  background isolate, or port it to
  [`sqlite_async`](https://pub.dev/packages/sqlite_async), which does that for
  you. [Drift](https://drift.simonbinder.eu/dart_api/streams/) is a good fit if
  you want typed tables and watched queries.
- **Kotlin:** the store uses one connection behind a `Mutex`. Call it from
  `Dispatchers.IO`. For Kotlin Multiplatform, replace `java.util.UUID`,
  `System.currentTimeMillis` and `java.io`; the driver itself also runs on iOS.
- **Swift:** open the file once per app, as
  [GRDB asks](https://swiftpackageindex.com/groue/GRDB.swift/documentation/grdb/concurrency).
  `JSONEncoder` leaves out `baseVersion` when it is `nil`, so the server must
  treat a missing value as `null`.
- **Any language:** use UUIDv7 for event IDs if you have it. The engines only
  need them to be unique; order comes from `local_seq` and the server.
