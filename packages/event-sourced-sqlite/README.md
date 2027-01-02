# event-sourced-sqlite (experiment)

Adds local-first sync to a SQLite database you already have. Your app keeps its own tables,
migrations, indexes and queries, in Drizzle or plain SQL. This package handles the event log:

- Triggers record every write to a synced table, in the same transaction as the write.
- `sync()` sends those events, and writes the events of other devices into the same tables.

It speaks the push/pull protocol of `event-sourced-collection`.

**Status: experimental.** The API and the stored tables can change in any 0.x release. It has
run on one Android phone, never on iOS. Read [Known limits](#known-limits) first.

## Install

```bash
npm install event-sourced-sqlite
```

It needs SQLite 3.38 or newer, or 3.41 if you sync `BLOB` columns.

## Use with Expo and Drizzle

```ts
import { drizzle } from "drizzle-orm/expo-sqlite";
import { migrate } from "drizzle-orm/expo-sqlite/migrator";
import { openDatabaseSync } from "expo-sqlite";
import { expoSqlite, openEventLog } from "event-sourced-sqlite";
import { drizzleMigrations, syncedTables } from "event-sourced-sqlite/drizzle";

import migrations from "./drizzle/migrations";
import { lists, todos } from "./schema";

const database = openDatabaseSync("app.db", { enableChangeListener: true });
database.execSync("PRAGMA foreign_keys = ON");
export const db = drizzle(database);

export const events = await openEventLog({
  db: expoSqlite(database, openDatabaseSync),
  migrate: drizzleMigrations(migrations, (all) => migrate(db, all)),
  tables: syncedTables({ lists, todos }),
  sync: { push: pushEvents, pull: pullEvents },
});
```

From here on it is ordinary Drizzle. Nothing about a query or a write changes (`randomUUID` comes from
`expo-crypto`):

```ts
db.insert(todos).values({ id: randomUUID(), title: "Pack", createdAt: new Date() }).run();

const open = db
  .select()
  .from(todos)
  .where(and(eq(todos.isDone, false), gt(todos.createdAt, lastWeek)))
  .orderBy(desc(todos.createdAt))
  .limit(50)
  .all();

await events.sync();
```

Each filter runs in SQLite and uses the indexes you declared in your schema.

### Without Drizzle

Name the tables, and only the columns that need more than their own name:

```ts
const events = await openEventLog({
  db: opSqlite(database, open),
  migrate: { version: "3", run: () => runMyMigrations(database) },
  tables: {
    lists: {},
    todos: {
      columns: {
        list_id: { field: "listId" }, // its name in events
        draft: false, // stays on this device
      },
    },
  },
  sync: { push, pull },
});
```

The key is the primary key unless you name another column with `key`. `BOOLEAN`, `JSON` and `BLOB`
columns are recognised by their declared type. Set `kind` when a column is declared as something
else, for example `{ kind: "boolean" }` for an `INTEGER`.

### Databases

| Library        | `db`                                           |
| -------------- | ---------------------------------------------- |
| expo-sqlite    | `expoSqlite(database, openDatabaseSync)`       |
| op-sqlite      | `opSqlite(database, open, { encryptionKey? })` |
| better-sqlite3 | `betterSqlite3(database)`                      |
| Browser (OPFS) | `await openBrowserDatabase(openDatabase)`      |

On a phone the event log opens a second connection to the same file, so your statements never end up
in one of its transactions. In the browser there is one connection, so run your own SQL through the
object that `openBrowserDatabase` returns.

## Migrations

Run them inside `migrate`, not before. SQLite refuses to drop a column that a trigger mentions, and
a rebuilt table silently loses its triggers. `migrate` removes the triggers, runs your code and puts
them back. It runs only when `version` changed, which `drizzleMigrations` takes from your newest
migration, and in one process at a time. What a migration does to rows is not synced: every device runs it for itself.

If older app versions still send events, raise `eventSchemaVersion` and turn old events into the new
shape with `upcast`. Events from a newer app version wait until this app is updated.

## Writes that belong together

Each statement or transaction is saved with its events, or not at all. To have the server receive
several rows together as well, wrap them:

```ts
await events.transaction(() => {
  db.insert(lists).values(list).run();
  db.insert(todos).values(firstTodos).run();
});
```

Do not wait for anything else inside, and do not call `db.transaction` in it: SQLite has no
transactions inside transactions.

## When to sync

`events.sync()` runs one sync. `startAutoSync` runs it at fixed moments, the same on every device:

```ts
const autoSync = startAutoSync(events, {
  slots: { everyMs: 15 * 60_000, jitterMs: 30_000 }, // :00, :15, :30 and :45
  canSync: () => isSignedIn(),
  onError: reportSyncError,
});

AppState.addEventListener("change", (state) => {
  if (state !== "active") return;
  void events.announceWrites(); // shows what a background task wrote
  autoSync.recheck(); // timers stood still in the background
});
```

A server that sleeps when idle, and a database that bills by the minute, then wake up once for all
devices instead of all day long. `jitterMs` spreads the devices over the first moments of the slot.

- It syncs once when it starts, so opening the app shows new rows.
- Edits wait for the next slot, and so does the retry of a failed sync. Nothing is lost by waiting.
- `autoSync.syncNow()` does not wait for a slot. Use it for pull-to-refresh, and before an action on the
  server that needs a new row, such as inviting someone to a new list. Like `events.sync()`, it has
  offered everything written before the call to the server when it resolves.
- `offsetMs` moves the slots: `{ everyMs: 60 * 60_000, offsetMs: 10 * 60_000 }` is ten past every hour.
- Await `autoSync.stop()` before `events.close()`.

### Background tasks

The app and a background task can both open the event log on one file. Only one sync runs at a time,
and an edit made during a sync is sent by the next one.

With `expo-background-task`, define the task in your entry file, because the system may start the app
only for this:

```ts
TaskManager.defineTask("sync", async () => {
  const events = await openAppEventLog(); // the same options as in the app
  try {
    // Hourly, in the first 20 minutes. `null` when it is not due, or the app is syncing.
    await syncIfDue(events, { everyMs: 60 * 60_000 }, { windowMs: 20 * 60_000 });
    return BackgroundTask.BackgroundTaskResult.Success;
  } catch {
    return BackgroundTask.BackgroundTaskResult.Failed; // the edits stay queued
  } finally {
    await events.close();
  }
});

await BackgroundTask.registerTaskAsync("sync", { minimumInterval: 15 });
```

Android starts such a task every 15 minutes at the most, at a moment of its own choosing, and not
after the user force-stopped the app. `syncIfDue` therefore only syncs once per slot, and `windowMs`
keeps the devices together. A device that missed a whole slot syncs at the first chance it gets. If the
system stops a sync, the next one can start after 15 seconds (`syncLockExpiresAfterMs`).

**Do not count on it.** Some phone makers stop background work to save the battery. On our Infinix the
system froze the app two seconds after a run and removed its next job and its alarms, so the task ran
once after the app was closed and then not again until the app woke up. Sync when the app opens, and
treat the background task as an extra.

To try it, install a release build, close the app and wait for the task to run by itself. Forcing the
job with `adb shell cmd jobscheduler run` only works while the app is still loaded.

## Updating the screen

`events.subscribe(listener)` reports which rows a sync or `events.transaction` changed.
`events.announceWrites()` reports everything else that changed since the last time, including what a
background task did. Call it after your own writes, or when the app comes to the foreground.

With Drizzle on Expo, `useLiveQuery` also notices synced rows, because the second connection is
opened with your `enableChangeListener`.

### TanStack DB (optional)

```ts
import { syncedCollectionOptions } from "event-sourced-sqlite/tanstack";

const todoCollection = createCollection(
  syncedCollectionOptions<Todo>({ events, collectionId: "todos" }),
);
```

Live queries then load only the rows they need: `where`, `orderBy` and `limit` become SQL on your
columns. A condition SQLite cannot run, such as `lower(...)`, fails with an `UnsupportedQueryError`
instead of quietly loading the table. `allowJavaScriptFilters: true` turns that off. It needs TanStack
DB 1.0 (`1.0.0-rc.0` or newer).

## When something cannot be applied

- **The server refuses an edit.** It moves to `events.deadLetters()`, and the row keeps showing it
  until the server sends a newer version. `retryDeadLetter` sends it again as the newest edit.
- **SQLite refuses a pulled row,** because of a `UNIQUE`, `NOT NULL` or foreign key constraint. The
  row waits in `events.heldBackEvents()` with SQLite's message, the others are applied, and each sync
  tries it again. Two offline devices can each create a row that is fine alone and clashes with the
  other, so expect this with `UNIQUE` columns.
- **Another server answers.** By default nothing is sent or applied. With
  `backendMismatch: "resetCursor"`, the device uploads its rows to the new server and keeps them all.

## How it works

| Table                          | Holds                                                              |
| ------------------------------ | ------------------------------------------------------------------ |
| `es_outbox`                    | every local change, until it is confirmed and pruned               |
| `es_rowversions`               | the newest server event each row contains                          |
| `es_inbox`                     | pulled events that cannot be applied yet, normally empty           |
| `es_deadletter`                | events that will not make progress by themselves                   |
| `es_syncmeta`                  | client id, server id, pull cursor and which sync is running        |
| `es_applying`,`es_transaction` | what the triggers need to know about the running transaction       |
| `es_schema`                    | what the triggers were made for, so opening usually writes nothing |

- **A pulled event for a row with unsent edits** waits. The server will order the local edit after
  it, so the row keeps showing the edit.
- **A field that an event leaves out** keeps its value.
- **Children deleted by `ON DELETE CASCADE`** are logged too, also when a pulled event deleted the
  parent.
- **Several unsent updates of a row** are sent as one (`foldPendingUpdates`).
- **If you use `drizzle-kit push`,** exclude these tables with `tablesFilter: ["!es_*"]`.

## Results

10,000 rows of about 600 bytes on a Linux laptop, 24 December 2026.

In Node with better-sqlite3 (medians, in milliseconds):

|                               |       plain SQLite | with the event log |
| ----------------------------- | -----------------: | -----------------: |
| Import 10,000                 |                 71 |                200 |
| Insert / update / delete one  | 0.03 / 0.09 / 0.06 | 0.06 / 0.28 / 0.13 |
| Update about 900 rows at once |                 15 |                 23 |
| Open the event log            |                    |                0.8 |
| Push 10,000                   |                    |                473 |
| Pull 10,000                   |                    |                366 |

Reading is plain SQLite: the newest 50 of a status took 0.25 ms, a title search 0.19 ms, a count and
average by status 5.6 ms, and all rows 12 ms.

In Chrome through TanStack DB, compared with version 0.1, which stored rows as JSON. Both were
measured in turns, twice:

|                              |          0.1 (JSON) | this version |
| ---------------------------- | ------------------: | -----------: |
| Reload until first rows show |             112–117 |      122–123 |
| Insert / update / delete one |                 8–9 |         8–10 |
| Import 10,000                |             618–629 |      506–540 |
| Push 100                     |               38–41 |        69–78 |
| Push 10,000                  |             759–789 |      848–930 |
| Pull 10,000                  |             533–550 |      712–719 |
| Newest 50 with a filter      |               14–15 |        18–19 |
| First 50 titles              | 196–199 (by locale) |        24–49 |
| Every row                    |             154–157 |      157–162 |

The mock server answers at once, so real syncs take longer with both.

On an Android 14 phone (Infinix X6531), release build, in milliseconds. The mock server ran inside the
app, so real syncs take longer. A range is three runs:

|                               | expo-sqlite | op-sqlite |
| ----------------------------- | ----------: | --------: |
| Import 10,000, plain SQLite   |     574–594 |   520–588 |
| Import 10,000, with event log |     785–845 |   717–736 |
| Insert one                    |         1.5 |   1.0–1.1 |
| Update one                    |         1.4 |   0.8–1.0 |
| Delete one                    |     1.2–1.3 |   0.7–0.9 |
| Open the event log            |         6–8 |         4 |
| Push 10,000                   |   3298–3654 | 2156–2750 |
| Longest pause during the push |     214–223 |   175–179 |
| Pull 10,000                   |   1539–1725 | 1386–1410 |
| Longest pause during the pull |       52–65 |     40–49 |
| Sync with nothing new         |       65–85 |     44–59 |
| Newest 50 with a filter       |     2.2–2.3 |       0.5 |
| Title search                  |     2.2–2.4 |       0.5 |
| Count and average by status   |          20 |     18–19 |

A pause is how long the app could not answer a touch. Earlier the whole sync could be one pause. Giving
the app turns costs time: pushing 10,000 took about 2,500 ms with expo-sqlite before.

## Known limits

- **One phone model so far,** with Android 14. iOS and its background tasks have not been tried.
- **SQLite only.** PGlite is Postgres and needs triggers of its own.
- **One key column per table.** Automatic integer keys clash between devices. Use UUIDs.
- **`INSERT OR REPLACE`** also deletes rows that clash on another unique column, without telling
  triggers. Use `ON CONFLICT DO UPDATE`.
- **Rows from before the event log** are not sent until you call `events.logExistingRows("todos")`.
- **The app's file cannot be `:memory:`** with expo-sqlite and op-sqlite.
- **op-sqlite can crash on Android after a database is closed** (seen with 19.0.8, and 19.1.0 has the same
  code). When JavaScript frees a closed database, op-sqlite may abort the app. The event log keeps its
  own closed connection to avoid this. If your app closes its database, keep a reference to it too.
- **No status hooks.** `startAutoSync` reports through `onResult` and `onError`.

### Coming from 0.1

Version 0.1 kept rows as JSON in tables of its own. This version refuses such a file with
`OldDatabaseError` and leaves it as it is. Sync everything with 0.1 first, then open a new file:
the first sync fills your tables from the server.

Without a server, copy the rows and queue them:

```sql
ATTACH 'old.db' AS old;
INSERT INTO todos (id, title, is_done)
SELECT key, data ->> 'title', data ->> 'done' FROM old.es_rows_todos WHERE data IS NOT NULL;
```

Then call `events.logExistingRows("todos")`.

## How it is tested

`src/__tests__/oracles` plays the random edits, syncs, outages and crashes of
`event-sourced-collection` against an ordinary table and checks that no edit is lost. Other tests
cover migrations, constraints, two event logs on one file, Drizzle's own Expo driver, and 1,000
random TanStack queries. `ORACLE_RUNS_MULTIPLIER=40` searches longer than the normal run.

On the phone, both libraries went through two-device syncs, refused rows, edits during a sync, random
histories, and an app and a task sharing one file. The app was killed five times in the middle of a
sync with each: no edit was lost or applied twice. With expo-sqlite, an Expo background task also
synced with the app closed, started by Android itself.

```bash
pnpm --filter event-sourced-sqlite test
```
