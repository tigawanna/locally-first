# event-sourced-sqlite (experiment)

The event-sourced engine of `event-sourced-collection`, written directly on SQLite, with a
TanStack DB collection on top. It speaks the same push/pull protocol.

**Status: experimental.** The API and the stored tables can change in any 0.x release, and no
released app uses it yet. Read [Known limits](#known-limits) first.

**Why try it.** `event-sourced-collection` stores its rows, outbox, inbox and watermarks in
separate persisted TanStack collections. Each has its own transaction, so it needs a journal
and startup recovery, and TanStack re-reads whole collections after some commits. Here one
SQLite transaction covers a row and its event, so there is nothing to recover, and only the
rows that changed are touched.

## Install

```bash
npm install event-sourced-sqlite @tanstack/db
```

It needs TanStack DB 1.0 (`1.0.0-rc.0` or newer) and SQLite 3.38 or newer. The browser example
below also uses `@tanstack/browser-db-sqlite-persistence` and `@tanstack/react-db`.

## Use

```ts
import { openBrowserWASQLiteOPFSDatabase } from "@tanstack/browser-db-sqlite-persistence";
import { createCollection } from "@tanstack/react-db";
import {
  openBrowserDriver,
  openEventSourcedSqlite,
  sqliteCollectionOptions,
} from "event-sourced-sqlite";

type Todo = { id: string; title: string; done: boolean; createdAt: number };

const driver = await openBrowserDriver(() =>
  openBrowserWASQLiteOPFSDatabase({ databaseName: "app.sqlite" }),
);
const engine = await openEventSourcedSqlite({
  driver,
  collections: {
    todos: { key: "id", indexes: ["createdAt", ["done", "createdAt"]] },
  },
  sync: { push: pushEvents, pull: pullEvents },
});

export const todos = createCollection(
  sqliteCollectionOptions<Todo>({ engine, collectionId: "todos" }),
);
```

Components keep using `useLiveQuery`, and `todos.insert`, `update` and `delete` keep working:

```tsx
const { data } = useLiveQuery((q) =>
  q
    .from({ todo: todos })
    .where(({ todo }) => eq(todo.done, false))
    .orderBy(({ todo }) => todo.createdAt, "desc")
    .limit(50),
);
```

`where`, `orderBy` and `limit` become SQL, so this reads 50 rows from disk, however large the
table is. After a commit or a pull, only the changed rows and the windows they touch are read.

Without TanStack DB, write through the engine and query with SQL. Each collection is a view
with `key` and `data` (JSON):

```ts
await engine.insert("todos", { id: "1", title: "Pack", done: false, createdAt: Date.now() });
await engine.sync();

const stop = watchQuery<{ open: number }>(
  engine,
  {
    sql: "SELECT COUNT(*) AS open FROM todos WHERE json_extract(data, '$.done') = 0",
    collections: ["todos"],
  },
  ([row]) => showBadge(row.open),
);
```

One edit across several collections: `engine.mutate([...])`, or
`createTransaction({ mutationFn: createEngineMutationFn(engine) })`.

### Faster commits for a single tab

`openBrowserDriver(openDatabase, { exclusive: true })` keeps the file for one tab and turns on
SQLite's write-ahead log with full syncing. Single writes reach disk in a third to a half less
time, but a large import takes about 40% longer. A second tab then fails to open the database, and the file cannot be opened without this setting
again.

### Another SQLite library

An adapter is one function that runs a statement and returns its rows:

```ts
// op-sqlite (not tested on a device)
const driver = createQueuedDriver({
  execute: async (sql, params) => (await database.execute(sql, [...params])).rows,
  close: () => database.close(),
});

// expo-sqlite (tested on one Android phone)
const driver = createQueuedDriver({
  execute: (sql, params) => database.getAllAsync(sql, [...params]),
  close: () => database.closeAsync(),
});
```

The library must be SQLite 3.38 or newer, for JSON and `UPDATE … FROM`. Nothing else may use
the same connection, because transactions span several calls.

## How it works

| Table                  | Holds                                                                                    |
| ---------------------- | ---------------------------------------------------------------------------------------- |
| `es_rows_<collection>` | `key`, `data` (JSON, `NULL` once deleted), `version` (event that wrote it), `global_seq` |
| `es_outbox`            | every local event; `is_synced = 0` until the server confirms it                          |
| `es_inbox`             | pulled events that cannot be applied yet; normally empty                                 |
| `es_deadletter`        | events that will not make progress by themselves                                         |
| `es_syncmeta`          | client id, server id, pull cursor and the next local sequence number                     |
| `es_schema`            | what the tables were created for, so an unchanged app opens without writing              |

- **`global_seq` of a row** is the newest server event the row already contains. A local write
  keeps it. An event at or below it is never applied.
- **A pulled event for a row with unsent edits** waits in `es_inbox`. The server will order the
  local edit after it, so the row keeps showing the edit. If the server refuses the edit, the
  waiting event is applied.
- **Events carry whole rows**, and applying one replaces the row. A removed field stays removed.
- **A page of pulled events and the new cursor** commit together. The server's answer to a push
  request commits together too.
- **Folding.** Several unsent updates of a row become one event with a new id. An event that is
  being sent is never folded, and with `conflictDetection` neither is one whose answer was lost.
- **Another server.** `backendMismatch: "fail"` asks for the server's id before sending anything.
  `"resetCursor"` queues only the newest event of each row for the new server.

### Differences from `event-sourced-collection`

- No journal, no `prepared` state, and no copy of every pulled event.
- An unsent edit stays visible when a remote change arrives. There, the remote row shows until
  the edit is confirmed.
- An event waiting for its retry holds back later events of the same row.
- Updating a row that no longer exists fails instead of creating it again.
- Rows must be plain JSON. A `Date` or `NaN` is refused with `RowNotJsonError`.

### Queries SQL cannot answer

Every condition is either translated exactly or left out and checked in JavaScript, so results
do not change, only speed. A test compares 1,000 random queries with plain TanStack DB.

| Runs in SQL                                                                                             | Falls back to JavaScript                                                                                           |
| ------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `eq`, `gt`, `gte`, `lt`, `lte`, `inArray`, `like`, `ilike`, `isNull`, `isUndefined`, `and`, `or`, `not` | field compared with field, `lower`, `length`, arithmetic, dates, `like` with `_`, `ilike` with non-English letters |
| `orderBy` a field, by character code                                                                    | `orderBy` by locale (reads only the sorted field of each row), or an expression                                    |

Strings sort by character code by default here, as SQLite does. TanStack DB's default is by
locale. Ask for `{ stringSort: "locale" }` where people read the order.

## Results

Chrome on a Linux laptop, 10,000 rows of about 500 bytes, 23 December 2026, with nothing else
running. All three columns come from one run with default settings, so `exclusive` is off. Both
packages open the file the same way, so a write is equally safe in every column. Values are
medians in milliseconds, with the number of samples in brackets. The mock server answers at once.

|                                         | event-sourced-collection | the same, on demand | this package |
| --------------------------------------- | -----------------------: | ------------------: | -----------: |
| Reload until the first rows show (5)    |                      748 |                 180 |          110 |
| First reload after importing 10,000 (1) |                     2577 |                4233 |          100 |
| Memory, MB (1)                          |                       49 |                  24 |           24 |
| Insert one, until on disk (10)          |                       38 |                 130 |          8.3 |
| Update one, until on disk (10)          |                      154 |                  90 |          8.8 |
| Delete one, until on disk (10)          |                      561 |                 128 |          7.3 |
| Any of these, until on screen (10)      |                  0.6–0.8 |             0.6–0.9 |      0.6–0.8 |
| Add 100 in one call (3)                 |                      643 |                 160 |           57 |
| Import 10,000 in calls of 500 (1)       |                    10953 |               10914 |          607 |
| Push 100 (3)                            |                     1742 |                 540 |           39 |
| Push 10,000 (1)                         |                    25521 |               37462 |          793 |
| Pull 100 (3)                            |                      638 |                 571 |           23 |
| Pull 10,000 (1)                         |                    12729 |               11393 |          354 |
| Query: newest 50 with a filter (5)      |                      9.8 |                 151 |           14 |
| Query: search in titles, newest 50 (5)  |                      6.7 |                 231 |           13 |
| Query: first 50 titles by locale (5)    |                       53 |                 330 |      **196** |
| Query: every row (5)                    |                       66 |                 172 |      **156** |

"On demand" loads both the rows and the event history on demand.

**Where this package is worse.** With everything in memory, a new query is quicker in
`event-sourced-collection`. Queries that need the whole table are the slowest here.

### What the later changes did

Each change was measured by running the old and new code in turns, three to five times. Another job
was using the computer then, so these compare with each other, not with the table above.

| Change                                            |       Before |                      After |
| ------------------------------------------------- | -----------: | -------------------------: |
| Read rows as one JSON string: every row           |          217 |                        180 |
| Read only the sorted field: first 50 by locale    |          285 |                        227 |
| Open without writing when the app is unchanged    |          115 | 134 (noise; no gain shown) |
| `exclusive`: insert one / update one / delete one | 19 / 20 / 17 |               10 / 14 / 12 |
| `exclusive`: import 10,000                        |     **1073** |                   **1480** |
| `exclusive`: pull 100, right after a large pull   |       **59** |                     **91** |
| `exclusive`: push 100, push 10,000, pull 10,000   |              |            no clear change |

`exclusive` therefore helps single edits and hurts large imports, so it is off by default. Most of
the difference to `event-sourced-collection` comes from the design, not from these changes.

In Node, with better-sqlite3: open 5.7 ms, insert one 4 ms, import 10,000 337 ms, pull 10,000 183 ms.

## Known limits

- **One tab at a time.** Without `exclusive`, two tabs can probably use the same file, but one does
  not see the other's writes until it reads the row again. Not tested.
- **Barely tested on phones.** It has been measured with better-sqlite3, in Chrome, and with
  expo-sqlite on one Android phone, up to 10,000 rows and without sync. Not on iOS.
- **No automatic sync, hooks, status or React helpers yet.** Call `engine.sync()` yourself.
- **No migration** from a database written by `event-sourced-collection`.
- **`resetCursor` after `prune()`** does not upload rows whose events were pruned, and drops them
  from this device.
- **Sorting text by locale with a limit** loads the whole table into memory, because TanStack DB
  asks for every row then. For large tables, store a lowercase copy of the field, index it and sort
  by that.
- **One type per field.** Comparing or sorting a field that holds numbers in some rows and text in
  others follows SQLite's rules. So does the order of emoji against a few rare characters.
- **`ilike`** treats the Kelvin sign (K) as different from `k`. JavaScript does not.

## How it is tested

`src/__tests__/oracles` plays the random edits, syncs, outages and crashes of
`event-sourced-collection` through a live TanStack query, and checks that no edit is lost.
`ORACLE_RUNS_MULTIPLIER=40` searches longer than the normal run.

```bash
pnpm --filter event-sourced-sqlite test
```

## Open questions

1. Should this replace the storage inside `event-sourced-collection`, or stay a second package?
2. Should an unsent edit stay visible when a remote change arrives (as here), or give way to it?
3. Is it worth running the whole engine inside the worker? Each statement now crosses to it.
4. Is one tab at a time acceptable for a first version?
