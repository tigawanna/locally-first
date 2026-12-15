# event-sourced-go

An event-sourced local-first sync engine for Go, for embedding in desktop apps
(Wails in particular). It is wire-compatible with
[`event-sourced-collection`](../event-sourced-collection) and
[`event-sourced-drizzle`](../event-sourced-drizzle): the same `OutboundEvent`,
`ServerEvent`, `PushResponse` and `PullResponse`, the same server endpoints.

Every local `insert` / `update` / `delete` writes the domain row and an outbox
event in **one SQL transaction**. Sync pushes the outbox, pulls remote events
into an inbox, and replays them into domain tables with per-row watermarks.
Everything lives in your SQL database; the engine takes a small `DB` interface
and never opens, migrates or closes the database itself.

Full design and build plan: [PLAN.md](./PLAN.md). Decisions:
[ARCHITECTURE.md](./ARCHITECTURE.md).

## Install

```bash
go get github.com/tigawanna/locally-first/packages/event-sourced-go
```

The host app chooses the `database/sql` driver. For a Wails app using
[liustack/sqlite](https://github.com/liustack/sqlite) (pure Go, no CGo):

```go
import (
	_ "github.com/liustack/sqlite" // registers the "sqlite" driver
	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
)
```

`modernc.org/sqlite` also works; the test suite runs on both. Both register
the name `"sqlite"`, so a program links only one of them. An app that needs a
liustack option (such as `vec.Option()` for vector functions) opens its own
pool with `sqlite.Open(path, opts...)` and passes it to `es.NewDB`, since
`OpenSQLPool` only knows a driver by name.

## Quick start

```go
ctx := context.Background()

// The app owns the pool and the migrations.
pool, err := es.OpenSQLPool(es.ConnOptions{
	Driver:  "sqlite",
	DSN:     filepath.Join(dataDir, "app.db"),
	Pragmas: []string{"PRAGMA foreign_keys = ON"},
})
if err != nil {
	return err
}
if err := es.EnsureSchema(ctx, pool, es.DefaultSchemaPrefix); err != nil {
	return err
}
_, _ = pool.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS todos (
	id TEXT PRIMARY KEY, title TEXT NOT NULL, done BOOLEAN NOT NULL DEFAULT 0
)`)

config := es.DefaultConfig()
config.Transport = es.HTTPTransport{
	PushURL: server + "/api/sync/events",
	PullURL: server + "/api/sync/events",
}

engine, err := es.Open(ctx, es.NewDB(pool), config, &es.Table{
	Name:    "todos",
	Key:     "id",
	Columns: []string{"id", "title", "done"},
})
if err != nil {
	return err
}
defer engine.Close()

// Writes go through the engine; reads go straight through your pool.
if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "Ship"}); err != nil {
	return err
}
if err := engine.Update(ctx, "todos", "t1", map[string]any{"title": "Ship it"}); err != nil {
	return err
}
result, err := engine.Sync(ctx)

rows, err := pool.QueryContext(ctx, `SELECT id, title, done FROM todos`)
```

Structs work as rows too, as long as their JSON tags are column names:

```go
type Todo struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Done  bool   `json:"done"`
}
_ = engine.Insert(ctx, "todos", Todo{ID: "t2", Title: "Typed", Done: false})
```

## Writes

| Method                                       | Behaviour                                                                                                                         |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `engine.Insert(ctx, collection, row)`        | Insert; duplicate keys return `ErrDuplicateKey`                                                                                   |
| `engine.Update(ctx, collection, key, patch)` | Merge a patch; the event payload is the **whole row after the change**; missing rows return `ErrNotFound`                         |
| `engine.Delete(ctx, collection, key)`        | Delete; the event payload is the **whole deleted object**; a missing key is a no-op                                               |
| `engine.Write(ctx, func(*Writer) error)`     | One transaction, one `txId`. Each row touched nets to a single event. `Writer.Tx()` runs your own SQL inside the same transaction |
| `engine.Transact(ctx, func(Executor) error)` | Raw SQL in the engine's immediate write transaction, no events                                                                    |

Do not write synced tables directly with your pool: that bypasses the outbox.

## Sync

- `Sync(ctx)` pushes then pulls; overlapping calls queue behind a context-cancellable gate.
- `ManualSync(ctx)` also drains unresolved inbox rows even when sync is disabled.
- `PruneRowVersions(ctx)` drops watermarks for deleted rows that no pull can
  reach again; run it after `PruneSyncedEvents`.
- `StartAutoSync(ctx, opts)` returns a controller with `SyncNow(ctx)` and `Stop()`. Set `opts.Align`
  (e.g. `15 * time.Minute`, with optional `AlignOffset` / `AlignJitter`) to sync on
  fixed UTC wall-clock slots instead of `Interval`; failed runs retry at the next
  slot, and `SyncNow` stays immediate.
- `SetSyncEnabled(ctx, bool)` persists the device-local preference.
- `SubscribeChanges(func(Change))` is the replacement for `useLiveQuery`: forward
  changes to your UI's query cache.

`Transport` is an interface. `HTTPTransport` implements the TypeScript engines'
REST protocol; a custom transport can do RPC, a worker or a test backend.

## Schema

The internal tables are `es_outbox`, `es_inbox`, `es_deadletter`,
`es_rowversions`, `es_syncmeta` by default. Put `es.SchemaSQL(prefix)` into your
migration pipeline (or call `es.EnsureSchema` for prototypes). `Open` validates
every required table and column and fails with a named error if something is
missing. Domain tables are declared with one of two row stores (pass pointers),
or your own `es.RowStore`.

### `es.Table`: a column per field

Declare a column `JSON` (or `JSONB`) when it holds objects, arrays or must keep
a scalar's JSON type: the engine stores it as JSON text and decodes it on read,
so `{"contacts": ["c1"]}` comes back as an object, not a string. Writing an
object or array to a column that is not declared JSON fails with
`es.ErrStructuredValue` rather than silently turning into text.

```go
_, _ = pool.ExecContext(ctx, `CREATE TABLE resume (id TEXT PRIMARY KEY, name TEXT, layout JSON)`)
table := &es.Table{Name: "resume", Key: "id", Columns: []string{"id", "name", "layout"}}
```

### `es.JSONTable`: one JSON document per row

For apps whose rows are validated elsewhere (a schema library on the frontend)
or have many nested fields. Each row is stored whole as `(row_key, payload)`, so
payloads round-trip exactly and adding a field needs no migration.

```go
resumes := &es.JSONTable{Name: "resume"} // Key defaults to "id", Collection to Name
_ = es.EnsureJSONTables(ctx, pool, resumes) // or run es.JSONTableSQL("resume") in a migration
rows, err := resumes.List(ctx, pool)       // hydrate a frontend cache
```

### Querying a `JSONTable`

`JSONTable.Query` and `JSONTable.Count` filter, sort and page rows by fields of
the stored payload, so a host can expose one generic query (for example as a
Wails binding) instead of a method per screen. `es.Query` is plain JSON-friendly
data:

```go
rows, err := resumes.Query(ctx, pool, es.Query{
	Where: &es.Filter{And: []es.Filter{
		{Field: "userId", Op: es.OpEq, Value: userID},
		{Field: "layout.sections.0.enabled", Op: es.OpEq, Value: true},
		{Or: []es.Filter{
			{Field: "name", Op: es.OpILike, Value: "%front%"},
			{Field: "headline", Op: es.OpILike, Value: "%front%"},
		}},
	}},
	OrderBy: []es.OrderTerm{{Field: "updatedAt", Desc: true}},
	Limit:   20,
	Offset:  40,
})
total, err := resumes.Count(ctx, pool, nil)
```

Operators: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `in`, `like` (case-sensitive),
`ilike`, `isNull`; combinators `and`, `or`, `not`. Fields are payload paths
(`a.b.0.c`) validated segment by segment; the JSON path and every value are bound
parameters, so input is never spliced into SQL. Bad input fails with
`es.ErrBadQuery`. Ordering always ends with the row key, so pages are stable.

## History

`engine.Outbox(ctx)` and `engine.Inbox(ctx)` return the device's event history;
the entries marshal to the same JSON field names as the TypeScript
`OutboxEntry` / `InboxEntry`. `engine.ForgetEvents(ctx, ids)` drops events a
history view squashed away: only synced outbox and resolved inbox events are
removed, everything else is skipped and counted. Domain rows never change.

## Wails

Register a service with bound methods for writes and reads, and forward change
events to the frontend:

```go
engine.SubscribeChanges(func(c es.Change) { app.Event.Emit("es:change", c) })
```

In the webview:

```ts
Events.On("es:change", (c) => queryClient.invalidateQueries({ queryKey: [c.collection] }));
```

Open the engine during startup; cancel the app context before `engine.Close()`.

## Portable SQL

The engine's own SQL avoids `FILTER` clauses and `WITHOUT ROWID` tables, and
fully consumes and closes every result set before the next write, so it also
runs on engines stricter than SQLite (it was first built against Turso; see
[PLAN.md §12](./PLAN.md#12-turso-database-findings-and-rules)).
`schema_test.go` guards these rules. PRAGMAs are per connection, which is why
`OpenSQLPool` applies them to each one.

## Testing

```bash
go test ./...                 # modernc.org/sqlite
go test -tags liustack ./...  # github.com/liustack/sqlite
go test -race ./...
```

Integration tests use a temporary file, never `:memory:` (each pooled
connection would get its own independent in-memory database).

`testdata/cravfted-library.json` is real data written by the TypeScript engine
in a production app (the CraVfted sample library plus a real user's imported
résumé): every row and the outbox events that produced them. The real-data
tests (`realdata_test.go`) check that rows round-trip exactly through
`JSONTable` and JSON columns, that the TypeScript-authored events replay into
the same final state on a Go device, that two Go devices converge, and that
history reads and `ForgetEvents` leave rows untouched. Regenerate it from the
app with:

```bash
SYNC_FIXTURE_OUT=$PWD/testdata/cravfted-library.json \
  pnpm --dir ../../../../fullstack/cravfted --filter @repo/app-db test export-sync-fixture
```

## Status

Core engine, maintenance, HTTP transport and auto-sync are implemented and
tested on **both** `modernc.org/sqlite` and `tursogo`; no Turso-specific code was
needed. `JSONTable`, JSON columns and history reads are tested on real app data
(above). `PruneRowVersions` bounds `es_rowversions` (see ARCHITECTURE.md). Still
to do: server-coordinated compaction (`POST /sync/compact`), codec fuzzing and a
large-event soak test.
