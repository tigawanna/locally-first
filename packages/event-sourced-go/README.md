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

The host app chooses the `database/sql` driver. For a Wails app using Turso:

```go
import (
	_ "turso.tech/database/tursogo" // no CGo: prebuilt native library via purego
	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
)
```

`modernc.org/sqlite` also works; the test suite runs on both.

## Quick start

```go
ctx := context.Background()

// The app owns the pool and the migrations.
pool, err := es.OpenSQLPool(es.ConnOptions{
	Driver:  "turso",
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

engine, err := es.Open(ctx, es.NewDB(pool), config, es.Table{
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
- `StartAutoSync(ctx, opts)` returns a controller with `SyncNow(ctx)` and `Stop()`.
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
missing. Declare domain tables with `es.Table`; for custom column handling,
implement `es.RowStore` instead.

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

## Turso notes

The `tursogo` driver needs no CGo but loads a prebuilt native library at first
open. Its SQL has a few deliberate differences from SQLite that the engine
accounts for (no `FILTER` clauses, no `WITHOUT ROWID` for writable tables, one
active write statement per connection, PRAGMAs are per connection). See
[PLAN.md §12](./PLAN.md#12-turso-database-findings-and-rules). One process owns
the database file: mixing SQLite and Turso processes on the same file is
unsupported.

## Testing

```bash
go test ./...                 # modernc.org/sqlite
go test -tags turso ./...     # turso.tech/database/tursogo
go test -race ./...
```

Integration tests use a temporary file, never `:memory:` (each pooled
connection would get its own independent in-memory database).

## Status

Core engine, maintenance, HTTP transport and auto-sync are implemented and
tested on **both** `modernc.org/sqlite` and `tursogo`; no Turso-specific code was
needed. Still to do: a runnable Wails example app, codec fuzzing and a large-event
soak test.
