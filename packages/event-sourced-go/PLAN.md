# `event-sourced-go`: build plan

A Go port of [`event-sourced-collection`](../event-sourced-collection) for Wails
desktop apps, running on Turso Database.

- **Status:** Phases 0–8 implemented and green under `go test -race ./...`
  on both `modernc.org/sqlite` and `turso.tech/database/tursogo`. Written 2026-12-04.
- **Source of truth for behaviour:** `event-sourced-collection` at commit `4680f99`
  (`ARCHITECTURE.md`, `docs/sync.md`, `src/internal/*`).
- **Companion engine:** [`event-sourced-drizzle`](../event-sourced-drizzle) already
  proved the same pipeline works over real SQL tables with user-owned schema. This
  port starts from the TanStack engine's semantics (the more correct of the two) and
  borrows the Drizzle engine's SQL-first shape.

---

## Implementation status

| Phase                      | State                                                                               | Evidence                                                                             |
| -------------------------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| 0 — verify the ground      | Done: driver source and `COMPAT.md` read; runtime spike and full suite run on Turso | §2.6, §2.7                                                                           |
| 1 — foundation             | Done                                                                                | `wire.go`, `codec.go`, `sqldb.go`, `schema.go`, `store.go`, `uuidv7.go` + unit tests |
| 2 — local writes           | Done                                                                                | `write.go`, `fold.go`, `meta.go`, `engine.go` + `write_test.go`                      |
| 3 — replay                 | Done                                                                                | `replay.go`, `inbox.go` + `replay_test.go`                                           |
| 4 — push                   | Done                                                                                | `push.go` + `push_test.go`                                                           |
| 5 — pull and sync cycle    | Done                                                                                | `pull.go`, `sync_cycle.go` + `sync_test.go`                                          |
| 6 — compaction             | Done                                                                                | `compact_public.go` + `api_test.go`                                                  |
| 7 — maintenance            | Done                                                                                | `maintenance.go` + `api_test.go`                                                     |
| 8 — auto-sync and HTTP     | Done                                                                                | `autosync.go`, `http_transport.go` + `api_test.go`                                   |
| 9 — Wails example and docs | README and architecture notes written; example app pending                          | `README.md`, `ARCHITECTURE.md`                                                       |
| 10 — hardening             | Pending: codec fuzzing, soak test, driver matrix                                    |                                                                                      |

Tests run against a real SQLite file through `database/sql`. The suite is
driver-switched: `go test -tags turso ./...` selects `tursogo` instead of
`modernc.org/sqlite` once its native library is available. `go.mod` declares
`go 1.26.0` (required by `modernc.org/sqlite v1.63.0`; your app is on 1.26).

---

## Contents

1. [Summary](#1-summary)
2. [What was verified before writing this plan](#2-what-was-verified-before-writing-this-plan)
3. [Goals and non-goals](#3-goals-and-non-goals)
4. [Architecture](#4-architecture)
5. [The storage seam: `DB`](#5-the-storage-seam-db)
6. [Domain tables: `Table` and `RowStore`](#6-domain-tables-table-and-rowstore)
7. [Internal schema](#7-internal-schema)
8. [Wire protocol](#8-wire-protocol)
9. [Engine behaviour, pipeline by pipeline](#9-engine-behaviour-pipeline-by-pipeline)
10. [Concurrency model](#10-concurrency-model)
11. [Parity: every TanStack-engine concept and its fate](#11-parity-every-tanstack-engine-concept-and-its-fate)
12. [Turso Database: findings and rules](#12-turso-database-findings-and-rules)
13. [Embedding in Wails](#13-embedding-in-wails)
14. [Public API](#14-public-api)
15. [Test plan](#15-test-plan)
16. [Build phases](#16-build-phases)
17. [Risks](#17-risks)
18. [Open questions](#18-open-questions)
19. [Appendix: option mapping and file layout](#19-appendix-option-mapping-and-file-layout)

---

## 1. Summary

Build one small Go module, `event-sourced-go`, that behaves like
`event-sourced-collection` against the same sync server: every local `insert` /
`update` / `delete` appends an event to an outbox, sync pushes the outbox and pulls
remote events into an inbox, and pulled events are replayed into domain tables with
per-row watermarks so replicas converge.

Three things make the Go version **smaller and more robust** than the TypeScript one,
and they drive the whole design:

| TanStack engine needs                                                         | Why                                                                | Go engine                                                                                   |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------- |
| `prepared` outbox status, hidden `outboxjournal`, `recoverOutbox()`           | A domain write and its outbox row were two separate durable writes | **Gone.** Domain row + outbox row + row version commit in **one SQL transaction**           |
| `outboxGate`, `serialQueue`, Web Locks, leader election                       | Async gaps and multiple browser tabs                               | One process-wide write mutex, one sync gate, an in-memory set of in-flight event ids        |
| `acceptMutations`, backend-reset "commit marker", incremental status counters | No transaction spanning state and meta collections                 | Direct SQL in the same transaction; resets are one atomic transaction; counts are plain SQL |

Three things get **harder** in Go and are designed for explicitly:

- **No reactive query layer.** `useLiveQuery` is replaced by change notifications
  that the Wails app forwards to the frontend's query cache (§9.9, §13).
- **No dynamic schema.** Tables are declared up front and validated at `Open`
  (§6, §7).
- **Typed columns instead of JSON objects.** A small codec defines how SQLite
  values become wire payloads (§6.1), with rules verified against both drivers (§2).

The wire types are byte-for-byte compatible with the TypeScript engines, so a Go
desktop client and a browser client can share one backend.

---

## 2. What was verified before writing this plan

Per this repo's `AGENTS.md` ("check assumptions with a short script before locking
an implementation"), the risky assumptions were checked before any design was fixed.

### 2.1 Environment

| Fact                                 | Value                                                                                                                                                                                                    |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Go toolchain                         | go1.27.1 linux/amd64                                                                                                                                                                                     |
| Existing Wails app in this workspace | `assets-toolbox/apps/desktop`: **Wails v3** (`wails/v3/pkg/application`), `go 1.26`, `modernc.org/sqlite v1.63.0`, `log/slog`, context-first APIs, bound struct registered with `application.NewService` |
| Turso driver (per your preference)   | `turso.tech/database/tursogo v0.8.4` (the `github.com/tursodatabase/turso-go` path is archived)                                                                                                          |

### 2.2 "Pure Go" means no CGo, not no native code

`tursogo` loads a **prebuilt native library** (the Rust engine with a C ABI) through
`purego`. Nothing is compiled from C and no C toolchain is needed, but a shared
library is extracted and loaded at runtime. Its README still carries a BETA warning.
That is why §12 lists exact rules and §17 recommends keeping `modernc.org/sqlite`
as a tested fallback. The engine only ever talks to `database/sql`, so the driver is
a host-app choice.

### 2.3 Ran: `modernc.org/sqlite` v1.63.0 on SQLite 3.54.1 (baseline)

| Check                                                                                                 | Result                                                                                                                                                       |
| ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Scan into `any`                                                                                       | `TEXT` → `string`, `INTEGER` → `int64`, `REAL` → `float64`, `BLOB` → `[]byte`                                                                                |
| `BOOLEAN`-declared column                                                                             | comes back as `int64` 0/1. **Booleans do not round-trip without declared-type awareness**                                                                    |
| `DATETIME`-declared column                                                                            | text values come back as `time.Time`; integer values stay `int64`                                                                                            |
| Binding `json.Number("12345678901234567")` into an `INTEGER` column                                   | stored as **REAL, precision lost**. Never bind `json.Number`; normalise to `int64` / `float64` first                                                         |
| Affinity                                                                                              | `1.0` and `"1"` into an `INTEGER` column both store as integer 1; text `'42'` matches an `INTEGER` primary key and integer `42` matches a `TEXT` primary key |
| `INSERT … ON CONFLICT DO UPDATE … WHERE`, `RETURNING`, savepoints inside a `database/sql` transaction | all work                                                                                                                                                     |
| `Commit` after `Commit`                                                                               | `sql: transaction has already been committed or rolled back`                                                                                                 |
| `rows.ColumnTypes()[i].DatabaseTypeName()`                                                            | returns the declared type                                                                                                                                    |

### 2.4 Read in the Turso driver source (v0.8.4)

These are certain from the code and each one changes the design:

| Finding                                                                                                                                                | Consequence                                                                                  |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| DSN is just a path plus `?experimental=…&async=…&vfs=…&encryption_*…&_busy_timeout=<ms>`. There is **no `_pragma=` option** (that is modernc-specific) | Per-connection PRAGMAs must be applied by a connector wrapper (§5.3)                         |
| `BeginTx` runs plain `BEGIN` (deferred) and **ignores `driver.TxOptions`**                                                                             | The adapter manages transactions itself with `BEGIN IMMEDIATE` on a pinned connection (§5.2) |
| The driver does **not** implement `RowsColumnTypeDatabaseTypeName`                                                                                     | `ColumnTypes().DatabaseTypeName()` is empty. Declared types come from `PRAGMA table_info`    |
| `Next()` parses `TIMESTAMP` / `DATETIME` / `DATE`-declared text columns into `time.Time`                                                               | Payload codec must expect `time.Time` from such columns (§6.1)                               |
| No `NamedValueChecker`, so `database/sql`'s default conversion runs first                                                                              | The codec hands the driver only `int64`, `float64`, `string`, `bool`, `[]byte`, `nil`        |
| `ExecContext` runs several statements but binds arguments only to the first                                                                            | Never pass arguments with multi-statement SQL                                                |
| Every pooled connection is a separate Turso database handle on the same file                                                                           | Concurrent write transactions from the pool can contend (§5.2, §10)                          |
| Default busy timeout is 5000 ms                                                                                                                        | Fine as a default; expose it                                                                 |

### 2.5 Read in Turso's documentation (`COMPAT.md`, PRAGMA and Transactions pages)

| Finding                                                                                                                                                        | Consequence                                                         |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| `agg() FILTER (WHERE …)` is **not supported**                                                                                                                  | Status counts use `SUM(CASE …)`                                     |
| `WITHOUT ROWID` tables are effectively **insert-only** (UPDATE, DELETE and UPSERT are rejected)                                                                | `Open` refuses such tables                                          |
| Only **one active write statement per connection**; a half-read `INSERT … RETURNING` makes later statements fail and can force the transaction to roll back    | All writes go through `Exec`; `RETURNING` is never used on writes   |
| `SAVEPOINT`, `RELEASE`, `ROLLBACK TO` are supported but return `SQLITE_BUSY` while a write statement is active                                                 | Savepoints are an optional optimisation, used only carefully (§9.3) |
| **One writer at a time by default**; MVCC (`BEGIN CONCURRENT`) is opt-in and experimental                                                                      | The engine is strictly single-writer                                |
| UPSERT, `RETURNING`, `ON CONFLICT`, `BEGIN IMMEDIATE`, `PRAGMA table_info`, `PRAGMA table_list`, all JSON functions, `CASE`, `CHECK` constraints are supported | No blockers for the planned SQL                                     |
| "We don't support mixed SQLite and Turso in multi-process scenarios"                                                                                           | One process owns the database file (§12, §17)                       |
| Text must be valid UTF-8                                                                                                                                       | Fine for Go strings and JSON payloads                               |

### 2.6 Ran against the Turso engine (Phase 0, complete)

`turso.tech/database/tursogo v0.8.4`, engine `sqlite_version()` 3.50.4, Go 1.27.1:

| Check                                                                                                           | Result                                                                                                                                                             |
| --------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Scan into `any`                                                                                                 | `TEXT` → `string`, `INTEGER` → `int64`, `REAL` → `float64`, `BLOB` → `[]byte`; `BOOLEAN` → `int64` 0/1; `DATETIME`-declared text → `time.Time`                     |
| `json.Number("12345678901234567")` into `INTEGER`                                                               | stored as an **exact int64** on Turso (modernc turned it into a lossy REAL). The codec still normalises explicitly, so behaviour is identical on both              |
| `rows.ColumnTypes()[i].DatabaseTypeName()`                                                                      | **empty** on every column, confirming that declared types must come from `PRAGMA table_info`                                                                       |
| `PRAGMA table_info`                                                                                             | returns all declared types and the primary-key flag, as documented                                                                                                 |
| PRAGMA defaults                                                                                                 | `journal_mode = wal`, `synchronous = 2` (FULL), `foreign_keys = 0` (off), `busy_timeout = 5000`                                                                    |
| Two write transactions on separate connections                                                                  | The second waits the full 5 s and then fails `turso: database is busy: database is locked`. Confirms the single-writer adapter is necessary, not merely convenient |
| Upsert with `WHERE`, `INSERT OR IGNORE`, `ON CONFLICT DO UPDATE`, `SUM(CASE …)`, `json_valid` CHECK constraints | covered by the passing engine suite on Turso (writes, replay, push, pull, reset)                                                                                   |
| Prebuilt library platforms                                                                                      | darwin amd64/arm64, linux amd64/arm64 (glibc and musl), windows amd64/arm64 — the Wails targets are covered                                                        |
| Durability across reopen                                                                                        | covered by `TestReopenKeepsClientIDAndData` on both drivers                                                                                                        |

The dedicated throughput spike was abandoned because a deliberately failed write
transaction poisoned its throwaway connection pool; it produced no trustworthy
numbers. The engine suite itself runs in ~1.4 s on Turso while exercising
hundreds of short transactions, which is sufficient evidence that one
transaction per replayed event is acceptable. Revisit §9.3 only if an
application-scale soak test says otherwise.

### 2.7 Full suite on Turso

```bash
go test -tags turso ./...   # ok, both packages
go test -race ./...         # ok on the default (modernc) driver
```

No Turso-specific code changes were needed: the SQL rules derived from the
driver source and `COMPAT.md` were sufficient on the first run.

- [ ] Which platforms the prebuilt library covers (the app's build targets)

---

## 3. Goals and non-goals

### Goals

1. **Behavioural parity** with `event-sourced-collection`: same sync pipeline,
   same defaults, same failure handling, same dead-letter semantics, same server
   contract.
2. **Wire compatibility**: a Go client and a TypeScript client interoperate on one
   backend. Verified by golden-JSON tests (§15).
3. **Embeddable**: the host app owns the database handle, the schema and the
   migrations. The engine takes a small `DB` interface and never opens, migrates or
   closes the database on its own.
4. **Tweakable without forking**: table names, domain-table access and the
   transport are interfaces or options.
5. **Safe by construction on one device**: goroutine-safe, no ambient/global state,
   hard to bypass the outbox by accident.
6. **Readable**: descriptive names, `if` statements over nested ternaries, and a
   throwaway check before any behaviour is locked in (per `AGENTS.md`).

### Non-goals

- Reactive queries, virtual props (`$synced`, `$origin`) or an ORM. Reads stay
  plain SQL in the host app.
- Schema migrations. The engine ships its DDL as strings and validates at `Open`.
- Multi-tab or multi-process coordination. One engine per database file.
- CRDTs, field merging, automatic rebase, realtime subscribe (same limits as the
  TanStack engine).
- Turso Cloud sync (`NewTursoSyncDb`). Turso is used only as the embedded storage
  engine; the event-sourced push/pull protocol stays the sync mechanism so the Go
  client remains interchangeable with the browser clients. Revisited only if you
  ask for it.

---

## 4. Architecture

```
┌──────────────────────────── Go process (Wails app) ────────────────────────────┐
│                                                                               │
│  UI goroutines ── Insert / Update / Delete ──▶ Write session ──┐              │
│  (bound methods)        (never raw SQL on synced tables)        │ one tx       │
│                                                                ▼              │
│  ┌─────────────────── domain tables (yours) ───────────────────────────┐      │
│  │ todos │ projects │ …                                                │      │
│  └─────────────────────────────────────────────────────────────────────┘      │
│            ▲  replay (same transaction as the inbox row)   │ domain write    │
│            │                                                ▼                 │
│  ┌────────────────────┐  ┌────────────────────┐  ┌──────────────────────┐     │
│  │ es_inbox           │  │ es_outbox          │  │ es_rowversions       │     │
│  │ pulled events      │  │ local mutations    │  │ per-row watermark    │     │
│  └────────────────────┘  └────────────────────┘  └──────────────────────┘     │
│  ┌────────────────────┐  ┌────────────────────┐                               │
│  │ es_deadletter      │  │ es_syncmeta        │  cursor · clientId · backendId│
│  └────────────────────┘  └────────────────────┘                               │
│                                                                               │
│  Sync cycle (one at a time): push ──▶ pull ──▶ re-push after a backend reset  │
└──────────────────────────────┬────────────────────────────────────────────────┘
                  push (batched, backoff)  │  pull (since syncmeta.pull_cursor)
                                               ▼
                              Same server as event-sourced-collection
```

Everything lives in one Go package, `eventsourced`, split by concern:

```
packages/event-sourced-go/
├── go.mod                 module github.com/tigawanna/locally-first/packages/event-sourced-go
├── PLAN.md                this document
├── engine.go              Engine, Open, Close, Sync, ManualSync, status, subscriptions
├── config.go              Config, DefaultConfig, option types
├── write.go               Write sessions, Insert, Update, Delete, Transact
├── sync_cycle.go          push → pull → re-push, syncBatch gate, results
├── push.go                due set, batching, outcomes, backoff, 413 splitting
├── pull.go                cursor, pagination, backend identity, requeue
├── replay.go              watermarks, upcasting, applying events, failure budget
├── fold.go                compactOnWrite and Compact(): chain folding
├── maintenance.go         dead letters, pruning, replica reset
├── autosync.go            scheduling goroutine
├── wire.go                OutboundEvent, ServerEvent, PushResponse, PullResponse
├── transport.go           Transport interface, HTTP transport
├── store.go               Table (declarative) and RowStore (custom seam)
├── sqldb.go               Executor, DB, NewDB, OpenSQLPool
├── codec.go               Payload, Key and column-type rules
├── schema.go              DDL, SchemaSQL, EnsureSchema, schema validation
├── hooks.go, changes.go   lifecycle hooks, change notifications
├── uuidv7.go
└── mocksync/              in-memory sync backend for tests (importable by users)
```

---

## 5. The storage seam: `DB`

### 5.1 The interfaces

```go
// Executor runs statements, either on the pool or inside an open transaction.
type Executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// DB is everything the engine needs from storage.
type DB interface {
	Executor
	// Write runs fn inside one BEGIN IMMEDIATE transaction and commits when fn
	// returns nil. Any error rolls everything back. Never commit or roll back tx
	// yourself, and never open a second transaction inside fn.
	Write(ctx context.Context, fn func(tx Executor) error) error
}

// NewDB adapts a *sql.DB that the host app already owns.
func NewDB(sqlDB *sql.DB) DB
```

`*sql.DB` is not itself a `DB`, on purpose. The engine needs a transaction runner
it can rely on, and the standard `BeginTx` returns a concrete `*sql.Tx`, which
cannot be wrapped or decorated. `DB` is small enough to implement by hand if you
want to plug in your own pooling, logging or retries.

### 5.2 Why the adapter owns the transaction

**Decision:** `NewDB` pins one pooled connection per `Write`, issues `BEGIN IMMEDIATE`,
runs `fn`, then `COMMIT` or `ROLLBACK`, all under one process-wide mutex.

**Why:**

- The Turso driver issues a deferred `BEGIN` and ignores transaction options. A
  deferred read-then-write transaction fails immediately with a busy-snapshot error
  if another connection wrote in between. `BEGIN IMMEDIATE` takes the write lock up
  front, so that cannot happen.
- Turso allows one writer at a time. Serialising every engine write on one
  connection means the engine's own pooled connections never fight each other.
- `fn` can only use the executor it is given, so a nested transaction (which would
  deadlock on a single write connection) is impossible to write by accident.
- It works identically on `modernc.org/sqlite`, so the same suite runs on both.

The network calls in a sync cycle always happen **outside** `Write`, so the UI never
waits on the network while holding the write lock.

### 5.3 Opening the pool (optional helper)

```go
type ConnOptions struct {
	Driver       string        // "turso" or "sqlite"
	DSN          string        // for Turso this is just the file path
	BusyTimeout  time.Duration // default 5s
	Pragmas      []string      // e.g. "PRAGMA foreign_keys = ON": applied to every new connection
	MaxOpenConns int           // default 4
}

// OpenSQLPool opens a *sql.DB whose every connection gets opts.Pragmas.
func OpenSQLPool(opts ConnOptions) (*sql.DB, error)
```

`db.Exec("PRAGMA foreign_keys = ON")` on a pool configures **one** connection; the
next connection the pool opens starts with the default again. The existing
`assets-toolbox` desktop store does exactly that. `OpenSQLPool` wraps the driver's
connector so each new connection runs the PRAGMAs. It is optional: bring your own
`*sql.DB` and call `NewDB` if you prefer.

### 5.4 Host-app rule

Any write the app makes **outside** `Engine.Write` / `Engine.Transact` contends with
the engine for Turso's single write lock. It will wait up to the busy timeout and
then fail with `SQLITE_BUSY`. Route writes through the engine (even for
non-synced tables), or accept that risk knowingly. Reads from any connection are
fine in WAL mode.

---

## 6. Domain tables: `Table` and `RowStore`

Go cannot create tables at runtime the way TinyBase does, so every synced table is
declared before `Open`.

### 6.1 Declarative: `Table`

```go
todos := es.Table{
	Name:    "todos",
	Key:     "id",
	Columns: []string{"id", "title", "status", "created_at", "updated_at"},
}
```

- `Name` is the SQL table name. `Collection` (the id on the wire) defaults to it.
- `Key` must be a single-column primary key.
- `Columns` lists exactly the columns the engine writes, in a stable order. Leave
  out generated columns and columns with side effects.
- `LocalOnly: true` persists rows but authors no events and skips pulled events.

At `Open` the engine reads `PRAGMA table_info` once per table and fails fast with a
specific message if the table is missing, a listed column is missing, the key is not
the primary key, or the table is `WITHOUT ROWID`. It also records each column's
declared type for the codec.

The engine builds five statements per table once, at `Open`:

| Operation         | Statement                                                                                              |
| ----------------- | ------------------------------------------------------------------------------------------------------ |
| `Insert`          | `INSERT INTO t (provided columns) VALUES (?, …)`; a duplicate key is `ErrDuplicateKey`                 |
| `Update`          | `UPDATE t SET all non-key columns = ? WHERE pk = ?`                                                    |
| `Upsert` (replay) | `INSERT INTO t (all columns) VALUES (?, …) ON CONFLICT(pk) DO UPDATE SET non-key columns = excluded.…` |
| `Get`             | `SELECT all columns FROM t WHERE pk = ?`                                                               |
| `Delete`          | `DELETE FROM t WHERE pk = ?`                                                                           |

That is the whole "query builder".

### 6.2 The seam: `RowStore`

```go
// RowStore is how the engine reads and writes one table.
type RowStore interface {
	CollectionID() string
	KeyColumn() string
	IsLocalOnly() bool
	// Get returns the row for key, or nil when it does not exist.
	Get(ctx context.Context, tx Executor, key Key) (Payload, error)
	// Put writes a full row. InsertStrict fails on a duplicate key; Upsert replaces.
	Put(ctx context.Context, tx Executor, row Payload, mode PutMode) error
	// Delete removes the row and reports whether it existed.
	Delete(ctx context.Context, tx Executor, key Key) (bool, error)
}
```

`*Table` satisfies `RowStore`. A table with unusual needs (an encrypted column, a
view over two tables, soft delete, extra audit rows) implements `RowStore` with
your own SQL, and the engine treats it like any other table. This is the "provide
your own queries" seam: everything else (outbox, retries, compaction, dead letters)
keeps working.

### 6.3 Payload codec

```go
// Payload is a row as a JSON object keyed by column name. It is what travels on
// the wire and what gets stored in the outbox.
type Payload map[string]any

// Key is a row's primary key: a string or an int64.
type Key any
```

Inputs accepted by `Insert` / `Update`: `Payload`, any struct (JSON tags name the
columns), `json.RawMessage`, `[]byte`. The codec normalises everything through
`encoding/json` with `UseNumber`, then applies these rules:

| Situation                                                    | Rule                                                                                       |
| ------------------------------------------------------------ | ------------------------------------------------------------------------------------------ |
| JSON integer                                                 | `int64`                                                                                    |
| JSON decimal                                                 | `float64`                                                                                  |
| Column declared `BOOLEAN` / `BOOL`                           | read `0`/`1` as `false`/`true`; write `bool` as `0`/`1`                                    |
| Column declared `DATETIME`, `TIMESTAMP`, `DATE` holding text | the driver returns `time.Time`; it is encoded as an RFC 3339 string                        |
| Column declared `BLOB`                                       | `[]byte` ↔ base64 string                                                                   |
| Key                                                          | string or `int64`; integral floats and `json.Number` are normalised to `int64`             |
| Unknown column on a **local** write                          | rejected (`ErrUnknownColumn`): catches typos                                               |
| Unknown column on a **replayed** event                       | dropped with a debug log: an older desktop build must not wedge on a newer client's events |

JSON produced by Go from a `Payload` has sorted keys, so `maxPushBytes` measurement
is deterministic.

**Wire limit inherited from the protocol:** JavaScript reads JSON numbers as
doubles. Keep `INTEGER` values within ±2^53, or store them as `TEXT`.

---

## 7. Internal schema

The engine owns five tables. It does not create them; it ships the DDL and checks
it. Names use a configurable prefix (`es_` by default).

```sql
-- Local mutations waiting for the server. One row per event.
CREATE TABLE IF NOT EXISTS es_outbox (
  event_id        TEXT PRIMARY KEY,
  collection_id   TEXT NOT NULL CHECK (collection_id <> ''),
  type            TEXT NOT NULL CHECK (type IN ('insert','update','delete')),
  key             TEXT NOT NULL,              -- text form of the row key
  payload         TEXT NOT NULL CHECK (json_valid(payload)),  -- the full row after the change
  previous        TEXT,                       -- JSON pre-image; stays local unless SendPrevious
  tx_id           TEXT NOT NULL,
  client_id       TEXT NOT NULL,
  schema_version  INTEGER NOT NULL DEFAULT 1,
  base_version    TEXT,                       -- row version this edit was authored against
  timestamp       INTEGER NOT NULL,           -- ms since epoch, author's clock
  local_seq       INTEGER NOT NULL UNIQUE,    -- queue position on this device
  global_seq      INTEGER,                    -- assigned by the server on confirmation
  is_synced       INTEGER NOT NULL DEFAULT 0 CHECK (is_synced IN (0,1)),
  sync_status     TEXT NOT NULL DEFAULT 'pending' CHECK (sync_status IN ('pending','synced','failed')),
  attempt_count   INTEGER NOT NULL DEFAULT 0,
  last_attempt_at INTEGER,
  next_attempt_at INTEGER,
  last_error      TEXT,
  last_error_code TEXT,
  retryable       INTEGER CHECK (retryable IN (0,1) OR retryable IS NULL),
  is_compaction   INTEGER NOT NULL DEFAULT 0 CHECK (is_compaction IN (0,1)),
  compacted_at    INTEGER
);
CREATE INDEX IF NOT EXISTS es_outbox_due ON es_outbox (is_synced, next_attempt_at, local_seq);
CREATE INDEX IF NOT EXISTS es_outbox_row ON es_outbox (collection_id, key, local_seq);
CREATE INDEX IF NOT EXISTS es_outbox_tx  ON es_outbox (tx_id);

-- Pulled events and their replay markers.
CREATE TABLE IF NOT EXISTS es_inbox (
  event_id       TEXT PRIMARY KEY,
  global_seq     INTEGER NOT NULL,
  collection_id  TEXT NOT NULL,
  type           TEXT NOT NULL CHECK (type IN ('insert','update','delete')),
  key            TEXT NOT NULL,
  payload        TEXT NOT NULL CHECK (json_valid(payload)),
  previous       TEXT,
  client_id      TEXT,
  schema_version INTEGER NOT NULL DEFAULT 1,
  timestamp      INTEGER NOT NULL,
  is_synced      INTEGER NOT NULL DEFAULT 0 CHECK (is_synced IN (0,1)),  -- resolved: applied or skipped
  is_skipped     INTEGER NOT NULL DEFAULT 0 CHECK (is_skipped IN (0,1)),
  skip_reason    TEXT,
  attempt_count  INTEGER NOT NULL DEFAULT 0,
  last_error     TEXT
);
CREATE INDEX IF NOT EXISTS es_inbox_pending ON es_inbox (is_synced, global_seq);

-- Terminal failures, both directions.
CREATE TABLE IF NOT EXISTS es_deadletter (
  event_id       TEXT PRIMARY KEY,
  direction      TEXT NOT NULL CHECK (direction IN ('outbound','inbound')),
  reason         TEXT NOT NULL,  -- rejected | maxAttemptsExceeded | conflict | manual | replayFailed
  message        TEXT NOT NULL,
  code           TEXT,           -- e.g. CONFLICT, PAYLOAD_TOO_LARGE
  attempt_count  INTEGER NOT NULL,
  failed_at      INTEGER NOT NULL,
  collection_id  TEXT NOT NULL,
  type           TEXT NOT NULL,
  key            TEXT NOT NULL,
  payload        TEXT NOT NULL CHECK (json_valid(payload)),
  previous       TEXT,
  tx_id          TEXT,
  client_id      TEXT,
  schema_version INTEGER NOT NULL DEFAULT 1,
  base_version   TEXT,
  timestamp      INTEGER NOT NULL,
  local_seq      INTEGER,        -- NULL for inbound events
  global_seq     INTEGER         -- NULL for events the server never accepted
);

-- Last version applied to each row. Always maintained; makes replay idempotent.
CREATE TABLE IF NOT EXISTS es_rowversions (
  collection_id TEXT NOT NULL,
  key           TEXT NOT NULL,
  version       TEXT NOT NULL,   -- event id of the last write applied to this row
  global_seq    INTEGER,         -- highest server sequence applied; NULL after a local-only write
  PRIMARY KEY (collection_id, key)
);

-- Exactly one row.
CREATE TABLE IF NOT EXISTS es_syncmeta (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  client_id       TEXT NOT NULL,
  backend_id      TEXT,
  pull_cursor     INTEGER NOT NULL DEFAULT 0,
  is_sync_enabled INTEGER NOT NULL DEFAULT 1 CHECK (is_sync_enabled IN (0,1)),
  last_sync_at    INTEGER,
  last_error      TEXT
);
```

Differences from the TanStack engine's reserved collections:

- No `prepared` status and no `outboxjournal`: writes are atomic, so there is
  nothing to reconcile after a crash.
- `syncmeta` is one typed row rather than a key/value table. There is no legacy
  database to upgrade from, so the "cursor derived from the inbox" fallback is gone.
- You may add columns to these tables. The engine always names its columns
  explicitly, so yours survive.

```go
// For your migration tool: the statements above, with your prefix.
func SchemaSQL(prefix string) ([]string, error)

// For prototypes: apply them. Production apps should paste SchemaSQL into their
// own migration pipeline.
func EnsureSchema(ctx context.Context, db Executor, prefix string) error
```

`Open` runs `verifySchema`: every internal table exists with every required column,
and every `Table` passes the checks in §6.1. A wrong schema is a startup error with
the offending table and column in the message, never a runtime surprise.

Reserved collection ids, rejected at `Open`: `outbox`, `inbox`, `deadletter`,
`syncmeta`, `rowversions`, `outboxjournal`.

---

## 8. Wire protocol

Identical to `event-sourced-collection` (`core/types.ts`, `docs/sync.md`). Field
names, nullability and optionality are pinned by golden-JSON tests.

```go
type MutationType string // "insert" | "update" | "delete"

type OutboundEvent struct {
	EventID       string       `json:"eventId"`
	CollectionID  string       `json:"collectionId"`
	Type          MutationType `json:"type"`
	Key           Key          `json:"key"`                 // string or number
	Payload       Payload      `json:"payload"`             // the full row after the change
	Previous      *Payload     `json:"previous,omitempty"`  // only with SendPrevious
	TxID          string       `json:"txId"`
	ClientID      string       `json:"clientId"`
	SchemaVersion int          `json:"schemaVersion"`
	BaseVersion   *string      `json:"baseVersion"`          // always present; null when conflict detection is off
	Timestamp     int64        `json:"timestamp"`           // ms
	Compaction    bool         `json:"compaction,omitempty"`
	CompactedAt   *int64       `json:"compactedAt,omitempty"`
}

type ServerEvent struct {
	GlobalSeq     int64        `json:"globalSeq"`
	EventID       string       `json:"eventId"`
	CollectionID  string       `json:"collectionId"`
	Type          MutationType `json:"type"`
	Key           Key          `json:"key"`
	Payload       Payload      `json:"payload"`
	Previous      *Payload     `json:"previous,omitempty"`
	TxID          *string      `json:"txId,omitempty"`
	ClientID      *string      `json:"clientId,omitempty"`
	SchemaVersion *int         `json:"schemaVersion,omitempty"` // nil = 1
	Timestamp     int64        `json:"timestamp"`
	Cursor        string       `json:"cursor,omitempty"`
}

type PushResponse struct {
	Confirmed []PushConfirmation `json:"confirmed"`
	Failed    []PushFailure      `json:"failed,omitempty"`
}

type PullResponse struct {
	Events    []ServerEvent `json:"events"`
	Cursor    string        `json:"cursor"`
	HasMore   bool          `json:"hasMore"`
	BackendID *string       `json:"backendId,omitempty"`
}
```

Notes:

- The HTTP transport decodes responses with `UseNumber`, so large integers in
  payloads and numeric keys arrive exactly.
- One tolerated difference: where TypeScript sends `"compactedAt": null`, Go omits
  the field. The reference server reads `event.compactedAt ?? null`, so both are
  equivalent.
- **Update payloads are the full row after the change**, as in the TanStack engine
  and `docs/sync.md`. (`event-sourced-drizzle` sends partial patches. The Go port
  follows the TanStack engine because compaction, replay and the server's conflict
  check all assume a full row. See §18.)

---

## 9. Engine behaviour, pipeline by pipeline

Each subsection names the TypeScript source it ports so the two can be read side by
side.

### 9.1 Startup — ports `create-event-sourced-db.ts`

1. `verifySchema` (§7). Learn declared column types.
2. Load or create the `syncmeta` row. Resolve `clientId`: configured value, then
   the stored one, then a fresh UUIDv7 which is persisted.
3. Resolve the sync preference: `Config.SyncEnabled` if set, else the stored value,
   else `true`.
4. Drain unresolved inbox rows in `global_seq` order (§9.3), with the same
   failure budget as a pull. This is the startup replay the TanStack engine does
   after its own recovery step, which Go does not need.
5. Fire `Hooks.OnReady(clientID, pullCursor)`.

There is no `prepared` reconciliation and no fold journal to finish.

### 9.2 Local writes — ports `mutation-hook.ts` + `compact-outbox.ts`

```go
// Write runs fn in one transaction. Every event it authors shares one txId, which
// the server commits atomically. If fn returns an error nothing is kept.
func (e *Engine) Write(ctx context.Context, fn func(w *Writer) error) error
func (w *Writer) Insert(ctx context.Context, collection string, row any) error
func (w *Writer) Update(ctx context.Context, collection string, key any, patch map[string]any) error
func (w *Writer) Delete(ctx context.Context, collection string, key any) error
func (w *Writer) Tx() Executor // run your own SQL in the same transaction
```

`Engine.Insert` / `Update` / `Delete` are one-call sessions.

**One event per row per session.** The TanStack engine inherits a merge rule from
TanStack DB: several edits of one row inside one transaction become a single
mutation. Go gets the same result in a simpler way. Domain rows are written
immediately, and the first touch of each `(collection, key)` records its
_before_ image. When `fn` returns, each touched row is compared before/after:

| Before  | After         | Event                                                          |
| ------- | ------------- | -------------------------------------------------------------- |
| missing | row           | `insert`, payload = after                                      |
| row     | different row | `update`, payload = after, previous = before                   |
| row     | missing       | `delete`, payload = before (the full object, not just the key) |
| row     | same row      | none                                                           |
| missing | missing       | none                                                           |

Then, for each event, inside the same transaction:

1. **Insert**: write the provided columns (DB defaults apply), read the row back so
   the payload includes defaulted values. A duplicate key is `ErrDuplicateKey`.
2. **Update**: the key column cannot change. `ErrNotFound` when the row is missing.
3. **Delete**: a missing key is a no-op with no event.
4. **Folding** (`CompactOnWrite`, default on): for an `update`, read this row's
   unsynced events oldest first, take those after the latest delete, take the
   unsynced, not-in-flight suffix. If it is non-empty and all insert/update, delete
   it and write one replacement carrying the latest full row, marked
   `compaction`. It stays an `insert` when the server never saw the row's insert,
   otherwise an `update` keeping the oldest event's `baseVersion`.
5. **Queue position.** When the session netted exactly one row change, a fold keeps
   the anchor's `txId`, timestamp and `local_seq`. Otherwise the fold gets the
   session's `txId` and a fresh position, so a multi-row transaction is never pulled
   apart. The anchor is the newest folded event whose `txId` is shared with an event
   outside the fold, otherwise the oldest.
6. **Every fold gets a new event id.** A payload already sent under an old id may be
   sitting on a server that never answered. Reusing the id would make the server's
   deduplication silently drop the newer value.
7. Write the outbox row as `pending`, with `base_version` = the row's version before
   this write, and `local_seq` = `max(local_seq)` over outbox and dead letter + 1.
8. Set the row version to `{version: eventID, global_seq: NULL}`.

After the commit: `Hooks.OnMutation` per event, one `Change` per row for
subscribers, and a nudge to auto-sync.

`localOnly` tables do only the domain write.

### 9.3 Replay — ports `replay.ts`

```
replay(event) → applied | skipped(reason) | halted(reason) | failed(error)
```

1. A reserved collection id is skipped for good: it can never become valid.
2. A `localOnly` collection is skipped: server history must not overwrite it.
3. Schema version differs from `EventSchemaVersion`: pass it to `UpcastEvent`
   (return the rewritten event, or drop it to skip). With no upcaster, an **older**
   event is applied as-is with a warning; a **newer** one is refused below, since
   this build cannot know what its fields mean.
4. Unknown collection → `unresolvable`: skipped under `"skip"` (default), halted
   under `"fail"`.
5. `global_seq` at or below the row's watermark → skipped as stale. This is what
   makes replay order-independent.
6. Apply: `insert` and `update` upsert the full row; `delete` removes it, and a
   missing row counts as applied (idempotent).
7. Record `{version: eventID, global_seq: event.globalSeq}` and mark the inbox row
   resolved, in the same transaction.

Steps 6 and 7 are one `Write`. A failure rolls the whole thing back and returns
`failed`. The caller then records the attempt in its own transaction:

- attempts < `Retry.MaxAttempts` → `halted`: the pull stops here and the cursor
  stays put, so the event is retried next sync.
- attempts reached the budget → move it to `es_deadletter` (`inbound`,
  `replayFailed`), mark the inbox row resolved-and-skipped, let the cursor advance.

**One transaction per event.** Applied state and cursor never disagree after a
crash. Phase 0 measures the cost (§2.6); if a 500-event page is too slow, switch to
one transaction per page with a `SAVEPOINT` per event. That optimisation is
deferred until the numbers ask for it.

### 9.4 Push — ports `push.ts`

**Plan** (one `Write`):

1. Due set: `is_synced = 0`, not in backoff (`next_attempt_at` is NULL or ≤ now),
   and either not `failed` or `retryable = 1`; excluding `localOnly` collections;
   ordered by `local_seq`, `event_id`. Drop ids reserved for an in-flight push.
2. Mark every due id as reserved. A fold that runs while the request is in the air
   must not rewrite a payload that already left the device.
3. Pack batches from adjacent events sharing a `txId`:
   - at most `PushBatchSize` events (default 20, clamped to 1–100);
   - at most `MaxPushBytes` of JSON when set;
   - never two transactions touching the same row in one batch;
   - a transaction is never split; it may exceed the event count;
   - a transaction alone over the byte cap is dead-lettered as `PAYLOAD_TOO_LARGE`
     without being sent.
4. Stamp every planned event: `attempt_count + 1`, `last_attempt_at = now`, clear
   errors, status `pending`.

**Send and apply**, per batch, each outcome persisted before the next request:

| Outcome                              | Handling                                                                                                                                                                                                                                                                       |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Confirmed                            | `is_synced = 1`, status `synced`, store `global_seq`. Then re-apply the event locally unless the row's head is now a different unpushed local mutation. The watermark check inside replay decides, so a remote edit that landed mid-flight wins if the server ordered it later |
| Rejected, not retryable              | Dead-letter as `conflict` (code `CONFLICT`) or `rejected`. On a conflict, restore the previous row version only if the rejected event is still the head                                                                                                                        |
| Rejected, retryable, budget left     | Status `failed`, `next_attempt_at = now + backoff`, keep queue position                                                                                                                                                                                                        |
| Rejected, retryable, budget spent    | Dead-letter as `maxAttemptsExceeded`                                                                                                                                                                                                                                           |
| Any retryable rejection in the batch | **Stop pushing.** A newer event for the same row must not get a lower `global_seq` than one that will be retried                                                                                                                                                               |
| HTTP 413                             | Halve the batch along transaction boundaries and retry down to a single transaction. One attempt is charged per event for the whole split                                                                                                                                      |
| Transport error (offline)            | Back off what was not acknowledged, **undo the optimistic attempt increment**, and stop. The server never saw the request, so the retry budget is preserved                                                                                                                    |

Backoff is `min(MaxDelay, BaseDelay · 2^(attempts−1))`, deliberately without
jitter so tests are reproducible. A server error with an HTTP status counts as a
retryable server response and charges an attempt; a connection failure does not.

Errors are collected per phase, never thrown mid-way, so partial progress is
reported: `SyncResult{Pushed, …, Errors}`.

### 9.5 Pull — ports `pull.ts`

1. `since = max(0, pull_cursor − PullOverlap)`.
2. Loop pages until `hasMore` is false, at most `MaxPullPages` (default 1000),
   otherwise `PullPageLimitError`.
3. On the first response carrying a `backendId`, reconcile it (below). A reset
   restarts the loop from zero.
4. Sort the page by `global_seq`.
5. Per event, in one transaction:
   - **Local echo** (in the outbox, or `clientId` is ours): if the row watermark
     already covers it, record a resolved inbox row when `RecordLocalEchoes` is on
     and move on. Otherwise fall through: the watermark inside replay still
     decides, so a newer local event can be re-applied after a concurrent remote
     edit, which convergence requires.
   - An already-resolved inbox row is skipped.
   - Insert the inbox row if new, replay (§9.3), resolve it.
   - `halted` → stop the whole pull; the cursor does not move.
6. Advance the cursor to the highest `global_seq` seen and to the server's cursor
   if it is higher. A cursor that fails to advance stops the loop with a warning.

**Backend identity** (`BackendMismatch`):

| Policy                  | Behaviour                                                                                                                                                                                                                                                                                                                                             |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `resetCursor` (default) | **One transaction**: clear the inbox; delete every row of synced tables through `RowStore.Delete` (no events are authored); clear row versions; issue a new `clientId`; requeue retained synced outbox events with `base_version` cleared and attempts reset (never `localOnly` ones); write `backend_id`, `client_id`, cursor 0. Then pull from zero |
| `fail`                  | Return `BackendMismatchError`; change nothing                                                                                                                                                                                                                                                                                                         |
| `ignore`                | Carry on with the old cursor                                                                                                                                                                                                                                                                                                                          |

The TanStack engine writes the new identity last, as a commit marker that makes an
interrupted reset safe to repeat. Go needs no marker: the reset either happened or
did not. Events already removed by pruning cannot be re-uploaded, as before.

### 9.6 Sync cycle — ports `sync-cycle.ts`, `sync-batch.ts`

```
Sync(ctx):
  wait for the sync gate (one cycle at a time; ctx cancels the wait)
  if !syncEnabled or no transport → empty result
  OnSyncStart
  recover nothing (nothing to recover)
  pushAllowed = syncBatch verdict   (minEvents / delay; pull is never held)
  if pushAllowed: push
  pull
  if the pull requeued history after a backend reset: push again if allowed
  write last_sync_at only when a push was attempted and did not fail
                 (a held or failed push must not restart the delayMinutes clock)
  OnSyncComplete
```

`ManualSync` runs push/pull when enabled, then drains unresolved inbox rows even
when sync is off.

Results:

```go
type SyncResult struct {
	Pushed, Pulled, Skipped, DeadLettered int
	BatchHold *BatchHold // set when syncBatch held the push; pull still ran
	Errors    []error    // one per failed phase: push, pull, replay
}
type ManualSyncResult struct {
	SyncResult
	Replayed int
}
```

`Sync` and `ManualSync` return the result **and** an `error`, which is
`errors.Join(Errors…)` when any phase failed. Callers who only check `err` do the
right thing; callers who need the counts still get them.

### 9.7 Compaction — ports `compact-outbox.ts`

`Compact()` walks each `(collection, key)` that has outbox rows and splits its
events into **lives**: a life ends with a delete.

- **Closed life the server never saw** (`insert … delete`, nothing synced): drop it.
- **Closed life with a synced prefix**: keep the prefix, replace the unsynced tail
  with one delete.
- **Open life**: fold the unsynced, not-in-flight insert/update tail into one
  event, as in §9.2.

One transaction per chain, so a long compaction keeps its progress and never holds
the write lock for long.

### 9.8 Maintenance — ports `maintenance.ts`, `dead-letter.ts`

| Method                            | Behaviour                                                                                                                                                                                                                                                                                                                                                                                    |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RetryDeadLetter(ctx, eventID)`   | Outbound: discard entries a newer local event has superseded; push the rest directly (not through the outbox); re-apply confirmations through the watermark. Inbound: move back to the inbox and replay at once, never re-push. Returns how many were cleared. Empty id = all                                                                                                                |
| `DiscardDeadLetter(ctx, eventID)` | Delete the rows. Returns how many                                                                                                                                                                                                                                                                                                                                                            |
| `DeadLetters(ctx)`                | List them, newest last. A UI that never reads this queue is silently dropping user data                                                                                                                                                                                                                                                                                                      |
| `PruneSyncedEvents(ctx, opts)`    | Delete synced outbox rows (oldest `local_seq` first) and resolved inbox rows (oldest `global_seq` first) up to `OlderThan`, always keeping the newest `KeepLast`. Never touches `rowversions` or dead letters                                                                                                                                                                                |
| `ResetLocalReplica(ctx, opts)`    | Refuse with `ErrUnsyncedChanges` while unpushed events exist unless `DiscardPending`. Then, in one transaction: delete rows of synced tables without authoring events, clear outbox, inbox, dead letter and row versions, issue a new `clientId`, set cursor 0 and forget `backend_id` (so a `fail` client can adopt a rebuilt backend). `localOnly` tables are kept. Call `Sync` afterwards |

### 9.9 Auto-sync and change notifications — ports `auto-sync.ts`

```go
auto, err := engine.StartAutoSync(ctx, es.AutoSyncOptions{
	Interval:    time.Minute, // 0 = only on changes and SyncNow
	Debounce:    250 * time.Millisecond,
	IsOnline:    func() bool { return true }, // inject your connectivity check
})
result, err := auto.SyncNow(ctx) // coalesces with a running or scheduled sync
auto.Stop()
```

One goroutine. It syncs once at start, after new pending outbox rows (debounced),
on each interval tick, and when asked. After a sync with errors it waits
`RetryDelay` (5s); when `syncBatch` held the push it waits for the remaining delay.
It respects the durable sync preference. Reconnect and "app came back to the
foreground" have no Go equivalent: the Wails app calls `SyncNow` from its own
events (§13).

**Changes.** TanStack DB's live queries have no counterpart, so the engine tells
you what moved:

```go
type Change struct {
	Collection string `json:"collection"`
	Type       string `json:"type"` // insert | update | delete | truncate
	Key        Key    `json:"key"`
	Origin     string `json:"origin"` // local | remote
	EventID    string `json:"eventId"`
}
stop := engine.SubscribeChanges(func(c es.Change) { /* forward to the UI */ })
```

Listeners run synchronously after a commit, outside every lock and transaction, so
a listener may safely call back into the engine.

---

## 10. Concurrency model

"Single device" removes the **multi-context** problems, not all concurrency.

| Gone                                                                                                                                 | Stays                                              |
| ------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------- |
| Web Locks and leader election across tabs                                                                                            | Wails runs every bound method on its own goroutine |
| Cross-tab `localSeq` races                                                                                                           | Auto-sync runs in a background goroutine           |
| A second context folding a payload your push already sent (the in-flight id set still exists, for the single-process reason in §9.2) | A sync in flight while the user keeps writing      |
| `deferred` results because another context holds the lock                                                                            | SQLite's one-writer-at-a-time rule                 |

Three mechanisms cover it all:

1. **Write mutex** in the `DB` adapter: every transaction the engine runs is
   serialised, short, and never spans a network call.
2. **Sync gate**: a capacity-1 semaphore. Overlapping `Sync` calls queue behind each
   other and can be cancelled through their context.
3. **Reserved ids**: event ids on the wire are skipped by folds, set before a batch
   is sent and cleared after its outcome is applied.

Lock order is always write mutex inside sync gate, never the reverse. There is no
goroutine-local or ambient state: the Drizzle engine's module-level transaction
stack is deliberately not ported.

The whole test suite runs under `-race`.

---

## 11. Parity: every TanStack-engine concept and its fate

| TypeScript concept                                                                             | Go                                         | Why                                       |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------ | ----------------------------------------- |
| `outbox`, `inbox`, `deadletter`, `syncmeta`, `rowversions` collections                         | Five SQL tables, same columns (snake_case) | Same semantics, inspectable with SQL      |
| `prepared` outbox status                                                                       | **Dropped**                                | Domain row and outbox row commit together |
| `outboxjournal`, `recoverOutbox()`                                                             | **Dropped**                                | Folds are one transaction                 |
| `outboxGate`, `serialQueue`                                                                    | Write mutex, sync gate, reserved ids       | §10                                       |
| Web Locks, `SyncLock`, `lockName`                                                              | **Dropped**                                | One engine per database                   |
| `acceptMutations` replay path                                                                  | `RowStore` calls inside the transaction    |                                           |
| `getKey`                                                                                       | `Table.Key`                                |                                           |
| `localOnly`                                                                                    | `Table.LocalOnly`                          |                                           |
| `indexes`, `schemaVersion`                                                                     | **Dropped**                                | You own SQL indexes and migrations        |
| Hook-intercepted `collection.insert()`                                                         | `Engine.Write` API                         | Nothing can bypass the outbox by accident |
| `compactOnWrite`, `compact()`                                                                  | Ported                                     | Same fold rules                           |
| Push: batching by count/bytes/`txId`, backoff, dead-letter, 413 split                          | Ported                                     | `push.ts` line for line                   |
| Pull: cursor, overlap, page limit, backend identity                                            | Ported, reset is one transaction           |                                           |
| Watermarks always on; `conflictDetection` only gates the wire field                            | Ported                                     | Fixes same-row convergence (C3)           |
| `unknownEventHandling`, `upcastEvent`, `eventSchemaVersion`                                    | Ported                                     |                                           |
| `syncBatch` gate                                                                               | Ported                                     |                                           |
| `sendPrevious`, `recordLocalEchoes`                                                            | Ported                                     |                                           |
| `manualSync`, `pruneSyncedEvents`, `retryDeadLetter`, `discardDeadLetter`, `resetLocalReplica` | Ported                                     |                                           |
| `getPushLimits` / `setPushLimits`, presets                                                     | Ported                                     |                                           |
| `AbortSignal`                                                                                  | `context.Context`                          |                                           |
| `startAutoSync`                                                                                | Ported minus browser events                | App calls `SyncNow`                       |
| Lifecycle hooks (observe-only, errors swallowed)                                               | Ported                                     | Panics are recovered and logged           |
| `useLiveQuery`, virtual props                                                                  | **Change notifications**                   | The host app invalidates its own cache    |
| Lazy singleton, worker transport, platform helpers                                             | **Dropped**                                | Not applicable                            |
| `PullPageLimitError`, `BackendMismatchError`, `SyncBatchLimitError`, `UnsyncedChangesError`    | Exported error types                       |                                           |
| Open issue: `rowversions` grows without a prune path                                           | Inherited                                  | Still needs a safe retention design       |

---

## 12. Turso Database: findings and rules

Turso is a rewrite of SQLite that reports `sqlite_version()` 3.50.4 and is
differential-tested against it. "Any deviation not documented as an extension is
considered a bug", and the documented deviations happen to sit exactly where a
sync engine leans. The engine follows these rules so it runs unchanged on both
Turso and SQLite:

1. **No `WITHOUT ROWID`** on any engine-written table. Rejected at `Open`.
2. **No aggregate `FILTER` clause.** Status counts use `SUM(CASE WHEN … THEN 1 ELSE 0 END)`.
3. **One active write statement per connection.** All writes go through
   `ExecContext`, which the driver runs to completion. `RETURNING` is never used on
   a write; every `*sql.Rows` is closed before the next statement.
4. **`BEGIN IMMEDIATE` on a pinned connection**, issued by the adapter. The engine
   never relies on `driver.TxOptions`.
5. **Declared types come from `PRAGMA table_info`**, never from `ColumnTypes`.
6. **Per-connection PRAGMAs** are applied by `OpenSQLPool`, not by a one-off
   `Exec`. `foreign_keys` is off by default in Turso and SQLite alike.
7. **Date-like columns yield `time.Time`.** The codec normalises them.
8. **One process owns the file.** Mixed SQLite-and-Turso access from several
   processes is unsupported, and Turso's own multi-process coordinator is
   experimental. A second process that needs the data should go through your app's
   API. This matters for the `assets-toolbox` pattern of letting an `npx` process
   open the desktop app's SQLite file: keep that store on SQLite, or serve it.
9. **No MVCC mode.** Single-writer is simpler and MVCC is experimental with known
   durability gaps.
10. **Text must be valid UTF-8.** Go strings and JSON already are.

Driver facts worth knowing when embedding:

- The native library is extracted and loaded at first `sql.Open`; loading failure
  panics inside the driver, so the app should open the database inside its startup
  error path.
- `Prepare` does not keep a native statement, so `db.Prepare` buys nothing on Turso.
- The default busy timeout is 5 seconds, configurable with `_busy_timeout=<ms>`.

---

## 13. Embedding in Wails

The engine is framework-agnostic. The Wails part is a thin service, following the
conventions already used in `assets-toolbox/apps/desktop` (Wails v3, a bound struct
registered with `application.NewService`, `log/slog`, an injected emit function).

```go
type DataService struct {
	engine *es.Engine
	emit   func(name string, data ...any)
}

func (s *DataService) start(ctx context.Context, sqlDB *sql.DB) error {
	pool, err := es.OpenSQLPool(es.ConnOptions{
		Driver:  "turso",
		DSN:     filepath.Join(dataDir, "app.db"),
		Pragmas: []string{"PRAGMA foreign_keys = ON"},
	})
	if err != nil {
		return err
	}
	cfg := es.DefaultConfig()
	cfg.Transport = es.HTTPTransport{
		PushURL: server + "/api/sync/events",
		PullURL: server + "/api/sync/events",
		Headers: func(ctx context.Context) (map[string]string, error) {
			return map[string]string{"Authorization": "Bearer " + token()}, nil
		},
	}
	engine, err := es.Open(ctx, es.NewDB(pool), cfg,
		es.Table{Name: "todos", Key: "id", Columns: []string{"id", "title", "status", "created_at", "updated_at"}},
	)
	if err != nil {
		return err
	}
	engine.SubscribeChanges(func(c es.Change) { s.emit("es:change", c) })
	auto, err := engine.StartAutoSync(ctx, es.AutoSyncOptions{Interval: time.Minute})
	if err != nil {
		return err
	}
	s.engine, s.auto = engine, auto
	return nil
}

// Bound methods: the only way the frontend writes.
func (s *DataService) AddTodo(ctx context.Context, todo Todo) error {
	return s.engine.Insert(ctx, "todos", todo)
}
func (s *DataService) RenameTodo(ctx context.Context, id string, title string) error {
	return s.engine.Update(ctx, "todos", id, map[string]any{"title": title})
}
func (s *DataService) DeadLetters(ctx context.Context) ([]es.DeadLetter, error) {
	return s.engine.DeadLetters(ctx)
}
```

Frontend side, replacing `useLiveQuery`:

```ts
Events.On("es:change", (change) => {
  queryClient.invalidateQueries({ queryKey: [change.collection] });
});
```

Lifecycle rules:

- **Open** the database and engine in startup, inside the error path.
- **Close** the app context first (cancels an in-flight sync), then `engine.Close()`.
  `Close` never closes your `*sql.DB`.
- **Shutdown while syncing**: `Sync` honours its context. A push confirmed by the
  server but not yet recorded is simply re-pushed next time; the server
  deduplicates by `eventId`.
- The frontend never issues SQL, so it cannot bypass the outbox. Plain reads are
  bound methods or the HTTP-style handlers the app already mounts.
- Dead letters need a screen. The engine gives you `DeadLetters`,
  `RetryDeadLetter` and `DiscardDeadLetter`.

---

## 14. Public API

```go
package eventsourced // import es "github.com/tigawanna/locally-first/packages/event-sourced-go"

// Storage
type Executor interface{ /* ExecContext, QueryContext, QueryRowContext */ }
type DB interface{ Executor; Write(ctx context.Context, fn func(tx Executor) error) error }
func NewDB(sqlDB *sql.DB) DB
func OpenSQLPool(opts ConnOptions) (*sql.DB, error)

// Domain tables
type Table struct{ Name, Key, Collection string; Columns []string; LocalOnly bool }
type RowStore interface{ /* §6.2 */ }
type Payload map[string]any
type Key any

// Schema
func SchemaSQL(prefix string) ([]string, error)
func EnsureSchema(ctx context.Context, db Executor, prefix string) error

// Engine
func DefaultConfig() Config
func Open(ctx context.Context, db DB, cfg Config, stores ...RowStore) (*Engine, error)
func (e *Engine) Close() error

// Writes
func (e *Engine) Write(ctx context.Context, fn func(w *Writer) error) error
func (e *Engine) Insert(ctx context.Context, collection string, row any) error
func (e *Engine) Update(ctx context.Context, collection string, key any, patch map[string]any) error
func (e *Engine) Delete(ctx context.Context, collection string, key any) error
func (e *Engine) Transact(ctx context.Context, fn func(tx Executor) error) error // your SQL, no events

// Sync
func (e *Engine) Sync(ctx context.Context) (SyncResult, error)
func (e *Engine) ManualSync(ctx context.Context) (ManualSyncResult, error)
func (e *Engine) SyncEnabled(ctx context.Context) (bool, error)
func (e *Engine) SetSyncEnabled(ctx context.Context, enabled bool) error
func (e *Engine) SyncStatus(ctx context.Context) (SyncStatus, error)
func (e *Engine) SubscribeSyncStatus(fn func(SyncStatus)) (stop func())
func (e *Engine) StartAutoSync(ctx context.Context, opts AutoSyncOptions) (*AutoSync, error)
func (a *AutoSync) SyncNow(ctx context.Context) (SyncResult, error)
func (a *AutoSync) Stop()

// Observation
func (e *Engine) SubscribeChanges(fn func(Change)) (stop func())
func (e *Engine) DeadLetters(ctx context.Context) ([]DeadLetter, error)

// Maintenance
func (e *Engine) RetryDeadLetter(ctx context.Context, eventID string) (int, error)
func (e *Engine) DiscardDeadLetter(ctx context.Context, eventID string) (int, error)
func (e *Engine) PruneSyncedEvents(ctx context.Context, opts PruneOptions) (PruneResult, error)
func (e *Engine) Compact(ctx context.Context) (CompactResult, error)
func (e *Engine) ResetLocalReplica(ctx context.Context, opts ResetOptions) (ResetResult, error)
func (e *Engine) PushLimits() PushLimits
func (e *Engine) SetPushLimits(PushLimits) PushLimits

// Transport
type Transport interface {
	Push(ctx context.Context, events []OutboundEvent) (PushResponse, error)
	Pull(ctx context.Context, since int64) (PullResponse, error)
}
type HTTPTransport struct{ PushURL, PullURL string; Headers func(context.Context) (map[string]string, error); Client *http.Client }
type HTTPError struct{ Status int; Body string } // lets the engine see 413s and server responses
```

Errors: `ErrClosed`, `ErrUnknownCollection`, `ErrUnknownColumn`, `ErrNotFound`,
`ErrDuplicateKey`, `ErrUnsyncedChanges`, `ErrNoTransport`, `ErrReservedCollection`,
`ErrSchema` (wrapping the detail), plus the types `PullPageLimitError`,
`BackendMismatchError`, `BatchHold`.

---

## 15. Test plan

The TanStack engine's suite is the specification. Each test below is a port of a
named test in `event-sourced-collection/src/__tests__`.

**Drivers.** The whole integration suite runs twice, selected by
`ES_TEST_DRIVER=turso|sqlite`. Turso is the default; `modernc.org/sqlite` is the
hedge against its BETA status. Tests use a temp **file**, never `:memory:` (every
pooled connection would get its own empty database).

**Harness.** `mocksync`: an in-memory backend that assigns `global_seq`,
deduplicates by `eventId`, paginates, and injects rejections (`rejectPush`),
outages (`FailNextPushes`) and backend resets (`SetBackendID`, `Reset`). A port of
`testing/mock-sync-backend.ts`, importable by users for their own tests.

**Wire.** Golden-JSON tests for `OutboundEvent`, `ServerEvent`, `PushResponse`,
`PullResponse`, with fixtures taken from `docs/sync.md`, plus a test that a Go
client and the TypeScript `createMockSyncBackend` contract accept each other's
bytes.

**Unit (pure functions):** batch packing, backoff, `syncBatch` verdict, fold
planning (lives, anchor, fresh ids), codec rules per driver, UUIDv7 shape,
key normalisation.

**Integration, by phase:**

| Phase          | Ported tests                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Writes         | atomic rollback when a session fails half-way; one `txId` per session; reopen keeps rows, events and `clientId`; typed struct input; unknown column rejected; `localOnly` writes no event                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Replay         | parks an unapplicable event and drains the ones behind it · does not push a parked inbound event back on retry · applies a parked event once retry can succeed · counts dead letters produced by manual inbox replay                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| Push           | drains the whole outbox batch by batch · keeps each request body under `maxPushBytes` · dead-letters an event that can never fit without sending it · splits a batch the server rejects with 413 down to single events · counts one attempt per batch even when 413 splits it · backs off only the unsent half after a transport failure mid-split · does not let a newer update overtake a retryable failure · does not spend retry attempts on transport outages                                                                                                                                                                                                                                                                        |
| Pull and cycle | carries inserts, updates and deletes across devices and converges · never applies a device's own events twice when pages overlap · keeps three devices in agreement under randomised traffic (seeded) · converges when two devices edit the same row concurrently · persists the generated client id across a reopen · does not replay its own pruned history after a reload · re-uploads retained history to a wiped backend in a single sync · lets a peer see the restored history · leaves the outbox alone under `ignore` · removes rows that existed only in a replaced backend · never re-uploads history for a collection now marked local-only · stops a misbehaving pull at `maxPullPages` · aborts an in-flight transport call |
| Compaction     | folds twenty updates into the unsynced insert · keeps each update when off · folds later edits into one update once the insert has synced · folds a recreated row without swallowing the earlier delete · leaves a chain the server has already accepted · folds only the unsynced tail onto a synced insert · drops a life the server never saw · keeps a folded edit in the transaction it already shared · does not rewrite an insert a push has already sent · 10,000 events reduce to two per row                                                                                                                                                                                                                                    |
| Maintenance    | discards a stale outbound dead letter instead of overwriting newer state · empties the local copy without authoring delete events, then sync restores it · refuses while changes are waiting to be pushed · forgets the backend id so a `fail` client can adopt a rebuilt backend · keeps local-only collections · persists the engine-owned sync preference across reopen                                                                                                                                                                                                                                                                                                                                                                |
| Auto-sync      | debounce and coalescing, interval, retry after errors, `syncBatch` hold, stop cancels a running sync (with `testing/synctest`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Concurrency    | writers hammering `Write` while a sync runs, under `-race`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Turso rules    | each rule in §12 has a test that would fail if the SQL drifted                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |

---

## 16. Build phases

Each phase ends green: `go vet`, `gofmt`, `go test -race ./...` on both drivers.
Estimates are rough, for one engineer.

| #   | Phase                               | Deliverables                                                                                                                                                       | Acceptance                                                                                           |
| --- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------- |
| 0   | **Verify the ground** (½ day)       | Run the §2.6 spike on Turso. Record numbers in this document. Confirm prebuilt-library coverage for the app's build targets                                        | Every §2.6 box ticked, or a design change written down here                                          |
| 1   | **Foundation** (1 day)              | `go.mod`, `wire.go` + golden tests, `uuidv7.go`, `sqldb.go` (immediate writer, pool helper), `codec.go`, `schema.go` + validation                                  | Golden JSON passes; codec table tests pass on both drivers; a wrong schema fails with a named column |
| 2   | **Local writes** (1 day)            | `write.go`, Open/Close, row versions, `Change` notifications, `OnMutation`                                                                                         | Writes tests green; a failing session leaves no row, no event, no version change                     |
| 3   | **Replay** (1 day)                  | `replay.go`, startup drain, failure budget                                                                                                                         | Replay tests green                                                                                   |
| 4   | **Push** (1–1½ days)                | `push.go`, reserved ids, dead-letter moves                                                                                                                         | Push tests green, including the 413 split                                                            |
| 5   | **Pull and cycle** (1½ days)        | `pull.go`, `sync_cycle.go`, status, `ManualSync`                                                                                                                   | Convergence and backend-reset tests green                                                            |
| 6   | **Compaction** (1 day)              | `fold.go`, `Compact()`                                                                                                                                             | Compaction tests green, 10k e2e under a budget                                                       |
| 7   | **Maintenance** (½–1 day)           | `maintenance.go`                                                                                                                                                   | Maintenance tests green                                                                              |
| 8   | **Auto-sync and transport** (1 day) | `autosync.go`, `transport.go`                                                                                                                                      | Auto-sync tests green with a fake clock; HTTP transport tested with `httptest`                       |
| 9   | **Wails glue and docs** (½–1 day)   | `examples/wailsv3` (a runnable todo app), `README.md`, `ARCHITECTURE.md` (decisions + the parity table), workspace wiring (`package.json` so turbo runs `go test`) | Example runs; docs reviewed against the code                                                         |
| 10  | **Hardening**                       | Benchmarks, codec fuzzing, 100k-event soak, a `rowversions` retention proposal                                                                                     | No regressions; numbers recorded                                                                     |

About nine to eleven working days end to end.

---

## 17. Risks

| Risk                                                                | Mitigation                                                                                                       |
| ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Turso is BETA and ships a native library                            | The engine only uses `database/sql`. The suite runs on `modernc.org/sqlite` too, so switching is a driver string |
| Native library missing for a build target, or blocked by OS signing | Phase 0 checks the target list. Fallback driver as above                                                         |
| A second process opens the database file with SQLite                | Documented as unsupported (§12.8). Keep such stores on SQLite or serve them over the app's API                   |
| Type fidelity: booleans, dates, blobs, integers beyond 2^53         | Codec rules verified against both drivers (§2.3, §6.3); table-driven tests                                       |
| Goroutine bugs                                                      | No ambient state, two locks with a fixed order, `-race` in every phase                                           |
| A half-consumed write statement poisons a Turso transaction         | Writes only through `Exec`; a lint-style test greps the engine for `RETURNING`                                   |
| One transaction per replayed event is too slow                      | Phase 0 measures; the savepoint-per-page fallback is designed (§9.3)                                             |
| Wire drift from the TypeScript engines                              | Golden-JSON fixtures shared with `docs/sync.md`                                                                  |
| Wails quits mid-sync                                                | Context cancellation plus idempotent re-push (§13)                                                               |
| `rowversions` grows for ever                                        | Inherited open issue; Phase 10 proposes retention that cannot let an old event overwrite newer state             |

---

## 18. Open questions

1. **Home and name.** Proposed: `packages/event-sourced-go`, module
   `github.com/tigawanna/locally-first/packages/event-sourced-go`, package
   `eventsourced`, usually imported as `es`. Your Wails app consumes it with a
   `replace` directive or a `go.work` entry during development.
2. **Update payloads: full row or patch?** The plan follows the TanStack engine
   (full row), which is also what `docs/sync.md` specifies. Confirm, since
   `event-sourced-drizzle` differs.
3. **Build targets.** Which OS/architecture combinations must the desktop app ship?
   That decides whether Turso's prebuilt library is sufficient.
4. **Fallback driver.** Keep `modernc.org/sqlite` as a fully tested second driver?
   Recommended, at the cost of roughly doubling integration-test time.
5. **`assets-toolbox` file sharing.** That app lets an `npx` process open its
   SQLite file directly. Should any synced store keep that property? If so it must
   stay on SQLite, or the data must be served by the desktop app instead.

---

## 19. Appendix: option mapping and file layout

### Options

| TypeScript option           | Go `Config` field                                               | Default                                      |
| --------------------------- | --------------------------------------------------------------- | -------------------------------------------- |
| `sync`                      | `Transport` (interface; `HTTPTransport` for URLs)               | nil: local-only, events queue but never push |
| `syncEnabled`               | `SyncEnabled *bool` (nil = stored preference)                   | stored, then `true`                          |
| `clientId`                  | `ClientID`                                                      | generated once, stored                       |
| `debug`                     | `Logger *slog.Logger`                                           | discard                                      |
| `unknownEventHandling`      | `UnknownEventHandling`                                          | `"skip"`                                     |
| `pullOverlap`               | `PullOverlap int`                                               | `0`                                          |
| `maxPullPages`              | `MaxPullPages int`                                              | `1000`                                       |
| `recordLocalEchoes`         | `RecordLocalEchoes bool`                                        | `true`                                       |
| `compactOnWrite`            | `CompactOnWrite bool`                                           | `true`                                       |
| `sendPrevious`              | `SendPrevious bool`                                             | `false`                                      |
| `eventSchemaVersion`        | `EventSchemaVersion int`                                        | `1`                                          |
| `upcastEvent`               | `UpcastEvent func(Upcastable) (Upcastable, bool)`               | nil                                          |
| `retry.maxAttempts`         | `Retry.MaxAttempts`                                             | `8`                                          |
| `retry.baseDelayMs`         | `Retry.BaseDelay time.Duration`                                 | `1s`                                         |
| `retry.maxDelayMs`          | `Retry.MaxDelay time.Duration`                                  | `5m`                                         |
| `pushBatchSize`             | `PushBatchSize int`                                             | `20`, clamped 1–100                          |
| `maxPushBytes`              | `MaxPushBytes int64`                                            | `0` = unlimited                              |
| `syncPreset`                | `DefaultPushLimits`, `ServerlessPushLimits`, `VercelPushLimits` | default                                      |
| `syncBatch.delayMinutes`    | `SyncBatch *SyncBatchOptions` → `Delay`                         | unset                                        |
| `syncBatch.minEvents`       | `SyncBatch` → `MinEvents`                                       | unset                                        |
| `backendMismatch`           | `BackendMismatch`                                               | `"resetCursor"`                              |
| `conflictDetection`         | `ConflictDetection bool`                                        | `false`                                      |
| `hooks`                     | `Hooks` (struct of optional funcs)                              | none                                         |
| `lock`, `lockName`          | dropped                                                         |                                              |
| `schemaVersion`, `indexes`  | dropped (you own the schema)                                    |                                              |
| `collections[id].getKey`    | `Table.Key`                                                     |                                              |
| `collections[id].localOnly` | `Table.LocalOnly`                                               | `false`                                      |
| (new)                       | `SchemaPrefix string`                                           | `"es_"`                                      |
| (new, tests)                | `Now func() time.Time`, `NewID func() string`                   | wall clock, UUIDv7                           |

`Config` is created with `DefaultConfig()` and edited field by field, so plain
`bool`s keep the right defaults without pointer gymnastics.

### Module facts

- `go 1.26.0` in `go.mod` (the Turso driver needs 1.24, `modernc.org/sqlite`
  needs 1.26, matching your app).
- No required dependencies: `database/sql`, `encoding/json`, `net/http`,
  `log/slog` are standard library. The SQLite-compatible driver is imported by the
  host app.
- Dev dependencies only: `turso.tech/database/tursogo` and
  `modernc.org/sqlite`, behind the driver-selected test harness.
- Internal tables are **rowid tables** with a composite primary key where needed,
  never `WITHOUT ROWID`.
