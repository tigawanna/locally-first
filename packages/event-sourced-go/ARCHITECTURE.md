# Architecture notes

The full design, including the parity table against `event-sourced-collection`
and the build phases, is in [PLAN.md](./PLAN.md). This file records the decisions
that are easiest to miss when reading the source.

## One package, by concern

`package eventsourced` lives entirely at the module root, split into files:

| Area                       | Files                                                                     |
| -------------------------- | ------------------------------------------------------------------------- |
| Public types and options   | `wire.go`, `config.go`, `state.go`, `errors.go`                           |
| Persistence seam           | `sqldb.go`, `store.go`, `schema.go`, `meta.go`, `codec.go`                |
| Local writes               | `write.go`, `fold.go`                                                     |
| Sync                       | `pull.go`, `push.go`, `replay.go`, `inbox.go`, `sync_cycle.go`            |
| Maintenance and scheduling | `maintenance.go`, `compact_public.go`, `autosync.go`, `http_transport.go` |
| Identifiers and hooks      | `uuidv7.go`, `hooks.go`, `engine.go`                                      |

Everything internal is unexported. `mocksync` is an importable subpackage for
user tests. The domain table seam (`RowStore`) and the database seam (`DB`) are
the two intended extension points.

## Decisions worth knowing

1. **Atomic writes.** Domain row, outbox row and row version commit together.
   That removes the TypeScript engine's `prepared` status, `outboxjournal` and
   startup reconciliation entirely. A fold is also one transaction, so there is
   no write-ahead journal.

2. **Immediate write transactions.** The `DB` adapter pins a connection and
   runs `BEGIN IMMEDIATE` under a process-wide mutex. The driver's `BeginTx`
   issues a deferred `BEGIN` and ignores options; a read-then-write transaction
   under WAL can then fail on snapshot upgrade. The adapter avoids that and
   guarantees a single writer inside the process.

3. **One net event per row per `Write` session.** The session tracks each row's
   before image and compares it with the row at the end. This reproduces
   TanStack DB's mutation-merge rules (insert+update → insert, update+delete →
   delete, no net change → no event) without a global transaction stack.

4. **Full-row payloads.** Inserts, updates and deletes all carry the whole row.
   Compaction replaces a chain with one full-row event; it never needs a field
   overlay. This matches the TypeScript engine and `docs/sync.md`.

5. **Replay in one transaction.** Applying the domain row, recording the row
   watermark and resolving the inbox row are atomic. The cursor advances only
   past events whose state is already committed. Replay failures are rolled
   back, counted on the inbox row, then retried or dead-lettered.

6. **Fresh ids for changed payloads.** A fold always mints a new event id. An
   earlier push may have sent the old payload under the anchor id, and the
   server's deduplication would silently drop the new value if it were reused.

7. **No reactive layer.** `SubscribeChanges` publishes `{collection, type, key,
origin, eventId}` after commit. A Wails service forwards it to the frontend,
   which invalidates its query cache. There is no attempt to emulate
   `useLiveQuery` in Go.

8. **Driver-agnostic SQL.** Every statement is portable between Turso and
   SQLite. Column type decisions come from `PRAGMA table_info`, never from
   `ColumnTypes()` (Turso does not implement that metadata method).

9. **Structured values need a JSON home.** Objects and arrays go either into a
   column declared `JSON` (encoded on write, decoded on read) or into a
   `JSONTable`, which stores the whole row as one document. Writing one into any
   other column is an error (`ErrStructuredValue`): silently storing JSON text
   would send a string where every other engine expects an object.

## What is deliberately absent

- `prepared` / `outboxjournal` / crash reconciliation (see decision 1).
- Web Locks, leader election and cross-tab coordination: one engine owns the file.
- A long-lived leader or ambient transaction stack: goroutine safety comes from
  the write mutex and the sync gate.
- Bundler-specific helpers, lazy singletons, worker transports.

## Rows with queued edits

`es_rowversions.version` is the event a row shows; `global_seq` is the highest
server sequence the row contains. A local edit changes `version` and keeps
`global_seq`, so an older event that is pulled later cannot undo the edit. When
a confirmed or echoed event sits below a newer queued edit, only `global_seq`
moves.

When an event leaves the outbox and the server will never have it (rejected,
folded or dropped by `Compact`), queued events and rows based on it move to the
version that takes its place. Otherwise the next edit would be refused as a
conflict with the device itself.

An event with `last_attempt_at` set may be on the server even without an answer.
`Compact` never folds or drops it.

## Row watermark retention

`es_rowversions` keeps one entry per touched key. `Engine.PruneRowVersions`
drops entries that can no longer protect anything: the row is deleted, its
globalSeq is at or below the pull cursor minus `PullOverlap`, and no unsynced
outbox or unresolved inbox event names it. Live rows keep their entry because
it is the `baseVersion` for conflict detection. A backend reset replays from
zero in server order, so an old insert for a pruned row is followed by its
delete in the same pull.
