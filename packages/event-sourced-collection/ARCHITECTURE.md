# Architecture & Design Decisions

Technical reference for contributors and anyone evaluating this library's tradeoffs.
Usage and API: [README.md](./README.md).

---

## Core Philosophy

This library answers one question: **How do you sync local-first data without downloading entire tables?**

The answer: log every mutation as an event. Sync the event log. Replay events on both sides.

This is event sourcing applied to client-side state, scoped to a single user's data.

---

## System Overview

```
┌──────────────────────────────────────────────────────────────────────┐
│  Client (Browser / React Native / Expo / Node)                        │
│                                                                        │
│  ┌───────────────────────────────┐  ┌───────────────────────────────┐ │
│  │  outbox (persisted collection)│  │  inbox (persisted collection) │ │
│  │  local mutations to push      │  │  server events pulled down    │ │
│  │                               │  │                               │ │
│  │  eventId | type | key | sync  │  │  eventId | globalSeq | sync   │ │
│  │  ──────────────────────────── │  │  ──────────────────────────── │ │
│  │   e1     | ins  | t1  | false │  │   e9     |   50      | true   │ │
│  │   e2     | upd  | t1  | true  │  │   e10    |   51      | false  │ │
│  └───────────────────────────────┘  └───────────────────────────────┘ │
│           ▲            │                               │               │
│           │     exhausted retries                acceptMutations       │
│           │     or hard rejection                replays inbox into    │
│           │            ▼                         state collections     │
│    onInsert/    ┌──────────────┐                       │               │
│    onUpdate/    │  deadletter  │                       │               │
│    onDelete     │  terminal    │                       │               │
│    hooks        └──────────────┘                       │               │
│           │                                            ▼               │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐                │
│  │  users       │  │  todos       │  │  settings    │                │
│  │  (persisted) │  │  (persisted) │  │  (persisted) │                │
│  │  collection  │  │  collection  │  │  collection  │                │
│  └──────────────┘  └──────────────┘  └──────────────┘                │
│                                                                        │
│  syncmeta: { pullCursor, backendId, clientId, syncEnabled, lastSync* } │
│  rowversions: event id + applied globalSeq watermark (always on)      │
│  outboxjournal: hidden prepared-write / fold recovery journal         │
└──────────────────────────────────────────────────────────────────────┘
      │  push (batched, backoff)      │  pull (since syncmeta.pullCursor)
      ▼                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Server                                                                │
│                                                                        │
│  events table (BIGSERIAL global_seq, event_id UNIQUE, payload JSONB)  │
│  sync_backend table (backend_id — changes when the store is recreated)│
│                                                                        │
│  POST /api/events → assigns global_seq, deduplicates by event_id,     │
│                     SHOULD reject stale non-null base_version writes  │
│  GET  /api/events?since=N → events after N sorted ASC, plus backendId │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Source map

```
src/
├── index.ts                     # core API, defineCollections, HTTP transport, errors
├── testing.ts / worker.ts        # focused testing and Dedicated Worker subpaths
├── presets.ts / utils.ts / locks.ts / react-settings.ts
├── core/
│   ├── types.ts                 # public wire, config, DB, and result types
│   ├── sync.ts                  # HTTP transport + handler/URL normalization
│   ├── auto-sync.ts             # pending/reconnect/foreground/interval scheduling
│   ├── define-collections.ts    # typed identity helper for collection registries
│   ├── create-event-sourced-db.ts
│   ├── create-event-sourced-db-handle.ts
│   └── event-sourced-db/         # sync cycle, mutation hook, maintenance, meta collections
├── internal/
│   ├── constants.ts             # six reserved ids, defaults, CONFLICT code
│   ├── push.ts                  # due set, backoff, count/byte batching, dead-letter
│   ├── pull.ts                  # pagination, watermarks, backend rebuild, page limit
│   ├── replay.ts                # upcast, acceptMutations, row watermarks
│   ├── outbox-recovery.ts       # prepared writes + hidden journal reconciliation
│   ├── outbox-transaction.ts    # one transaction for a group of row changes
│   ├── stored-rows.ts           # reads rows of on-demand collections from disk
│   ├── event-queues.ts          # keeps unfinished events in memory
│   ├── compact-outbox.ts        # full-row chain folding
│   ├── sync-meta.ts             # cursor, backend/client identity, durable preference
│   └── abort.ts                 # signal checks + abort-aware transport promises
├── react/                       # engine-backed status, manual sync, sync preference
└── platforms/
    ├── web-locks.ts             # browser SyncLock
    ├── browser-event-sourced-db.ts
    ├── node-event-sourced-db.ts
    └── react-native-event-sourced-db.ts
```

`create-event-sourced-db.ts` should stay thin. Push, pull, and replay each have
enough edge cases (backoff, tx-aware batching, backend reset, upcast asymmetry)
that they were split out so a change in one path does not force a re-read of the
whole engine.

Platform packages only inject persistence + an optional lock. The core never
imports Web Locks or SQLite drivers directly — that keeps Node tests and RN
bundles free of browser APIs.

### Reserved collections

| Id              | Role                                                                        |
| --------------- | --------------------------------------------------------------------------- |
| `outbox`        | Local mutations; prepared/pending/failed/synced push due set                |
| `inbox`         | Pulled events; replay / skip markers                                        |
| `deadletter`    | Terminal push failures and unapplicable pulled events                       |
| `syncmeta`      | Singleton: cursor, backendId, clientId, durable syncEnabled, lastSync*      |
| `rowversions`   | Always-on per-row event ID and applied `globalSeq` watermark                |
| `outboxjournal` | Hidden write-ahead journal for prepared writes and compacted-chain recovery |

User collection ids must not collide with these.

---

## Sync pipeline (one `sync()` call)

```
sync({ signal? }) / manualSync({ signal? })
  └─ serial queue (this context)
       └─ lock.tryRun (cross-tab, optional)
            └─ onSyncStart
                 ├─ manualSync: reconcile prepared outbox + outboxjournal
                 ├─ pushOutbox (when syncEnabled + transport)
                 │    due = !sync && syncStatus=pending && retry window open
                 │    batch whole txId groups by count and optional maxPushBytes
                 │    for each batch:
                 │      stamp attemptCount / lastAttemptAt (one write per batch)
                 │      transport.push(events, { signal })
                 │      confirmed → sync=true + advance row watermark (one write each per batch)
                 │                  rewrite the row only if it does not show the event already
                 │      failed retryable → nextAttemptAt = now + backoff
                 │      failed hard / maxAttempts → deadletter, onDeadLetter
                 │      transport throw/abort → stop with completed progress kept
                 └─ pullInbox (skipped when the backend check before the push failed)
                      since = max(0, syncmeta.pullCursor - pullOverlap)
                      for each page (maxPullPages, default 1000):
                        reconcile backendId
                          → fail (default): stop, nothing applied
                          → resetCursor: authoritative local replica rebuild
                        local-origin echo + watermark already applied → record/skip
                        event at/below row watermark → skip
                        insert inbox rows → apply rows → advance watermarks → resolve
                          (one write each per run of events for different rows)
                        replay threw → bump inbox attemptCount
                          → under budget: halt, retry next sync
                          → budget spent: inbound deadletter, cursor advances
                        halt leaves cursor unmoved
                      writePullCursor after each successful page
                 ├─ pushOutbox again if a backend reset requeued events
                 └─ writeSyncOutcome(lastSyncAt, lastError)
            └─ onSyncComplete
```

`manualSync()` additionally drains unresolved inbox rows even when sync is disabled.
Deferred lock acquisition returns `{ deferred: true }` without firing `onSyncStart`.
`startAutoSync()` wraps `sync({ signal })` with pending/reconnect/foreground
scheduling, an optional interval, coalescing, and retry delay.

---

## Design Decisions

### 1. Separate Outbox and Inbox (Not One Mixed Table)

**Decision:** Outgoing local mutations live in an `outbox` collection; pulled server events live in an `inbox` collection. Both are ordinary persisted TanStack DB collections, exposed as `db.collections.outbox` and `db.collections.inbox`. There is no separate raw event table and no separate cursor table.

**Why:**

| Factor              | One Mixed Table                                           | Outbox + Inbox                                                |
| ------------------- | --------------------------------------------------------- | ------------------------------------------------------------- |
| Mental model        | A single row could be "ours, pending" or "theirs, synced" | Direction is explicit: outbox = ours, inbox = theirs          |
| Per-row `sync` flag | Overloaded — means "pushed" or "applied" depending on row | Unambiguous — outbox `sync` = pushed, inbox `sync` = replayed |
| Visualization       | Needs raw SQL access to inspect                           | Just `useLiveQuery(db.collections.outbox)`                    |
| Cursor              | Dedicated `esdb_cursor` row to keep in step               | A single `syncmeta` row, seeded from inbox state on upgrade   |
| Storage layer       | Hand-rolled SQLite table + indexes                        | Reuses TanStack DB persistence (reactive, multi-tab aware)    |

Four more reserved collections support the sync loop: `deadletter` (terminal events
in either direction), `syncmeta` (cursor, backend/client identity, durable sync
preference), `rowversions` (always-on per-row event/sequence watermarks), and hidden
`outboxjournal` (prepared-write and compacted-chain recovery).

**Per-row sync semantics:**

- **outbox** — `sync: false` means the mutation has not been pushed yet. `sync: true` means the server accepted it (no errors) and assigned a `globalSeq`.
- **outbox `syncStatus`** — `prepared` means the durable outbox write is waiting for domain-state reconciliation and is never pushed; `pending` means eligible to send; `synced` means confirmed; `failed` means a retryable rejection waiting for its backoff window. A non-retryable rejection moves straight to `deadletter`.
- **inbox** — `sync: false` means the event was pulled but not yet resolved. `sync: true` means resolved: applied on top of the local data, originated locally and already applied before push, or deliberately skipped. Skipped rows carry `skipped: true` and a `skipReason`, and still allow the cursor to advance.
- **deadletter** — terminal. Rows carry a `direction` (`outbound` / `inbound`) and a `reason` (`rejected`, `maxAttemptsExceeded`, `conflict`, `replayFailed`, `manual`), and only move via `retryDeadLetter()` or `discardDeadLetter()`. `retryDeadLetter()` returns each event to the queue it came from: the outbox for outbound, the inbox for inbound.

**FK ordering** is still preserved: the inbox replays server events sorted by `globalSeq`, so parents always precede children.

**Why the cursor moved out of the inbox:** deriving it from `max(synced globalSeq)` meant pruning the inbox silently rewound the client. Storing it in `syncmeta` decouples log retention from sync position; the derived value is still read as a floor so existing databases upgrade without re-pulling.

**Constraint:** Because these are persisted collections, durability and multi-tab coordination are inherited from TanStack DB's persistence layer rather than implemented here.

---

### 2. Server Assigns Order (Not Client)

**Decision:** The server assigns `global_seq` via `BIGSERIAL`. The client never determines canonical order.

**Why:**

- Foreign keys require causal ordering (parent before child)
- The network delivers events in arbitrary order
- Multiple devices produce events independently
- Only a central authority can guarantee a consistent total order

**Tradeoff:** Requires a server. This library does not support peer-to-peer sync.

**Constraint:** If you need P2P, you need CRDTs or vector clocks — a fundamentally different architecture that adds significant complexity for marginal benefit in single-user scenarios.

---

### 3. Hooks Intercept Normal Collection API (No Special Dispatch)

**Decision:** Users call `collection.insert()` / `update()` / `delete()` normally. Injected `onInsert` / `onUpdate` / `onDelete` hooks log events transparently.

**Why:**

- Zero learning curve — same API as TanStack DB without this library
- `useLiveQuery` works unchanged
- No "dual write" where users must remember to call both `collection.insert()` and `events.log()`
- Impossible to forget to log an event

**Tradeoff:** You cannot log custom domain events (e.g., `"user:promoted"` as a distinct event type). Every event is either `insert`, `update`, or `delete`.

**Constraint:** If you need rich domain events, you'd extend this library's hook to derive a domain event type from the mutation data, or add a `dispatch()` API alongside the collection API.

---

### 4. Replay Uses `acceptMutations` (No Re-Logging Guard Needed)

**Decision:** Server events are replayed into state collections via the persistence layer's `acceptMutations` util, which bypasses the `onInsert` / `onUpdate` / `onDelete` write handlers entirely.

**Why:**

The mutation hooks (which append to the outbox) only fire on user-initiated writes. `acceptMutations` applies and persists rows without invoking those handlers, so replaying a pulled event never re-appends it to the outbox. This removes the need for the old global `isSyncing` boolean and its associated race window — there is no longer a guard that could drop a concurrent user mutation.

**Idempotent recovery:** The inbox `sync` flag records whether an event is resolved, and `rowversions.appliedGlobalSeq` records the highest server sequence applied to each row. Events at or below the row watermark are skipped, so replay is order-independent and same-row concurrent edits converge. On startup, unresolved inbox rows are replayed after prepared outbox/journal recovery.

**Rows are replaced, not merged.** TanStack merges an `update` into the stored row, which would keep a field the other device removed. Replay therefore passes every non-delete event as an `insert`, and collections use `rowUpdateMode: "full"`. Hooks and logs still report the event's own type.

**Tradeoff:** A user mutation made during an in-flight pull is appended to the outbox immediately and will be pushed on the next sync — there is no longer any window where it is silently skipped.

---

**Events are applied in runs.** `replayDistinctRows` takes the longest run of events that touch different rows (up to 500), writes the rows per collection, then their watermarks, then marks the events resolved. A second event for the same row starts a new run, so each row still sees its events in server order. If a bulk write fails, the run is applied one event at a time, so one bad event is found and retried or dead-lettered exactly as before.

---

### 5. State Collections Are Source of Truth Locally

**Decision:** The local persisted collections (state) are the source of truth for the UI. The event log is an audit trail + sync mechanism. We don't rebuild state from events on startup.

**Why:**

- Instant hydration — state is already materialized in SQLite
- No replay cost on app start (could be seconds for large event logs)
- TanStack DB's persistence layer already handles this correctly
- The event log is only used for sync, not for state reconstruction

**Tradeoff:** If the event log and state diverge (bug, partial failure), the state wins locally. The server's event log is the ultimate arbiter — next sync will correct any drift.

**Constraint:** Normal startup does not replay from event 0. `resetLocalReplica()` and the backend-mismatch policy can explicitly clear materialized state and rebuild from the server, but there is no general time-travel/undo replay API.

---

### 6. Platform Dependencies Are Injected (Not Imported)

**Decision:** The library never imports platform SQLite packages directly. Users pass bindings in via `modules` (an object or callback) on the browser, Node, and React Native helpers, or as explicit parameters to the low-level `createEventSourcedDB` API.

**Why:**

- One npm package works on all platforms
- No conditional imports or build-time platform detection
- No React Native metro bundler issues with browser-only code
- The library has zero bundled platform or framework dependencies
- Users choose `@tanstack/react-db` vs `@tanstack/db` vs `@tanstack/react-native-db` in their own `modules` — the package never decides

**Recommended setup (browser):**

```typescript
import { createBrowserEventSourcedDB } from "event-sourced-collection/browser";

const { ensureDb, db } = createBrowserEventSourcedDB({
  databaseName: "my-app.sqlite",
  collections: { todos: { getKey: (t) => t.id } },
  sync: createHttpTransport({ push: "/api/sync/events", pull: "/api/sync/events" }),
  modules: async () => {
    const { createCollection } = await import("@tanstack/react-db");
    const platform = await import("@tanstack/browser-db-sqlite-persistence");
    return { ...platform, createCollection };
  },
});
```

`createBrowserEventSourcedDB`, `createNodeEventSourcedDB`, and `createReactNativeEventSourcedDB` orchestrate platform setup, call `createEventSourcedDB`, and return `{ ensureDb, db, close }` backed by `createLazySingleton`. The `modules` callback keeps dynamic imports in userland so SSR bundles stay clean. All platform helpers forward shared options including `sendPrevious` and `compactOnWrite`.

**Low-level alternative:** Pass `createCollection`, `persistedCollectionOptions`, and `persistence` directly to `createEventSourcedDB` + `createBrowserPlatform` when you need full control.

**Tradeoff:** Users supply a small `modules` object or callback. That is intentional — it is the price of zero coupling.

**Constraint:** The helpers already collapse singleton/proxy/platform wiring into one call.

---

### 7. Handler-First Sync With HTTP Fallback

**Decision:** Sync accepts typed `pushEvents` / `pullEvents` handlers, URL/mixed config, raw `SyncTransport`, and an explicit `createHttpTransport` for reusable REST wiring. Handler functions take precedence over URLs for the same direction.

**Why:**

- HTTP is universally available (browser, RN, Node)
- RESTful endpoints are the easiest to implement server-side
- Type-safe RPC/server-function clients should not lose type safety by routing through raw URLs
- Function handlers let users call existing clients, queues, workers, or local persistence without the library knowing the transport

**Tradeoff:** HTTP is request/response — no real-time push from server. The client must poll or call `sync()` explicitly unless user-provided handlers integrate a realtime trigger.

**Future improvement:** Add a `subscribe()` option that uses SSE or WebSocket for real-time server push, falling back to polling.

---

### 8. No CRDT, No Vector Clocks

**Decision:** Conflicts are resolved by server ordering. The server's `global_seq` is law.

**Why:**

- Target scope: single user, possibly multi-device
- Cross-user conflicts are extremely rare (data is scoped to userId)
- Same-user conflicts on multi-device are resolved by "last writer wins" (server decides sequence)
- CRDTs add: metadata overhead, merge complexity, tombstone management, convergence testing
- None of that is needed when one server is the authority

**Tradeoff:** Two simultaneous offline edits to the same field → server picks one order. No automatic merge. The "losing" edit is still in the event log (audit trail), but the state reflects the server's chosen order.

**Constraint:** If you need real-time collaborative editing (Google Docs style), this is the wrong architecture. Use Yjs, Automerge, or similar.

---

### 9. `BIGSERIAL` for Server Ordering (Not UUIDv7)

**Decision:** Server uses PostgreSQL's `BIGSERIAL` for `global_seq`. Client
`eventId` remains UUIDv7 for uniqueness and dedup — those are different jobs.

**Why:**

| Factor                               | BIGSERIAL (`global_seq`)      | UUIDv7                                                      |
| ------------------------------------ | ----------------------------- | ----------------------------------------------------------- |
| Storage per event                    | 8 bytes                       | 16 bytes                                                    |
| Index / cursor                       | Dense integer compare         | Lexicographic string                                        |
| Who assigns order                    | One server (authority)        | Whoever mints the UUID                                      |
| Multi-device → one API → one DB      | Correct                       | Unnecessary for order                                       |
| Multiple independent write primaries | Needs a distributed sequencer | Helps generate unique sortable IDs without a central SERIAL |

**“Distributed writers” means multiple databases minting order, not multiple
phones.** Several devices pushing into one Postgres is the intended design.

**Critical caveat — sequence values are allocated before commit.** Two concurrent
inserts can take `global_seq` 50 and 51, and 51 can commit first. A client that
pulls during that window sees 51, advances its cursor to 51, and **never sees
50**. Multi-device traffic increases concurrency and thus this race; it does not
require switching to UUIDv7. Server-minted UUIDv7 before commit has the same gap.

How to handle it (pick at least one server-side approach):

| Approach                                        | Where       | Notes                                                      |
| ----------------------------------------------- | ----------- | ---------------------------------------------------------- |
| `pg_advisory_xact_lock` around insert           | Server push | One writer assigns+commits at a time; simplest correct fix |
| Serve only `global_seq < pg_snapshot_xmin(...)` | Server pull | Never returns in-flight sequences                          |
| `pullOverlap`                                   | Client      | Fallback; narrows the window, does not close it            |

Annotated handlers (plain comments, not a checklist):
[`examples/postgres-sync-server/`](./examples/postgres-sync-server/).

Sketch:

```ts
// PUSH — one DB transaction per client txId group
await client.query("BEGIN");
// Keep assign+commit ordered so pullers don't skip a late-committing row
await client.query("SELECT pg_advisory_xact_lock($1)", [EVENTS_SEQ_LOCK]);
// Same eventId again → return the existing global_seq
// baseVersion mismatch → CONFLICT, retryable: false
// Sibling failure → ROLLBACK the whole group
await client.query("COMMIT");

// PULL
// backendId change → client stops, or rebuilds if it opted into resetCursor
// xmin ceiling → don't serve sequences still in flight
WHERE global_seq > $since
  AND global_seq < pg_snapshot_xmin(pg_current_snapshot())
```

**Constraint:** Only if you run multiple independent write primaries would you
replace central `BIGSERIAL` with a distributed id scheme — and you would still
need a total-order story (or CRDTs), not “UUIDv7 as pull cursor” alone.

---

### 10. Delete Events Store the Full Object (Not Just the Key)

**Decision:** When a row is deleted, the event payload contains the entire deleted object, not just the key.

**Why:**

- Server can process the delete without looking up what was deleted
- Enables "undo delete" on the server side
- Audit trail shows what was deleted, not just that something was deleted
- Replay can restore the object if the delete is later reversed

**Tradeoff:** Slightly larger event payloads for deletes.

Update and delete outbox entries additionally store `previous` locally. Push includes
it only with `sendPrevious: true`; sync, replay, and compaction do not depend on it.
Inserts store `previous: null`. Pre-images are raw material for userland undo/rebase
features, not an implemented automatic rollback mechanism.

An update's `payload` is the whole row after the change, not the keys that
changed. `createMutationHook` stores TanStack's `modified` draft. A draft edit
that touches only `title` still records `color` and every other field, and
`Object.assign` of a partial onto the draft does the same. Returning a new
partial object from the callback, or `delete`ing a key on the draft, writes no
update at all. Confirmed 15 Oct 2026 with
`pnpm exec tsx scripts/collection-test-scripts/probe-update-payloads.ts`.

The one way to store a partial is to insert an outbox row by hand. Compaction
then treats that payload as the whole latest row and drops every field it does
not contain. The live collection is not updated by that insert, so the row and
its outbox disagree.

`replaceUnpushedOutboxEvents` deletes the events the folded row already
accounts for: every unpushed insert and update for that row between the oldest
event in the chain and the latest, then inserts the single replacement.

---

### 11. Unknown Events Are Recorded, Not Retried Forever

**Decision:** A pulled event targeting a collection this client does not know
about is written to the inbox, marked resolved with a `skipReason`, and the
cursor moves past it. Configurable via `unknownEventHandling: "skip" | "fail"`,
defaulting to `"skip"`.

**Why:**

Halting on an unrecognized event means the cursor never advances, so every
subsequent sync re-fetches the same blocked event and **no later event ever
lands**. That turns a single forward-compatibility mismatch into total sync
failure — which is the normal state of affairs during any staged rollout where
an old client meets events from a new one.

Skipping keeps the pipeline draining. The event is still durably recorded, so
nothing is lost and it stays visible for debugging.

**Tradeoff:** A skipped event is not automatically re-applied after the client
learns the collection. Query the inbox for `skipped: true` rows and replay them
if you need that.

**Constraint:** Use `"fail"` when you would rather stall than diverge — the
event stays unresolved and is retried on every sync.

---

### 12. Row Watermarks Always Run; Conflict Detection Controls the Wire

**Decision:** Every synced collection maintains a `rowversions` entry containing the
current event ID, its `globalSeq`, and `appliedGlobalSeq`, the highest server sequence
the row contains. Local writes record an event ID without a `globalSeq` but keep
`appliedGlobalSeq`; push confirmation and remote replay advance it. Replay skips
events at or below it. This makes replay order-independent and fixes same-row
concurrent-edit convergence.

**Why two sequences:** with only `globalSeq`, a local edit erased what the row had
already received. The echo of an older edit then looked new and undid the edit made
while that older one was being pushed. When a push answer is lost, the echo arrives
before the confirmation; pull then raises `appliedGlobalSeq` without replaying if a
newer edit of the row is still queued.

**Sent means maybe stored:** an event with a `lastAttemptAt` may be on the server even
though no answer arrived. `compact()` never drops one as if the server had not seen
it, and with conflict detection a new edit is not folded into it. Nor does a missing
event prove anything: pruned events and rows pulled from another device leave none in
the outbox. `compact()` therefore drops a deleted row only when its unsent insert is
still queued, and otherwise keeps one delete. When compaction
does replace an event, later queued events and the row head move to the replacement,
so a device cannot conflict with itself.

**A row with queued edits points at its newest one.** The outbox and `rowversions` are
written in separate commits, so a crash can leave a version that names an event that is
gone. Startup recovery restores this rule. Where an event is dropped entirely, by
`compact()` or a rejection, queued edits based on it move back too, and the version moves back first, because recovery cannot guess
the version before it.

`baseVersion` is captured locally for every mutation so recovery can restore the
previous watermark. `conflictDetection` controls only whether push sends that value
or sends `null`. When enabled, servers **SHOULD** reject a stale non-null base with
`code: "CONFLICT"` and `retryable: false`.

**Why not always send it:** some servers intentionally implement last-write-wins and
do not want to reject stale edits. The watermark cost is already paid for convergence;
the option adds conflict semantics, not another index write.

**What it does not do:** there is no field merge or automatic rebase. A rejected event
goes to `deadletter` with `reason: "conflict"`. If it is still the row head, the
client restores the previous watermark; a newer local mutation is left intact.
Resolution is the application's job — show both versions, reapply on the current
row, or discard.

Without conflict detection, both events append and the higher `global_seq` wins.
With it, the stale event is rejected for userland resolution. In both cases replicas
converge on the accepted server order.

---

### 13. Failed Pushes Retry With Backoff, Then Dead-Letter

**Decision:** A rejection the server marks `retryable: true` is rescheduled with
exponential backoff (`retry.baseDelayMs` doubling to `retry.maxDelayMs`).
Anything else — or an event that exhausts `retry.maxAttempts` — is moved out of
the outbox into `deadletter`.

**Why the queue:** the outbox is ordered by `localSeq` and processed in order. A
permanently rejected event left in place is re-examined on every sync forever
and, worse, invites the reader to treat the head of the queue as "stuck". Moving
it out keeps the outbox meaning exactly one thing: work that will still be
attempted.

**Why not retry forever:** an event the server will never accept (schema
mismatch, revoked permission, validation failure) is not a transient fault.
Retrying it indefinitely burns battery and hides the failure from the user.

**Tradeoff:** dead-lettered events are user work that will be lost unless
something surfaces them. `retryDeadLetter()` and `discardDeadLetter()` exist, but
a UI that never reads `db.collections.deadletter` is silently dropping data.

**History:** earlier, `syncStatus === "failed"` permanently filtered events out
of the due set, so `retryable` / `attemptCount` metadata was write-only. The
dead-letter path is what makes that metadata meaningful.

**Backoff is deliberately jitter-free** so retry scheduling is reproducible in
tests. Add jitter in your push handler if many clients share one server.

---

### 13b. Inbound Events Dead-Letter Too

**Decision:** A pulled event whose `acceptMutations` call throws is not
propagated as a pull error. The failure is recorded on the inbox row
(`attemptCount`, `lastError`) and the page halts so the event is retried on the
next sync. Once it has failed `retry.maxAttempts` times it is copied to
`deadletter` with `direction: "inbound"` and `reason: "replayFailed"`, its inbox
row is resolved as skipped, and the cursor advances past it.

**Why:** replay used to rethrow. Because the cursor only advances past resolved
events, one event the local schema could not accept — a constraint violation, a
row referencing something this build does not have — stopped that client pulling
_anything_ ever again. Every later event queued behind it silently, and the only
symptom was a repeating error in `lastError`. Outbound events had a full
retry-then-park pipeline; inbound events had none, despite being the direction
the client has no control over.

**Why retry before parking:** replay failures are often ordering artefacts that
resolve once an earlier event lands, so giving up on the first throw would park
recoverable events. Halting the page preserves `globalSeq` ordering while the
budget lasts.

**Tradeoff:** advancing past a parked event means the client is knowingly
inconsistent with the server for that row. That is strictly better than being
consistent-but-frozen for every row, but it does mean `deadletter` must be
surfaced for inbound rows too, not just outbound ones. `retryDeadLetter()` sends
them back to the inbox and replays immediately rather than pushing them, which
would otherwise re-send another device's event as if this one had authored it.

---

### 13c. Client Identity Is Persisted

**Decision:** `clientId` defaults to a generated id written into the `syncmeta`
row on first run and reused on every subsequent one, rather than a fresh value
per process.

**Why:** `isLocalOrigin` checks `outbox.has(eventId) || event.clientId === clientId`.
The `clientId` half keeps echo bookkeeping working after outbox pruning. A per-process
ID would make that half useless after reload. Local origin no longer decides replay
by itself: an echo is skipped only when the row watermark proves it is already
materialized. A newer local echo can replay after a concurrent remote edit, which is
required for convergence.

**Tradeoff:** the identity is scoped to the database file, so copying a SQLite
file to a second device gives both the same identity and each will treat the
other's events as its own echoes. Pass an explicit `clientId` if you clone
databases.

---

### 14. Pushes Are Batched, With Progress Persisted Per Batch

**Decision:** The outbox is sent in chunks of `pushBatchSize` (default 20, clamped to
1–100), optionally bounded by `maxPushBytes`, and each batch's outcome is persisted
before the next request goes out. Presets provide host-specific starting limits;
`getPushLimits()` / `setPushLimits()` expose the resolved values.

**Why:** a device offline for a week comes back with thousands of pending
events. One unbounded POST either times out or exceeds a body limit, and on
failure _nothing_ is durable — the next attempt does exactly the same thing and
fails the same way. Batching makes the work resumable.

A transport-level failure stops the loop and is reported alongside the counts
from batches that already succeeded, rather than thrown, so partial progress is
visible to the caller.

**Batches never split a `txId`.** The server contract asks for each transaction
to commit atomically, which is impossible if half its events arrive in a later
request — and if that later request never succeeds, the server has permanently
applied a partial transaction. Batching therefore packs whole transaction groups
and lets a batch exceed `pushBatchSize` rather than split one. `maxPushBytes` can
close a normal batch early; a single event/transaction over the byte cap is
dead-lettered with `PAYLOAD_TOO_LARGE` rather than sent.

---

### 15. Backend Identity Guards Against a Reset Server

**Decision:** The pull response may carry a `backendId`. The client stores the first
one and compares on later syncs. On mismatch the default `fail` policy stops the sync
before anything is sent, applied or deleted. The opt-in `resetCursor` policy performs an
authoritative local replica rebuild, not merely a cursor reset.

**Checked before the push.** Under `fail`, a sync with events to push first asks the
server for its identity with a pull from the current cursor. Checking only in the pull
that follows a push is too late: the events are already on the wrong server and marked
synced, so the right one never receives them. All pushes, `retryDeadLetter()` included,
go through `internal/backend-identity.ts`. An answer without `backendId` counts as a
mismatch once an identity is known. A push response may carry `backendId` as well, which
covers a transport that changes servers between two requests.

**Why `fail` is the default:** with one cloud server a changed identity nearly always
meant a rebuilt database. With hosts on a local network it can also mean a stranger's or
an empty host, and a rebuild from that one deletes rows other devices wrote.

The rebuild removes materialized rows from synced user collections through the
replay path (so no delete events are authored), clears inbox and row watermarks,
issues a new client ID so this device's own history can replay, and requeues retained
outbox events with their old `baseVersion` cleared. `localOnly` collections are kept.
The new backend identity, client ID, and zero cursor form the commit marker: a crash
before it can safely repeat the rebuild; a crash after it pulls authoritatively from
zero.

**Why:** resetting only the cursor leaves rows that existed only in the old backend
materialized forever. A restored-from-backup server also needs writes made since the
backup; requeuing retained outbox history uploads them. Push is idempotent by
`eventId`, so re-uploading to a restored backend is safe.

Under `resetCursor` the mismatch is discovered during pull, after the first push pass. `pushPull` runs a
second push pass when the rebuild requeues anything, so one `sync()` can recover.

**Tradeoff:** events already removed by `pruneSyncedEvents` cannot be re-uploaded.
Servers that never send `backendId` skip the check rather than guessing. `fail` costs one
extra request per sync that has something to push.

---

### 16. Events Carry a Schema Version

**Decision:** Every authored event is stamped with `eventSchemaVersion`. On
replay, an event whose version differs is passed through the optional
`upcastEvent` hook.

**Why:** payload shapes change. A device that was offline across a deploy
replays events written by the old shape into code expecting the new one. Without
a version there is nothing to branch on and the mismatch surfaces as corrupt
data rather than an error.

**Asymmetric default:** with no upcaster, _older_ events are applied as-is with
a warning (usually additive changes, usually fine), but _newer_ events are
refused via `unknownEventHandling`. This build cannot know what a future field
means, and guessing is worse than skipping.

**Upgrade note:** outbox rows written before `schemaVersion` / `baseVersion`
existed can still sit in SQLite. `toOutboundEvent` and dead-letter construction
default `schemaVersion` to `1` and `baseVersion` to `null` so a push after
upgrade does not send `undefined` on the wire.

---

### 17. Leader Election Is Injected, Not Imported

**Decision:** `createEventSourcedDB` accepts an optional `lock` implementing
`tryRun(name, fn)`. The browser helper defaults to a Web Locks implementation;
the core imports nothing platform-specific.

**Why `tryRun` and not a queue:** if five tabs each queue a sync behind the
lock, you get five sequential syncs where one would do. `tryRun` returns
`{ acquired: false }` immediately when another context holds the lock, and the
caller gets `{ deferred: true }` back from `sync()`.

**Tradeoff:** this only elects a leader per sync call, not for the process
lifetime as LiveStore's shared worker does. Writes still happen in every tab —
it is TanStack DB's persistence layer, not this library, that coordinates those.

---

### 18. Lifecycle Hooks Observe, They Do Not Intercept

**Decision:** `hooks` exposes fire-and-forget callbacks (`onMutation`,
`onSyncStart`, `onDeadLetter`, and so on). A hook that throws is logged and
swallowed. Hooks cannot cancel, delay, or rewrite an event.

**Why:** the alternative — awaited, failable, mutating middleware — makes every
hook part of the sync loop's correctness. One slow analytics call would stall
sync; one thrown error would abort a push mid-batch. Observation is the common
need; the rare cases that genuinely want to transform data already have
`upcastEvent` (replay) and a custom transport (push/pull).

**Tradeoff:** you cannot veto a mutation from a hook. Validate before calling
`insert`/`update`/`delete` instead.

---

### 19. Loading On Demand Never Reads "Not In Memory" As "Does Not Exist"

**Decision:** `eventHistory: "onDemand"` and a collection's `loading: "onDemand"` use
TanStack DB's on-demand sync mode. Every place in the engine that acts on a missing
row asks `stored-rows.ts`, which reads by key from SQLite, instead of `collection.get()`.

**Why:** the collections were written to be read in full. With part of the rows in
memory, a missing row looks like a deleted one, and the engine would lose data:

- Startup recovery would discard valid prepared events, because the row they wrote
  is not loaded.
- A missing watermark would let an old server event overwrite a newer row, and
  would send edits without a `baseVersion`.
- A missing inbox row would replay an event that is already resolved.
- `resetLocalReplica()` and a backend rebuild would leave rows behind.
- New events could get a lower `localSeq` than stored ones.
- An app that seeds defaults would overwrite the stored row. TanStack accepts such an
  insert, so the mutation hook checks the disk and throws `RowAlreadyExistsError`.

`__tests__/integration/on-demand-loading.test.ts` and `on-demand-history.test.ts`
cover these. Each case was seen to fail before its protection was written.

**How history works on demand:** a live query on `sync = false` keeps unfinished
events in memory, so push and recovery still read them directly. Finished events are
loaded by the queries that need them (compaction, pruning, a backend rebuild). Row
watermarks are never kept in memory. `localSeq` starts from the clock, which is above
any stored value, or from the number the last sync saved in `syncmeta`, whichever is
higher, so a clock that was set back cannot reuse old numbers.

**What it costs:** in the browser, TanStack reads the active queries of an on-demand
collection again after every commit (see decision 20). Edits therefore take longer to
reach the disk, and longer still when thousands of events are waiting to be pushed.
That is why `"all"` stays the default.

---

### 20. One Write Per Group of Rows

**Decision:** the engine groups row changes into one transaction per collection: per
edit, per push batch, per pulled run. It never awaits a write per row.

**Why:** every settled transaction is a SQLite commit. In the browser it costs more
than that. TanStack's browser coordinator sends each commit back to the tab that made
it. If the commit changed rows that already existed, or has more than 128 rows, the tab
reads that whole collection again and rebuilds its indexes (seen in
`1.0.0-rc.1.10`, `invalidateFromTargetedTxUnsafe`). The cost of one write therefore
grows with the size of the collection. Node and React Native use a different
coordinator and do not pay it.

This has three consequences for changes to the engine:

- Do not write a row that would not change. A confirmed push skips the domain row when
  it already shows the event.
- Keep internal indexes few. Each one is rebuilt on every reload. `outbox` has `by-key`
  and `by-sync`, `inbox` has `by-sync`; ordering and time filters run on what those leave.
- Read unfinished events from memory (`unsyncedOutboxEntries`). They are always loaded,
  and a query copies each one.
- Do not scan a whole collection per row. `localSeq` comes from a counter, not a scan.

Crash safety is unchanged. The outbox and its journal are still written before the
domain rows, and each push batch is stored before the next one is sent.

`apps/bench-web` measures all of this in a real browser.

---

## Status and pruning

`getSyncStatus()` reads incrementally maintained pending/failed outbox counts plus
`syncmeta` and dead-letter size. Outbox subscriptions update the counts as rows
change; subscribers are notified on outbox, dead-letter, and syncmeta changes.

`pruneSyncedEvents` only deletes `sync: true` outbox/inbox rows. It writes the cursor
first so pruning cannot rewind pull position. It does **not** prune `rowversions` or
`deadletter`. `rowversions` is always maintained, so its growth is independent of
`conflictDetection`.

---

## Pros

- Zero learning curve for TanStack DB users
- Offline-first by default — works without network
- Partial sync — never downloads entire tables
- Foreign key safety — server controls insertion order
- Audit trail — complete history of every mutation
- Multi-device — events from all devices converge
- Platform agnostic — browser, React Native, Expo, Node
- Type-safe — full inference from collection definitions
- Small — ~4KB, minimal dependencies
- No build plugins or code generation

## Cons

- Requires a server (not P2P)
- No real-time subscribe; `startAutoSync()` provides pending/reconnect/foreground sync and optional polling
- No field merge or automatic rebase — stale writes are either accepted as last write wins or parked as conflicts
- `rowversions` is always written for convergence and currently has no prune path
- Dead-lettered events need application UI in both directions (decisions #13, #13b)
- Leader election is per sync call, not a long-lived leader owning all writes (decision #17)
- Log pruning is manual — call `pruneSyncedEvents()` yourself on a schedule
- Network/transport outages back off without consuming retry attempts; `startAutoSync({ isOnline })` can avoid deliberate offline calls
- Normal startup does not replay from event 0; explicit local/backend reset paths rebuild from the server
- Update events store full modified objects, not minimal diffs
- Materialization is a plain upsert, with no custom materializers or derived read models

---

## When NOT to Use This

| Scenario                                      | Better Alternative             |
| --------------------------------------------- | ------------------------------ |
| Real-time multiplayer / collaborative editing | CRDTs (Yjs, Automerge)         |
| Server-authoritative with no offline          | Direct API calls + React Query |
| Simple cache layer                            | TanStack Query                 |
| Multi-tenant with cross-user data             | Electric SQL, PowerSync        |
| Streaming large datasets                      | TanStack DB with Electric sync |

---

## When to Use This

- Single-user app with multi-device sync
- Offline-first mobile app (React Native)
- Todo apps, note-taking, personal finance, habit trackers
- Any app where the user owns their data and edits offline
- Apps that need an audit trail of changes
- Apps where you control the backend and want simple sync

---

## Adjacent TanStack Libraries & How They Compose

TanStack DB 0.6 shipped several features that directly improve this library's capabilities. Here's how each one fits.

### `startAutoSync()` — Built-in Reactive Scheduling

The engine now subscribes to pending outbox changes directly, debounces them, and
runs `sync({ signal })`. It also schedules an initial run, responds to reconnect and
foreground events, respects the durable `syncEnabled` preference, and retries failed
runs after a delay.

```typescript
const autoSync = db.startAutoSync({
  intervalMs: 30_000, // optional periodic fallback
  debounceMs: 250,
  isOnline: () => navigator.onLine,
});

await autoSync.syncNow();
autoSync.stop();
```

This replaces application-level `createEffect` wiring and settings-gated polling
hooks for the common case. Manual `sync()` / `manualSync()` remain available.

---

### `@tanstack/offline-transactions` — Production Sync Reliability

**What it is:** An `OfflineExecutor` that orchestrates:

- Persistent outbox (IndexedDB/localStorage)
- Leader election (WebLocks/BroadcastChannel)
- Retry with exponential backoff
- Connectivity detection
- Idempotency keys for at-least-once delivery
- Graceful degradation when storage is unavailable

**How it helps us:**

The library already provides per-call leader election, retry/backoff, durable
outbox state, and `startAutoSync()` connectivity/pending scheduling.
`@tanstack/offline-transactions` can still be useful when an app wants its broader
mutation-executor orchestration or transaction API.

**Integration pattern:**

```typescript
import { createOfflineTransaction } from "@tanstack/offline-transactions";

const offlineSync = createOfflineTransaction({
  mutationFn: async () => {
    const result = await db.sync();
    if (result.errors.length > 0) throw result.errors[0];
  },
  retryConfig: { maxRetries: 5, backoffMs: 1000 },
});
```

**Trade-off:** Optional dependency. Most apps can use built-in `startAutoSync()` without adding another executor.

---

### Virtual Props (`$synced`, `$origin`) — Sync State Visibility

**What they are:**

- `$synced: boolean` — whether the row is confirmed by sync or still optimistic/local
- `$origin: 'local' | 'remote'` — whether the last confirmed change came from this client or upstream

**How they help us:**

| Problem                                 | Solution with Virtual Props                                  |
| --------------------------------------- | ------------------------------------------------------------ |
| "Which todos haven't synced yet?"       | `where(({ todo }) => eq(todo.$synced, false))`               |
| "Show a spinner on unsynced items"      | Render based on `todo.$synced` in the UI                     |
| "Skip re-logging server-applied events" | Already handled — `acceptMutations` bypasses the write hooks |

**Note:** This library no longer needs a re-logging guard. Server replay goes through `acceptMutations`, which never invokes the outbox-logging hooks (see Design Decision #4). Virtual props remain useful for surfacing optimistic vs confirmed state in the UI.

---

### `includes` — Hierarchical Queries

**What it is:** Nested subqueries that project normalized data into the hierarchical shape of your UI, without N+1 queries. Each included field is a child collection with independent reactivity.

**How it helps us:**

Event-sourced state collections are flat (users, todos, settings). But UIs are hierarchical (a project has issues, each issue has comments). With `includes`, users query across their event-sourced collections with full hierarchical projection:

```typescript
const { data: users } = useLiveQuery((q) =>
  q.from({ u: db.collections.users }).select(({ u }) => ({
    id: u.id,
    name: u.name,
    todos: q
      .from({ t: db.collections.todos })
      .where(({ t }) => eq(t.userId, u.id))
      .select(({ t }) => ({ id: t.id, title: t.title })),
  })),
);
```

This would be extremely painful to build from scratch (incremental nested query evaluation). TanStack DB handles it in one query graph.

---

### `queryOnce` — One-Shot Reads

**What it is:** Execute a query once and get the result as a promise, without subscribing to updates.

**How it helps us:**

Useful internally for sync operations:

- "Get all pending events" — one-shot, no subscription needed
- "Get current cursor state" — read once at sync start
- Useful for migration scripts, exports, debugging

```typescript
const pending = await queryOnce((q) =>
  q
    .from({ e: db.collections.outbox })
    .where(({ e }) => eq(e.sync, false))
    .orderBy(({ e }) => e.localSeq, "asc"),
);
```

**When the in-memory loop stays.** A `queryOnce` call builds a result set. That is the right read when a predicate drops most rows (due outbox, pending inbox, one row's unsynced chain). It is the wrong read when the code already walks every row for a max, a count, or a list of keys. Those loops do not allocate a filtered array. Replacing them was measured on 15 Oct 2026 with `pnpm exec tsx scripts/probe-remaining-scans.ts` (5,500 outbox rows, 2,000 inbox rows, 1,500 todos, `localSeq` and `globalSeq` indexed):

| Function                           | Loop                      | `queryOnce`                                                                                                                      |
| ---------------------------------- | ------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `nextLocalSeq` (once, at open)     | 4.1 ms                    | 22.6 ms. `orderBy` + `limit(1)` still returns one full outbox row. Without the index, TanStack loads the whole collection first. |
| `getSyncStatus`                    | 5.0 ms for both counts    | 86 ms + 13 ms for two `count()` queries. Counts matched.                                                                         |
| `ensurePullCursor` (once, at open) | 1.5 ms                    | 19.9 ms. The max matched. The stored cursor is still the floor; inbox rows only raise it.                                        |
| Delete-all in `resetLocalReplica`  | key iterator, no row copy | 5,500 full rows, about 2.8 MB                                                                                                    |
| `compact()`                        | outbox keys only          | A live row with no outbox events has nothing to fold, so the collection key set is not walked.                                   |

Do not convert these five because a caller can `await`. The query is the extra copy.

---

### Summary: What We Get for Free vs What We Build

| Layer                                         | Source                         | Lines of Code |
| --------------------------------------------- | ------------------------------ | ------------- |
| SQLite persistence (8 platforms)              | TanStack DB                    | ~2,800        |
| Reactive query engine (differential dataflow) | TanStack DB                    | ~8,000        |
| Multi-tab coordination                        | TanStack DB                    | ~1,200        |
| Optimistic mutations + rollback               | TanStack DB                    | ~2,000        |
| Hierarchical includes                         | TanStack DB                    | ~1,500        |
| Reactive effects (createEffect)               | TanStack DB                    | ~600          |
| Offline retry + leader election               | @tanstack/offline-transactions | ~800          |
| **Event log + sync protocol + hook wiring**   | **This library**               | **~300**      |

We build 300 lines. We get 17,000+ lines of battle-tested infrastructure for free.

---

## Resolved reliability gaps

These are no longer open issues:

- **Same-row convergence:** always-on `rowversions.globalSeq` watermarks make replay
  order-independent; local echoes replay when they are newer than the watermark.
- **Outbox/state crash window:** prepared outbox rows plus hidden `outboxjournal`
  recovery reconcile interrupted writes and compacted-chain replacements.
- **Byte-size batching:** `maxPushBytes`, presets, HTTP 413 halving, and runtime push
  limit APIs complement transaction-aware event-count batching.
- **Cancellation:** `sync()` / `manualSync()` accept `{ signal }`; the HTTP transport
  forwards it to fetch.
- **Unbounded pull pages:** `maxPullPages` defaults to 1000 and reports exported
  `PullPageLimitError`.
- **Background scheduling:** `startAutoSync()` owns pending/reconnect/foreground sync,
  optional polling, coalescing, retry delay, and the durable sync preference.
- **Platform option forwarding:** browser, Node, and React Native helpers use
  `modules` and forward `sendPrevious` / `compactOnWrite` with the shared options.

## Open issues (ordered by production risk)

### 1. `rowversions` growth

Watermarks are now always on, so there is one index row per touched synced key,
including deletes. `pruneSyncedEvents` does not prune them.

**Direction:** define safe watermark retention that cannot let an old event overwrite
newer row state. This needs more than a simple age cutoff.

### 2. Per-call leader only

`localSeq` allocation has a TOCTOU window across tabs; UUIDv7 `eventId` breaks ties
so order stays deterministic. Cross-tab write leadership remains TanStack's job.

### Scope limits (not bugs)

No field merge or automatic rebase, no realtime subscribe, manual log pruning,
plain upsert materialization, full-object updates (not diffs), and no general
cold-start replay from event 0. Explicit local/backend reset paths can rebuild from
the server. Delta/patch update payloads were evaluated and intentionally deferred;
updates remain full rows.

### Example server notes

The demo API does per-event conflict/dedup queries and intentionally leaves auth,
tenant scoping, retention, audit/history policy, and conflict-resolution UI to the
application. Do not treat it as a production sync backend.

## Testing notes

- `src/__tests__/oracles/` holds rules that must hold for every history, checked with
  [TanStack Oracles](https://github.com/TanStack/oracles) on random edits, syncs, outages
  and crashes. Add a history that broke something to `risky-histories.ts`. After a change
  to push, pull, replay, recovery or compaction, search longer than the test run does:
  `ORACLE_RUNS_MULTIPLIER=20 pnpm exec vp test run src/__tests__/oracles --testTimeout 500000`.
  The same histories run against `event-sourced-sqlite`.
- Prefer `createMockSyncBackend()` from `event-sourced-collection/testing` over
  hand-rolled transports: it assigns `globalSeq`, dedupes by `eventId`, paginates,
  and can inject outages / rejections / backend resets.
- Assert `pushBatchSizes` and request bytes when testing batching; assert deadletter
  reasons for conflict vs rejection vs max attempts.
- Cover same-row convergence in both push orders, prepared-write recovery, aborted
  sync, durable sync preference, and authoritative backend rebuilds.
- Use `createWorkerSyncTransport` from `event-sourced-collection/worker` when testing
  Dedicated Worker RPC behavior.
- Hook tests should prove a throwing hook does **not** fail insert/sync.
- Repo vitest via `vite-plus` may lack native bindings in some environments;
  a plain vitest config with `unstubGlobals: true` is enough for this package's
  unit tests.

---

## Future Directions

Highest-impact production gaps are detailed under [Open issues](#open-issues-ordered-by-production-risk). Product directions after those:

1. **Real-time subscribe** — SSE/WebSocket for instant server push, replacing polling
2. **Automatic rebase** — roll back divergent local events, apply upstream, re-apply on top. Events are invertible (`previous` is recorded), so the raw material exists
3. **Long-lived leader** — a shared worker owning all writes, rather than per-call election
4. **Automatic pruning** — a retention policy rather than a manual `pruneSyncedEvents()` call
5. **Selective sync** — sync only specific collections or subsets
6. **Undo/redo** — leverage the invertible event log for time-travel
7. **Compression** — delta encoding for update events (store diff, not full object)
8. **Multi-user awareness** — optional user_id scoping on the event table
9. **Rebuild from events** — optional cold-start replay for disaster recovery
