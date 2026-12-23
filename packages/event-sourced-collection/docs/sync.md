# Sync

Sync is **last-write-wins at the row level** when `conflictDetection` is off. The
event that reaches the server last (highest `global_seq`) wins the whole row. There
is no field merge. Push appends, pull replays, and compaction only shortens history.

With `conflictDetection: true`, clients send the row's `baseVersion`. Servers
**SHOULD** reject a stale base with `code: "CONFLICT"` and `retryable: false` rather
than silently overwriting newer state. The client parks that event in `deadletter`.
Conflict-resolution UI and any rebase/merge workflow remain userland.

Every event's `payload` is the **full row after the mutation**, not a patch or delta.
Compaction can therefore replace a local chain with one full-row event without
changing what the row replays to. Row watermarks are always maintained, so replicas
converge on server order whether stale writes are accepted or rejected.

All examples follow `todos/task-1`, edited by `phone-A` and `phone-B`.

## Schema

```sql
CREATE TABLE events (
  global_seq        BIGSERIAL PRIMARY KEY,
  event_id          TEXT NOT NULL UNIQUE,
  collection_id     TEXT NOT NULL,
  type              TEXT NOT NULL CHECK (type IN ('insert', 'update', 'delete')),
  key               TEXT NOT NULL,
  payload           JSONB NOT NULL,
  previous          JSONB,                 -- optional; only sent with sendPrevious
  base_version      TEXT,                  -- row version the edit was authored against
  tx_id             TEXT NOT NULL,
  client_id         TEXT NOT NULL,
  schema_version    INTEGER NOT NULL DEFAULT 1,
  compaction        BOOLEAN NOT NULL DEFAULT FALSE,
  compacted_at      BIGINT,
  client_timestamp  BIGINT NOT NULL,
  server_timestamp  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_events_global_seq ON events (global_seq);
CREATE INDEX idx_events_row ON events (collection_id, key, global_seq);

-- Optional server-side retention floor. This is not a client protocol field.
CREATE TABLE history_floor (
  collection_id  TEXT PRIMARY KEY,
  floor_seq      BIGINT NOT NULL,
  floor_at       TIMESTAMPTZ NOT NULL
);

-- Identity of this event store. Regenerate only when the log is wiped on purpose.
CREATE TABLE sync_backend (
  id          INTEGER PRIMARY KEY CHECK (id = 1),
  backend_id  TEXT NOT NULL
);
```

Push, pull, and any userland history/compaction job use this event table.
`idx_events_global_seq` serves pull. `idx_events_row` serves conflict checks,
history, and retention. `event_id` is unique so a retried push is a no-op.

| Column                 | Role                                                                                    |
| ---------------------- | --------------------------------------------------------------------------------------- |
| `collection_id`, `key` | One logical row. Compaction never crosses these.                                        |
| `type`                 | Insert and delete always stay. Only updates are retention candidates.                   |
| `payload`              | Full row after this event. Also what a userland restore/fork can reuse.                 |
| `previous`             | Optional pre-image. Omitted unless the client enables `sendPrevious`.                   |
| `base_version`         | Event ID the device had applied. Check it when the client opts into conflict detection. |
| `compaction`           | True when this device folded a local chain into this full-row event.                    |
| `server_timestamp`     | Server clock used for retention; client clocks are not trusted for age.                 |

> **`previous` stays local by default.** The outbox stores the row before an
> update/delete, but push omits it unless `sendPrevious: true`. Sync, replay, and
> folding do not need it. Enable it only for a server feature such as a history/diff
> UI. If you do not need pre-images, omit the column or ignore incoming values and
> omit `previous` from pull.

A working push/pull implementation:
[`examples/postgres-sync-server/`](../examples/postgres-sync-server/).

## Push and pull

### `POST /api/sync/events`

The body is an array of outbound events:

```ts
type OutboundEvent = {
  eventId: string;
  collectionId: string;
  type: "insert" | "update" | "delete";
  key: string | number;
  payload: Record<string, unknown>;
  previous?: Record<string, unknown> | null; // only with sendPrevious
  baseVersion: string | null;
  txId: string;
  clientId: string;
  schemaVersion: number;
  timestamp: number;
  compaction?: boolean;
  compactedAt?: number | null;
};
```

Server rules:

- **Deduplicate by `eventId`.** A retry or second tab can push the same event again.
  Return the `globalSeq` stored the first time.
- **Apply each `txId` atomically.** Events sharing a `txId` came from one client
  transaction and commit or fail together. The client never splits a transaction
  across requests, even when it exceeds `pushBatchSize`.
- **Set `retryable` honestly.** Use `true` for overload/transient failures and
  `false` for validation, authorization, and stale-write conflicts.
- **When `baseVersion` is non-null, compare it with the row's current head.** A
  mismatch means the write is stale; return `code: "CONFLICT"`, `retryable: false`.
  A null base means conflict detection was off or the row was unknown, so do not
  invent a conflict from it.
- **Treat a compacted event as an ordinary full-row write.** It is not a delta and
  does not require field overlay. Server ordering still decides the final row.

```json
{
  "confirmed": [{ "eventId": "a-fold-2", "globalSeq": 3 }],
  "failed": [
    {
      "eventId": "evt-stale",
      "message": "Row changed since this edit",
      "code": "CONFLICT",
      "retryable": false
    }
  ]
}
```

Authentication, authorization, tenant scoping, and audit policy are server
responsibilities. Validate them before appending and return non-retryable failures
where appropriate.

### `GET /api/sync/events?since={globalSeq}`

```json
{
  "events": [
    {
      "globalSeq": 3,
      "eventId": "a-fold-2",
      "collectionId": "todos",
      "type": "update",
      "key": "task-1",
      "payload": { "id": "task-1", "title": "Task 2", "color": "blue" },
      "schemaVersion": 1,
      "timestamp": 1760000000100,
      "cursor": "3"
    }
  ],
  "cursor": "3",
  "hasMore": false,
  "backendId": "6f1c…"
}
```

`cursor` is the last included `globalSeq`, or the previous cursor when no events are
returned. Return `hasMore: true` while another page is available.

`backendId` identifies the event store itself. Without it, wiping the database
restarts `global_seq` at 1 while clients keep asking after 500 and silently stop
receiving events. Return it on **every** page. When it changes, or goes missing after
a client has seen it, the default client policy stops with `BackendMismatchError`
before anything is sent, applied or deleted. An app can opt into a rebuild from the
new server instead; see [`backendMismatch`](./usage.md#backendmismatch).

The client checks the identity with one small pull before it pushes. If one URL can
reach more than one server (a local host with a cloud fallback, for example), also
return `backendId` in the push response. Events accepted by the wrong server then stay
queued for the right one.

The client fetches at most `maxPullPages` advancing pages (default 1000) and reports
exported `PullPageLimitError` if the server exceeds that safety limit.

### `BIGSERIAL` can skip events

`BIGSERIAL` allocates a value before the transaction commits. Two concurrent inserts
can take 50 and 51 and commit in the opposite order. A pull in that window sees 51,
moves its cursor past 50, and never receives 50.

Many phones writing to one Postgres is still one sequence. The race is between
concurrent transactions on that server, not between devices. Do not replace the
cursor with UUIDv7: minting a sortable ID before commit has the same visibility gap.

Serialize writers so a pull cannot jump an uncommitted sequence:

```sql
BEGIN;
  SELECT pg_advisory_xact_lock(hashtext('events_seq'));
  INSERT INTO events (...) VALUES (...)
  ON CONFLICT (event_id) DO NOTHING;
COMMIT;
```

On pull, also skip sequences another transaction may still be holding:

```sql
SELECT *
FROM events
WHERE global_seq > $since
  AND global_seq < pg_snapshot_xmin(pg_current_snapshot())
ORDER BY global_seq ASC
LIMIT 500;
```

Use at least one server-side approach. If you cannot change the server, client
`pullOverlap` re-requests the last N sequences and narrows, but does not close, the
window.

## Spans

Load one row with `WHERE collection_id = $1 AND key = $2 ORDER BY global_seq`, then
split on `type = 'delete'`. Each piece is a **span**. Server retention runs inside
one span only.

```json
[
  {
    "globalSeq": 1,
    "type": "insert",
    "payload": { "id": "task-1", "title": "Task", "color": "blue" }
  },
  {
    "globalSeq": 2,
    "type": "update",
    "payload": { "id": "task-1", "title": "Task", "color": "red" }
  },
  {
    "globalSeq": 3,
    "type": "delete",
    "payload": { "id": "task-1", "title": "Task", "color": "red" }
  },
  {
    "globalSeq": 4,
    "type": "insert",
    "payload": { "id": "task-1", "title": "Task", "color": "blue" }
  },
  {
    "globalSeq": 5,
    "type": "update",
    "payload": { "id": "task-1", "title": "New", "color": "blue" }
  }
]
```

This row has two spans: 1–3 (closed by the delete) and 4–5 (live). Folding seq 5 into
seq 1, or dropping seq 3, would bring the deleted row back.

## On the device

`compactOnWrite` defaults to `true`. An update looks at the unsynced outbox events
for the same row, oldest first. If that chain contains only inserts/updates after
the latest delete, it becomes **one** event with `compaction: true` and
`compactedAt`. Events the server has already accepted are not touched.

For example, creating a task and renaming it twice offline leaves one insert whose
payload is the final full row:

```json
{
  "eventId": "a-fold-1",
  "collectionId": "todos",
  "type": "insert",
  "key": "task-1",
  "payload": { "id": "task-1", "title": "Task 2", "color": "red" },
  "baseVersion": null,
  "clientId": "phone-A",
  "compaction": true,
  "compactedAt": 1760000000000
}
```

If the insert already synced as `evt-1`, the fold is an `update` instead. Its
`baseVersion` is the last server event applied to that row. `previous` remains local
unless `sendPrevious` is enabled.

Set `compactOnWrite: false` to keep every local edit and call `db.compact()` later. A
fold never runs while a push of that row is in flight. `pruneSyncedEvents` is
separate: it deletes local events the server has already confirmed.

New outbox rows start as `syncStatus: "prepared"`. The hidden `outboxjournal`
records a chain replacement before it happens. Startup recovery reconciles prepared
rows and journal records with materialized domain state, then marks valid rows
`pending`. Prepared rows are never pushed before that reconciliation.

## On the server: optional retention

The server stores pushes as they arrive. A userland background job may later drop
middle updates older than a retention window. This is a storage/audit policy, not
part of the client sync protocol.

### Invariants

Within one span:

1. **Never delete or mutate the insert.**
2. **Never delete the update with the highest `global_seq`.**
3. **Never delete a `delete`, and never compact across one.**
4. **Age is decided per event.** Remove an update only when its own
   `server_timestamp` is older than the window.
5. **Closed spans keep history for the same window**, so a userland history UI can
   still show deleted rows.
6. **Retention does not change conflict semantics.** A server that needs reliable
   `baseVersion` checks must retain enough row-head identity (or define another
   explicit policy) rather than treating every compacted-away base as current.

An optional `maxUpdatesPerRow` cap can delete inside the window. It still follows
rules 1–3 and drops the oldest updates first.

### Example

One live span of `task-1`:

| Seq | Type   | Client  | Server date | Payload                                   |
| --- | ------ | ------- | ----------- | ----------------------------------------- |
| 1   | insert | phone-A | 2026-08-01  | `{ "title": "Task", "color": "blue" }`    |
| 2   | update | phone-B | 2026-08-20  | `{ "title": "Task", "color": "red" }`     |
| 3   | update | phone-A | 2026-09-01  | `{ "title": "Task 2", "color": "red" }`   |
| 4   | update | phone-B | 2026-10-05  | `{ "title": "Task 2", "color": "green" }` |
| 5   | update | phone-A | 2026-10-15  | `{ "title": "Task 3", "color": "green" }` |

With a cutoff of `2026-09-18`, seq 2 and 3 can be removed. Seq 1 stays as the insert,
seq 4 is inside the window, and seq 5 is the latest update. The row still replays to
`{ "title": "Task 3", "color": "green" }`.

### Compaction SQL for one span

`$3` and `$4` are the previous delete's seq (or `0`) and next delete's seq (or
`NULL`). `$5` is `retentionDays`; `$6` is `maxUpdatesPerRow` (or `NULL`).

```sql
WITH span_updates AS (
  SELECT
    global_seq,
    server_timestamp,
    row_number() OVER (ORDER BY global_seq DESC) AS recency_rank
  FROM events
  WHERE collection_id = $1
    AND key = $2
    AND type = 'update'
    AND global_seq > $3
    AND ($4::bigint IS NULL OR global_seq < $4)
),
removable AS (
  SELECT global_seq
  FROM span_updates
  WHERE recency_rank > 1
    AND (
      server_timestamp < now() - make_interval(days => $5)
      OR ($6::int IS NOT NULL AND recency_rank > $6)
    )
)
DELETE FROM events
WHERE global_seq IN (SELECT global_seq FROM removable)
RETURNING global_seq, server_timestamp;
```

Then raise the optional server-side floor:

```sql
INSERT INTO history_floor (collection_id, floor_seq, floor_at)
VALUES ($1, $removed_max_seq, $removed_max_at)
ON CONFLICT (collection_id) DO UPDATE
SET floor_seq = GREATEST(history_floor.floor_seq, EXCLUDED.floor_seq),
    floor_at  = GREATEST(history_floor.floor_at,  EXCLUDED.floor_at);
```

The floor is per collection, so it may report history as gone for a row that still
has it. That is the safe direction to be wrong in. The client protocol does not
consume this floor; expose it through your own history API/UI if needed.

## Conflicts, history, and recovery are userland

When `phone-A` and `phone-B` edit the same row offline, two server policies are
valid:

- **Last write wins:** leave `conflictDetection` off. Both events append; the higher
  `global_seq` wins. Watermarks make every replica converge on that result.
- **Reject stale writes:** enable `conflictDetection` and implement the
  `baseVersion` check. The losing event returns `CONFLICT` and is dead-lettered for
  the user to resolve.

The package does not return an overwrite report and does not implement a row-history
endpoint. If you need “show what this edit overwrote,” add server audit/history
storage and UI. A possible userland endpoint is:

```
GET /rows/todos/task-1/history?before=<global_seq>&limit=50
```

Events can be returned newest first and cover every span, including deletes. Your
UI can explain any retention cutoff.

Restore and fork are ordinary full-row pushes:

```json
{
  "eventId": "a-restore-1",
  "type": "update",
  "key": "task-1",
  "baseVersion": "current-head",
  "payload": { "id": "task-1", "title": "Task", "color": "red" }
}
```

Restoring an old payload also restores every field in that full row. To keep some
newer fields, construct the desired full row and push it as a normal update. A fork
uses an `insert` with a new key. Restoring a deleted row uses an `insert`, starting a
new span.

## Retention config

These settings belong to your server job, with an optional per-collection override:

| Setting                  | Default | Meaning                                                       |
| ------------------------ | ------- | ------------------------------------------------------------- |
| `retentionDays`          | `30`    | Updates older than this may be removed.                       |
| `maxUpdatesPerRow`       | none    | Keep at most this many updates per span, newest first. ≥ 1.   |
| `archiveInsteadOfDelete` | `false` | Move removed updates to `events_archive` instead of deleting. |

Resolve policy from `(plan, collection)` when the job runs. Do not put tenant,
entitlement, or authorization logic in the client library.

## Operations

1. **Find candidates cheaply.** Run hourly and queue rows with enough old updates.
2. **Pre-compute spans.** Split on deletes and store span bounds; recompute if a new
   delete arrived.
3. **Process small batches with a budget.** For example, 200 rows or 10 seconds per
   run. Claim work with `FOR UPDATE SKIP LOCKED` and a per-row advisory lock.
4. **Orchestrate with a workflow engine or cron + queue.** Make each unit idempotent.
5. **Adapt the pace.** Back off on replication lag or connection pressure.
6. **Never block pushes.** Keep `lock_timeout` and `statement_timeout` short on the
   retention worker.

## Hono sketch

```ts
import { Hono } from "hono";
import type { OutboundEvent, PushResponse } from "event-sourced-collection";

const app = new Hono();

app.post("/api/sync/events", async (c) => {
  const batch = await c.req.json<OutboundEvent[]>();

  // Authenticate and authorize the tenant before appending.
  const response = await appendTransactionGroups(batch);
  return c.json(response satisfies PushResponse);
});

app.get("/api/sync/events", async (c) => {
  const since = Number(c.req.query("since") ?? 0);
  return c.json(await readPullPage(since, 500));
});
```

`appendTransactionGroups` deduplicates by `eventId`, checks `baseVersion` inside the
transaction, and rolls back a whole `txId` group when any new sibling fails.
`readPullPage` returns events, cursor, hasMore, and the stable backend ID. Neither
function deletes or merges rows.

## When NOT to use this

Do not use this strategy as-is if:

- Devices are commonly offline longer than your history window and lost edits have
  legal, financial, or safety consequences.
- Users routinely edit different fields of the same row and expect both edits to
  survive. Full-row last-write-wins cannot do that.
- You need real-time collaborative editing or field-level merge.

Use a longer/archive retention policy, split independently edited fields into
separate rows, implement an explicit conflict-resolution workflow, or choose a CRDT
for genuinely collaborative data.

## Complexity deliberately not added

- **Field overlay on compacted pushes.** Copying changed fields onto a stale full-row
  event would make the server guess intent. Split the data model or use a CRDT.
- **Automatic rebase.** The client detects and parks conflicts; the app decides how
  to resolve them.
- **A per-row history floor in the client protocol.** Server history/retention UI is
  userland.
- **Delta update payloads.** Updates remain full rows so replay and compaction have
  one unambiguous representation.
- **Client timestamps for age or ordering.** Age uses `server_timestamp`; ordering
  uses `global_seq`.
- **Dedicated restore/fork APIs.** Both are ordinary pushes.
- **Vector clocks or custom merge hooks.** Those belong in a CRDT/merge layer, not
  this sync protocol.
