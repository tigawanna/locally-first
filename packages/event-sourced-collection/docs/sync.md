# Sync

Sync is **last-write-wins at the row level**, like a plain remote API. The event that reaches the server last (highest `global_seq`) wins the whole row. There is no field merge and no conflict UI. Push appends, pull replays, and compaction only shortens history.

Every event's `payload` is the **full row**, not a patch. So compaction can never change what a row replays to. It only decides how much **history** remains. Compaction happens in two places:

- **On the device:** unsynced edits to one row fold into one event before push.
- **On the server:** a background job drops old middle updates once they leave a retention window (default 30 days). Until then, a client that was overwritten can read them and recover.

> **The window is a promise.** With a 30-day window, a device that was offline for 31 days cannot see what it overwrote or what overwrote it. Decide that is acceptable before you ship, and tell users the cutoff. Read [When NOT to use this](#when-not-to-use-this) first.

All examples follow one row, `todos/task-1`, edited by `phone-A` and `phone-B`. "Now" is `2026-10-18`, so the 30-day cutoff is `2026-09-18`.

## Schema

```sql
CREATE TABLE events (
  global_seq        BIGSERIAL PRIMARY KEY,
  event_id          TEXT NOT NULL UNIQUE,
  collection_id     TEXT NOT NULL,
  type              TEXT NOT NULL CHECK (type IN ('insert', 'update', 'delete')),
  key               TEXT NOT NULL,
  payload           JSONB NOT NULL,
  previous          JSONB,                 -- optional; see below
  tx_id             TEXT NOT NULL,
  client_id         TEXT NOT NULL,
  schema_version    INTEGER NOT NULL DEFAULT 1,
  base_version      TEXT,
  compaction        BOOLEAN NOT NULL DEFAULT FALSE,
  compacted_at      BIGINT,
  client_timestamp  BIGINT NOT NULL,
  server_timestamp  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_events_global_seq ON events (global_seq);
CREATE INDEX idx_events_row ON events (collection_id, key, global_seq);

-- Highest global_seq the compaction job has ever removed, per collection.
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

This is the only schema. Push, pull, the history endpoint, and the compaction job all use it. `idx_events_global_seq` serves pull (`global_seq > cursor`). `idx_events_row` serves compaction, history, and the overwrite check. `event_id` is unique so a retried push is a no-op.

| Column                 | Role                                                                             |
| ---------------------- | -------------------------------------------------------------------------------- |
| `collection_id`, `key` | One logical row. Compaction never crosses these.                                 |
| `type`                 | Insert and delete always stay. Only updates can be removed.                      |
| `payload`              | Full row after this event. Also what restore and fork reuse.                     |
| `previous`             | Optional. Clients omit it unless `sendPrevious` is on. Drop the column.          |
| `base_version`         | `event_id` the device had applied. Informational only, never a reason to reject. |
| `compaction`           | True when the device folded a local chain into this event.                       |
| `server_timestamp`     | The only clock used for retention. Client clocks are never trusted for age.      |

> **`previous` stays on the device and stays off the wire.** The client stores the row from before the edit on the local outbox event. Sync, replay, and folding do not read it. `payload` is enough. By default push omits the field, so it never doubles the request.
>
> Set `sendPrevious: true` only if your server has a use for that pre-image, such as a diff in a history UI. Then keep the column. Otherwise leave it out of the schema, ignore the field if an older client still sends it, and omit it from pull.

A working push and pull that use this table: [`examples/postgres-sync-server/`](../examples/postgres-sync-server/).

## Push and pull

### `POST /api/sync/events`

The body is an array of outbound events: `eventId`, `collectionId`, `type`, `key`, `payload`, `txId`, `clientId`, `schemaVersion`, `baseVersion`, `timestamp`, and optionally `previous` (only with `sendPrevious`), `compaction`, and `compactedAt`.

- **Deduplicate by `eventId`.** A retry or a second tab will push the same event again. `ON CONFLICT (event_id) DO NOTHING` and return the `global_seq` that was stored the first time.
- **Apply each `txId` atomically.** Events that share a `txId` came from one client transaction and commit or fail together.
- **Set `retryable` honestly.** `retryable: true` means the client backs off and tries again. Anything else goes to the dead-letter queue. Use `true` for overload, `false` for validation and authorization.
- **Do not reject a stale `baseVersion`.** Store the event and report what it overwrote. See [Being overwritten and recovering](#being-overwritten-and-recovering). The client option `conflictDetection` expects a `CONFLICT` rejection. Leave it off with this server. The overwrite signal replaces it.

```json
{
  "confirmed": [
    {
      "eventId": "a-fold-2",
      "globalSeq": 3,
      "overwrote": { "count": 1, "fromSeq": 2, "toSeq": 2 }
    }
  ],
  "failed": [
    {
      "eventId": "evt-bad",
      "message": "Validation failed",
      "code": "VALIDATION_ERROR",
      "retryable": false
    }
  ]
}
```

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
  "backendId": "6f1c…",
  "historyFloor": null
}
```

`backendId` comes from `sync_backend`. It identifies the event store itself. Without it, wiping the database restarts `global_seq` at 1 while clients keep asking for events after, say, 500, and they silently stop receiving anything. With it, the client sees the change and pulls from zero again.

`historyFloor` is set when `since` is at or below the collection floor. The row state is still correct. Only middle history is gone. See [Stale cursor](#stale-cursor).

### `BIGSERIAL` can skip events

`BIGSERIAL` allocates a value before the transaction commits. Two concurrent inserts can take 50 and 51 and commit in the opposite order. A pull in that window sees 51, moves its cursor past 50, and never receives 50.

This is about concurrent transactions on one server, not about many devices. Many phones writing to one Postgres is still one sequence, and it is fine. The extra traffic only makes the race more likely.

Do not switch the cursor to UUIDv7 to fix it. `eventId` is already a client UUIDv7, used for dedup. Server order is a separate job, and minting a sortable id before commit has the same gap.

On push, serialize writers so a pull cannot jump a sequence that has not committed:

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

This lock is only for the sync write path. The compaction job uses a different lock, per row, and never takes `events_seq`. See [Operations](#operations).

If you cannot change the server, set client `pullOverlap` to re-request the last N sequences each sync. Replay is idempotent, so that narrows the window. It does not close it.

## Spans

Load one row with `WHERE collection_id = $1 AND key = $2 ORDER BY global_seq`, then split on `type = 'delete'`. Each piece is a **span**. Compaction runs inside one span only.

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

This row has two spans: seq 1–3 (closed by the delete) and seq 4–5 (live). Folding seq 5 into seq 1, or dropping seq 3, would bring the deleted row back.

## On the device

`compactOnWrite` defaults to `true`. An update looks at the unsynced outbox events for the same row, oldest first. If that chain is only an insert and updates after the latest delete, it becomes **one** event with `compaction: true` and `compactedAt`. Events the server has already accepted are not touched.

`phone-A` creates the task, sets the color to red, then renames it twice, all offline. The outbox holds one insert:

```json
{
  "eventId": "a-fold-1",
  "collectionId": "todos",
  "type": "insert",
  "key": "task-1",
  "payload": { "id": "task-1", "title": "Task 2", "color": "red" },
  "previous": null,
  "baseVersion": null,
  "clientId": "phone-A",
  "compaction": true,
  "compactedAt": 1760000000000
}
```

If the insert had already synced as `evt-1`, the fold would be an `update` instead. `previous` is the row before the first unsynced edit, and `baseVersion` is the last server event the device had applied:

```json
{
  "eventId": "a-fold-2",
  "collectionId": "todos",
  "type": "update",
  "key": "task-1",
  "payload": { "id": "task-1", "title": "Task 2", "color": "red" },
  "previous": { "id": "task-1", "title": "Task", "color": "blue" },
  "baseVersion": "evt-1",
  "clientId": "phone-A",
  "compaction": true,
  "compactedAt": 1760000000100
}
```

Set `compactOnWrite: false` to keep every local edit and call `db.compact()` later. A fold never runs while a push of that row is in flight. `pruneSyncedEvents` is a separate operation: it deletes local events the server has already confirmed.

## On the server: retention, not merge

The server stores pushes as they arrive. A background job later drops the middle updates that are older than the window.

### Invariants

Within one span:

1. **Never delete or mutate the insert.** Pull is `global_seq > cursor`, so devices that already pulled it will never pull it again.
2. **Never delete the update with the highest `global_seq`.**
3. **Never delete a `delete`, and never compact across one.**
4. **Age is decided per event.** An update can be deleted only if its own `server_timestamp` is older than the window. Never compact a whole span because its newest event is old.
5. **Closed spans keep history for the same window**, so a deleted row can be restored. A restore is a new insert, which starts a new span.
6. **`baseVersion` is informational.** Never reject a push with `CONFLICT` because its base is stale or was compacted away.

The optional cap `maxUpdatesPerRow` is **the only thing that can delete inside the window**. It still follows rules 1–3 and drops the oldest updates first.

### Example

One live span of `task-1`:

```json
[
  {
    "globalSeq": 1,
    "type": "insert",
    "clientId": "phone-A",
    "serverTimestamp": "2026-08-01",
    "payload": { "id": "task-1", "title": "Task", "color": "blue" }
  },
  {
    "globalSeq": 2,
    "type": "update",
    "clientId": "phone-B",
    "serverTimestamp": "2026-08-20",
    "payload": { "id": "task-1", "title": "Task", "color": "red" }
  },
  {
    "globalSeq": 3,
    "type": "update",
    "clientId": "phone-A",
    "serverTimestamp": "2026-09-01",
    "payload": { "id": "task-1", "title": "Task 2", "color": "red" }
  },
  {
    "globalSeq": 4,
    "type": "update",
    "clientId": "phone-B",
    "serverTimestamp": "2026-10-05",
    "payload": { "id": "task-1", "title": "Task 2", "color": "green" }
  },
  {
    "globalSeq": 5,
    "type": "update",
    "clientId": "phone-A",
    "serverTimestamp": "2026-10-15",
    "payload": { "id": "task-1", "title": "Task 3", "color": "green" }
  }
]
```

With a cutoff of `2026-09-18`:

| Seq | Kept?   | Why                                    |
| --- | ------- | -------------------------------------- |
| 1   | kept    | Insert (rule 1)                        |
| 2   | removed | Update older than the window           |
| 3   | removed | Update older than the window           |
| 4   | kept    | Inside the window, so history survives |
| 5   | kept    | Latest update (rule 2)                 |

The row still replays to `{ "title": "Task 3", "color": "green" }`. The floor for `todos` becomes seq 3, `2026-09-01`. Even if seq 5 were a year old, it would stay as the latest update, and seq 4 would be judged by its own age.

### Compaction SQL for one span

`$3` and `$4` are the span bounds: the previous delete's seq (or `0`) and the next delete's seq (or `NULL` for a live span). `$5` is `retentionDays` and `$6` is `maxUpdatesPerRow` (or `NULL`).

```sql
WITH span_updates AS (
  SELECT
    global_seq,
    server_timestamp,
    row_number() OVER (ORDER BY global_seq DESC) AS recency_rank -- 1 = latest update
  FROM events
  WHERE collection_id = $1
    AND key = $2
    AND type = 'update'                          -- insert and deletes are never candidates
    AND global_seq > $3
    AND ($4::bigint IS NULL OR global_seq < $4)
),
removable AS (
  SELECT global_seq
  FROM span_updates
  WHERE recency_rank > 1                         -- never the latest update
    AND (
      server_timestamp < now() - make_interval(days => $5)
      OR ($6::int IS NOT NULL AND recency_rank > $6)
    )
)
DELETE FROM events
WHERE global_seq IN (SELECT global_seq FROM removable)
RETURNING global_seq, server_timestamp;
```

Then raise the floor from the returned rows:

```sql
INSERT INTO history_floor (collection_id, floor_seq, floor_at)
VALUES ($1, $removed_max_seq, $removed_max_at)
ON CONFLICT (collection_id) DO UPDATE
SET floor_seq = GREATEST(history_floor.floor_seq, EXCLUDED.floor_seq),
    floor_at  = GREATEST(history_floor.floor_at,  EXCLUDED.floor_at);
```

With `archiveInsteadOfDelete`, the rows move instead of disappearing:

```sql
WITH removed AS (
  DELETE FROM events WHERE global_seq IN (/* removable */) RETURNING *
)
INSERT INTO events_archive SELECT * FROM removed;
```

The floor is per collection, so it is conservative: it may report history as gone for a row that still has it. That is the safe direction to be wrong in.

## Being overwritten and recovering

`phone-A` pulled `evt-1` (`{ "title": "Task", "color": "blue" }`) and went offline. `phone-B` then pushed `evt-2` (`"color": "red"`). `phone-A` comes back and pushes its fold `a-fold-2`, built on `evt-1`, with `"color": "blue"`. It arrives last, so it wins the whole row: the color goes back to blue.

The server stores the event as usual. It does not merge and does not reject. It **tells** `phone-A` what it overwrote.

### What the push response reports

`confirmed` is the shape in [Push and pull](#post-apisyncevents). The two extra fields:

```ts
type PushConfirmation = {
  eventId: string;
  globalSeq: number;
  /** Writes from other clients after baseVersion that this event overwrote. */
  overwrote?: { count: number; fromSeq: number; toSeq: number };
  /** baseVersion is at or below the history floor, so the overwritten list is incomplete. */
  historyGone?: { floorSeq: number; floorAt: string };
};
```

To fill them in, the server looks up `base_version` inside the push transaction:

- **Found:** count this row's events with `global_seq` between the base and the new event, and `client_id <> pusher`.
- **Missing (compacted) or at/below `floor_seq`:** set `historyGone`, and count what remains above the floor.

The other direction, someone overwriting you, shows up on pull: an incoming event for a key you pushed, from another `clientId`.

### History endpoint

Pull cannot recover this. `phone-A`'s cursor is already past seq 2. History is read per row instead:

```
GET /rows/todos/task-1/history?before=<global_seq>&limit=50
```

```json
{
  "events": [
    {
      "globalSeq": 3,
      "eventId": "a-fold-2",
      "type": "update",
      "clientId": "phone-A",
      "serverTimestamp": "2026-10-18T10:00:00Z",
      "payload": { "id": "task-1", "title": "Task 2", "color": "blue" }
    },
    {
      "globalSeq": 2,
      "eventId": "evt-2",
      "type": "update",
      "clientId": "phone-B",
      "serverTimestamp": "2026-10-17T09:00:00Z",
      "payload": { "id": "task-1", "title": "Task", "color": "red" }
    },
    {
      "globalSeq": 1,
      "eventId": "evt-1",
      "type": "insert",
      "clientId": "phone-A",
      "serverTimestamp": "2026-10-16T08:00:00Z",
      "payload": { "id": "task-1", "title": "Task", "color": "blue" }
    }
  ],
  "nextBefore": null,
  "historyFloor": null,
  "retentionDays": 30
}
```

Events come newest first and cover every span, including deletes. `historyFloor` lets the UI say "Edits before Sep 18 are no longer available."

### Restore and fork

Both are ordinary pushes. The server needs no new concepts.

- **Restore** pushes an old `payload` as a new update. It arrives last, so it wins. Here `phone-A` restores `evt-2`:

  ```json
  {
    "eventId": "a-restore-1",
    "type": "update",
    "key": "task-1",
    "baseVersion": "a-fold-2",
    "payload": { "id": "task-1", "title": "Task", "color": "red" }
  }
  ```

  The payload is a full row, so restoring `evt-2` also restores its title. To keep "Task 2" with red, the user edits the row normally.

- **Fork** inserts an old payload under a new key:

  ```json
  {
    "eventId": "a-fork-1",
    "type": "insert",
    "key": "task-1-copy",
    "payload": { "id": "task-1-copy", "title": "Task", "color": "red" }
  }
  ```

To restore a deleted row, push an `insert` of the delete's `payload`. That starts a new span.

### Stale cursor

A pull with `since <= floor_seq` adds `"historyFloor": { "seq", "at" }` to `PullResponse`. The row state is still correct, because the insert, the latest update and every delete are always kept. Only the middle history is gone. The client tells the user "History before <at> is no longer available", and falls back to a snapshot resync if any local view depends on that history.

## Config

There are three settings, set per collection with a global default:

| Setting                  | Default | Meaning                                                       |
| ------------------------ | ------- | ------------------------------------------------------------- |
| `retentionDays`          | `30`    | Updates older than this may be removed.                       |
| `maxUpdatesPerRow`       | none    | Keep at most this many updates per span, newest first. ≥ 1.   |
| `archiveInsteadOfDelete` | `false` | Move removed updates to `events_archive` instead of deleting. |

```ts
type RetentionPolicy = {
  retentionDays: number;
  maxUpdatesPerRow?: number;
  archiveInsteadOfDelete: boolean;
};

const defaultPolicy: RetentionPolicy = { retentionDays: 30, archiveInsteadOfDelete: false };
const policyByCollection: Record<string, Partial<RetentionPolicy>> = {
  invoices: { retentionDays: 365, archiveInsteadOfDelete: true },
};
```

**Tiering** is server-side only and not part of the client protocol. Paid plans get a longer `retentionDays` and a higher cap or none. Free plans get a shorter window and a lower cap. These are only parameters to the same job, so tiering adds no code paths. Resolve the policy from `(plan, collection)` when the job runs.

**Storage:** the cost is hot rows, meaning thousands of edits inside the window. The device fold already collapses most of these before push, so the defaults should hold. The cap is the safety valve.

## Operations

The goal is to avoid two failure modes: doing too much at once, which overwhelms Postgres, and doing a little constantly, which is noisy.

1. **Find candidates cheaply.** Run hourly. Queue only rows with at least 5 updates older than the window, and skip everything else.

   ```sql
   CREATE TABLE compaction_candidates (
     collection_id  TEXT NOT NULL,
     key            TEXT NOT NULL,
     spans          JSONB NOT NULL,   -- [{ "lastDeleteSeq": 0, "nextDeleteSeq": 3 }, { "lastDeleteSeq": 3, "nextDeleteSeq": null }]
     enqueued_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
     PRIMARY KEY (collection_id, key)
   );

   INSERT INTO compaction_candidates (collection_id, key, spans)
   SELECT collection_id, key, '[]'::jsonb
   FROM events
   WHERE type = 'update'
     AND server_timestamp < now() - make_interval(days => $retention_days)
   GROUP BY collection_id, key
   HAVING count(*) >= 5
   ON CONFLICT DO NOTHING;
   ```

   When a cap is set, run a second pass for rows with `count(*) > max_updates_per_row` at any age.

2. **Pre-compute spans.** For each candidate, split its events on `type = 'delete'` and store the bounds in `spans`, so the delete is the bounded statement above. Recompute if a newer delete has arrived since.

3. **Process small batches with a budget.** For example, 200 rows or 10 seconds per run, then sleep. Claim work with `FOR UPDATE SKIP LOCKED` so workers do not collide. Use one short transaction per row, guarded by `pg_try_advisory_xact_lock(hashtext(collection_id || ':' || key))`. If the lock is taken, skip the row. Never take a global lock on the log.

4. **Orchestrate with a workflow engine.** Temporal, Inngest, pg-boss, or cron plus the queue table all work. The flow is: find candidates, fan out in batches, retry, rate-limit, pause between batches. Each unit is idempotent: re-running on a compacted span deletes nothing.

5. **Adapt the pace.** Back off when replication lag or connection use crosses a threshold. Run heavy passes off-peak. Track rows deleted per run and queue depth. A queue that keeps growing means the job is falling behind.

6. **Never block pushes.** Pushes only append, and the job only removes old updates that are not the latest. Pushes never wait on the job's locks. Keep `lock_timeout` and `statement_timeout` short on the worker connection.

## Hono sketch

```ts
import { Hono } from "hono";
import type { OutboundEvent, PushResponse } from "event-sourced-collection";

const app = new Hono();

app.post("/api/sync/events", async (c) => {
  const batch = await c.req.json<OutboundEvent[]>();
  const confirmed: PushResponse["confirmed"] = [];

  for (const event of batch) {
    confirmed.push(
      await db.transaction(async (tx) => {
        const globalSeq = await appendEvent(tx, event);
        const overwriteReport = await reportOverwrites(tx, event, globalSeq);
        return { eventId: event.eventId, globalSeq, ...overwriteReport };
      }),
    );
  }

  return c.json({ confirmed } satisfies PushResponse);
});

app.get("/rows/:collection/:key/history", async (c) => {
  const { collection, key } = c.req.param();
  const before = Number(c.req.query("before") ?? Number.MAX_SAFE_INTEGER);
  return c.json(await readRowHistory(collection, key, before, 50));
});
```

`appendEvent` is a plain `INSERT … RETURNING global_seq`. `reportOverwrites` runs the base lookup from [Push response](#push-response) using `idx_events_row`. Neither one deletes or merges anything.

## When NOT to use this

Do not use this strategy as-is if any of these hold:

- Devices are commonly offline longer than the window (field devices, rarely opened apps).
- Losing someone's edit silently has legal, financial, or safety consequences (medical notes, signed records, inventory counts).
- Users routinely edit different fields of the same row and expect both edits to survive.

Use one of these instead:

- **A longer window** for those collections only (`retentionDays` per collection).
- **An archive table** (`archiveInsteadOfDelete: true`), so history can be recovered on request.
- **A short local history on the client** of what it pushed, so it can always show "this is what I overwrote".
- **A split data model**, so independently edited fields live in separate rows or collections. If `title` and `color` of `task-1` are edited by different people, split them.
- **A real CRDT library** for genuinely collaborative data. Do not use this LWW sync layer for that collection.

## Complexity we chose not to add

- **Field overlay on compacted pushes.** Copying fields `phone-B` changed onto `phone-A`'s fold would keep `"color": "red"` above, but it makes the server a merge engine that guesses intent. A split data model or a CRDT is the honest fix. Out of scope.
- **Rejecting a stale `baseVersion` with `CONFLICT`.** Every client would need conflict handling, and it breaks once the base is compacted. The `overwrote` signal carries the same information without blocking the write.
- **A per-row history floor.** More precise, but it is another write on every compaction. The per-collection floor is cheap and errs on the safe side.
- **Client timestamps for age or ordering.** Clocks drift and can be faked. Age uses `server_timestamp`, and ordering uses `global_seq`.
- **Dedicated restore or fork APIs.** Both are ordinary pushes. A special endpoint would need its own rules.
- **More knobs**, such as minimum update age, per-client windows, or per-field retention. Three settings already cover tiering, hot rows and recoverability.
- **Vector clocks, custom resolvers, or merge hooks.** Anything that needs one is a CRDT problem. Out of scope.
- **Compacting during push.** The span is already loaded, but this puts deletes and locks on the write path. Compaction stays a background job.
