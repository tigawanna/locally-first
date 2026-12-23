import { uuidv7 } from "uuidv7";

import { applyReadyParkedEvents, type ApplyContext, applyServerEvents } from "./apply-remote";
import type { SqlExecutor, SqliteDriver, SqlRow, SqlValue } from "./driver";
import { BackendMismatchError, PullPageLimitError } from "./errors";
import { writeLocally } from "./local-write";
import { pushPending } from "./push";
import { createSchema, describeSchema, isSchemaCurrent, rowTable } from "./schema";
import { ChangeRecorder, type Collections, selectOutbox } from "./store";
import type {
  BackendMismatchPolicy,
  CommittedChanges,
  DeadLetter,
  JsonRow,
  Mutation,
  OutboxEvent,
  PullResponse,
  PushResponse,
  RetryOptions,
  RowKey,
  ServerEvent,
  SyncRequestOptions,
  SyncResult,
  SyncTransport,
} from "./types";

export type EngineOptions<TCollections extends Collections = Collections> = {
  driver: SqliteDriver;
  collections: TCollections;
  sync?: SyncTransport;
  /** Events per push request, 1 to 100. Default 20. Transactions are never split. */
  pushBatchSize?: number;
  retry?: RetryOptions;
  /** Re-reads this many already seen sequence numbers on every pull. Default 0. */
  pullOverlap?: number;
  maxPullPages?: number;
  backendMismatch?: BackendMismatchPolicy;
  /** Replace a row's unsent updates with one event. Default true. */
  foldPendingUpdates?: boolean;
  /** Send `baseVersion`, so the server can refuse edits of an outdated row. */
  conflictDetection?: boolean;
  sendPrevious?: boolean;
  /** Version of the row shapes this app writes. Default 1. */
  eventSchemaVersion?: number;
  /** Turns an older event into the current row shape. */
  upcast?: (event: ServerEvent) => JsonRow;
  now?: () => number;
};

export type ChangeListener = (changes: CommittedChanges) => void | Promise<void>;

export type PruneResult = { events: number; deletedRows: number };

type SyncMeta = { client_id: string; backend_id: string | null; pull_cursor: number };

type DeadLetterRecord = {
  event_id: string;
  direction: DeadLetter["direction"];
  reason: DeadLetter["reason"];
  message: string;
  code: string | null;
  failed_at: number;
  attempt_count: number;
  event: string;
};

const DEFAULT_RETRY: Required<RetryOptions> = {
  maxAttempts: 8,
  baseDelayMs: 1_000,
  maxDelayMs: 5 * 60_000,
};

export type EventSourcedSqlite<TCollections extends Collections = Collections> = {
  readonly collections: TCollections;
  /** Commits rows and their events in one transaction, or nothing at all. */
  mutate: (mutations: ReadonlyArray<Mutation>) => Promise<void>;
  insert: (collectionId: keyof TCollections & string, rows: object | object[]) => Promise<void>;
  update: (
    collectionId: keyof TCollections & string,
    key: RowKey,
    changes: object,
  ) => Promise<void>;
  delete: (
    collectionId: keyof TCollections & string,
    keys: RowKey | ReadonlyArray<RowKey>,
  ) => Promise<void>;
  get: (collectionId: keyof TCollections & string, key: RowKey) => Promise<JsonRow | null>;
  /** Your own read-only SQL. Each collection is a view with `key` and `data` (JSON). */
  query: <TRow extends object = SqlRow>(
    sql: string,
    params?: ReadonlyArray<SqlValue>,
  ) => Promise<TRow[]>;
  /** Push, then pull. Calls made while one runs share its result. */
  sync: (options?: SyncRequestOptions) => Promise<SyncResult>;
  /**
   * Called after every commit with the rows it changed. The write or sync that
   * made the commit waits for a returned promise.
   */
  subscribe: (listener: ChangeListener) => () => void;
  pendingEvents: () => Promise<OutboxEvent[]>;
  deadLetters: () => Promise<DeadLetter[]>;
  /** Queues an outbound event again as a new local write, or applies an inbound one again. */
  retryDeadLetter: (eventId: string) => Promise<void>;
  discardDeadLetter: (eventId: string) => Promise<void>;
  /**
   * Removes confirmed events, and the markers of deleted rows the server cannot
   * send again. The markers stay when `conflictDetection` is on.
   */
  prune: () => Promise<PruneResult>;
  state: () => Promise<{ clientId: string; backendId: string | null; pullCursor: number }>;
  close: () => Promise<void>;
};

/**
 * Opens the engine: creates missing tables and indexes and applies events that
 * an older version of the app could not understand.
 *
 * @example
 * ```ts
 * const engine = await openEventSourcedSqlite({
 *   driver,
 *   collections: { todos: { key: "id", indexes: ["createdAt"] } },
 *   sync: transport,
 * })
 * await engine.insert("todos", { id: "1", title: "Write it down", createdAt: Date.now() })
 * await engine.sync()
 * ```
 */
export async function openEventSourcedSqlite<TCollections extends Collections>(
  options: EngineOptions<TCollections>,
): Promise<EventSourcedSqlite<TCollections>> {
  const { driver, collections, sync: transport } = options;
  const backendMismatch = options.backendMismatch ?? "fail";
  const pullOverlap = options.pullOverlap ?? 0;
  const eventSchemaVersion = options.eventSchemaVersion ?? 1;
  const maxPullPages = options.maxPullPages ?? 1_000;
  const batchSize = Math.min(100, Math.max(1, options.pushBatchSize ?? 20));
  const retry = { ...DEFAULT_RETRY, ...options.retry };
  const now = options.now ?? Date.now;
  const listeners = new Set<ChangeListener>();
  const eventsBeingSent = new Set<string>();
  // Asking who it is before every push is pointless for a server that never says.
  let serverNamesItself = true;
  let runningSync: Promise<SyncResult> | null = null;

  async function announce(changes: CommittedChanges | null): Promise<void> {
    if (changes === null) return;
    await Promise.all(
      [...listeners].map(async (listener) => {
        try {
          await listener(changes);
        } catch (error) {
          // The rows are committed. A listener must not make the write look failed.
          queueMicrotask(() => {
            throw error;
          });
        }
      }),
    );
  }

  async function commit<TResult>(
    origin: CommittedChanges["origin"],
    work: (tx: SqlExecutor, apply: ApplyContext) => Promise<TResult>,
  ): Promise<TResult> {
    const changes = new ChangeRecorder();
    const apply = { collections, eventSchemaVersion, upcast: options.upcast, now, changes };
    const result = await driver.transaction((tx) => work(tx, apply));
    await announce(changes.toCommitted(origin));
    return result;
  }

  async function readMeta(executor: SqlExecutor = driver): Promise<SyncMeta> {
    const [meta] = await executor.execute<SyncMeta>(
      `SELECT client_id, backend_id, pull_cursor FROM es_syncmeta WHERE id = 1`,
    );
    return meta!;
  }

  async function mutate(mutations: ReadonlyArray<Mutation>): Promise<void> {
    if (mutations.length === 0) return;
    await commit("local", (tx, { changes }) =>
      writeLocally(
        tx,
        {
          collections,
          eventSchemaVersion,
          foldPendingUpdates: options.foldPendingUpdates ?? true,
          isBeingSent: (eventId) => eventsBeingSent.has(eventId),
          now,
          changes,
        },
        mutations,
      ),
    );
  }

  /** Under `fail`, throws unless this is the server the device belongs to. */
  async function requireSameBackend(received: string | undefined): Promise<void> {
    if (backendMismatch !== "fail") return;
    const { backend_id: expected } = await readMeta();
    if (expected === null) {
      if (received === undefined) return;
      await driver.execute(`UPDATE es_syncmeta SET backend_id = ? WHERE id = 1`, [received]);
      return;
    }
    if (expected !== received) throw new BackendMismatchError(expected, received ?? null);
  }

  /** Asks the server who it is before any event leaves this device. */
  async function verifyBackendBeforePush(signal?: AbortSignal): Promise<void> {
    if (backendMismatch === "ignore" || !transport) return;
    const [queued] = await driver.execute(`SELECT 1 FROM es_outbox WHERE is_synced = 0 LIMIT 1`);
    if (!queued) return;
    const meta = await readMeta();
    if (meta.backend_id === null && !serverNamesItself) return;
    const answer = await transport.pull(meta.pull_cursor, { signal });
    serverNamesItself = answer.backendId !== undefined;
    await requireSameBackend(answer.backendId);
    const isOtherBackend = meta.backend_id !== null && meta.backend_id !== answer.backendId;
    if (backendMismatch === "resetCursor" && isOtherBackend && answer.backendId !== undefined) {
      await rebuildForBackend(answer.backendId);
    }
  }

  /**
   * Starts over against another server: keeps every row this device has events
   * for, and drops rows only the old server had. Only the newest event of each
   * row is queued again. Sending the whole history could put an old version
   * after a new one that this server already has.
   */
  async function rebuildForBackend(backendId: string): Promise<void> {
    const clientId = uuidv7();
    await driver.transaction(async (tx) => {
      await tx.execute(`DELETE FROM es_inbox`);
      await tx.execute(
        `DELETE FROM es_outbox WHERE local_seq NOT IN (
           SELECT MAX(local_seq) FROM es_outbox GROUP BY collection_id, key)`,
      );
      await tx.execute(
        `UPDATE es_outbox SET type = CASE type WHEN 'delete' THEN 'delete' ELSE 'insert' END,
           is_synced = 0, maybe_sent = 0, global_seq = NULL, base_version = NULL,
           attempt_count = 0, next_attempt_at = NULL, last_error = NULL, client_id = ?`,
        [clientId],
      );
      for (const [collectionId, definition] of Object.entries(collections)) {
        if (definition.localOnly) continue;
        const table = rowTable(collectionId);
        await tx.execute(`DELETE FROM ${table}`);
        await tx.execute(
          `INSERT INTO ${table}(key, data, version, global_seq)
           SELECT o.key, CASE o.type WHEN 'delete' THEN NULL ELSE o.payload END, o.event_id, NULL
           FROM es_outbox o WHERE o.collection_id = ?`,
          [collectionId],
        );
      }
      await tx.execute(
        `UPDATE es_syncmeta SET client_id = ?, backend_id = ?, pull_cursor = 0 WHERE id = 1`,
        [clientId, backendId],
      );
    });
    await announce({ origin: "reset", collections: null });
  }

  type PullOutcome = {
    pulled: number;
    applied: number;
    parked: number;
    deadLettered: number;
    wasRebuilt: boolean;
  };

  async function pullPages(signal?: AbortSignal): Promise<PullOutcome> {
    const outcome = { pulled: 0, applied: 0, parked: 0, deadLettered: 0, wasRebuilt: false };
    const meta = await readMeta();
    let knownBackendId = meta.backend_id;
    let since = Math.max(0, meta.pull_cursor - pullOverlap);
    for (let page = 0; page < maxPullPages; page++) {
      signal?.throwIfAborted();
      const answer: PullResponse = await transport!.pull(since, { signal });
      serverNamesItself = answer.backendId !== undefined;
      await requireSameBackend(answer.backendId);
      if (backendMismatch !== "fail" && answer.backendId !== undefined) {
        const isOtherBackend = knownBackendId !== null && knownBackendId !== answer.backendId;
        if (isOtherBackend && backendMismatch === "resetCursor") {
          await rebuildForBackend(answer.backendId);
          return { ...outcome, wasRebuilt: true };
        }
        knownBackendId ??= answer.backendId;
      }

      const events = [...answer.events].sort((left, right) => left.globalSeq - right.globalSeq);
      const serverCursor = Number(answer.cursor);
      const nextCursor = Math.max(
        since,
        events.at(-1)?.globalSeq ?? 0,
        Number.isSafeInteger(serverCursor) ? serverCursor : 0,
      );
      const counts = await commit("remote", async (tx, apply) => {
        const applied = await applyServerEvents(tx, apply, events);
        if (events.length > 0) await applyReadyParkedEvents(tx, apply, "pendingLocal");
        await tx.execute(
          `UPDATE es_syncmeta SET pull_cursor = MAX(pull_cursor, ?), last_sync_at = ?,
             backend_id = COALESCE(backend_id, ?) WHERE id = 1`,
          [nextCursor, now(), knownBackendId],
        );
        return applied;
      });
      outcome.pulled += events.length;
      outcome.applied += counts.applied;
      outcome.parked += counts.parked;
      outcome.deadLettered += counts.deadLettered;
      if (!answer.hasMore) return outcome;
      // A server that says "more" without moving would keep this loop going forever.
      if (nextCursor <= since) return outcome;
      since = nextCursor;
    }
    throw new PullPageLimitError(maxPullPages);
  }

  async function runSync(signal?: AbortSignal): Promise<SyncResult> {
    if (!transport) throw new Error("This engine was opened without a sync transport.");
    const result: SyncResult = { pushed: 0, pulled: 0, applied: 0, parked: 0, deadLettered: 0 };
    // A rebuild queues this device's history again, so it needs a second round.
    for (let round = 0; round < 2; round++) {
      await verifyBackendBeforePush(signal);
      const push = await pushPending({
        driver,
        send: async (events, sendOptions) => {
          const response = await transport.push(events, sendOptions);
          const answer: PushResponse = "confirmed" in response ? response : { confirmed: response };
          if (answer.backendId !== undefined) await requireSameBackend(answer.backendId);
          return answer;
        },
        batchSize,
        retry,
        sendPrevious: options.sendPrevious ?? false,
        conflictDetection: options.conflictDetection ?? false,
        eventsBeingSent,
        now,
        commit: (work) => commit("remote", work),
        signal,
      });
      result.pushed += push.pushed;
      result.deadLettered += push.deadLettered;
      result.pushError = push.error;
      if (push.error instanceof BackendMismatchError) throw push.error;
      signal?.throwIfAborted();

      const pull = await pullPages(signal);
      result.pulled += pull.pulled;
      result.applied += pull.applied;
      result.parked += pull.parked;
      result.deadLettered += pull.deadLettered;
      if (!pull.wasRebuilt) break;
    }
    return result;
  }

  async function readDeadLetter(eventId: string): Promise<DeadLetterRecord> {
    const [record] = await driver.execute<DeadLetterRecord>(
      `SELECT * FROM es_deadletter WHERE event_id = ?`,
      [eventId],
    );
    if (!record) throw new Error(`No dead letter with event id "${eventId}".`);
    return record;
  }

  async function retryDeadLetter(eventId: string): Promise<void> {
    const record = await readDeadLetter(eventId);
    if (record.direction === "inbound") {
      await commit("remote", async (tx, apply) => {
        const event = JSON.parse(record.event) as ServerEvent;
        const counts = await applyServerEvents(tx, apply, [event]);
        if (counts.deadLettered === 0) {
          await tx.execute(`DELETE FROM es_deadletter WHERE event_id = ?`, [eventId]);
        }
      });
      return;
    }
    const event = JSON.parse(record.event) as OutboxEvent;
    await commit("local", async (tx, { changes }) => {
      await tx.execute(`DELETE FROM es_deadletter WHERE event_id = ?`, [eventId]);
      const { collectionId, key } = event;
      const table = rowTable(collectionId);
      const [stored] = await tx.execute<{ data: string | null; version: string | null }>(
        `SELECT data, version FROM ${table} WHERE key = ?`,
        [key],
      );
      let type = event.type;
      if (type !== "delete") type = (stored?.data ?? null) === null ? "insert" : "update";
      const data = type === "delete" ? null : JSON.stringify(event.payload);
      // A new event id: the server may remember its answer to the old one.
      const newEventId = uuidv7();
      const [counters] = await tx.execute<{ client_id: string; next_local_seq: number }>(
        `UPDATE es_syncmeta SET next_local_seq = next_local_seq + 1 WHERE id = 1
         RETURNING client_id, next_local_seq`,
      );
      await tx.execute(
        `INSERT INTO es_outbox(local_seq, event_id, collection_id, type, key, payload, previous,
           tx_id, client_id, schema_version, base_version, timestamp)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [
          counters!.next_local_seq - 1,
          newEventId,
          collectionId,
          type,
          key,
          JSON.stringify(event.payload),
          stored?.data ?? null,
          uuidv7(),
          counters!.client_id,
          event.schemaVersion,
          stored?.version ?? null,
          now(),
        ],
      );
      await tx.execute(
        `INSERT INTO ${table}(key, data, version, global_seq) VALUES (?, ?, ?, NULL)
         ON CONFLICT(key) DO UPDATE SET data = excluded.data, version = excluded.version`,
        [key, data, newEventId],
      );
      changes.add(collectionId, { key, row: data === null ? null : event.payload });
    });
  }

  async function prune(): Promise<PruneResult> {
    return driver.transaction(async (tx) => {
      const { pull_cursor: cursor } = await readMeta(tx);
      // The server cannot send anything at or below this again.
      const settledSeq = cursor - pullOverlap;
      const removedEvents = await tx.execute(
        `DELETE FROM es_outbox WHERE is_synced = 1 AND global_seq <= ? RETURNING 1`,
        [settledSeq],
      );
      let deletedRows = 0;
      // With conflict checks, writing the key again needs the version of its delete.
      const prunableIds = options.conflictDetection ? [] : Object.keys(collections);
      for (const collectionId of prunableIds) {
        const removedRows = await tx.execute(
          `DELETE FROM ${rowTable(collectionId)} AS r
           WHERE r.data IS NULL AND (r.global_seq IS NULL OR r.global_seq <= ?)
             AND NOT EXISTS (SELECT 1 FROM es_outbox o INDEXED BY es_outbox_pending_row
               WHERE o.collection_id = ? AND o.key = r.key AND o.is_synced = 0)
             AND NOT EXISTS (SELECT 1 FROM es_inbox i
               WHERE i.collection_id = ? AND i.key = r.key)
           RETURNING 1`,
          [settledSeq, collectionId, collectionId],
        );
        deletedRows += removedRows.length;
      }
      return { events: removedEvents.length, deletedRows };
    });
  }

  // Tables, local-only collections and parked events can only need work after the
  // app itself changed. Any other open writes nothing.
  const schema = describeSchema(collections, eventSchemaVersion);
  if (!(await isSchemaCurrent(driver, schema))) {
    await driver.transaction(async (tx) => {
      await createSchema(tx, collections, schema);
      await tx.execute(
        `INSERT INTO es_syncmeta(id, client_id) VALUES (1, ?) ON CONFLICT(id) DO NOTHING`,
        [uuidv7()],
      );
      for (const [collectionId, definition] of Object.entries(collections)) {
        if (!definition.localOnly) continue;
        // Events queued before the collection was made local-only must not leave the device.
        await tx.execute(`DELETE FROM es_outbox WHERE is_synced = 0 AND collection_id = ?`, [
          collectionId,
        ]);
      }
      const apply = {
        collections,
        eventSchemaVersion,
        upcast: options.upcast,
        now,
        changes: new ChangeRecorder(),
      };
      await applyReadyParkedEvents(tx, apply, "unknownCollection");
      await applyReadyParkedEvents(tx, apply, "newerSchema");
    });
  }

  return {
    collections,
    mutate,
    insert: (collectionId, rows) => {
      const rowList = Array.isArray(rows) ? (rows as object[]) : [rows];
      return mutate(rowList.map((row) => ({ type: "insert", collectionId, row })));
    },
    update: (collectionId, key, changes) =>
      mutate([{ type: "update", collectionId, key, changes }]),
    delete: (collectionId, keys) => {
      const keyList = typeof keys === "object" ? keys : [keys];
      return mutate(keyList.map((key) => ({ type: "delete", collectionId, key })));
    },
    get: async (collectionId, key) => {
      const [row] = await driver.execute<{ data: string | null }>(
        `SELECT data FROM ${rowTable(collectionId)} WHERE key = ?`,
        [key],
      );
      if (!row || row.data === null) return null;
      return JSON.parse(row.data) as JsonRow;
    },
    query: (sql, params) => driver.execute(sql, params),
    sync: ({ signal } = {}) => {
      runningSync ??= runSync(signal).finally(() => {
        runningSync = null;
      });
      return runningSync;
    },
    subscribe: (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    pendingEvents: () => selectOutbox(driver, `is_synced = 0 ORDER BY local_seq`),
    deadLetters: async () => {
      const records = await driver.execute<DeadLetterRecord>(
        `SELECT * FROM es_deadletter ORDER BY failed_at, event_id`,
      );
      return records.map((record) => {
        const event = JSON.parse(record.event) as OutboxEvent | ServerEvent;
        return {
          eventId: record.event_id,
          direction: record.direction,
          reason: record.reason,
          message: record.message,
          code: record.code,
          failedAt: record.failed_at,
          attemptCount: record.attempt_count,
          collectionId: event.collectionId,
          type: event.type,
          key: event.key,
          payload: event.payload,
          previous: event.previous ?? null,
          baseVersion: "baseVersion" in event ? event.baseVersion : null,
          timestamp: event.timestamp,
          globalSeq: event.globalSeq,
        };
      });
    },
    retryDeadLetter,
    discardDeadLetter: async (eventId) => {
      await driver.execute(`DELETE FROM es_deadletter WHERE event_id = ?`, [eventId]);
    },
    prune,
    state: async () => {
      const meta = await readMeta();
      return {
        clientId: meta.client_id,
        backendId: meta.backend_id,
        pullCursor: meta.pull_cursor,
      };
    },
    close: () => driver.close(),
  };
}
