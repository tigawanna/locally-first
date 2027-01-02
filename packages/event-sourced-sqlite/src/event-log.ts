import {
  type AppliedRows,
  type ApplyContext,
  applyServerEvents,
  deleteRows,
  splitIntoCommits,
  upsertRows,
  whileApplying,
} from "./apply-remote";
import { type EventLogDatabase, run, type SqlExecutor, type Steps } from "./database";
import { BackendMismatchError, PullPageLimitError } from "./errors";
import { type CreateId, createIdSource } from "./event-ids";
import { moveToServer } from "./move-to-server";
import { foldUnsentEvents, logRowsWithoutEvents, readPendingEvents } from "./outbox";
import { pushPending } from "./push";
import {
  type LogFormat,
  planSchema,
  readStoredSchema,
  runWithoutTriggers,
  type StoredSchema,
} from "./schema";
import { nowInMilliseconds, quoteIdentifier, quoteText } from "./sql-text";
import { acquireSyncLock, type SyncLock } from "./sync-lock";
import {
  describeTable,
  rowAsJsonSql,
  storedKey,
  type SyncedTable,
  type TableDefinitions,
} from "./tables";
import type {
  BackendMismatchPolicy,
  CommittedChanges,
  DeadLetter,
  HeldBackEvent,
  HeldBackReason,
  JsonRow,
  OutboxEvent,
  PendingEvent,
  PullResponse,
  RetryOptions,
  RowKey,
  ServerEvent,
  SyncRequestOptions,
  SyncResult,
  SyncTransport,
} from "./types";

/**
 * Creates or changes the app's tables. `run` is only called when `version`
 * differs from the one of the last successful run. Writes made during a
 * migration are not recorded, so it must not run on every start: a background
 * task could be opening the file while the app writes.
 */
export type Migrate = { version: string; run: () => unknown };

export type EventLogOptions = {
  /** Made by `expoSqlite`, `opSqlite`, `betterSqlite3` or `openBrowserDatabase`. */
  db: EventLogDatabase;
  /** The tables to sync, by the name used in events. Other tables stay on this device. */
  tables: TableDefinitions;
  /**
   * Runs your migrations. The event log removes its triggers first and puts
   * them back afterwards: SQLite refuses to drop a column that a trigger
   * mentions, and what a migration does to the rows should not be synced.
   */
  migrate?: Migrate;
  sync?: SyncTransport;
  /** Events per push request, 1 to 100. Default 20. Transactions are never split. */
  pushBatchSize?: number;
  retry?: RetryOptions;
  /** Re-reads this many already seen sequence numbers on every pull. Default 0. */
  pullOverlap?: number;
  maxPullPages?: number;
  backendMismatch?: BackendMismatchPolicy;
  /** Send only the newest of several unsent edits of a row. Default true. */
  foldPendingUpdates?: boolean;
  /** Send `baseVersion`, so the server can refuse edits of an outdated row. */
  conflictDetection?: boolean;
  /** Record and send the row as it was before each edit. */
  sendPrevious?: boolean;
  /** Version of the row shapes this app writes. Default 1. */
  eventSchemaVersion?: number;
  /** Turns an older event into the current row shape. */
  upcast?: (event: ServerEvent) => JsonRow;
  /**
   * How long a sync that was killed keeps the next one waiting, for example
   * after the phone stopped a background task. Default 15 seconds.
   */
  syncLockExpiresAfterMs?: number;
  now?: () => number;
};

export type SyncOptions = SyncRequestOptions & {
  /**
   * How long to wait for a sync of another process. Default 30 seconds. Then
   * `SyncBusyError` is thrown. A background task may prefer 0.
   */
  waitMs?: number;
};

export type ChangeListener = (changes: CommittedChanges) => void | Promise<void>;

export type PruneResult = { events: number; deletedRows: number };

export type EventLog = {
  /** The declared tables, as they were found in the database. */
  readonly tables: ReadonlyMap<string, SyncedTable>;
  readonly db: EventLogDatabase;
  /**
   * Push, then pull. Everything written before the call has been offered to the
   * server when it resolves: a call made during a sync waits for one more, which it
   * shares with other waiting calls. With `waitMs: 0` it joins the sync that runs.
   */
  sync: (options?: SyncOptions) => Promise<SyncResult>;
  /**
   * Runs your writes in one transaction whose events also reach the server
   * together. Use the connection you passed in, or `app.execute`.
   */
  transaction: <TResult>(
    work: (app: SqlExecutor) => TResult | Promise<TResult>,
  ) => Promise<TResult>;
  /**
   * Called with the rows that a sync or a `transaction` of this event log
   * changed. For all other writes, call `announceWrites`.
   */
  subscribe: (listener: ChangeListener) => () => void;
  /**
   * Tells subscribers about rows that changed since the last time, whoever
   * wrote them. The event log knows which ones, also after a background task.
   */
  announceWrites: () => Promise<void>;
  /**
   * Queues rows that were in a table before it was synced. Returns how many.
   * Do not call it for rows that every device creates by itself.
   */
  logExistingRows: (collectionId: string) => Promise<number>;
  pendingEvents: () => Promise<PendingEvent[]>;
  /** Pulled events that could not be applied yet, and why. */
  heldBackEvents: () => Promise<HeldBackEvent[]>;
  deadLetters: () => Promise<DeadLetter[]>;
  /** Makes an outbound event the newest local edit again, or applies an inbound one again. */
  retryDeadLetter: (eventId: string) => Promise<void>;
  discardDeadLetter: (eventId: string) => Promise<void>;
  /**
   * Removes confirmed events, and what is remembered of deleted rows the server
   * cannot send again. The latter stays when `conflictDetection` is on.
   */
  prune: () => Promise<PruneResult>;
  state: () => Promise<{
    clientId: string;
    backendId: string | null;
    pullCursor: number;
    lastSyncAt: number | null;
  }>;
  /** Closes the event log. The connection you passed in stays open. */
  close: () => Promise<void>;
};

type SyncMeta = {
  client_id: string;
  backend_id: string | null;
  pull_cursor: number;
  last_sync_at: number | null;
  needs_upload: number;
};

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

/**
 * Adds an event log to a SQLite database. The tables, migrations, indexes and
 * queries stay yours. Triggers record every write to a declared table, whoever
 * makes it, and `sync` sends those events and writes the events of other
 * devices into the same tables.
 *
 * @example
 * ```ts
 * const database = openDatabaseSync("app.db")
 * const db = drizzle(database)
 * const events = await openEventLog({
 *   db: expoSqlite(database, openDatabaseSync),
 *   migrate: { version: "1", run: () => database.execSync(createTables) },
 *   tables: { todos: {} },
 *   sync: { push, pull },
 * })
 *
 * db.insert(todos).values({ id: "1", title: "Pack" }).run()
 * await events.sync()
 * ```
 */
export async function openEventLog(options: EventLogOptions): Promise<EventLog> {
  const { db, sync: transport } = options;
  const backendMismatch = options.backendMismatch ?? "fail";
  const pullOverlap = options.pullOverlap ?? 0;
  const eventSchemaVersion = options.eventSchemaVersion ?? 1;
  const maxPullPages = options.maxPullPages ?? 1_000;
  const batchSize = Math.min(100, Math.max(1, options.pushBatchSize ?? 20));
  const retry = { ...DEFAULT_RETRY, ...options.retry };
  const now = options.now ?? Date.now;
  const conflictDetection = options.conflictDetection ?? false;
  const sendPrevious = options.sendPrevious ?? false;
  const lockExpiresAfterMs = options.syncLockExpiresAfterMs ?? 15_000;
  const listeners = new Set<ChangeListener>();
  // Asking who it is before every push is pointless for a server that never says.
  let serverNamesItself = true;
  let runningSync: Promise<SyncResult> | null = null;
  let waitingSync: Promise<SyncResult> | null = null;
  let waitingAnnouncement: Promise<void> | null = null;

  const format: LogFormat = { eventSchemaVersion, keepPrevious: sendPrevious };
  const createId = await createIdSource(db);
  const tables = await prepareDatabase(options, format, createId);
  const apply: ApplyContext = {
    database: db,
    tables,
    eventSchemaVersion,
    upcast: options.upcast,
    now,
  };

  async function announce(changes: CommittedChanges): Promise<void> {
    if (changes.collections.size === 0) return;
    await Promise.all(
      [...listeners].map(async (listener) => {
        try {
          await listener(changes);
        } catch (error) {
          // The rows are committed. A listener must not make the sync look failed.
          queueMicrotask(() => {
            throw error;
          });
        }
      }),
    );
  }

  // What subscribers have heard of.
  const heard = await readNewest();

  async function readNewest(): Promise<{ localSeq: number; pullCursor: number }> {
    const [newest] = await db.execute<{ localSeq: number; pullCursor: number }>(
      `SELECT pull_cursor AS pullCursor,
         IFNULL((SELECT seq FROM sqlite_sequence WHERE name = 'es_outbox'), 0) AS localSeq
       FROM es_syncmeta WHERE id = 1`,
    );
    return newest!;
  }

  async function announceNewRows(
    origin: CommittedChanges["origin"],
    sql: string,
    after: number,
  ): Promise<void> {
    const rows = await db.execute<{ collection_id: string; key: RowKey }>(sql, [after]);
    const collections = new Map<string, RowKey[]>();
    for (const { collection_id: collectionId, key } of rows) {
      const keys = collections.get(collectionId);
      if (keys) keys.push(key);
      else collections.set(collectionId, [key]);
    }
    await announce({ origin, collections });
  }

  async function findAndAnnounceWrites(): Promise<void> {
    const newest = await readNewest();
    const { localSeq, pullCursor } = heard;
    Object.assign(heard, newest);
    if (listeners.size === 0) return;
    if (newest.localSeq > localSeq) {
      await announceNewRows(
        "local",
        `SELECT DISTINCT collection_id, key FROM es_outbox WHERE local_seq > ?`,
        localSeq,
      );
    }
    if (newest.pullCursor > pullCursor) {
      await announceNewRows(
        "remote",
        `SELECT collection_id, key FROM es_rowversions WHERE global_seq > ?`,
        pullCursor,
      );
    }
  }

  /** Calls made in one go share the work. */
  function announceWrites(): Promise<void> {
    waitingAnnouncement ??= Promise.resolve().then(() => {
      waitingAnnouncement = null;
      return findAndAnnounceWrites();
    });
    return waitingAnnouncement;
  }

  function announceApplied(rows: AppliedRows): Promise<void> {
    return announce({ origin: "remote", collections: rows });
  }

  function requireTable(collectionId: string): SyncedTable {
    const table = tables.get(collectionId);
    if (!table) throw new Error(`"${collectionId}" is not a declared table.`);
    return table;
  }

  async function readMeta(): Promise<SyncMeta> {
    const [meta] = await db.execute<SyncMeta>(`SELECT * FROM es_syncmeta WHERE id = 1`);
    return meta!;
  }

  /** Gives held back events another chance. */
  async function retryHeldBack(
    reasons: ReadonlyArray<HeldBackReason>,
    before?: () => Steps<void>,
  ): Promise<{ applied: number }> {
    let applied = 0;
    const waiting = await db.execute<{ reason: HeldBackReason }>(
      `SELECT DISTINCT reason FROM es_inbox`,
    );
    for (const retryReason of reasons) {
      if (!waiting.some(({ reason }) => reason === retryReason)) continue;
      const result = await applyServerEvents(apply, { events: [], retry: retryReason, before });
      for (const keys of result.rows.values()) applied += keys.length;
      await announceApplied(result.rows);
    }
    return { applied };
  }

  /** Under `fail`, throws unless this is the server the device belongs to. */
  async function requireSameBackend(received: string | undefined): Promise<void> {
    if (backendMismatch !== "fail") return;
    const { backend_id: expected } = await readMeta();
    if (expected === null) {
      if (received === undefined) return;
      await db.transaction(() =>
        run(`UPDATE es_syncmeta SET backend_id = ? WHERE id = 1`, [received]),
      );
      return;
    }
    if (expected !== received) throw new BackendMismatchError(expected, received ?? null);
  }

  async function switchBackend(lock: SyncLock, backendId: string): Promise<void> {
    await db.transaction(function* () {
      yield* lock.assertHeld();
      const clientId = createId();
      yield* moveToServer([...tables.values()], { backendId, clientId, eventSchemaVersion });
    });
  }

  /** Asks the server who it is before any event leaves this device. */
  async function verifyBackendBeforePush(lock: SyncLock, signal?: AbortSignal): Promise<void> {
    if (backendMismatch === "ignore") return;
    const [queued] = await db.execute(`SELECT 1 FROM es_outbox WHERE is_synced = 0 LIMIT 1`);
    if (!queued) return;
    const meta = await readMeta();
    if (meta.backend_id === null && !serverNamesItself) return;
    const answer = await transport!.pull(meta.pull_cursor, { signal });
    serverNamesItself = answer.backendId !== undefined;
    await requireSameBackend(answer.backendId);
    const isOtherBackend = meta.backend_id !== null && meta.backend_id !== answer.backendId;
    if (backendMismatch === "resetCursor" && isOtherBackend && answer.backendId !== undefined) {
      await switchBackend(lock, answer.backendId);
    }
  }

  type PullOutcome = {
    pulled: number;
    applied: number;
    heldBack: number;
    deadLettered: number;
    wasMoved: boolean;
  };

  async function pullPages(lock: SyncLock, signal?: AbortSignal): Promise<PullOutcome> {
    const outcome = { pulled: 0, applied: 0, heldBack: 0, deadLettered: 0, wasMoved: false };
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
          await switchBackend(lock, answer.backendId);
          return { ...outcome, wasMoved: true };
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
      const commits = splitIntoCommits(events);
      if (commits.length === 0) commits.push([]);
      for (const [index, commitEvents] of commits.entries()) {
        const isLast = index === commits.length - 1;
        const cursor = isLast ? nextCursor : commitEvents.at(-1)!.globalSeq;
        const applied = await applyServerEvents(apply, {
          events: commitEvents,
          retry: "sameRows",
          before: lock.assertHeld,
          *after() {
            yield* run(
              `UPDATE es_syncmeta SET pull_cursor = MAX(pull_cursor, ?), last_sync_at = ?,
                 backend_id = COALESCE(backend_id, ?) WHERE id = 1`,
              [cursor, now(), knownBackendId],
            );
          },
        });
        for (const keys of applied.rows.values()) outcome.applied += keys.length;
        outcome.heldBack += applied.heldBack;
        outcome.deadLettered += applied.deadLettered;
        await announceApplied(applied.rows);
      }
      outcome.pulled += events.length;
      // A server that says "more" without moving would keep this loop going forever.
      if (!answer.hasMore || nextCursor <= since) {
        const late = await retryHeldBack(["pendingLocal", "constraint"], lock.assertHeld);
        outcome.applied += late.applied;
        return outcome;
      }
      since = nextCursor;
    }
    throw new PullPageLimitError(maxPullPages);
  }

  /** Whether edits are waiting that were never sent, such as children deleted with their parent. */
  async function hasUnsentEvents(): Promise<boolean> {
    const [unsent] = await db.execute(
      `SELECT 1 FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL LIMIT 1`,
    );
    return unsent !== undefined;
  }

  async function runSync({ signal, waitMs = 30_000 }: SyncOptions): Promise<SyncResult> {
    if (!transport) throw new Error("This event log was opened without a sync transport.");
    const result: SyncResult = { pushed: 0, pulled: 0, applied: 0, heldBack: 0, deadLettered: 0 };
    const lock = await acquireSyncLock(db, {
      expiresAfterMs: lockExpiresAfterMs,
      waitMs,
      signal,
      createId,
    });
    try {
      await announceWrites();
      // A pull can leave something to send, so there may be a second round.
      for (let round = 0; round < 3; round++) {
        await verifyBackendBeforePush(lock, signal);
        if (options.foldPendingUpdates !== false) {
          await db.transaction(() => foldUnsentEvents(sendPrevious));
        }
        const { client_id: clientId } = await readMeta();
        const announcements: Promise<void>[] = [];
        const push = await pushPending({
          database: db,
          apply,
          clientId,
          createId,
          send: async (events, sendOptions) => {
            const response = await transport.push(events, sendOptions);
            const answer = "confirmed" in response ? response : { confirmed: response };
            if (answer.backendId !== undefined) await requireSameBackend(answer.backendId);
            return answer;
          },
          batchSize,
          retry,
          sendPrevious,
          conflictDetection,
          now,
          assertLock: lock.assertHeld,
          onApplied: (rows) => announcements.push(announceApplied(rows)),
          signal,
        });
        await Promise.all(announcements);
        result.pushed += push.pushed;
        result.deadLettered += push.deadLettered;
        result.pushError = push.error;
        if (push.error instanceof BackendMismatchError) throw push.error;
        signal?.throwIfAborted();

        const pull = await pullPages(lock, signal);
        result.pulled += pull.pulled;
        result.applied += pull.applied;
        result.heldBack += pull.heldBack;
        result.deadLettered += pull.deadLettered;
        if (pull.wasMoved) continue;

        if ((await readMeta()).needs_upload === 1) {
          await db.transaction(function* () {
            yield* lock.assertHeld();
            for (const table of tables.values()) {
              yield* logRowsWithoutEvents(table, eventSchemaVersion);
            }
            yield* run(`UPDATE es_syncmeta SET needs_upload = 0 WHERE id = 1`);
          });
        }
        if (push.error || !(await hasUnsentEvents())) break;
      }
      // Everything this sync pulled has been announced already.
      heard.pullCursor = (await readNewest()).pullCursor;
      return result;
    } finally {
      await lock.release();
    }
  }

  function startSync(syncOptions: SyncOptions): Promise<SyncResult> {
    runningSync = runSync(syncOptions).finally(() => {
      runningSync = null;
    });
    return runningSync;
  }

  function sync(syncOptions: SyncOptions = {}): Promise<SyncResult> {
    if (waitingSync) return waitingSync;
    if (!runningSync) return startSync(syncOptions);
    if (syncOptions.waitMs === 0) return runningSync;
    // The running sync may already be past the newest edits.
    waitingSync = runningSync
      .catch(() => undefined)
      .then(() => {
        waitingSync = null;
        return startSync(syncOptions);
      });
    return waitingSync;
  }

  async function readDeadLetter(eventId: string): Promise<DeadLetterRecord> {
    const [record] = await db.execute<DeadLetterRecord>(
      `SELECT * FROM es_deadletter WHERE event_id = ?`,
      [eventId],
    );
    if (!record) throw new Error(`No dead letter with event id "${eventId}".`);
    return record;
  }

  async function retryDeadLetter(eventId: string): Promise<void> {
    const record = await readDeadLetter(eventId);
    if (record.direction === "inbound") {
      const event = JSON.parse(record.event) as ServerEvent;
      const applied = await applyServerEvents(apply, {
        *before() {
          yield* run(`DELETE FROM es_deadletter WHERE event_id = ?`, [eventId]);
        },
        events: [event],
      });
      await announceApplied(applied.rows);
      return;
    }
    const event = JSON.parse(record.event) as OutboxEvent;
    const table = requireTable(event.collectionId);
    const key = storedKey(table, event.key);
    const collectionId = quoteText(table.collectionId);
    const source = `${quoteIdentifier(table.table)} r WHERE r.${quoteIdentifier(table.key)} = ?`;
    await db.transaction(function* () {
      yield* run(`DELETE FROM es_deadletter WHERE event_id = ?`, [eventId]);
      const [stored] = yield* run(`SELECT 1 FROM ${source}`, [key]);
      // The row usually still shows this edit, so writing it would not log anything.
      yield* whileApplying([{ table, key }], function* () {
        if (event.type === "delete") yield* deleteRows(table, [key]);
        else yield* upsertRows(table, [{ key, payload: event.payload }]);
      });
      // No id yet: the server may remember its answer to the old one.
      if (event.type === "delete") {
        yield* run(
          `INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
           VALUES (${collectionId}, 'delete', ?, ?, ?, ${nowInMilliseconds})`,
          [key, JSON.stringify(event.payload), eventSchemaVersion],
        );
        return;
      }
      yield* run(
        `INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
         SELECT ${collectionId}, ?, ?, ${rowAsJsonSql(table, "r")}, ?, ${nowInMilliseconds}
         FROM ${source}`,
        [stored ? "update" : "insert", key, eventSchemaVersion, key],
      );
    });
    await announce({ origin: "local", collections: new Map([[table.collectionId, [key]]]) });
  }

  async function prune(): Promise<PruneResult> {
    return db.transaction(function* () {
      const [meta] = yield* run<SyncMeta>(`SELECT * FROM es_syncmeta WHERE id = 1`);
      // The server cannot send anything at or below this again.
      const settledSeq = meta!.pull_cursor - pullOverlap;
      const removedEvents = yield* run(
        `DELETE FROM es_outbox WHERE is_synced = 1 AND global_seq <= ? RETURNING 1`,
        [settledSeq],
      );
      let deletedRows = 0;
      // With conflict checks, writing the key again needs the version of its delete.
      const prunable = conflictDetection ? [] : tables.values();
      for (const table of prunable) {
        const collectionId = quoteText(table.collectionId);
        const removedRows = yield* run(
          `DELETE FROM es_rowversions AS v
           WHERE v.collection_id = ${collectionId} AND v.global_seq <= ?
             AND NOT EXISTS (SELECT 1 FROM ${quoteIdentifier(table.table)} r
               WHERE r.${quoteIdentifier(table.key)} = v.key)
             AND NOT EXISTS (SELECT 1 FROM es_outbox o INDEXED BY es_outbox_pending
               WHERE o.collection_id = ${collectionId} AND o.key = v.key AND o.is_synced = 0)
             AND NOT EXISTS (SELECT 1 FROM es_inbox i
               WHERE i.collection_id = ${collectionId} AND i.key = v.key)
           RETURNING 1`,
          [settledSeq],
        );
        deletedRows += removedRows.length;
      }
      return { events: removedEvents.length, deletedRows };
    });
  }

  await retryHeldBack(["unknownCollection", "newerSchema", "constraint"]);

  return {
    tables,
    db,
    sync,
    transaction: async (work) => {
      const result = await db.appTransaction(async (app) => work(app), {
        first: { sql: `UPDATE es_transaction SET tx_id = ? WHERE id = 1`, params: [createId()] },
        last: { sql: `UPDATE es_transaction SET tx_id = NULL WHERE id = 1`, params: [] },
      });
      await announceWrites();
      return result;
    },
    subscribe: (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    announceWrites,
    logExistingRows: async (collectionId) => {
      const table = requireTable(collectionId);
      return db.transaction(() => logRowsWithoutEvents(table, eventSchemaVersion));
    },
    pendingEvents: () => readPendingEvents(db),
    heldBackEvents: async () => {
      const records = await db.execute<{
        reason: HeldBackReason;
        message: string | null;
        event: string;
      }>(`SELECT reason, message, event FROM es_inbox ORDER BY global_seq`);
      return records.map(({ reason, message, event }) => ({
        reason,
        message,
        event: JSON.parse(event) as ServerEvent,
      }));
    },
    deadLetters: async () => {
      const records = await db.execute<DeadLetterRecord>(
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
          globalSeq: "globalSeq" in event ? event.globalSeq : null,
        };
      });
    },
    retryDeadLetter,
    discardDeadLetter: async (eventId) => {
      await db.transaction(() => run(`DELETE FROM es_deadletter WHERE event_id = ?`, [eventId]));
    },
    prune,
    state: async () => {
      const meta = await readMeta();
      return {
        clientId: meta.client_id,
        backendId: meta.backend_id,
        pullCursor: meta.pull_cursor,
        lastSyncAt: meta.last_sync_at,
      };
    },
    close: () => db.close(),
  };
}

/** Runs the migrations, then makes engine tables and triggers match this version of the app. */
async function prepareDatabase(
  { db, migrate, tables: definitions }: EventLogOptions,
  format: LogFormat,
  createId: CreateId,
): Promise<Map<string, SyncedTable>> {
  let stored = await readStoredSchema(db);
  if (migrate && migrate.version !== stored?.migration_version) {
    let lock: SyncLock | null = null;
    if (stored) {
      // Another process may be syncing, or doing the same migration.
      lock = await acquireSyncLock(db, { expiresAfterMs: 15_000, waitMs: 30_000, createId });
    }
    try {
      stored = await readStoredSchema(db);
      if (migrate.version !== stored?.migration_version) {
        await runWithoutTriggers(db, migrate.run);
        return await installSchema(db, definitions, format, stored, migrate.version, createId);
      }
    } finally {
      await lock?.release();
    }
  }
  return installSchema(
    db,
    definitions,
    format,
    stored,
    stored?.migration_version ?? null,
    createId,
  );
}

async function installSchema(
  db: EventLogDatabase,
  definitions: TableDefinitions,
  format: LogFormat,
  stored: StoredSchema | null,
  migrationVersion: string | null,
  createId: CreateId,
): Promise<Map<string, SyncedTable>> {
  const tables = new Map<string, SyncedTable>();
  for (const [collectionId, definition] of Object.entries(definitions)) {
    tables.set(collectionId, await describeTable(db, collectionId, definition));
  }
  const plan = await planSchema(db, [...tables.values()], format, stored);
  if (!plan.isCurrent || migrationVersion !== (stored?.migration_version ?? null)) {
    await db.transaction(() => plan.install(createId(), migrationVersion));
  }
  return tables;
}
