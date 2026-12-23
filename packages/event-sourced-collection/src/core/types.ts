import type { Collection } from "@tanstack/db";
import type {
  PersistedCollectionPersistence,
  SQLiteDriver,
} from "@tanstack/db-sqlite-persistence-core";
import type { CreateCollectionFn, PersistedCollectionOptionsFn } from "./persisted-collection";
import type { EventSourcedLogger } from "../utils/logger";
import type { SyncBatchLimitError } from "./event-sourced-db/errors";

export type { EventSourcedLogger } from "../utils/logger";

export type { SQLiteDriver, PersistedCollectionPersistence };
export type {
  CreateCollectionFn,
  InjectedCreateCollection,
  InjectedModuleFn,
  PersistedCollectionOptionsFn,
} from "./persisted-collection";

export type MutationType = "insert" | "update" | "delete";
/**
 * `prepared` means the outbox write is durable but the matching domain mutation
 * has not yet been reconciled. Prepared rows are never pushed until recovery
 * confirms that the domain state committed.
 */
export type OutboxSyncStatus = "prepared" | "pending" | "synced" | "failed";

/**
 * What to do when a pulled event targets a collection this client does not know
 * about (older client, newer server). "skip" keeps the pipeline moving; "fail"
 * halts the pull so the event is retried on the next sync.
 *
 * @example
 * ```ts
 * import { createBrowserEventSourcedDB } from "event-sourced-collection/browser"
 *
 * createBrowserEventSourcedDB({
 *   unknownEventHandling: "skip",
 *   // ...
 * })
 * ```
 */
export type UnknownEventHandling = "skip" | "fail";

/**
 * What to do when the server reports a different backend identity than the one
 * this client last synced with — typically a wiped or swapped database.
 *
 * - `fail` (default) stops the sync with a `BackendMismatchError`. Nothing is
 *   pushed, pulled or deleted, and unsynced changes stay queued. Syncing resumes
 *   by itself when the known backend is back.
 * - `resetCursor` rebuilds the local replica: clears materialized synced rows
 *   and row watermarks, issues a new client id, requeues retained
 *   non-local-only history, and pulls from zero. Rows that only the old backend
 *   had are removed from this device, and events already removed by
 *   {@link PruneOptions | pruning} cannot be re-uploaded.
 * - `ignore` carries on with the old cursor, which will usually mean the client
 *   silently never pulls again.
 */
export type BackendMismatchPolicy = "resetCursor" | "fail" | "ignore";

/**
 * Which direction a dead-lettered event was travelling. Outbound events came
 * from this device and can be re-pushed; inbound events came from the server
 * and can only be re-applied locally.
 */
export type DeadLetterDirection = "outbound" | "inbound";

/** Why an event was parked in the dead-letter queue. */
export type DeadLetterReason =
  | "rejected"
  | "maxAttemptsExceeded"
  | "conflict"
  | "manual"
  /** An inbound event whose replay kept throwing. */
  | "replayFailed";

export type CompactOutboxResult = {
  /** Keys whose pending chain was replaced by one event. */
  compacted: number;
  /** Pending events removed because a later event now covers them. */
  removed: number;
  /** True when another context held the sync lock, so this call did nothing. */
  deferred: boolean;
};

export type OutboxEntry = {
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: string | number;
  payload: Record<string, unknown>;
  /** State before the mutation. Present for update/delete, null for insert. */
  previous: Record<string, unknown> | null;
  /** Groups every event produced by a single collection transaction. */
  txId: string;
  clientId: string;
  /** Version of the payload shape, for upcasting on replay. */
  schemaVersion: number;
  /**
   * Row version this mutation was authored against. Always captured locally for
   * recovery; sent to the server only when `conflictDetection` is enabled.
   */
  baseVersion: string | null;
  timestamp: number;
  localSeq: number;
  globalSeq: number | null;
  sync: boolean;
  syncStatus: OutboxSyncStatus;
  attemptCount: number;
  lastAttemptAt: number | null;
  /** Earliest time this event may be retried. Set by the backoff schedule. */
  nextAttemptAt: number | null;
  lastError: string | null;
  lastErrorCode: string | null;
  retryable: boolean | null;
  /**
   * True when this event replaces a chain of local mutations for the same row.
   * Its full-row payload is an ordinary ordered write; servers should not merge
   * it with newer events. See `docs/sync.md`.
   */
  compaction?: boolean;
  /** When this device squashed the chain. Absent on ordinary events. */
  compactedAt?: number | null;
};

export type InboxEntry = {
  eventId: string;
  globalSeq: number;
  collectionId: string;
  type: MutationType;
  key: string | number;
  payload: Record<string, unknown>;
  previous: Record<string, unknown> | null;
  clientId: string | null;
  schemaVersion: number;
  timestamp: number;
  sync: boolean;
  /** True when the event was durably recorded but intentionally not applied. */
  skipped: boolean;
  skipReason: string | null;
  /** Failed replay attempts so far. Rows written before this field read as 0. */
  attemptCount?: number;
  lastError?: string | null;
};

/**
 * An event that cannot make progress: an outgoing event the server refused or
 * that exhausted its retry budget, or an incoming event whose replay kept
 * throwing. Parked here instead of blocking the queue it came from forever.
 */
export type DeadLetterEntry = {
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: string | number;
  payload: Record<string, unknown>;
  previous: Record<string, unknown> | null;
  /** Null for inbound events, which are not part of a local transaction. */
  txId: string | null;
  clientId: string | null;
  schemaVersion: number;
  /**
   * Row version this outbound mutation was authored against. Persisted so
   * `retryDeadLetter` can push the same conflict check upstream. Null for
   * inbound events and for rows written before this field existed.
   */
  baseVersion?: string | null;
  timestamp: number;
  /** Local ordering. Null for inbound events. */
  localSeq: number | null;
  /** Server ordering. Null for outbound events the server never accepted. */
  globalSeq: number | null;
  /** Rows written before this field existed read as "outbound". */
  direction?: DeadLetterDirection;
  reason: DeadLetterReason;
  message: string;
  code: string | null;
  attemptCount: number;
  failedAt: number;
};

/**
 * Single-row collection holding sync state that must outlive pruning: the pull
 * cursor, the identity of the backend it belongs to, and this device's own
 * identity.
 */
export type SyncMetaEntry = {
  id: string;
  backendId: string | null;
  /**
   * This device's stable identity. Persisted because it is what tells a pulled
   * event apart from this client's own echo once the outbox has been pruned.
   * Rows written before this field existed read as null and are backfilled.
   */
  clientId?: string | null;
  pullCursor: number;
  /** Device-local automatic-sync preference. Null on rows written by older versions. */
  syncEnabled?: boolean | null;
  lastSyncAt: number | null;
  lastError: string | null;
  /**
   * Next `localSeq` when the last sync ended, so above every finished event.
   * Missing on rows written by older versions.
   */
  nextLocalSeq?: number;
};

/** Last known version of a row, used to author `baseVersion` on new mutations. */
export type RowVersionEntry = {
  id: string;
  collectionId: string;
  key: string | number;
  version: string;
  /** Server sequence of `version`. Null while `version` is a local edit the server has not confirmed. */
  globalSeq: number | null;
  /**
   * Highest server sequence this row already contains. A local edit keeps it,
   * so an older event that is pulled again cannot overwrite that edit. Absent
   * on rows stored by versions before this field existed.
   */
  appliedGlobalSeq?: number | null;
};

export type ServerEvent = {
  globalSeq: number;
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: string | number;
  payload: Record<string, unknown>;
  previous?: Record<string, unknown> | null;
  txId?: string;
  clientId?: string | null;
  schemaVersion?: number;
  timestamp: number;
  cursor: string;
};

export type PushConfirmation = {
  eventId: string;
  globalSeq: number;
};

export type PushFailure = {
  eventId: string;
  message: string;
  code?: string;
  retryable?: boolean;
};

export type PushResponse = {
  confirmed: ReadonlyArray<PushConfirmation>;
  failed?: ReadonlyArray<PushFailure>;
  /**
   * The same identity as {@link PullResponse.backendId}. Optional. Send it when
   * one transport can reach more than one server, so events accepted by the
   * wrong one stay queued under `backendMismatch: "fail"`.
   */
  backendId?: string;
};

/**
 * Result of a pull. `cursor` should be the last `globalSeq` included in `events`
 * (or the previous cursor when `events` is empty).
 *
 * @example Server handler
 * ```ts
 * import type { PullResponse, ServerEvent } from "event-sourced-collection"
 *
 * function toPullResponse(events: ServerEvent[], hasMore: boolean): PullResponse {
 *   const last = events.at(-1)
 *   return {
 *     events,
 *     cursor: last ? String(last.globalSeq) : "0",
 *     hasMore,
 *     backendId: "prod",
 *   }
 * }
 * ```
 */
export type PullResponse = {
  events: ReadonlyArray<ServerEvent>;
  cursor: string;
  hasMore: boolean;
  /**
   * Stable identity of the backing event store. When this changes, the client's
   * cursor no longer refers to anything meaningful — see
   * {@link BackendMismatchPolicy}.
   */
  backendId?: string;
};

/**
 * Push handler used by {@link SyncHandlersConfig.pushEvents}.
 *
 * @example
 * ```ts
 * import type { OutboundEvent, PushEventsFn, PushResponse } from "event-sourced-collection"
 *
 * const pushEvents: PushEventsFn = async (events: ReadonlyArray<OutboundEvent>) => {
 *   const response = await fetch("/api/sync/events", {
 *     method: "POST",
 *     headers: { "Content-Type": "application/json" },
 *     body: JSON.stringify(events),
 *   })
 *   return response.json() as Promise<PushResponse>
 * }
 * ```
 */
export type PushEventsFn = (
  events: ReadonlyArray<OutboundEvent>,
  context?: SyncOptions,
) => Promise<PushResponse | ReadonlyArray<PushConfirmation>>;

/**
 * Pull handler used by {@link SyncHandlersConfig.pullEvents}.
 *
 * @example
 * ```ts
 * import type { PullEventsFn, PullResponse } from "event-sourced-collection"
 *
 * const pullEvents: PullEventsFn = async ({ since }) => {
 *   const response = await fetch(`/api/sync/events?since=${since}`)
 *   return response.json() as Promise<PullResponse>
 * }
 * ```
 */
export type PullEventsFn = (
  params: { since: number },
  context?: SyncOptions,
) => Promise<PullResponse>;

/**
 * Lowest-level sync backend: push outbound events and pull since a cursor.
 *
 * @example Custom transport (WebSocket, worker, in-process mock)
 * ```ts
 * import type { SyncTransport } from "event-sourced-collection"
 *
 * const sync: SyncTransport = {
 *   push: async (events) => ({
 *     confirmed: events.map((event, index) => ({ eventId: event.eventId, globalSeq: index + 1 })),
 *   }),
 *   pull: async () => ({ events: [], cursor: "0", hasMore: false }),
 * }
 * ```
 */
export type SyncTransport = {
  push: PushEventsFn;
  /** Pull events strictly after `since` (the client's last known `globalSeq`). */
  pull: (since: number, context?: SyncOptions) => Promise<PullResponse>;
};

/**
 * Event a client sends to the server. Stamp `globalSeq` on accept and return it
 * in {@link PushConfirmation}.
 *
 * @example Server push handler
 * ```ts
 * import type { OutboundEvent, PushResponse } from "event-sourced-collection"
 *
 * async function handlePush(events: ReadonlyArray<OutboundEvent>): Promise<PushResponse> {
 *   return {
 *     confirmed: events.map((event, index) => ({ eventId: event.eventId, globalSeq: index + 1 })),
 *   }
 * }
 * ```
 */
export type OutboundEvent = {
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: string | number;
  payload: Record<string, unknown>;
  /**
   * Row before this event. Present only when the client was created with
   * `sendPrevious: true`. The library does not need it to sync or fold.
   */
  previous?: Record<string, unknown> | null;
  txId: string;
  clientId: string;
  schemaVersion: number;
  /**
   * The row version this mutation was authored against. Present when the client
   * enabled `conflictDetection`; servers should reject stale writes with code
   * `CONFLICT`. Null means the row was unknown or conflict detection was off.
   */
  baseVersion: string | null;
  timestamp: number;
  /**
   * True when this event replaces a chain of local mutations for the same row.
   * The payload is the full row and wins like any other write. See `docs/sync.md`.
   */
  compaction?: boolean;
  /** When the device folded the chain. Absent on ordinary events. */
  compactedAt?: number | null;
};

/**
 * HTTP sync via URL strings. The library POSTs outbound events to `push` and
 * GETs `pull?since=N` (appending `since` if missing). Prefer this when your
 * API is a plain REST pair; use {@link SyncHandlersConfig} for custom clients.
 *
 * @example
 * ```ts
 * import { createBrowserEventSourcedDB } from "event-sourced-collection/browser"
 *
 * createBrowserEventSourcedDB({
 *   databaseName: "app.sqlite",
 *   collections: { todos: { getKey: (todo: { id: string }) => todo.id } },
 *   sync: {
 *     push: "/api/sync/events",
 *     pull: "/api/sync/events",
 *     headers: () => ({ Authorization: `Bearer ${getToken()}` }),
 *   },
 *   modules: async () => {
 *     const { createCollection } = await import("@tanstack/db")
 *     const persistence = await import("@tanstack/browser-db-sqlite-persistence")
 *     return { createCollection, ...persistence }
 *   },
 * })
 * ```
 */
export type SyncUrlConfig = {
  /** Absolute or relative URL that accepts a JSON array of {@link OutboundEvent}. */
  push: string;
  /** Absolute or relative URL that returns a {@link PullResponse} for `?since=N`. */
  pull: string;
  /** Static headers or a thunk that resolves them per request (e.g. auth tokens). */
  headers?:
    | Record<string, string>
    | (() => Record<string, string> | Promise<Record<string, string>>);
};

/**
 * Mix-and-match sync wiring: supply handler functions, URL strings, or both.
 * Function handlers win over URLs when both are set for the same direction.
 *
 * @example Auth-aware fetch handlers
 * ```ts
 * import type { OutboundEvent, PullResponse, PushResponse } from "event-sourced-collection"
 *
 * async function pushEvents(events: ReadonlyArray<OutboundEvent>): Promise<PushResponse> {
 *   const response = await fetch("/api/sync/events", {
 *     method: "POST",
 *     headers: { "Content-Type": "application/json", Authorization: `Bearer ${getToken()}` },
 *     body: JSON.stringify(events),
 *   })
 *   return response.json() as Promise<PushResponse>
 * }
 *
 * async function pullEvents({ since }: { since: number }): Promise<PullResponse> {
 *   const response = await fetch(`/api/sync/events?since=${since}`, {
 *     headers: { Authorization: `Bearer ${getToken()}` },
 *   })
 *   return response.json() as Promise<PullResponse>
 * }
 *
 * const sync = { pushEvents, pullEvents }
 * ```
 */
export type SyncHandlersConfig = {
  /** Custom push implementation. Takes precedence over `pushUrl`. */
  pushEvents?: PushEventsFn;
  /** Custom pull implementation. Takes precedence over `pullUrl`. */
  pullEvents?: PullEventsFn;
  /** HTTP push endpoint when `pushEvents` is omitted. */
  pushUrl?: string;
  /** HTTP pull endpoint when `pullEvents` is omitted. */
  pullUrl?: string;
  /** Static headers or a thunk that resolves them per HTTP request. */
  headers?:
    | Record<string, string>
    | (() => Record<string, string> | Promise<Record<string, string>>);
};

export type CollectionIndexConstructor = new (
  id: number,
  expression: never,
  name?: string,
  options?: never,
) => unknown;

export type CollectionIndexDef<TState = object, _TKey extends string | number = string> = {
  /** Projection used as the index key (e.g. `(row) => row.userId`). */
  select: (row: TState) => unknown;
  /** Optional stable name for debugging / index lookup. */
  name?: string;
  /** TanStack DB index constructor; defaults to the library default index type. */
  indexType?: CollectionIndexConstructor;
};

/**
 * One user collection in the registry passed to a DB factory.
 *
 * @example
 * ```ts
 * import type { CollectionDef } from "event-sourced-collection"
 * import { BasicIndex } from "@tanstack/db"
 *
 * type Todo = { id: string; userId: string; title: string }
 *
 * const todos: CollectionDef<Todo, string> = {
 *   getKey: (todo) => todo.id,
 *   indexes: [
 *     { select: (todo) => todo.userId, name: "by-user", indexType: BasicIndex },
 *   ],
 * }
 * ```
 */
export type CollectionDef<TState = object, TKey extends string | number = string> = {
  /** Stable primary key for each row. Used on the wire as the event `key`. */
  getKey: (state: TState) => TKey;
  /**
   * Persisted-collection schema version for this collection. Overrides the
   * database-level {@link EventSourcedDBConfig.schemaVersion} default.
   */
  schemaVersion?: number;
  /** Secondary indexes created when the collection is opened. */
  indexes?: ReadonlyArray<CollectionIndexDef<TState, TKey>>;
  /**
   * Persist locally but never sync: mutations author no outbox events, and
   * pulled events for this collection are skipped so server history cannot
   * overwrite local rows. Outbox entries queued before the switch are dropped.
   */
  localOnly?: boolean;
  /**
   * When rows are read into memory. Defaults to `"all"`: every row is loaded
   * before the database opens, so `collection.get()` and `collection.state` see
   * everything.
   *
   * With `"onDemand"`, opening reads no rows. Each live query or `queryOnce`
   * reads the rows its `where` matches, so the query decides how much to load.
   * `limit` alone does not help: SQLite still reads every row the `where`
   * matches. Use it for large collections the first screen does not need in full.
   *
   * What changes for the app:
   * - `get()`, `has()`, `size` and `state` only see rows an active query loaded.
   *   To check whether a row exists, use `queryOnce`.
   * - `update()` and `delete()` need the row to be loaded by an active query.
   * - `insert()` rejects with {@link RowAlreadyExistsError} when the key is
   *   already stored, even if the row is not in memory.
   */
  loading?: CollectionLoading;
};

/** See {@link CollectionDef.loading}. */
export type CollectionLoading = "all" | "onDemand";

export type InferState<T> = T extends { getKey: (state: infer S) => string | number }
  ? [S] extends [never]
    ? object
    : S extends object
      ? S
      : object
  : object;

export type InferKey<T> = T extends { getKey: (state: never) => infer K }
  ? K extends string | number
    ? K
    : string
  : string;

type CollectionDefConstraint = {
  getKey: (state: never) => string | number;
  schemaVersion?: number;
  localOnly?: boolean;
  loading?: CollectionLoading;
  indexes?: ReadonlyArray<{
    select: (row: never) => unknown;
    name?: string;
    indexType?: CollectionIndexConstructor;
  }>;
};

export type CollectionMap<TDefs extends Record<string, CollectionDefConstraint>> = {
  [K in keyof TDefs]: Collection<InferState<TDefs[K]>, InferKey<TDefs[K]>>;
};

export type ReservedCollections = {
  outbox: Collection<OutboxEntry, string>;
  inbox: Collection<InboxEntry, string>;
  deadletter: Collection<DeadLetterEntry, string>;
  syncmeta: Collection<SyncMetaEntry, string>;
  rowversions: Collection<RowVersionEntry, string>;
};

/**
 * Cross-context mutual exclusion, used to keep exactly one tab/worker syncing.
 * Injected rather than imported so the core stays platform-agnostic — the
 * browser platform helper supplies a Web Locks implementation.
 */
export type SyncLock = {
  /**
   * Runs `fn` while holding the named exclusive lock. Must resolve to
   * `{ acquired: false }` without running `fn` when the lock is held elsewhere,
   * rather than queueing.
   */
  tryRun: <T>(
    name: string,
    fn: () => Promise<T>,
  ) => Promise<{ acquired: true; result: T } | { acquired: false }>;
};

export type SyncPushPreset = "default" | "serverless" | "vercel";

/**
 * When a sync is allowed to push. `delayMinutes` is the minimum gap after the
 * last successful push. `minEvents` is how many unpushed outbox events open the
 * gate early. With both, either condition is enough.
 *
 * `minEvents` counts outbox rows. With `compactOnWrite` (the default), repeated
 * edits of one row stay one event, so the count follows dirty rows rather than
 * individual keystrokes.
 */
export type SyncBatchOptions = {
  /** Minimum gap after the last successful push. */
  delayMinutes?: number;
  /**
   * Unpushed outbox rows that open the gate early. With `compactOnWrite`, one
   * row's edits count as a single event.
   */
  minEvents?: number;
};

export type SyncPushLimits = {
  pushBatchSize: number;
  maxPushBytes: number | null;
};

export type RetryConfig = {
  /**
   * Attempts before an event is moved to `deadletter`. Defaults to 8.
   * Permanent (non-retryable) rejections skip the budget and dead-letter
   * immediately.
   */
  maxAttempts?: number;
  /**
   * First backoff delay after a retryable failure; doubles each attempt until
   * `maxDelayMs`. Defaults to 1000ms.
   */
  baseDelayMs?: number;
  /** Cap on a single backoff step. Defaults to 5 minutes. */
  maxDelayMs?: number;
};

/** The subset of an event an upcaster may rewrite. */
export type UpcastableEvent = {
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: string | number;
  payload: Record<string, unknown>;
  previous: Record<string, unknown> | null;
  schemaVersion: number;
};

/**
 * Migrates an event authored under an older schema version into the current
 * shape. Return `null` to record the event as skipped instead of applying it.
 *
 * @example
 * ```ts
 * import type { UpcastEventFn } from "event-sourced-collection"
 *
 * const upcastEvent: UpcastEventFn = (event) => {
 *   if (event.collectionId !== "todos") return event
 *   if (event.schemaVersion >= 2) return event
 *   return {
 *     ...event,
 *     schemaVersion: 2,
 *     payload: { ...event.payload, status: event.payload.done ? "complete" : "pending" },
 *   }
 * }
 * ```
 */
export type UpcastEventFn = (event: UpcastableEvent) => UpcastableEvent | null;

export type PruneOptions = {
  /** Only prune rows older than this, in milliseconds. Defaults to 0 (all). */
  olderThanMs?: number;
  /** Always retain at least this many of the most recent rows per collection. */
  keepLast?: number;
};

export type ResetLocalReplicaOptions = {
  /** Drop outbox changes the server has not accepted instead of throwing. */
  discardPending?: boolean;
};

export type ResetLocalReplicaResult = {
  /** True when another tab holds the sync lock; nothing was changed. */
  deferred: boolean;
  /** User rows removed across synced collections. */
  removedRows: number;
  /** Unpushed outbox events that were thrown away (only with `discardPending`). */
  discardedPending: number;
  /** The device's new client id. */
  clientId: string;
};

export type PruneResult = {
  outbox: number;
  inbox: number;
};

/** Which entry point started a sync. */
export type SyncTrigger = "sync" | "manualSync";

export type SyncOptions = {
  /** Cancels queued work, transport calls, and replay loops. */
  signal?: AbortSignal;
};

/** Fixed UTC wall-clock sync slots; see `AutoSyncOptions.align`. */
export type AutoSyncAlign = {
  /** Slot length. `15 * 60_000` syncs at :00, :15, :30 and :45 on every device. */
  everyMs: number;
  /** Shifts every slot, e.g. `120_000` for :02, :17, ... */
  offsetMs?: number;
  /** Random 0..jitterMs delay per slot run, so devices do not all hit the server at once. */
  jitterMs?: number;
};

export type AutoSyncOptions = SyncOptions & {
  /** Periodic fallback. Omit (or use 0) for event/connectivity-driven sync only. Ignored with `align`. */
  intervalMs?: number;
  /**
   * Sync on fixed UTC wall-clock slots (multiples of `everyMs` since the Unix
   * epoch) so a scale-to-zero server wakes once per slot for every device.
   * Every automatic trigger then waits for the next slot: pending changes,
   * reconnects, the tab becoming visible, and retries after errors. A server
   * batch hold runs at the later of the hold and the next slot. The first run,
   * re-enabling sync, and `syncNow()` stay immediate.
   */
  align?: AutoSyncAlign;
  /** Coalesces outbox changes into one sync. Defaults to 250ms. */
  debounceMs?: number;
  /** Sync when pending outbox rows change. Defaults to true. */
  onPending?: boolean;
  /** Platform-neutral connectivity check. Defaults to online. */
  isOnline?: () => boolean;
  /** Called after a sync result contains errors. */
  onError?: (result: SyncResult) => void;
  /** Delay before retrying a failed automatic sync. Defaults to 5 seconds. */
  retryDelayMs?: number;
};

export type AutoSyncController = {
  /** Stops timers/listeners and aborts the controller's current sync. */
  stop: () => void;
  /** Requests an immediate sync, coalescing with any pending automatic run. */
  syncNow: () => Promise<SyncResult>;
};

/** Which stage of a sync an error came from. */
export type SyncPhase = "push" | "pull" | "replay";

/**
 * Observation points around the event lifecycle. Every hook is optional and
 * fire-and-forget: a hook that throws is logged and swallowed so it can never
 * break a sync. Do not mutate the values you are handed.
 *
 * @example Toast on sync failure and dead letters
 * ```ts
 * import type { EventSourcedHooks } from "event-sourced-collection"
 *
 * const hooks: EventSourcedHooks = {
 *   onSyncError: ({ phase, error }) => console.error(`sync ${phase}`, error),
 *   onDeadLetter: (entry) => console.warn("dead letter", entry.eventId, entry.message),
 * }
 * ```
 */
export type EventSourcedHooks = {
  /** Fired once after collections are preloaded and startup replay has run. */
  onReady?: (context: { clientId: string; pullCursor: number }) => void;
  /** Fired for each local mutation appended to the outbox. */
  onMutation?: (entry: OutboxEntry) => void;
  onSyncStart?: (context: { trigger: SyncTrigger }) => void;
  onSyncComplete?: (context: { trigger: SyncTrigger; result: SyncResult }) => void;
  onSyncError?: (context: { phase: SyncPhase; error: Error }) => void;
  /** Fired when the server confirms an outbound event and assigns its order. */
  onEventPushed?: (context: { eventId: string; globalSeq: number }) => void;
  /** Fired when a remote event is replayed into a collection. */
  onEventApplied?: (context: {
    eventId: string;
    collectionId: string;
    type: MutationType;
    key: string | number;
  }) => void;
  /** Fired when an event is durably recorded but deliberately not applied. */
  onEventSkipped?: (context: { eventId: string; collectionId: string; reason: string }) => void;
  onDeadLetter?: (entry: DeadLetterEntry) => void;
  onBackendMismatch?: (context: {
    expected: string | null;
    /** `null` when the server stopped reporting an identity. */
    received: string | null;
    policy: BackendMismatchPolicy;
  }) => void;
};

export type SyncStatus = {
  /** True while a sync is in flight. */
  isSyncing: boolean;
  /** True when nothing is waiting to be pushed. */
  isSynced: boolean;
  pendingCount: number;
  failedCount: number;
  deadLetterCount: number;
  pullCursor: number;
  backendId: string | null;
  lastSyncAt: number | null;
  lastError: string | null;
};

/**
 * Sync and lifecycle options shared by every event-sourced DB factory.
 * Declared as an interface (not a `Pick`) so property JSDoc shows in IntelliSense
 * on platform helpers (`createBrowserEventSourcedDB`, `createNodeEventSourcedDB`,
 * `createReactNativeEventSourcedDB`) and `createEventSourcedDBHandle`.
 *
 * Deep usage guide: `docs/usage.md` in this package.
 */
export interface EventSourcedSharedOptions {
  /**
   * How to reach the sync server: a URL pair ({@link SyncUrlConfig}), mixed
   * handlers/URLs ({@link SyncHandlersConfig}), or a raw {@link SyncTransport}.
   * Omit for a local-only database (mutations still land in the outbox).
   */
  sync?: SyncHandlersConfig | SyncUrlConfig | SyncTransport;
  /**
   * Whether sync may run. An explicit value overrides the stored device-local
   * preference on startup. Omit it to reuse the value persisted by
   * `db.setSyncEnabled()`; the default for a new database is `true`.
   */
  syncEnabled?: boolean;
  /**
   * Default persisted-collection schema version applied to every collection that
   * does not set its own {@link CollectionDef.schemaVersion}. Defaults to 1.
   * Distinct from `eventSchemaVersion`, which stamps events on the wire.
   */
  schemaVersion?: number;
  /**
   * How much finished event history is read into memory at startup.
   *
   * `"all"` (the default) loads every row of `outbox`, `inbox` and
   * `rowversions`. `"onDemand"` loads only events that still need work and
   * reads the rest from disk when the engine needs it. Opening then no longer
   * slows down with history. In the browser, pushing a few edits is faster too,
   * but each edit takes longer to reach the disk. React Native and Node do not
   * have that cost.
   *
   * With `"onDemand"`, `db.collections.outbox`, `inbox` and `rowversions` hold
   * only part of the stored rows. Use `queryOnce` or a live query to read
   * history instead of `state`, `get()` or `size`.
   */
  eventHistory?: CollectionLoading;
  /**
   * `true` enables the built-in console logger; pass an {@link EventSourcedLogger}
   * to route logs elsewhere. Defaults to off.
   */
  debug?: boolean | EventSourcedLogger;
  /**
   * Stable identifier for this device. Stamped on every outgoing event so the
   * server and other devices can attribute it, and used to recognise this
   * client's own events when they are pulled back.
   *
   * Defaults to a generated id that is persisted in `syncmeta` on first run and
   * reused on every subsequent one. Pass your own only if you have an identity
   * that is already stable across reloads; an unstable value makes this client
   * treat its own history as remote.
   */
  clientId?: string;
  /**
   * What to do when a pulled event targets an unknown collection.
   * Defaults to `"skip"`. See {@link UnknownEventHandling}.
   */
  unknownEventHandling?: UnknownEventHandling;
  /**
   * Rewinds the pull cursor by this many sequence numbers on every sync.
   * Guards against servers whose sequence generator can commit out of order
   * (e.g. Postgres `BIGSERIAL`), where a naive cursor can step over an event
   * that committed late. Replay is idempotent, so re-pulling is harmless.
   * Defaults to 0; prefer fixing sequence assignment server-side (e.g.
   * `BEGIN IMMEDIATE`). A small value like `5` is belt-and-suspenders.
   */
  pullOverlap?: number;
  /**
   * Maximum number of advancing pages fetched by one pull. Defaults to 1000.
   * A limit is reported as `PullPageLimitError` instead of looping forever on a
   * misbehaving server.
   */
  maxPullPages?: number;
  /**
   * When `true` (default), this device's own events that come back on pull are
   * written to the inbox as already-resolved rows (echo bookkeeping). Set
   * `false` to advance the pull cursor without inserting those rows — useful
   * when an Events UI should not list your own outbox echoes as inbox traffic.
   * Replay is skipped either way; collections are never double-applied.
   */
  recordLocalEchoes?: boolean;
  /**
   * When `true` (default), an update does not append another outbox event if
   * this device still has unsynced events for that row. Those events are
   * replaced by one event carrying the latest row, marked `compaction` with
   * `compactedAt`. Set `false` to keep every edit as its own event and call
   * `compact()` yourself. See `docs/sync.md`.
   */
  compactOnWrite?: boolean;
  /**
   * When `true`, push includes each event's local `previous` snapshot.
   * Defaults to `false`: the snapshot stays on the device and is left off
   * the request. Sync, replay, and folding do not read it. Turn it on only
   * if your server has a use for the pre-image. See `docs/sync.md`.
   */
  sendPrevious?: boolean;
  /**
   * Version stamped on every newly authored outbox event. Defaults to 1.
   * Bump this when you change a collection's row shape, and provide
   * `upcastEvent` so older events can be migrated (or skipped) on replay.
   * Not the same as `schemaVersion` (that is for local SQLite persistence).
   */
  eventSchemaVersion?: number;
  /**
   * Migrates (or skips) events whose `schemaVersion` differs from the current
   * `eventSchemaVersion`. Return a rewritten event, or `null` to record
   * the event as skipped instead of applying it.
   */
  upcastEvent?: UpcastEventFn;
  /**
   * Retry / backoff for pushes the server marked `retryable: true`.
   * Exhausted attempts and non-retryable rejections (including `CONFLICT`) land
   * in the `deadletter` collection — surface them in UI or call
   * `retryDeadLetter()` (outbound events push directly upstream) /
   * `discardDeadLetter()`.
   */
  retry?: RetryConfig;
  /**
   * Starting point for `pushBatchSize` / `maxPushBytes`, tuned for a hosting
   * platform's request body limit. Explicit values override the preset.
   * See {@link SYNC_PUSH_PRESETS}.
   */
  syncPreset?: SyncPushPreset;
  /**
   * Maximum events per push request, clamped to 1–100. Defaults to 20. Events
   * that share a `txId` stay in the same batch even if that exceeds the limit,
   * so a single transaction is never split across requests.
   */
  pushBatchSize?: number;
  /**
   * Maximum JSON body size of one push request, in bytes. Batches close before
   * this would be exceeded. A single event larger than this is dead-lettered
   * with code `PAYLOAD_TOO_LARGE` instead of being sent. When the server still
   * answers HTTP 413, the batch is halved and retried down to single events.
   * Unset means no byte limit.
   */
  maxPushBytes?: number;
  /**
   * Holds the push half of `sync()` and `manualSync()` until enough unpushed
   * events have piled up, or until enough time has passed since the last
   * successful push. Pull still runs. Provide either limit, or both. With
   * both, whichever arrives first allows the push: a burst of `minEvents`
   * pushes immediately, and a quieter period pushes whatever is waiting once
   * `delayMinutes` has elapsed. Before the first successful push that clock
   * starts at the oldest unpushed event. A sync with nothing to push still
   * pushes (an empty batch) and pulls. When the push is held, the result's
   * `batchHold` is set and nothing is thrown.
   *
   * `minEvents` counts outbox rows. With `compactOnWrite`, repeated edits of
   * one row stay one event.
   */
  syncBatch?: SyncBatchOptions;
  /**
   * What to do when the server reports a different `backendId` than last sync
   * (wiped or swapped database). Defaults to `"fail"`: stop with a
   * `BackendMismatchError` before anything is sent or changed. See
   * {@link BackendMismatchPolicy}.
   */
  backendMismatch?: BackendMismatchPolicy;
  /**
   * Sends `baseVersion` on outgoing events so the server can reject stale writes
   * with `CONFLICT`. Per-row watermarks are always maintained for convergence;
   * this flag controls only the upstream conflict check.
   */
  conflictDetection?: boolean;
  /**
   * Fire-and-forget lifecycle callbacks (`onReady`, `onSyncComplete`,
   * `onDeadLetter`, …). Hook errors are logged and swallowed so they never
   * break sync. See {@link EventSourcedHooks}.
   */
  hooks?: EventSourcedHooks;
  /**
   * Elects a single syncing context across tabs/workers. See {@link SyncLock}.
   * Browser helper defaults this to Web Locks; pass `null` there to opt out.
   */
  lock?: SyncLock;
  /** Namespaces the sync lock. Defaults to the persistence database name. */
  lockName?: string;
}

/**
 * Shared options plus the user collection registry.
 * Platform helpers accept this shape (plus platform-specific fields).
 */
export type EventSourcedOptions<TDefs extends Record<string, CollectionDefConstraint>> =
  EventSourcedSharedOptions & {
    /**
     * User collection registry. Object keys become collection ids on the wire and
     * must not collide with reserved names (`outbox`, `inbox`, `deadletter`,
     * `syncmeta`, `rowversions`, `outboxjournal`).
     */
    collections: TDefs;
  };

/**
 * Full configuration for `createEventSourcedDB`. Platform helpers accept
 * {@link EventSourcedOptions} plus that platform's TanStack persistence modules
 * and supply `persistence` themselves.
 *
 * @example See {@link createEventSourcedDB} for a complete Node SQLite setup.
 */
export type EventSourcedDBConfig<TDefs extends Record<string, CollectionDefConstraint>> =
  EventSourcedOptions<TDefs> & {
    /** Durable store that backs every collection (SQLite persistence or a test fake). */
    persistence: PersistedCollectionPersistence;
    /**
     * TanStack DB `createCollection` — injected so the core stays free of a hard
     * peer import (tree-shaking / bundler control).
     */
    createCollection: CreateCollectionFn;
    /**
     * `persistedCollectionOptions` from the persistence package — injected for the
     * same reason as `createCollection`.
     */
    persistedCollectionOptions: PersistedCollectionOptionsFn;
  };

/**
 * Live event-sourced database: user collections plus reserved sync collections,
 * and the sync / dead-letter APIs.
 *
 * @example After `ensureDb()`
 * ```ts
 * import type { CollectionDef, EventSourcedDB } from "event-sourced-collection"
 *
 * type Todo = { id: string; title: string; done: boolean }
 * type Defs = { todos: CollectionDef<Todo, string> }
 *
 * async function useDb(db: EventSourcedDB<Defs>) {
 *   await db.collections.todos.insert({ id: "t1", title: "Hi", done: false }).when("settled")
 *   await db.setSyncEnabled(true)
 *   const result = await db.sync()
 *   if (result.deadLettered > 0) await db.retryDeadLetter()
 *   const stop = db.subscribeSyncStatus((status) => console.log(status.pendingCount))
 *   stop()
 * }
 * ```
 */
export type EventSourcedDB<TDefs extends Record<string, CollectionDefConstraint>> = {
  collections: CollectionMap<TDefs> & ReservedCollections;
  sync: (options?: SyncOptions) => Promise<SyncResult>;
  manualSync: (options?: SyncOptions) => Promise<ManualSyncResult>;
  getSyncEnabled: () => boolean;
  /** Updates the in-memory gate immediately and persists the device-local preference. */
  setSyncEnabled: (enabled: boolean) => Promise<void>;
  /** Emits the current preference immediately, then on every change. */
  subscribeSyncEnabled: (listener: (enabled: boolean) => void) => () => void;
  /** Starts framework-neutral startup/reconnect/foreground/pending sync scheduling. */
  startAutoSync: (options?: AutoSyncOptions) => AutoSyncController;
  getSyncStatus: () => SyncStatus;
  subscribeSyncStatus: (listener: (status: SyncStatus) => void) => () => void;
  /**
   * Retries dead-lettered events. Superseded outbound entries are discarded;
   * current entries are retried without overwriting newer row state. Inbound
   * events are requeued into the inbox and replayed. Omit `eventId` to retry
   * everything. Returns how many were cleared from the dead-letter queue.
   */
  retryDeadLetter: (eventId?: string) => Promise<number>;
  /** Permanently drops dead-lettered events. Returns how many were dropped. */
  discardDeadLetter: (eventId?: string) => Promise<number>;
  /**
   * Compacts the event log by deleting confirmed outbox rows and resolved inbox
   * rows. Safe because the pull cursor lives in `syncmeta`, not in the inbox.
   */
  pruneSyncedEvents: (options?: PruneOptions) => Promise<PruneResult>;
  /**
   * Folds each synced collection's unsynced outbox chains into one event per
   * row. Events the server has already accepted stay. The replacement keeps
   * the queue position of the chain it came from, and the next `sync()` pushes
   * it. Serialized with sync, so it waits while a push is applying.
   */
  compact: () => Promise<CompactOutboxResult>;
  /**
   * Empties this device's copy so the next sync rebuilds it from the server.
   * Rows are removed through the replay path, so no delete events are pushed.
   * Clears outbox, inbox, dead-letter and row versions, rewinds the pull cursor
   * to zero and assigns a new `clientId` so this device's own history replays.
   * `localOnly` collections are kept. Throws {@link UnsyncedChangesError} while
   * the outbox has unpushed changes unless `discardPending` is set. Call
   * `sync()` afterwards to pull everything back.
   */
  resetLocalReplica: (options?: ResetLocalReplicaOptions) => Promise<ResetLocalReplicaResult>;
  /** Current push limits after preset, overrides and clamping. */
  getPushLimits: () => SyncPushLimits;
  /**
   * Changes push limits for future batches (the batch in flight is unaffected).
   * `pushBatchSize` is clamped to 1–100; `maxPushBytes: null` removes the cap.
   */
  setPushLimits: (limits: Partial<SyncPushLimits>) => SyncPushLimits;
  dispose: () => void;
};

export type SyncResult = {
  pushed: number;
  pulled: number;
  /** Events durably recorded in the inbox but deliberately not applied. */
  skipped: number;
  /** Events moved to the dead-letter queue during this sync, in either direction. */
  deadLettered: number;
  /** True when another context held the sync lock, so this call did nothing. */
  deferred: boolean;
  /**
   * Set when `syncBatch` skipped the push. Pull still ran. `null` when the
   * push was allowed.
   */
  batchHold: SyncBatchLimitError | null;
  errors: ReadonlyArray<Error>;
};

export type ManualSyncResult = SyncResult & {
  replayed: number;
};
