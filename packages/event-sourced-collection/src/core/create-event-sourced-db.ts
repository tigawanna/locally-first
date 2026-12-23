import { BasicIndex, type Collection } from "@tanstack/db";

import {
  DEADLETTER_ID,
  DEFAULT_BASE_DELAY_MS,
  DEFAULT_EVENT_SCHEMA_VERSION,
  DEFAULT_MAX_ATTEMPTS,
  DEFAULT_MAX_DELAY_MS,
  DEFAULT_MAX_PULL_PAGES,
  INBOX_ID,
  INTERNAL_SCHEMA_VERSION,
  OUTBOX_ID,
  OUTBOXJOURNAL_ID,
  ROWVERSIONS_ID,
  SYNCMETA_ID,
  SYNC_LOCK_PREFIX,
  SYNCMETA_KEY,
} from "../internal/constants";
import { createBackendGuard } from "../internal/backend-identity";
import { pendingLocalOnlyOutbox } from "../internal/collection-queries";
import {
  anchorFoldedEvent,
  compactOutbox,
  countEventsByTxId,
  foldedOutboxBody,
  nextLocalSeq,
} from "../internal/compact-outbox";
import { createOutboxWriteGate } from "../internal/outbox-gate";
import { recoverOutbox, type OutboxJournalEntry } from "../internal/outbox-recovery";
import { createHookEmitter } from "../internal/hooks";
import { replayInbox, restoreRowVersionIfHead } from "../internal/replay";
import { createSerialQueue } from "../internal/serial-queue";
import { createStoredRows } from "../internal/stored-rows";
import { createEventQueues } from "../internal/event-queues";
import {
  ensurePullCursor,
  ensureSyncMeta,
  readPullCursor,
  readSyncMeta,
  resolveClientId,
  writeSyncEnabled,
} from "../internal/sync-meta";
import type {
  AcceptMutationsCollection,
  MetaCollections,
  ReplayContext,
  ResolvedRetryConfig,
} from "../internal/types";
import { createEventSourcedLogger } from "../utils/logger";
import { generateEventId } from "../utils/uuid";
import { createAutoSyncController } from "./auto-sync";
import { createSyncTransport } from "./sync";
import { resolvePushLimits } from "./sync-presets";
import type {
  AutoSyncController,
  AutoSyncOptions,
  CollectionLoading,
  CollectionMap,
  DeadLetterEntry,
  EventSourcedDB,
  EventSourcedDBConfig,
  InboxEntry,
  MutationType,
  OutboxEntry,
  RowVersionEntry,
  SyncMetaEntry,
  SyncPushLimits,
  SyncStatus,
} from "./types";
import { createMaintenance } from "./event-sourced-db/maintenance";
import { applyCollectionIndexes, createMetaCollection } from "./event-sourced-db/meta-collections";
import {
  createLocalOnlyOnDemandHook,
  createMutationHook,
  noOutboxHook,
} from "./event-sourced-db/mutation-hook";
import { buildUnsyncedOutboxEntry } from "./event-sourced-db/outbox-entry";
import type { SyncRuntime } from "./event-sourced-db/runtime";
import { createSyncCycle } from "./event-sourced-db/sync-cycle";
import { assertReservedNamesAvailable } from "./event-sourced-db/errors";
import type { ClientIdRef, SeqCounter } from "./event-sourced-db/refs";

export {
  RowAlreadyExistsError,
  SyncBatchLimitError,
  UnsyncedChangesError,
} from "./event-sourced-db/errors";

type CollectionDefConstraint = {
  getKey: (state: never) => string | number;
  schemaVersion?: number;
  localOnly?: boolean;
  loading?: CollectionLoading;
  indexes?: ReadonlyArray<{
    select: (row: never) => unknown;
    name?: string;
    indexType?: new (id: number, expression: never, name?: string, options?: never) => unknown;
  }>;
};

/**
 * Low-level factory: wires persistence, collections, outbox/inbox, and sync.
 * Prefer a platform helper (`createBrowserEventSourcedDB`,
 * `createNodeEventSourcedDB`, `createReactNativeEventSourcedDB`) unless you are
 * supplying your own persistence.
 *
 * @param config - See {@link EventSourcedDBConfig} for every option.
 *
 * @example Node SQLite, opened immediately
 * ```ts
 * import { createCollection } from "@tanstack/db"
 * import {
 *   createNodeSQLitePersistence,
 *   persistedCollectionOptions,
 * } from "@tanstack/node-db-sqlite-persistence"
 * import Database from "better-sqlite3"
 * import { createEventSourcedDB } from "event-sourced-collection"
 *
 * type Todo = { id: string; title: string }
 *
 * const sqlite = new Database("app.sqlite")
 * const db = await createEventSourcedDB({
 *   persistence: createNodeSQLitePersistence({ database: sqlite }),
 *   createCollection,
 *   persistedCollectionOptions,
 *   collections: {
 *     todos: { getKey: (todo: Todo) => todo.id },
 *   },
 *   sync: {
 *     push: "/api/sync/events",
 *     pull: "/api/sync/events",
 *   },
 * })
 *
 * await db.collections.todos.insert({ id: "t1", title: "Ship" }).when("settled")
 * await db.sync()
 * ```
 */
export async function createEventSourcedDB<
  const TDefs extends Record<string, CollectionDefConstraint>,
>(config: EventSourcedDBConfig<TDefs>): Promise<EventSourcedDB<TDefs>> {
  assertReservedNamesAvailable(config.collections);

  const log = createEventSourcedLogger(config.debug);
  const emit = createHookEmitter(config.hooks, log);

  const transport = createSyncTransport(config.sync);
  let syncEnabled = config.syncEnabled ?? true;

  // Provisional until `syncmeta` is preloaded and the persisted id is known.
  const clientId: ClientIdRef = { value: config.clientId ?? generateEventId() };
  const unknownEventHandling = config.unknownEventHandling ?? "skip";
  const pullOverlap = Math.max(0, config.pullOverlap ?? 0);
  const maxPullPages = Math.max(1, Math.floor(config.maxPullPages ?? DEFAULT_MAX_PULL_PAGES));
  const recordLocalEchoes = config.recordLocalEchoes ?? true;
  const eventSchemaVersion = config.eventSchemaVersion ?? DEFAULT_EVENT_SCHEMA_VERSION;
  let pushLimits: SyncPushLimits = resolvePushLimits(config);
  const { pushBatchSize, maxPushBytes } = pushLimits;
  const backendMismatch = config.backendMismatch ?? "fail";
  const conflictDetection = config.conflictDetection ?? false;
  const compactOnWrite = config.compactOnWrite ?? true;
  const sendPrevious = config.sendPrevious ?? false;
  const lockName = `${SYNC_LOCK_PREFIX}:${config.lockName ?? "default"}`;

  const retry: ResolvedRetryConfig = {
    maxAttempts: Math.max(1, config.retry?.maxAttempts ?? DEFAULT_MAX_ATTEMPTS),
    baseDelayMs: Math.max(0, config.retry?.baseDelayMs ?? DEFAULT_BASE_DELAY_MS),
    maxDelayMs: Math.max(0, config.retry?.maxDelayMs ?? DEFAULT_MAX_DELAY_MS),
  };

  log.info("creating event-sourced db", {
    collectionIds: Object.keys(config.collections),
    hasTransport: transport !== null,
    hasLock: Boolean(config.lock),
    syncEnabled,
    unknownEventHandling,
    pullOverlap,
    recordLocalEchoes,
    pushBatchSize,
    maxPushBytes,
    backendMismatch,
    conflictDetection,
    eventSchemaVersion,
  });

  const defaultSchemaVersion = config.schemaVersion ?? 1;
  const seq: SeqCounter = { value: 0 };

  const storedRows = createStoredRows();
  const loadAll = { mode: "all", storedRows } as const;
  const history = { mode: config.eventHistory ?? "all", storedRows };
  const meta: MetaCollections = {
    outbox: createMetaCollection<OutboxEntry>(
      config,
      OUTBOX_ID,
      (entry) => entry.eventId,
      INTERNAL_SCHEMA_VERSION,
      history,
    ),
    inbox: createMetaCollection<InboxEntry>(
      config,
      INBOX_ID,
      (entry) => entry.eventId,
      INTERNAL_SCHEMA_VERSION,
      history,
    ),
    deadletter: createMetaCollection<DeadLetterEntry>(
      config,
      DEADLETTER_ID,
      (entry) => entry.eventId,
      INTERNAL_SCHEMA_VERSION,
      loadAll,
    ),
    syncmeta: createMetaCollection<SyncMetaEntry>(
      config,
      SYNCMETA_ID,
      (entry) => entry.id,
      INTERNAL_SCHEMA_VERSION,
      loadAll,
    ),
    rowversions: createMetaCollection<RowVersionEntry>(
      config,
      ROWVERSIONS_ID,
      (entry) => entry.id,
      INTERNAL_SCHEMA_VERSION,
      history,
    ),
  };
  const journal = createMetaCollection<OutboxJournalEntry>(
    config,
    OUTBOXJOURNAL_ID,
    (entry) => entry.id,
    INTERNAL_SCHEMA_VERSION,
    loadAll,
  );

  const { outbox, inbox, deadletter, syncmeta, rowversions } = meta;
  // Only the indexes that narrow a read down to a few rows. Each one is also a
  // SQLite index, so it costs on every write, on every open, and (in the
  // browser) on every reload of the collection. Ordering by `localSeq` and
  // filtering by time happen after `by-sync` has already dropped the history.
  outbox.createIndex((row) => row.key, { name: "by-key", indexType: BasicIndex });
  outbox.createIndex((row) => row.sync, { name: "by-sync", indexType: BasicIndex });
  inbox.createIndex((row) => row.sync, { name: "by-sync", indexType: BasicIndex });
  const userCollections = {} as CollectionMap<TDefs>;
  const syncedCollections: Array<{
    collectionId: string;
    collection: Collection<Record<string, unknown>, string | number>;
  }> = [];
  const localOnlyIds = new Set(
    Object.keys(config.collections).filter((id) => config.collections[id]!.localOnly === true),
  );
  const outboxGate = createOutboxWriteGate();

  for (const collectionId of Object.keys(config.collections)) {
    const def = config.collections[collectionId]!;
    const loadsOnDemand = def.loading === "onDemand";
    const getKey = def.getKey as (item: Record<string, unknown>) => string | number;
    const hook = (type: MutationType) => {
      if (!def.localOnly) return createMutationHook({ ...mutationContext, type });
      if (loadsOnDemand) return createLocalOnlyOnDemandHook({ ...mutationContext, type });
      return noOutboxHook;
    };

    const mutationContext = {
      outbox,
      journal,
      rowversions,
      collectionId,
      seq,
      clientId,
      eventSchemaVersion,
      conflictDetection,
      compactOnWrite,
      outboxGate,
      storedRows,
      emit,
      log,
    };

    const persistedOptions = config.persistedCollectionOptions<
      Record<string, unknown>,
      string | number
    >({
      id: collectionId,
      getKey,
      persistence: config.persistence,
      schemaVersion: def.schemaVersion ?? defaultSchemaVersion,
      gcTime: Number.POSITIVE_INFINITY,
      syncMode: loadsOnDemand ? "on-demand" : "eager",
      onInsert: hook("insert"),
      onUpdate: hook("update"),
      onDelete: hook("delete"),
    });

    // Replay and saved edits always write full rows, so a synced row replaces
    // the old one. The default merges, and a removed field would come back.
    const options = {
      ...persistedOptions,
      sync: { ...persistedOptions.sync, rowUpdateMode: "full" as const },
    };

    if (loadsOnDemand) storedRows.register(collectionId, options);

    const collection = config.createCollection(options);
    applyCollectionIndexes(collection, collectionId, def.indexes, log);
    if (!def.localOnly) syncedCollections.push({ collectionId, collection });

    log.debug("registered collection", {
      collectionId,
      hasAcceptMutations: Boolean((collection as AcceptMutationsCollection).utils?.acceptMutations),
    });

    (userCollections as Record<string, unknown>)[collectionId] = collection;
  }

  const collections = {
    ...(userCollections as CollectionMap<TDefs>),
    ...meta,
  } as EventSourcedDB<TDefs>["collections"];

  const replayTargets = collections as unknown as Record<string, AcceptMutationsCollection>;

  let isSyncing = false;
  const statusListeners = new Set<(status: SyncStatus) => void>();
  const syncEnabledListeners = new Set<(enabled: boolean) => void>();
  const autoSyncControllers = new Set<AutoSyncController>();
  const countedOutboxRows = new Map<
    string,
    { sync: boolean; syncStatus: OutboxEntry["syncStatus"] }
  >();
  let pendingOutboxCount = 0;
  let failedOutboxCount = 0;

  function countOutboxEntry(
    entry: Pick<OutboxEntry, "sync" | "syncStatus"> | undefined,
    direction: 1 | -1,
  ): void {
    if (!entry || entry.sync) return;
    pendingOutboxCount += direction;
    if (entry.syncStatus === "failed") failedOutboxCount += direction;
  }

  function rebuildOutboxCounts(): void {
    countedOutboxRows.clear();
    pendingOutboxCount = 0;
    failedOutboxCount = 0;
    for (const [eventId, entry] of outbox.state.entries()) {
      countedOutboxRows.set(eventId, { sync: entry.sync, syncStatus: entry.syncStatus });
      countOutboxEntry(entry, 1);
    }
  }

  function updateOutboxCounts(keys: ReadonlyArray<string>): void {
    for (const eventId of keys) {
      const previous = countedOutboxRows.get(eventId);
      countOutboxEntry(previous, -1);
      const current = outbox.get(eventId);
      if (current) {
        countedOutboxRows.set(eventId, { sync: current.sync, syncStatus: current.syncStatus });
        countOutboxEntry(current, 1);
        // Rows from another tab carry their own `localSeq`. Staying above them
        // keeps later local events ordered after them.
        if (current.localSeq >= seq.value) seq.value = current.localSeq + 1;
      } else {
        countedOutboxRows.delete(eventId);
      }
    }
  }
  let readStatus: () => SyncStatus = () => {
    throw new Error("sync status is not ready");
  };

  const notifyStatus = (): void => {
    if (statusListeners.size === 0) return;
    const status = readStatus();
    for (const listener of statusListeners) listener(status);
  };

  const subscriptions = [
    outbox.subscribeChanges((changes) => {
      updateOutboxCounts(changes.map((change) => String(change.key)));
      notifyStatus();
    }),
    inbox.subscribeChanges(() => {}),
    deadletter.subscribeChanges(notifyStatus),
    syncmeta.subscribeChanges(notifyStatus),
  ];

  const eventQueues = createEventQueues(outbox, inbox, storedRows);
  const metaCollections: ReadonlyArray<Pick<Collection, "id" | "preload">> = Object.values(meta);
  for (const collection of metaCollections) {
    if (!storedRows.isOnDemand(collection.id)) await collection.preload();
  }
  await eventQueues.load();
  await journal.preload();

  await ensureSyncMeta(syncmeta);
  await ensurePullCursor(syncmeta, inbox, storedRows);

  const storedSyncEnabled = syncmeta.get(SYNCMETA_KEY)?.syncEnabled ?? null;
  syncEnabled = config.syncEnabled ?? storedSyncEnabled ?? true;
  if (config.syncEnabled !== undefined || storedSyncEnabled === null) {
    await writeSyncEnabled(syncmeta, syncEnabled);
  }

  clientId.value = await resolveClientId(syncmeta, config.clientId, generateEventId);

  // Finished events may have a higher `localSeq` than any loaded one. The last
  // sync stored a number above all of them. The clock covers databases that
  // never stored one, whose counter started at 0.
  if (storedRows.isOnDemand(outbox.id)) {
    seq.value = Math.max(Date.now(), readSyncMeta(syncmeta).nextLocalSeq ?? 0);
  }
  seq.value = Math.max(seq.value, nextLocalSeq(outbox));

  // User collections must be hydrated before we hand the DB to the app.
  // Otherwise seeders like `ensureAppSettings` see an empty `get()` and
  // re-insert rows that already exist on disk / on the server.
  for (const [collectionId, collection] of Object.entries(userCollections)) {
    if (config.collections[collectionId]!.loading !== "onDemand") await collection.preload();
  }

  const recoverPreparedWrites = () =>
    recoverOutbox({ journal, outbox, targets: replayTargets, rowversions, storedRows });
  const recovery = await recoverPreparedWrites();
  seq.value = Math.max(seq.value, nextLocalSeq(outbox));
  log.info("outbox recovery complete", recovery);

  log.info("preloaded collections", {
    outboxCount: outbox.size,
    inboxCount: inbox.size,
    deadLetterCount: deadletter.size,
    userCollectionIds: Object.keys(userCollections),
    nextLocalSeq: seq.value,
    clientId: clientId.value,
    pullCursor: readPullCursor(syncmeta),
  });

  // Outbox entries authored before a collection became local-only would
  // otherwise still be pushed.
  for (const entry of pendingLocalOnlyOutbox(outbox, [...localOnlyIds])) {
    await outbox.delete(entry.eventId).when("settled");
  }

  const replayContext: ReplayContext = {
    targets: replayTargets,
    localOnlyIds,
    rowversions,
    storedRows,
    deadletter,
    unknownEventHandling,
    eventSchemaVersion,
    upcastEvent: config.upcastEvent,
    conflictDetection,
    maxReplayAttempts: retry.maxAttempts,
    emit,
    log,
  };

  await replayInbox(inbox, replayContext);
  rebuildOutboxCounts();

  emit("onReady", { clientId: clientId.value, pullCursor: readPullCursor(syncmeta) });

  // Serializes callers within this context; the optional lock extends that
  // across tabs so only one of them syncs at a time.
  const runExclusive = createSerialQueue();

  const runtime = {
    outbox,
    journal,
    inbox,
    deadletter,
    syncmeta,
    rowversions,
    transport,
    backendGuard: createBackendGuard({ syncmeta, backendMismatch, emit, log, transport }),
    clientId,
    seq,
    replayContext,
    replayTargets,
    syncedCollections,
    emit,
    log,
    retry,
    pullOverlap,
    maxPullPages,
    recordLocalEchoes,
    sendPrevious,
    backendMismatch,
    conflictDetection,
    lock: config.lock,
    lockName,
    runExclusive,
    outboxGate,
    storedRows,
    recoverPreparedWrites,
    loadEventQueues: eventQueues.load,
    getSyncEnabled: () => syncEnabled,
    getPushLimits: () => pushLimits,
    syncBatch: config.syncBatch,
    isSyncing: () => isSyncing,
    setSyncing: (value: boolean) => {
      isSyncing = value;
    },
    notifyStatus,
    statusListeners,
    getOutboxCounts: () => ({ pending: pendingOutboxCount, failed: failedOutboxCount }),
  } satisfies SyncRuntime;

  const cycle = createSyncCycle(runtime);
  readStatus = cycle.getSyncStatus;
  const maintenance = createMaintenance(runtime, cycle.withLock);

  function getSyncEnabled(): boolean {
    return syncEnabled;
  }

  async function setSyncEnabled(enabled: boolean): Promise<void> {
    syncEnabled = enabled;
    log.debug("sync enabled updated", { syncEnabled: enabled });
    for (const listener of syncEnabledListeners) listener(enabled);
    await writeSyncEnabled(syncmeta, enabled);
  }

  function subscribeSyncEnabled(listener: (enabled: boolean) => void): () => void {
    syncEnabledListeners.add(listener);
    listener(syncEnabled);
    return () => syncEnabledListeners.delete(listener);
  }

  function dispose(): void {
    log.debug("disposing event-sourced db");
    statusListeners.clear();
    syncEnabledListeners.clear();
    for (const controller of autoSyncControllers) controller.stop();
    autoSyncControllers.clear();
    for (const subscription of subscriptions) {
      subscription.unsubscribe();
    }
    eventQueues.dispose();
  }

  const database: EventSourcedDB<TDefs> = {
    collections,
    sync: cycle.sync,
    manualSync: cycle.manualSync,
    getSyncEnabled,
    setSyncEnabled,
    subscribeSyncEnabled,
    startAutoSync(options: AutoSyncOptions = {}): AutoSyncController {
      let controller: AutoSyncController | null = null;
      controller = createAutoSyncController(database, options, () => {
        if (controller) autoSyncControllers.delete(controller);
      });
      if (!options.signal?.aborted) autoSyncControllers.add(controller);
      return controller;
    },
    getSyncStatus: cycle.getSyncStatus,
    subscribeSyncStatus: cycle.subscribeSyncStatus,
    retryDeadLetter: maintenance.retryDeadLetter,
    discardDeadLetter: maintenance.discardDeadLetter,
    getPushLimits: () => pushLimits,
    setPushLimits(next: Partial<SyncPushLimits>) {
      pushLimits = resolvePushLimits({
        pushBatchSize: next.pushBatchSize ?? pushLimits.pushBatchSize,
        maxPushBytes:
          (next.maxPushBytes === undefined ? pushLimits.maxPushBytes : next.maxPushBytes) ??
          undefined,
      });
      log.info("push limits updated", pushLimits);
      return pushLimits;
    },
    pruneSyncedEvents: maintenance.pruneSyncedEvents,
    compact: () =>
      runExclusive(() =>
        cycle.withLock(
          () =>
            outboxGate.run(async () => {
              await recoverPreparedWrites();
              return compactOutbox(
                syncedCollections,
                outbox,
                journal,
                {
                  squash(pending) {
                    const latest = pending[pending.length - 1]!;
                    const anchor = anchorFoldedEvent(pending, countEventsByTxId(outbox));
                    const now = Date.now();
                    return buildUnsyncedOutboxEntry({
                      identity: latest,
                      body: foldedOutboxBody({
                        unpushedEvents: pending,
                        latest: latest.payload,
                        now,
                      }),
                      ids: {
                        seq,
                        eventId: generateEventId(),
                        txId: anchor.txId,
                        timestamp: anchor.timestamp,
                        localSeq: anchor.localSeq,
                      },
                    });
                  },
                  deleteRow(serverRow, current, baseVersion) {
                    return buildUnsyncedOutboxEntry({
                      identity: {
                        collectionId: current.collectionId,
                        key: current.key,
                        clientId: current.clientId,
                        schemaVersion: current.schemaVersion,
                      },
                      body: {
                        type: "delete",
                        payload: serverRow,
                        previous: serverRow,
                        baseVersion,
                      },
                      ids: {
                        seq,
                        eventId: generateEventId(),
                        txId: current.txId,
                        timestamp: current.timestamp,
                        localSeq: current.localSeq,
                      },
                    });
                  },
                },
                (eventId) => outboxGate.isReserved(eventId),
                ({ collectionId, key, from, to }) =>
                  restoreRowVersionIfHead(rowversions, collectionId, key, from, to, storedRows),
              );
            }),
          { compacted: 0, removed: 0, deferred: true },
        ),
      ),
    resetLocalReplica: maintenance.resetLocalReplica,
    dispose,
  };

  return database;
}
