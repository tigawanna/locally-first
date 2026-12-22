import type { Collection } from "@tanstack/db";

import type { NormalizedSyncTransport } from "../core/sync";
import type {
  BackendMismatchPolicy,
  InboxEntry,
  OutboxEntry,
  ServerEvent,
  SyncMetaEntry,
} from "../core/types";
import { generateEventId } from "../utils/uuid";
import { throwIfAborted, withAbort } from "./abort";
import { syncedOutboxEntries } from "./collection-queries";
import { DEFAULT_EVENT_SCHEMA_VERSION } from "./constants";
import {
  handleReplayFailure,
  isEventAlreadyApplied,
  replayEvent,
  resolveInboxEntry,
} from "./replay";
import {
  readBackendId,
  readPullCursor,
  writeBackendId,
  writeBackendReset,
  writePullCursor,
} from "./sync-meta";
import type { AcceptMutationsCollection, ReplayContext } from "./types";

export type PullOutcome = {
  pulled: number;
  skipped: number;
  deadLettered: number;
  /** Outbox events put back in the queue by a backend reset, awaiting a push. */
  requeued: number;
};

/** Thrown when a server keeps returning advancing pages beyond the safety limit. */
export class PullPageLimitError extends Error {
  constructor(readonly maxPages: number) {
    super(`Pull exceeded the ${maxPages} page safety limit`);
    this.name = "PullPageLimitError";
  }
}

/**
 * Thrown when `backendMismatch` is `"fail"` and the server reports a different
 * `backendId` than this client last synced with (wiped or swapped event store).
 */
export class BackendMismatchError extends Error {
  constructor(
    readonly expected: string | null,
    readonly received: string,
  ) {
    super(
      `Sync backend identity changed (was "${expected ?? "unknown"}", now "${received}"). ` +
        `The local pull cursor no longer refers to this backend.`,
    );
    this.name = "BackendMismatchError";
  }
}

export type PullArgs = {
  outbox: Collection<OutboxEntry, string>;
  inbox: Collection<InboxEntry, string>;
  syncmeta: Collection<SyncMetaEntry, string>;
  pull: NonNullable<NormalizedSyncTransport["pull"]>;
  clientId: { value: string };
  pullOverlap: number;
  maxPullPages: number;
  /** When false, resolved local-origin echoes advance the cursor without inbox rows. */
  recordLocalEchoes: boolean;
  backendMismatch: BackendMismatchPolicy;
  context: ReplayContext;
  syncedCollections: ReadonlyArray<{
    collectionId: string;
    collection: Collection<Record<string, unknown>, string | number>;
  }>;
  replayTargets: Record<string, AcceptMutationsCollection>;
  signal?: AbortSignal;
};

export async function pullInbox(args: PullArgs): Promise<PullOutcome> {
  const {
    outbox,
    inbox,
    syncmeta,
    pull,
    clientId,
    pullOverlap,
    maxPullPages,
    recordLocalEchoes,
    context,
    signal,
  } = args;
  const { log } = context;

  throwIfAborted(signal);
  let pulled = 0;
  let skipped = 0;
  let deadLettered = 0;
  let requeued = 0;
  let hasMore = true;
  let pages = 0;
  let cursor = Math.max(0, readPullCursor(syncmeta, inbox) - pullOverlap);
  let identityChecked = false;

  while (hasMore) {
    throwIfAborted(signal);
    log.debug("pull inbox page", { since: cursor });

    const response = await withAbort(pull(cursor, { signal }), signal);
    pages++;

    log.debug("pull inbox response", {
      since: cursor,
      eventCount: response.events.length,
      hasMore: response.hasMore,
      cursor: response.cursor,
      backendId: response.backendId,
    });

    if (!identityChecked && response.backendId !== undefined) {
      identityChecked = true;

      const reconciled = await reconcileBackendIdentity(args, response.backendId);
      if (reconciled.reset) {
        requeued += reconciled.requeued;
        cursor = 0;
        continue;
      }
    }

    if (response.events.length === 0) break;

    const sorted = [...response.events].sort((a, b) => a.globalSeq - b.globalSeq);
    let halted = false;

    for (const event of sorted) {
      throwIfAborted(signal);
      const localOrigin = isLocalOrigin(event, outbox, clientId.value);

      // Origin is only a bookkeeping shortcut once the row watermark proves
      // the event is already materialized. A newer local event pulled after a
      // concurrent remote edit must still be replayed.
      if (
        localOrigin &&
        isEventAlreadyApplied(context.rowversions, event.collectionId, event.key, event.globalSeq)
      ) {
        if (recordLocalEchoes) {
          await markInboxEventResolved(inbox, event);
        }

        log.debug("pull skipped: local event already covered by row watermark", {
          eventId: event.eventId,
          globalSeq: event.globalSeq,
          recorded: recordLocalEchoes,
        });
        continue;
      }

      if (localOrigin && !recordLocalEchoes) {
        const outcome = await replayEvent(context, event);
        if (outcome.status === "halted") {
          halted = true;
          break;
        }
        if (outcome.status === "failed") {
          if (!inbox.has(event.eventId)) {
            await inbox.insert(toInboxEntry(event, false)).when("settled");
          }
          const resolution = await handleReplayFailure(
            context,
            inbox,
            event,
            outcome.error,
            Date.now(),
          );
          if (resolution === "retry") {
            halted = true;
            break;
          }
          deadLettered++;
        }
        continue;
      }

      const existing = inbox.get(event.eventId);
      if (existing?.sync) {
        log.debug("pull skipped: inbox already resolved", {
          eventId: event.eventId,
          globalSeq: event.globalSeq,
        });
        continue;
      }

      if (!existing) {
        await inbox.insert(toInboxEntry(event, false)).when("settled");
        log.debug("inbox entry inserted", {
          eventId: event.eventId,
          globalSeq: event.globalSeq,
          collectionId: event.collectionId,
        });
      }

      const outcome = await replayEvent(context, event);

      if (outcome.status === "halted") {
        halted = true;
        break;
      }

      if (outcome.status === "failed") {
        const resolution = await handleReplayFailure(
          context,
          inbox,
          event,
          outcome.error,
          Date.now(),
        );

        if (resolution === "retry") {
          halted = true;
          break;
        }

        deadLettered++;
        continue;
      }

      await resolveInboxEntry(inbox, event.eventId, outcome);

      if (outcome.status === "skipped") {
        skipped++;
        continue;
      }

      log.info("pull replay applied", {
        eventId: event.eventId,
        globalSeq: event.globalSeq,
        collectionId: event.collectionId,
        type: event.type,
        key: event.key,
      });

      pulled++;
    }

    // Leaving the cursor where it is means the halted event is retried on the
    // next sync rather than being stepped over.
    if (halted) break;

    const nextCursor = resolveNextCursor(cursor, sorted, response.cursor);

    if (nextCursor <= cursor) {
      log.warn("pull stopped: cursor did not advance", {
        cursor,
        nextCursor,
        eventCount: sorted.length,
      });
      break;
    }

    cursor = nextCursor;
    await writePullCursor(syncmeta, cursor);
    hasMore = response.hasMore;
    if (hasMore && pages >= maxPullPages) {
      throw new PullPageLimitError(maxPullPages);
    }
  }

  log.info("pull inbox finished", { pulled, skipped, deadLettered, requeued, cursor, pages });

  return { pulled, skipped, deadLettered, requeued };
}

type ReconcileOutcome = { reset: false } | { reset: true; requeued: number };

async function clearMaterializedState(args: PullArgs): Promise<void> {
  for (const { collectionId, collection } of args.syncedCollections) {
    const target = args.replayTargets[collectionId];
    const rows = [...collection.state.entries()];
    if (rows.length === 0 || !target?.utils.acceptMutations) continue;

    await target.utils.acceptMutations({
      mutations: rows.map(([key, row]) => ({
        mutationId: generateEventId(),
        type: "delete" as const,
        key,
        modified: row,
        original: row,
        changes: row,
        collection: target,
      })),
    });
  }

  for (const id of args.context.rowversions.state.keys()) {
    await args.context.rowversions.delete(id).when("settled");
  }
}

/** Detects a wiped/swapped backend and commits an authoritative replica reset. */
async function reconcileBackendIdentity(
  args: PullArgs,
  received: string,
): Promise<ReconcileOutcome> {
  const { syncmeta, inbox, backendMismatch, context } = args;
  const { log } = context;
  const stored = readBackendId(syncmeta);

  if (stored === received) return { reset: false };

  if (stored === null) {
    await writeBackendId(syncmeta, received);
    log.info("sync backend identity recorded", { backendId: received });
    return { reset: false };
  }

  context.emit("onBackendMismatch", {
    expected: stored,
    received,
    policy: backendMismatch,
  });

  if (backendMismatch === "fail") {
    throw new BackendMismatchError(stored, received);
  }

  if (backendMismatch === "ignore") {
    log.warn("sync backend identity changed; ignoring per configuration", {
      expected: stored,
      received,
    });
    return { reset: false };
  }

  log.warn("sync backend identity changed; rebuilding local replica", {
    expected: stored,
    received,
  });

  for (const entry of inbox.state.values()) {
    await inbox.delete(entry.eventId).when("settled");
  }

  // A cursor reset alone cannot remove rows that existed only in the old
  // backend. Clear materialized state and issue a new client id so retained and
  // pruned local history can both replay from the replacement backend.
  await clearMaterializedState(args);
  args.clientId.value = generateEventId();

  const requeued = await requeueSyncedOutbox(args.outbox, context.localOnlyIds);

  // Identity + cursor + client id are the commit marker. A crash before this
  // write leaves the old identity in place, so the next sync safely repeats the
  // rebuild; a crash after it pulls authoritatively from zero.
  await writeBackendReset(syncmeta, received, args.clientId.value);

  log.info("sync backend identity reset complete", {
    backendId: received,
    inboxCleared: true,
    outboxRequeued: requeued,
  });

  return { reset: true, requeued };
}

/** Requeues retained synced history, excluding collections now marked local-only. */
async function requeueSyncedOutbox(
  outbox: Collection<OutboxEntry, string>,
  localOnlyIds: ReadonlySet<string>,
): Promise<number> {
  const synced = await syncedOutboxEntries(outbox);
  let requeued = 0;

  for (const entry of synced) {
    if (localOnlyIds.has(entry.collectionId)) continue;
    await outbox
      .update(entry.eventId, (draft) => {
        draft.sync = false;
        draft.syncStatus = "pending";
        draft.globalSeq = null;
        draft.baseVersion = null;
        draft.attemptCount = 0;
        draft.nextAttemptAt = null;
        draft.lastError = null;
        draft.lastErrorCode = null;
        draft.retryable = null;
      })
      .when("settled");
    requeued++;
  }

  return requeued;
}

function isLocalOrigin(
  event: ServerEvent,
  outbox: Collection<OutboxEntry, string>,
  clientId: string,
): boolean {
  return outbox.has(event.eventId) || event.clientId === clientId;
}

function resolveNextCursor(
  cursor: number,
  events: ReadonlyArray<ServerEvent>,
  serverCursor: string | undefined,
): number {
  let next = cursor;

  for (const event of events) {
    if (event.globalSeq > next) next = event.globalSeq;
  }

  const parsed = Number(serverCursor);
  if (serverCursor !== undefined && Number.isFinite(parsed) && parsed > next) {
    next = parsed;
  }

  return next;
}

async function markInboxEventResolved(
  inbox: Collection<InboxEntry, string>,
  event: ServerEvent,
): Promise<void> {
  const existing = inbox.get(event.eventId);

  if (!existing) {
    await inbox.insert(toInboxEntry(event, true)).when("settled");
    return;
  }

  if (!existing.sync || existing.globalSeq !== event.globalSeq) {
    await inbox
      .update(event.eventId, (draft) => {
        draft.globalSeq = event.globalSeq;
        draft.sync = true;
      })
      .when("settled");
  }
}

export function toInboxEntry(event: ServerEvent, sync: boolean): InboxEntry {
  return {
    eventId: event.eventId,
    globalSeq: event.globalSeq,
    collectionId: event.collectionId,
    type: event.type,
    key: event.key,
    payload: event.payload,
    previous: event.previous ?? null,
    clientId: event.clientId ?? null,
    schemaVersion: event.schemaVersion ?? DEFAULT_EVENT_SCHEMA_VERSION,
    timestamp: event.timestamp,
    sync,
    skipped: false,
    skipReason: null,
    attemptCount: 0,
    lastError: null,
  };
}
