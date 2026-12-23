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
import { requireSameBackend } from "./backend-identity";
import { syncedOutboxEntries, unsyncedOutboxEntries } from "./collection-queries";
import { DEFAULT_EVENT_SCHEMA_VERSION } from "./constants";
import {
  handleReplayFailure,
  isEventAlreadyApplied,
  replayDistinctRows,
  resolvedOutcomes,
  lookUpRowVersions,
  recordRowVersions,
  resolveInboxEntries,
  rowVersionId,
  takeDistinctRows,
  type RowVersionChange,
} from "./replay";
import {
  readBackendId,
  readPullCursor,
  writeBackendId,
  writeBackendReset,
  writePullCursor,
} from "./sync-meta";
import { runCollectionTransaction } from "./outbox-transaction";
import { deleteAllRows, lookUpRows, removeSyncedRows, type StoredRows } from "./stored-rows";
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
  storedRows: StoredRows;
  signal?: AbortSignal;
};

export async function pullInbox(args: PullArgs): Promise<PullOutcome> {
  const { syncmeta, pull, pullOverlap, maxPullPages, context, signal } = args;
  const { log } = context;

  throwIfAborted(signal);
  let pulled = 0;
  let skipped = 0;
  let deadLettered = 0;
  let requeued = 0;
  let hasMore = true;
  let pages = 0;
  let cursor = Math.max(0, readPullCursor(syncmeta) - pullOverlap);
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

    // Every page is checked, because a transport may switch servers in between.
    await requireSameBackend(
      { syncmeta, backendMismatch: args.backendMismatch, emit: context.emit, log },
      response.backendId,
    );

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
    let index = 0;

    while (index < sorted.length && !halted) {
      throwIfAborted(signal);
      const applied = await applyPulledRows(args, takeDistinctRows(sorted, index));
      index += applied.handled;
      pulled += applied.pulled;
      skipped += applied.skipped;
      deadLettered += applied.deadLettered;
      halted = applied.halted;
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

/** The last edit of each row that the server has not confirmed yet. */
function newestQueuedEventPerRow(
  outbox: Collection<OutboxEntry, string>,
): Map<string, OutboxEntry> {
  const newestByRow = new Map<string, OutboxEntry>();
  for (const entry of unsyncedOutboxEntries(outbox)) {
    const rowId = rowVersionId(entry.collectionId, entry.key);
    const newest = newestByRow.get(rowId);
    if (!newest || newest.localSeq < entry.localSeq) newestByRow.set(rowId, entry);
  }
  return newestByRow;
}

type AppliedRows = {
  /** Events dealt with, counted from the start of the run. */
  handled: number;
  pulled: number;
  skipped: number;
  deadLettered: number;
  /** An event could not be resolved yet, so nothing after it may be applied. */
  halted: boolean;
};

/**
 * Applies pulled events for distinct rows. Everything is written in bulk, in
 * the same order as for a single event: record in the inbox as unresolved,
 * write the domain rows and their watermarks, then mark the inbox resolved. A
 * crash in between leaves unresolved inbox rows, which the next open replays.
 */
async function applyPulledRows(
  args: PullArgs,
  events: ReadonlyArray<ServerEvent>,
): Promise<AppliedRows> {
  const { outbox, inbox, clientId, recordLocalEchoes, context, storedRows } = args;
  const { log } = context;
  const eventIds = events.map((event) => event.eventId);
  const readHead = await lookUpRowVersions(context.rowversions, events, storedRows);
  const readInboxRow = await lookUpRows(inbox, eventIds, storedRows);
  const readOutboxRow = await lookUpRows(outbox, eventIds, storedRows);
  const isLocalOrigin = (event: ServerEvent): boolean =>
    event.clientId === clientId.value || readOutboxRow(event.eventId) !== undefined;

  const newestQueuedByRow = events.some(isLocalOrigin)
    ? newestQueuedEventPerRow(outbox)
    : new Map<string, OutboxEntry>();
  const coveredHeads: RowVersionChange[] = [];
  const toInsert: InboxEntry[] = [];
  const echoSeqById = new Map<string, number>();
  const toReplay: ServerEvent[] = [];
  const unrecordedIds = new Set<string>();

  /**
   * True when the row shows a queued local edit made after this echo. That edit
   * is a full row built on the echoed one, so replaying the echo would undo it.
   * Happens when the server took an event but its answer was lost.
   */
  function isCoveredByQueuedEdit(event: ServerEvent): boolean {
    const rowId = rowVersionId(event.collectionId, event.key);
    const newestQueued = newestQueuedByRow.get(rowId);
    if (!newestQueued || newestQueued.eventId === event.eventId) return false;
    const head = readHead(rowId);
    return head?.globalSeq === null && head.version === newestQueued.eventId;
  }

  for (const event of events) {
    const { eventId, globalSeq, collectionId, key } = event;
    const localOrigin = isLocalOrigin(event);
    const existing = readInboxRow(eventId);
    const alreadyApplied = isEventAlreadyApplied(readHead, collectionId, key, globalSeq);
    const covered = localOrigin && !alreadyApplied && isCoveredByQueuedEdit(event);
    if (covered) {
      const head = readHead(rowVersionId(collectionId, key))!;
      coveredHeads.push({ ...head, appliedGlobalSeq: globalSeq });
    }

    // Origin is only a bookkeeping shortcut once the row watermark proves
    // the event is already materialized. A newer local event pulled after a
    // concurrent remote edit must still be replayed.
    if (localOrigin && (alreadyApplied || covered)) {
      if (recordLocalEchoes) {
        if (!existing) toInsert.push(toInboxEntry(event, true));
        else if (!existing.sync || existing.globalSeq !== globalSeq) {
          if (inbox.has(eventId)) echoSeqById.set(eventId, globalSeq);
          else toInsert.push({ ...existing, globalSeq, sync: true });
        }
      }
      log.debug("pull skipped: local event already covered by row watermark", {
        eventId,
        globalSeq,
        recorded: recordLocalEchoes,
      });
      continue;
    }

    if (localOrigin && !recordLocalEchoes) {
      unrecordedIds.add(eventId);
      toReplay.push(event);
      continue;
    }

    if (existing?.sync) {
      log.debug("pull skipped: inbox already resolved", { eventId, globalSeq });
      continue;
    }

    if (!existing) toInsert.push(toInboxEntry(event, false));
    toReplay.push(event);
  }

  await recordRowVersions(context.rowversions, coveredHeads);

  if (toInsert.length > 0 || echoSeqById.size > 0) {
    await runCollectionTransaction(inbox, () => {
      if (toInsert.length > 0) inbox.insert(toInsert);
      if (echoSeqById.size > 0) {
        inbox.update([...echoSeqById.keys()], (drafts) => {
          for (const draft of drafts) {
            draft.globalSeq = echoSeqById.get(draft.eventId)!;
            draft.sync = true;
          }
        });
      }
    });
    log.debug("inbox entries inserted", { count: toInsert.length });
  }

  const outcomes = await replayDistinctRows(context, toReplay);
  const resolved = resolvedOutcomes(toReplay, outcomes);
  for (const eventId of unrecordedIds) resolved.delete(eventId);
  await resolveInboxEntries(inbox, resolved);

  const result: AppliedRows = {
    handled: events.length,
    pulled: 0,
    skipped: 0,
    deadLettered: 0,
    halted: false,
  };
  for (const outcome of resolved.values()) {
    if (outcome.status === "applied") result.pulled++;
    else result.skipped++;
  }

  const last = outcomes.at(-1);
  if (last?.status === "halted") {
    result.halted = true;
  } else if (last?.status === "failed") {
    const failedEvent = toReplay[outcomes.length - 1]!;
    if (!inbox.has(failedEvent.eventId)) {
      await inbox.insert(toInboxEntry(failedEvent, false)).when("settled");
    }
    const resolution = await handleReplayFailure(
      context,
      inbox,
      failedEvent,
      last.error,
      Date.now(),
    );
    if (resolution === "retry") {
      result.halted = true;
    } else {
      // The events after the dead-lettered one have not been attempted yet.
      result.deadLettered++;
      result.handled = events.indexOf(failedEvent) + 1;
    }
  }

  return result;
}

type ReconcileOutcome = { reset: false } | { reset: true; requeued: number };

async function clearMaterializedState(args: PullArgs): Promise<void> {
  await removeSyncedRows(args.syncedCollections, args.replayTargets, args.storedRows);
  await deleteAllRows(args.context.rowversions, args.storedRows);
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

  await deleteAllRows(inbox, args.storedRows);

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
  const requeuedIds = synced
    .filter((entry) => !localOnlyIds.has(entry.collectionId))
    .map((entry) => entry.eventId);
  if (requeuedIds.length === 0) return 0;

  await outbox
    .update(requeuedIds, (drafts) => {
      for (const draft of drafts) {
        draft.sync = false;
        draft.syncStatus = "pending";
        draft.globalSeq = null;
        draft.baseVersion = null;
        draft.attemptCount = 0;
        draft.nextAttemptAt = null;
        draft.lastError = null;
        draft.lastErrorCode = null;
        draft.retryable = null;
      }
    })
    .when("settled");

  return requeuedIds.length;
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
