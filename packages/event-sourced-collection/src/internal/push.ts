import type { Collection } from "@tanstack/db";

import type { NormalizedSyncTransport } from "../core/sync";
import { normalizePushResponse } from "../core/sync";
import type {
  DeadLetterEntry,
  DeadLetterReason,
  OutboundEvent,
  OutboxEntry,
  PushConfirmation,
  PushFailure,
  RowVersionEntry,
} from "../core/types";
import type { EventSourcedLogger } from "../utils/logger";
import { throwIfAborted, withAbort } from "./abort";
import {
  CONFLICT_ERROR_CODE,
  DEFAULT_EVENT_SCHEMA_VERSION,
  PAYLOAD_TOO_LARGE_ERROR_CODE,
} from "./constants";
import type { EmitHook } from "./hooks";
import {
  appliedGlobalSeqOf,
  lookUpRowVersions,
  recordRowVersions,
  replayDistinctRows,
  restoreRowVersionIfHead,
  rowVersionId,
  takeDistinctRows,
  type RowVersionChange,
} from "./replay";
import { dueOutboxEntries } from "./collection-queries";
import { rebaseQueuedEvents } from "./compact-outbox";
import { rowShowsEvent } from "./json-equal";
import type { OutboxWriteGate } from "./outbox-gate";
import { runCollectionTransaction } from "./outbox-transaction";
import type { StoredRows } from "./stored-rows";
import type { ReplayContext, ResolvedRetryConfig } from "./types";

export type PushOutcome = {
  pushed: number;
  deadLettered: number;
  /**
   * Set when a batch failed at the transport level. Reported rather than thrown
   * so the counts from batches that already succeeded are not lost.
   */
  error?: Error;
};

export type PushArgs = {
  outbox: Collection<OutboxEntry, string>;
  deadletter: Collection<DeadLetterEntry, string>;
  rowversions: Collection<RowVersionEntry, string>;
  push: NonNullable<NormalizedSyncTransport["push"]>;
  batchSize: number;
  /** JSON byte cap per request; `null` means unlimited. */
  maxBytes: number | null;
  retry: ResolvedRetryConfig;
  now: number;
  emit: EmitHook;
  log: EventSourcedLogger;
  /** Held while outbox rows are read or updated. Not held during the request. */
  outboxGate: OutboxWriteGate;
  /** Include the local `previous` snapshot on the wire. Off by default. */
  sendPrevious: boolean;
  /** Include locally captured row versions on the wire. */
  sendBaseVersion: boolean;
  replayContext: ReplayContext;
  storedRows: StoredRows;
  excludedCollectionIds: ReadonlySet<string>;
  signal?: AbortSignal;
};

/**
 * Backoff for attempt N, doubling from `baseDelayMs` and capped at `maxDelayMs`.
 * Deliberately jitter-free so retry scheduling stays reproducible in tests; if
 * you have many clients hitting one server, add jitter in your push handler.
 */
export function backoffDelay(attemptCount: number, retry: ResolvedRetryConfig): number {
  const exponent = Math.max(0, attemptCount - 1);
  const raw = retry.baseDelayMs * 2 ** exponent;
  return Math.min(retry.maxDelayMs, raw);
}

export function toOutboundEvent(
  entry: OutboxEntry,
  sendPrevious = false,
  sendBaseVersion = true,
): OutboundEvent {
  return {
    eventId: entry.eventId,
    collectionId: entry.collectionId,
    type: entry.type,
    key: entry.key,
    payload: entry.payload,
    ...(sendPrevious ? { previous: entry.previous ?? null } : {}),
    txId: entry.txId,
    clientId: entry.clientId,
    // Rows written before these fields existed are still in persisted outboxes.
    schemaVersion: entry.schemaVersion ?? DEFAULT_EVENT_SCHEMA_VERSION,
    baseVersion: sendBaseVersion ? (entry.baseVersion ?? null) : null,
    timestamp: entry.timestamp,
    ...(entry.compaction
      ? { compaction: true as const, compactedAt: entry.compactedAt ?? null }
      : {}),
  };
}

export async function deadLetter(
  deadletter: Collection<DeadLetterEntry, string>,
  outbox: Collection<OutboxEntry, string>,
  entry: OutboxEntry,
  reason: DeadLetterReason,
  message: string,
  code: string | null,
  now: number,
  emit: EmitHook,
  log: EventSourcedLogger,
  rowversions?: Collection<RowVersionEntry, string>,
  storedRows?: StoredRows,
): Promise<void> {
  const record: DeadLetterEntry = {
    eventId: entry.eventId,
    collectionId: entry.collectionId,
    type: entry.type,
    key: entry.key,
    payload: entry.payload,
    previous: entry.previous ?? null,
    txId: entry.txId,
    clientId: entry.clientId,
    schemaVersion: entry.schemaVersion ?? DEFAULT_EVENT_SCHEMA_VERSION,
    baseVersion: entry.baseVersion ?? null,
    timestamp: entry.timestamp,
    localSeq: entry.localSeq,
    globalSeq: entry.globalSeq ?? null,
    direction: "outbound",
    reason,
    message,
    code,
    attemptCount: entry.attemptCount,
    failedAt: now,
  };

  if (!deadletter.has(entry.eventId)) {
    await deadletter.insert(record).when("settled");
  }

  // Before the event leaves the outbox: after a crash in between, the event is
  // sent and rejected again. The other way round, the head would name an event
  // that is gone, and every later edit of the row would be refused as stale.
  if (rowversions) {
    await restoreRowVersionIfHead(
      rowversions,
      entry.collectionId,
      entry.key,
      entry.eventId,
      entry.baseVersion ?? null,
      storedRows,
    );
  }

  if (outbox.has(entry.eventId)) {
    // An edit made before the answer arrived is based on this event too.
    await runCollectionTransaction(outbox, () => {
      rebaseQueuedEvents(outbox, outbox.values(), entry.eventId, entry.baseVersion ?? null);
      outbox.delete(entry.eventId);
    });
  }

  log.warn("event dead-lettered", {
    eventId: entry.eventId,
    collectionId: entry.collectionId,
    reason,
    message,
    code,
    attemptCount: entry.attemptCount,
  });

  emit("onDeadLetter", record);
}

/** All events of one transaction, plus the JSON bytes they add to a request body. */
type TxGroup = { entries: OutboxEntry[]; bytes: number };

type Batch = { groups: TxGroup[]; count: number; bytes: number; rowIds: Set<string> };

const utf8 = new TextEncoder();

function jsonBytes(entry: OutboxEntry, sendPrevious: boolean, sendBaseVersion: boolean): number {
  return utf8.encode(JSON.stringify(toOutboundEvent(entry, sendPrevious, sendBaseVersion))).length;
}

/** Events are ordered by localSeq, so one transaction's events are adjacent. */
function groupByTransaction(
  events: ReadonlyArray<OutboxEntry>,
  measure: boolean,
  sendPrevious: boolean,
  sendBaseVersion: boolean,
): TxGroup[] {
  const groups: TxGroup[] = [];

  for (let index = 0; index < events.length;) {
    const txId = events[index]!.txId;
    const group: TxGroup = { entries: [], bytes: 0 };

    while (index < events.length && events[index]!.txId === txId) {
      const entry = events[index]!;
      group.entries.push(entry);
      // +1 for the comma (or the array bracket) separating it from its neighbour.
      if (measure) group.bytes += jsonBytes(entry, sendPrevious, sendBaseVersion) + 1;
      index++;
    }

    groups.push(group);
  }

  return groups;
}

/**
 * Packs transaction groups into batches of at most `size` events and
 * `maxBytes` of JSON, never separating events that share a `txId`: the server
 * commits each transaction atomically, which it cannot do if we deliver half
 * of one now and half later. A transaction with more than `size` events is
 * sent whole; one larger than `maxBytes` is returned in `oversized` instead.
 */
function rowIdentity(entry: OutboxEntry): string {
  return JSON.stringify([entry.collectionId, entry.key]);
}

function packBatches(
  groups: ReadonlyArray<TxGroup>,
  size: number,
  maxBytes: number | null,
): { batches: Batch[]; oversized: TxGroup[] } {
  const batches: Batch[] = [];
  const oversized: TxGroup[] = [];
  let current: Batch = { groups: [], count: 0, bytes: 1, rowIds: new Set() };

  const close = () => {
    if (current.count > 0) batches.push(current);
    current = { groups: [], count: 0, bytes: 1, rowIds: new Set() };
  };

  for (const group of groups) {
    if (maxBytes !== null && group.bytes + 1 > maxBytes) {
      oversized.push(group);
      continue;
    }

    const groupRowIds = group.entries.map(rowIdentity);
    const overlapsRow = groupRowIds.some((rowId) => current.rowIds.has(rowId));
    const overCount = current.count + group.entries.length > size;
    const overBytes = maxBytes !== null && current.bytes + group.bytes > maxBytes;
    if (current.count > 0 && (overCount || overBytes || overlapsRow)) close();

    current.groups.push(group);
    current.count += group.entries.length;
    current.bytes += group.bytes;
    for (const rowId of groupRowIds) current.rowIds.add(rowId);

    if (current.count >= size) close();
  }

  close();
  return { batches, oversized };
}

function errorFromUnknown(value: unknown): Error {
  if (value instanceof Error) return value;
  if (typeof value === "string") return new Error(value);
  return new Error("Push transport failed");
}

function isPayloadTooLarge(err: unknown): boolean {
  return typeof err === "object" && err !== null && "status" in err && err.status === 413;
}

type PostResult = {
  confirmed: PushConfirmation[];
  failed: PushFailure[];
  /** Transactions the server would not accept even when sent alone. */
  tooLarge: OutboxEntry[];
  /** Left unsent because the transport failed; `error` says why. */
  unsent: OutboxEntry[];
  error?: unknown;
};

/**
 * Posts `groups` as one request. On HTTP 413 the request is halved along
 * transaction boundaries and each half posted in turn, down to a single
 * transaction, so one oversized event cannot hold the rest hostage.
 */
async function postGroups(
  push: PushArgs["push"],
  groups: ReadonlyArray<TxGroup>,
  log: EventSourcedLogger,
  sendPrevious: boolean,
  sendBaseVersion: boolean,
  signal?: AbortSignal,
): Promise<PostResult> {
  const entries = groups.flatMap((group) => group.entries);

  try {
    throwIfAborted(signal);
    const response = normalizePushResponse(
      await withAbort(
        push(
          entries.map((entry) => toOutboundEvent(entry, sendPrevious, sendBaseVersion)),
          { signal },
        ),
        signal,
      ),
    );
    return {
      confirmed: [...response.confirmed],
      failed: [...(response.failed ?? [])],
      tooLarge: [],
      unsent: [],
    };
  } catch (err) {
    if (!isPayloadTooLarge(err)) {
      return { confirmed: [], failed: [], tooLarge: [], unsent: entries, error: err };
    }

    if (groups.length === 1) {
      log.warn("push transaction too large for the server", { events: entries.length });
      return { confirmed: [], failed: [], tooLarge: entries, unsent: [] };
    }

    const middle = Math.ceil(groups.length / 2);
    log.info("push batch hit HTTP 413, splitting", {
      groups: groups.length,
      events: entries.length,
    });

    const first = await postGroups(
      push,
      groups.slice(0, middle),
      log,
      sendPrevious,
      sendBaseVersion,
      signal,
    );
    if (first.error !== undefined) {
      const rest = groups.slice(middle).flatMap((group) => group.entries);
      return { ...first, unsent: [...first.unsent, ...rest] };
    }

    const second = await postGroups(
      push,
      groups.slice(middle),
      log,
      sendPrevious,
      sendBaseVersion,
      signal,
    );
    return {
      confirmed: [...first.confirmed, ...second.confirmed],
      failed: [...first.failed, ...second.failed],
      tooLarge: [...first.tooLarge, ...second.tooLarge],
      unsent: second.unsent,
      error: second.error,
    };
  }
}

async function deadLetterTooLarge(
  args: PushArgs,
  entries: ReadonlyArray<OutboxEntry>,
  message: string,
): Promise<number> {
  for (const entry of entries) {
    await deadLetter(
      args.deadletter,
      args.outbox,
      entry,
      "rejected",
      message,
      PAYLOAD_TOO_LARGE_ERROR_CODE,
      args.now,
      args.emit,
      args.log,
      args.rowversions,
      args.storedRows,
    );
  }
  return entries.length;
}

/**
 * Records one attempt on every event of a batch, in one write, just before the
 * batch is sent. Batches that are never sent are not charged an attempt.
 */
async function markBatchAttempted(args: PushArgs, batch: Batch): Promise<TxGroup[]> {
  const { outbox, now } = args;
  const attemptCountById = new Map<string, number>();
  const groups = batch.groups.map((group) => ({
    bytes: group.bytes,
    entries: group.entries.map((entry) => {
      const attemptCount = (entry.attemptCount ?? 0) + 1;
      attemptCountById.set(entry.eventId, attemptCount);
      // An earlier batch of this push may have been rejected, which moves the
      // base of the edits queued behind it.
      const queued = outbox.get(entry.eventId) ?? entry;
      return { ...entry, attemptCount, baseVersion: queued.baseVersion };
    }),
  }));

  // Another tab may have folded a queued row away since this push was planned.
  const queuedIds = [...attemptCountById.keys()].filter((eventId) => outbox.has(eventId));
  if (queuedIds.length > 0) {
    await outbox
      .update(queuedIds, (drafts) => {
        for (const draft of drafts) {
          draft.syncStatus = "pending";
          draft.attemptCount = attemptCountById.get(draft.eventId)!;
          draft.lastAttemptAt = now;
          draft.nextAttemptAt = null;
          draft.lastError = null;
          draft.lastErrorCode = null;
          draft.retryable = null;
        }
      })
      .when("settled");
  }

  return groups;
}

/**
 * Marks every confirmed event synced in one write, then re-applies the ones
 * that are still their row's head. Returns how many events were confirmed.
 */
async function applyConfirmations(
  args: PushArgs,
  attemptedById: ReadonlyMap<string, OutboxEntry>,
  confirmations: ReadonlyArray<PushConfirmation>,
): Promise<number> {
  const { outbox, rowversions, replayContext, log } = args;
  const globalSeqById = new Map<string, number>();
  for (const { eventId, globalSeq } of confirmations) {
    if (attemptedById.has(eventId) && outbox.has(eventId)) globalSeqById.set(eventId, globalSeq);
  }
  if (globalSeqById.size === 0) return 0;

  await outbox
    .update([...globalSeqById.keys()], (drafts) => {
      for (const draft of drafts) {
        draft.sync = true;
        draft.syncStatus = "synced";
        draft.globalSeq = globalSeqById.get(draft.eventId)!;
        draft.nextAttemptAt = null;
        draft.lastError = null;
        draft.lastErrorCode = null;
        draft.retryable = null;
      }
    })
    .when("settled");

  // Usually the local row already shows the event, because the write that
  // authored it put it there. Then only the watermark needs the server's
  // sequence number. Writing the same row again would make TanStack's browser
  // coordinator reload the whole collection for nothing.
  const isShownLocally = (entry: OutboxEntry): boolean => {
    // Memory proves nothing for a collection that is loaded on demand.
    if (args.storedRows.isOnDemand(entry.collectionId)) return false;
    const target = replayContext.targets[entry.collectionId];
    return target?.get !== undefined && rowShowsEvent(target.get(entry.key), entry);
  };
  const confirmed = [...globalSeqById.keys()].map((eventId) => attemptedById.get(eventId)!);
  const readHead = await lookUpRowVersions(rowversions, confirmed, args.storedRows);
  const confirmedHeads: RowVersionChange[] = [];
  // A remote event may have been applied while this push was in flight.
  // Re-apply the confirmed local event only when it is at least as new as the
  // row watermark, so the authoring client converges on the server's final
  // order instead of keeping the remote value.
  const confirmedEntries: OutboxEntry[] = [];
  for (const [eventId, globalSeq] of globalSeqById) {
    const entry = attemptedById.get(eventId)!;
    const { collectionId, key } = entry;
    const head = readHead(rowVersionId(collectionId, key));
    if (head?.version === eventId && isShownLocally(entry)) {
      confirmedHeads.push({ collectionId, key, version: eventId, globalSeq });
      continue;
    }
    if (head !== undefined && head.version !== eventId && head.globalSeq === null) {
      // A newer local edit was built on this event. The row keeps showing that
      // edit, but it now contains `globalSeq`, so the echo must not replay.
      const appliedGlobalSeq = Math.max(globalSeq, appliedGlobalSeqOf(head) ?? 0);
      confirmedHeads.push({ ...head, appliedGlobalSeq });
      continue;
    }
    confirmedEntries.push({ ...entry, globalSeq });
  }
  await recordRowVersions(rowversions, confirmedHeads);
  for (const { version: eventId, collectionId, key, globalSeq } of confirmedHeads) {
    if (globalSeq === null) continue;
    const { type } = attemptedById.get(eventId)!;
    args.emit("onEventApplied", { eventId, collectionId, type, key });
  }

  let index = 0;
  while (index < confirmedEntries.length) {
    const chunk = takeDistinctRows(confirmedEntries, index);
    const outcomes = await replayDistinctRows(replayContext, chunk);
    index += outcomes.length;
    const last = outcomes.at(-1);
    if (last?.status === "failed") {
      log.warn("confirmed event could not be re-applied locally", {
        eventId: chunk[outcomes.length - 1]!.eventId,
        message: last.error.message,
      });
    }
  }

  for (const [eventId, globalSeq] of globalSeqById) {
    args.emit("onEventPushed", { eventId, globalSeq });
  }
  return globalSeqById.size;
}

/**
 * Pushes due outbox events in batches limited by event count and JSON bytes.
 * Each batch's result is persisted before the next is sent, so a failure
 * part-way through keeps the progress already made instead of restarting.
 */
export async function pushOutbox(args: PushArgs): Promise<PushOutcome> {
  const {
    outbox,
    push,
    batchSize,
    maxBytes,
    now,
    log,
    outboxGate,
    sendPrevious,
    sendBaseVersion,
    signal,
  } = args;

  throwIfAborted(signal);
  const plan = await outboxGate.run(async () => {
    throwIfAborted(signal);
    const due = dueOutboxEntries(outbox, now).filter(
      (entry) => !args.excludedCollectionIds.has(entry.collectionId),
    );

    log.debug("push outbox", { dueCount: due.length, batchSize, maxBytes });

    if (due.length === 0) return null;

    // Reserve before yielding the gate. A fold that runs during the request
    // must not delete these rows: the body already on the wire is the one
    // the confirmation will apply to.
    const reservedIds = due.map((entry) => entry.eventId);
    outboxGate.reserve(reservedIds);

    const { batches, oversized } = packBatches(
      groupByTransaction(due, maxBytes !== null, sendPrevious, sendBaseVersion),
      batchSize,
      maxBytes,
    );

    return { reservedIds, dueCount: due.length, oversized, batches };
  });

  if (!plan) return { pushed: 0, deadLettered: 0 };

  let pushed = 0;
  let deadLettered = 0;

  try {
    deadLettered += await outboxGate.run(async () => {
      let count = 0;
      for (const group of plan.oversized) {
        count += await deadLetterTooLarge(
          args,
          group.entries,
          `Transaction is ${group.bytes} bytes, over maxPushBytes (${maxBytes})`,
        );
      }
      return count;
    });

    for (const batch of plan.batches) {
      throwIfAborted(signal);
      const groups = await outboxGate.run(() => markBatchAttempted(args, batch));
      const attempted = groups.flatMap((group) => group.entries);
      const attemptedById = new Map(attempted.map((entry) => [entry.eventId, entry]));
      const response = await postGroups(push, groups, log, sendPrevious, sendBaseVersion, signal);

      const stopped = await outboxGate.run(async () => {
        log.info("push batch confirmed", {
          sent: attempted.length,
          bytes: batch.bytes,
          confirmed: response.confirmed.length,
          failed: response.failed.length,
          tooLarge: response.tooLarge.length,
        });

        pushed += await applyConfirmations(args, attemptedById, response.confirmed);

        const failures: FailedEvent[] = [];
        for (const failure of response.failed) {
          const entry = attemptedById.get(failure.eventId);
          if (entry) failures.push({ entry, failure });
        }
        deadLettered += await handleFailures(args, failures);

        deadLettered += await deadLetterTooLarge(
          args,
          response.tooLarge,
          "Server rejected the transaction as too large (HTTP 413)",
        );

        if (response.error !== undefined) {
          // Transport-level failure: back off what was not acknowledged and stop.
          // Everything confirmed so far stays synced.
          deadLettered += await backoffBatch(args, response.unsent, response.error);
          const error = errorFromUnknown(response.error);
          log.warn("push stopped after transport failure", {
            message: error.message,
            pushed,
            remaining: plan.dueCount - pushed,
          });
          return { pushed, deadLettered, error };
        }

        // A retryable event must keep its position ahead of later writes for
        // the same row. Continuing would let a newer event receive a lower
        // globalSeq and then be overwritten when this one is retried.
        if (response.failed.some((failure) => failure.retryable === true)) {
          log.warn("push stopped after retryable failure to preserve row order");
          return { pushed, deadLettered };
        }

        return null;
      });

      if (stopped) return stopped;
    }

    return { pushed, deadLettered };
  } finally {
    await outboxGate.run(async () => {
      outboxGate.release(plan.reservedIds);
    });
  }
}

type FailedEvent = { entry: OutboxEntry; failure: PushFailure };

type ScheduledRetry = {
  attemptCount: number;
  message: string;
  code: string | null;
  delayMs: number;
};

/** Puts failed events back in the queue with their next attempt time, in one write. */
async function scheduleRetries(
  args: PushArgs,
  retryById: ReadonlyMap<string, ScheduledRetry>,
): Promise<void> {
  const queuedIds = [...retryById.keys()].filter((eventId) => args.outbox.has(eventId));
  if (queuedIds.length === 0) return;

  await args.outbox
    .update(queuedIds, (drafts) => {
      for (const draft of drafts) {
        const scheduled = retryById.get(draft.eventId)!;
        draft.sync = false;
        draft.syncStatus = "failed";
        draft.attemptCount = scheduled.attemptCount;
        draft.retryable = true;
        draft.lastError = scheduled.message;
        draft.lastErrorCode = scheduled.code;
        draft.nextAttemptAt = args.now + scheduled.delayMs;
      }
    })
    .when("settled");
}

/**
 * Dead-letters events that cannot succeed and schedules the rest for a retry.
 * Returns how many were dead-lettered.
 */
async function handleFailures(
  args: PushArgs,
  failures: ReadonlyArray<FailedEvent>,
): Promise<number> {
  const { outbox, deadletter, rowversions, retry, now, emit, log } = args;
  const retryById = new Map<string, ScheduledRetry>();
  let deadLettered = 0;

  for (const { entry, failure } of failures) {
    const code = failure.code ?? null;
    if (failure.retryable === true && entry.attemptCount < retry.maxAttempts) {
      const delayMs = backoffDelay(entry.attemptCount, retry);
      const { attemptCount } = entry;
      retryById.set(entry.eventId, { attemptCount, message: failure.message, code, delayMs });
      log.warn("push retry scheduled", {
        eventId: entry.eventId,
        attemptCount,
        retryInMs: delayMs,
        message: failure.message,
      });
      continue;
    }

    let reason: DeadLetterReason = "rejected";
    if (failure.retryable === true) reason = "maxAttemptsExceeded";
    else if (code === CONFLICT_ERROR_CODE) reason = "conflict";
    await deadLetter(
      deadletter,
      outbox,
      entry,
      reason,
      failure.message,
      code,
      now,
      emit,
      log,
      rowversions,
      args.storedRows,
    );
    deadLettered++;
  }

  await scheduleRetries(args, retryById);
  return deadLettered;
}

function isServerResponse(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "status" in error &&
    typeof error.status === "number"
  );
}

/** Applies retry backoff after a failed request without charging offline outages. */
async function backoffBatch(
  args: PushArgs,
  batch: ReadonlyArray<OutboxEntry>,
  err: unknown,
): Promise<number> {
  const message = err instanceof Error ? err.message : String(err);

  if (isServerResponse(err)) {
    return handleFailures(
      args,
      batch.map((entry) => ({
        entry,
        failure: { eventId: entry.eventId, message, retryable: true },
      })),
    );
  }

  // Fetch/network failures mean the server never saw the request. Undo the
  // optimistic attempt increment and keep the event retryable indefinitely.
  const retryById = new Map<string, ScheduledRetry>();
  for (const entry of batch) {
    const delayMs = backoffDelay(Math.max(1, entry.attemptCount), args.retry);
    const attemptCount = Math.max(0, entry.attemptCount - 1);
    retryById.set(entry.eventId, { attemptCount, message, code: null, delayMs });
    args.log.warn("push transport unavailable; retry budget preserved", {
      eventId: entry.eventId,
      retryInMs: delayMs,
      message,
    });
  }
  await scheduleRetries(args, retryById);
  return 0;
}
