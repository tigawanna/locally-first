import type { NormalizedSyncTransport } from "../core/sync";
import type { EventSourcedLogger } from "../utils/logger";
import type { EmitHook } from "./hooks";
import { CONFLICT_ERROR_CODE } from "./constants";
import { removeRejectedVersion } from "./row-versions";
import type {
  DeadLetterReason,
  DeadLetterRow,
  DrizzleAdapter,
  OutboxRow,
  ResolvedRetryConfig,
} from "./types";
import type { OutboundEvent, PushFailure, PushResponse } from "../core/sync";

export type PushOutcome = {
  pushed: number;
  deadLettered: number;
  error?: Error;
};

export type PushArgs = {
  adapter: DrizzleAdapter;
  push: NonNullable<NormalizedSyncTransport["push"]>;
  clientId: string;
  batchSize: number;
  retry: ResolvedRetryConfig;
  now: number;
  emit: EmitHook;
  log: EventSourcedLogger;
  conflictDetection?: boolean;
};

/** One push pass. `due` holds every event it is going to send. */
type PushRun = PushArgs & { due: readonly OutboxRow[] };

/**
 * Exponential backoff: doubles from baseDelayMs, capped at maxDelayMs.
 */
export function backoffDelay(attemptCount: number, retry: ResolvedRetryConfig): number {
  const exponent = Math.max(0, attemptCount - 1);
  const raw = retry.baseDelayMs * 2 ** exponent;
  return Math.min(retry.maxDelayMs, raw);
}

function toOutboundEvent(entry: OutboxRow): OutboundEvent {
  return {
    eventId: entry.eventId,
    collectionId: entry.collectionId,
    type: entry.type,
    key: entry.key,
    payload: entry.payload,
    previous: entry.previous ?? null,
    txId: entry.txId,
    clientId: entry.clientId,
    schemaVersion: entry.schemaVersion,
    baseVersion: entry.baseVersion ?? null,
    timestamp: entry.timestamp,
  };
}

function rowIdentity(entry: OutboxRow): string {
  return JSON.stringify([entry.collectionId, entry.key]);
}

/**
 * Splits events into batches without splitting a txId across requests.
 * With `splitSameRow`, two transactions that edit the same row go in separate
 * requests: if the first is rejected, the second needs a new `baseVersion`
 * before it is sent.
 */
function batchByTransaction(
  events: OutboxRow[],
  size: number,
  splitSameRow: boolean,
): OutboxRow[][] {
  const batches: OutboxRow[][] = [];
  let current: OutboxRow[] = [];

  for (let index = 0; index < events.length;) {
    const txId = events[index]!.txId;
    const group: OutboxRow[] = [];

    while (index < events.length && events[index]!.txId === txId) {
      group.push(events[index]!);
      index++;
    }

    let mustSplit = current.length + group.length > size;
    if (splitSameRow && !mustSplit) {
      const currentRows = new Set(current.map(rowIdentity));
      mustSplit = group.some((entry) => currentRows.has(rowIdentity(entry)));
    }
    if (current.length > 0 && mustSplit) {
      batches.push(current);
      current = [];
    }

    current.push(...group);

    if (current.length >= size) {
      batches.push(current);
      current = [];
    }
  }

  if (current.length > 0) batches.push(current);
  return batches;
}

function normalizePushResponse(
  response: PushResponse | ReadonlyArray<{ eventId: string; globalSeq: number }>,
): PushResponse {
  if (Array.isArray(response)) {
    return { confirmed: response };
  }
  return {
    confirmed: (response as PushResponse).confirmed,
    failed: (response as PushResponse).failed,
  };
}

async function deadLetter(
  run: PushRun,
  entry: OutboxRow,
  reason: DeadLetterReason,
  message: string,
  code: string | null,
): Promise<void> {
  const { adapter, now, emit, log } = run;
  const record: DeadLetterRow = {
    eventId: entry.eventId,
    collectionId: entry.collectionId,
    type: entry.type,
    key: entry.key,
    payload: entry.payload,
    previous: entry.previous,
    txId: entry.txId,
    clientId: entry.clientId,
    schemaVersion: entry.schemaVersion,
    timestamp: entry.timestamp,
    localSeq: entry.localSeq,
    globalSeq: entry.globalSeq,
    direction: "outbound",
    reason,
    message,
    code,
    attemptCount: entry.attemptCount,
    failedAt: now,
  };

  await adapter.insertDeadLetter(record);
  await adapter.deleteOutboxRow(entry.eventId);
  if (run.conflictDetection) await removeRejectedVersion(adapter, entry, run.due);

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

async function handleFailure(
  run: PushRun,
  entry: OutboxRow,
  failure: PushFailure,
): Promise<number> {
  const { adapter, retry, now, log } = run;
  const code = failure.code ?? null;

  // Non-retryable → dead-letter immediately.
  if (failure.retryable !== true) {
    const reason: DeadLetterReason = code === CONFLICT_ERROR_CODE ? "conflict" : "rejected";
    await deadLetter(run, entry, reason, failure.message, code);
    return 1;
  }

  // Retry budget exhausted → dead-letter.
  if (entry.attemptCount >= retry.maxAttempts) {
    await deadLetter(run, entry, "maxAttemptsExceeded", failure.message, code);
    return 1;
  }

  // Schedule retry with backoff.
  const delay = backoffDelay(entry.attemptCount, retry);
  await adapter.updateOutbox(entry.eventId, {
    sync: false,
    syncStatus: "failed",
    retryable: true,
    lastError: failure.message,
    lastErrorCode: code,
    nextAttemptAt: now + delay,
  });

  log.warn("push retry scheduled", {
    eventId: entry.eventId,
    attemptCount: entry.attemptCount,
    retryInMs: delay,
    message: failure.message,
  });

  return 0;
}

async function backoffBatch(run: PushRun, batch: OutboxRow[], err: unknown): Promise<number> {
  const { adapter, retry, now } = run;
  let deadLettered = 0;

  for (const entry of batch) {
    if (entry.attemptCount >= retry.maxAttempts) {
      const error = err instanceof Error ? err : new Error(String(err));
      await deadLetter(run, entry, "maxAttemptsExceeded", error.message, null);
      deadLettered++;
    } else {
      const delay = backoffDelay(entry.attemptCount, retry);
      await adapter.updateOutbox(entry.eventId, {
        sync: false,
        syncStatus: "failed",
        retryable: true,
        lastError: err instanceof Error ? err.message : String(err),
        lastErrorCode: null,
        nextAttemptAt: now + delay,
      });
    }
  }

  return deadLettered;
}

/**
 * Pushes due outbox events in transaction-aware batches.
 * Each batch's result is persisted before the next is sent.
 */
export async function pushOutbox(args: PushArgs): Promise<PushOutcome> {
  const { adapter, push, batchSize, now, log } = args;

  const due = await adapter.queryDueOutbox(now);
  for (const entry of due) {
    // The 0.0.1 tables had no columns for these, so its events lack them.
    if (!entry.txId) entry.txId = entry.eventId;
    if (!entry.clientId) entry.clientId = args.clientId;
  }

  log.debug("push outbox", { dueCount: due.length, batchSize });

  if (due.length === 0) return { pushed: 0, deadLettered: 0 };

  const run: PushRun = { ...args, due };
  let pushed = 0;
  let deadLettered = 0;

  for (const batch of batchByTransaction(due, batchSize, args.conflictDetection === true)) {
    // Mark as pending + increment attempt count.
    for (const entry of batch) {
      const attemptCount = (entry.attemptCount ?? 0) + 1;
      await adapter.updateOutbox(entry.eventId, {
        syncStatus: "pending",
        attemptCount,
        lastAttemptAt: now,
        nextAttemptAt: null,
        lastError: null,
        lastErrorCode: null,
        retryable: null,
      });
      entry.attemptCount = attemptCount;
    }

    let response: PushResponse;
    try {
      response = normalizePushResponse(await push(batch.map(toOutboundEvent)));
    } catch (err) {
      deadLettered += await backoffBatch(run, batch, err);
      const error = err instanceof Error ? err : new Error(String(err));
      log.warn("push stopped after transport failure", {
        message: error.message,
        pushed,
        remaining: due.length - pushed,
      });
      return { pushed, deadLettered, error };
    }

    log.info("push batch confirmed", {
      sent: batch.length,
      confirmed: response.confirmed.length,
      failed: response.failed?.length ?? 0,
    });

    for (const confirmation of response.confirmed) {
      await adapter.markOutboxSynced(confirmation.eventId, confirmation.globalSeq);
      pushed++;
      args.emit("onEventPushed", {
        eventId: confirmation.eventId,
        globalSeq: confirmation.globalSeq,
      });
    }

    const byId = new Map(batch.map((entry) => [entry.eventId, entry]));
    for (const failure of response.failed ?? []) {
      const entry = byId.get(failure.eventId);
      if (!entry) continue;
      deadLettered += await handleFailure(run, entry, failure);
    }
  }

  return { pushed, deadLettered };
}
