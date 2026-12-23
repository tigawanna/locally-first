import type { SqlExecutor, SqliteDriver } from "./driver";
import { applyReadyParkedEvents, type ApplyContext, markSynced } from "./apply-remote";
import { rowTable } from "./schema";
import { selectOutbox } from "./store";
import type {
  DeadLetterReason,
  OutboundEvent,
  OutboxEvent,
  PushFailure,
  PushResponse,
  RetryOptions,
  SyncRequestOptions,
} from "./types";

export const PAYLOAD_TOO_LARGE_CODE = "PAYLOAD_TOO_LARGE";
export const CONFLICT_CODE = "CONFLICT";
const QUEUE_WINDOW = 500;

export type PushContext = {
  driver: SqliteDriver;
  send: (
    events: ReadonlyArray<OutboundEvent>,
    options?: SyncRequestOptions,
  ) => Promise<PushResponse>;
  batchSize: number;
  retry: Required<RetryOptions>;
  sendPrevious: boolean;
  conflictDetection: boolean;
  /** Events that must not be folded into a newer one right now. */
  eventsBeingSent: Set<string>;
  now: () => number;
  /** Runs `work` in a transaction and announces the row changes it recorded. */
  commit: <TResult>(
    work: (tx: SqlExecutor, apply: ApplyContext) => Promise<TResult>,
  ) => Promise<TResult>;
  signal?: AbortSignal;
};

export type PushOutcome = { pushed: number; deadLettered: number; error?: Error };

type TransactionGroup = OutboxEvent[];

export function toOutboundEvent(
  event: OutboxEvent,
  options: Pick<PushContext, "sendPrevious" | "conflictDetection">,
): OutboundEvent {
  const outbound: OutboundEvent = {
    eventId: event.eventId,
    collectionId: event.collectionId,
    type: event.type,
    key: event.key,
    payload: event.payload,
    txId: event.txId,
    clientId: event.clientId,
    schemaVersion: event.schemaVersion,
    baseVersion: options.conflictDetection ? event.baseVersion : null,
    timestamp: event.timestamp,
  };
  if (options.sendPrevious) outbound.previous = event.previous;
  if (event.compactedAt !== null) {
    outbound.compaction = true;
    outbound.compactedAt = event.compactedAt;
  }
  return outbound;
}

function rowIdentity(event: OutboxEvent): string {
  return JSON.stringify([event.collectionId, event.key]);
}

/** Events written together are neighbours in the queue. */
function groupByTransaction(events: ReadonlyArray<OutboxEvent>): TransactionGroup[] {
  const groups: TransactionGroup[] = [];
  for (const event of events) {
    const lastGroup = groups.at(-1);
    if (lastGroup && lastGroup[0]!.txId === event.txId) lastGroup.push(event);
    else groups.push([event]);
  }
  return groups;
}

/**
 * Packs whole transactions into requests of about `size` events, and never puts
 * two events of one row in the same request.
 */
function packBatches(groups: ReadonlyArray<TransactionGroup>, size: number): TransactionGroup[][] {
  const batches: TransactionGroup[][] = [];
  let batch: TransactionGroup[] = [];
  let eventCount = 0;
  let rowsInBatch = new Set<string>();
  for (const group of groups) {
    const rows = group.map(rowIdentity);
    const isFull = eventCount + group.length > size;
    if (batch.length > 0 && (isFull || rows.some((row) => rowsInBatch.has(row)))) {
      batches.push(batch);
      batch = [];
      eventCount = 0;
      rowsInBatch = new Set();
    }
    batch.push(group);
    eventCount += group.length;
    for (const row of rows) rowsInBatch.add(row);
  }
  if (batch.length > 0) batches.push(batch);
  return batches;
}

/** The next part of the queue, ending at a transaction boundary. Marks it as being sent. */
async function readQueueWindow(
  context: PushContext,
  afterLocalSeq: number,
): Promise<OutboxEvent[]> {
  return context.driver.transaction(async (tx) => {
    const events = await selectOutbox(
      tx,
      `is_synced = 0 AND local_seq > ? ORDER BY local_seq LIMIT ?`,
      [afterLocalSeq, QUEUE_WINDOW],
    );
    const last = events.at(-1);
    if (last && events.length === QUEUE_WINDOW) {
      const rest = await selectOutbox(
        tx,
        `is_synced = 0 AND local_seq > ? AND tx_id = ? ORDER BY local_seq`,
        [last.localSeq, last.txId],
      );
      events.push(...rest);
    }
    // Only conflict checks care, and this costs a disk write.
    if (context.conflictDetection && events.length > 0) {
      await tx.execute(
        `UPDATE es_outbox SET maybe_sent = 1 WHERE is_synced = 0 AND local_seq BETWEEN ? AND ?`,
        [events[0]!.localSeq, events.at(-1)!.localSeq],
      );
    }
    for (const event of events) context.eventsBeingSent.add(event.eventId);
    return events;
  });
}

/** Drops transactions that wait for a retry, and everything that must stay behind them. */
function selectDueGroups(
  events: ReadonlyArray<OutboxEvent>,
  blockedRows: Set<string>,
  now: number,
): TransactionGroup[] {
  const dueGroups: TransactionGroup[] = [];
  for (const group of groupByTransaction(events)) {
    const rows = group.map(rowIdentity);
    const isWaiting = group.some((event) => (event.nextAttemptAt ?? 0) > now);
    if (isWaiting || rows.some((row) => blockedRows.has(row))) {
      for (const row of rows) blockedRows.add(row);
    } else {
      dueGroups.push(group);
    }
  }
  return dueGroups;
}

type SendResult = {
  confirmed: PushResponse["confirmed"][number][];
  failed: PushFailure[];
  tooLarge: OutboxEvent[];
  error?: unknown;
};

function httpStatusOf(error: unknown): number | null {
  if (typeof error !== "object" || error === null || !("status" in error)) return null;
  return typeof error.status === "number" ? error.status : null;
}

/** Sends one request. On HTTP 413 it is halved, down to a single transaction. */
async function sendGroups(
  context: PushContext,
  groups: ReadonlyArray<TransactionGroup>,
): Promise<SendResult> {
  const events = groups.flat();
  try {
    context.signal?.throwIfAborted();
    const response = await context.send(
      events.map((event) => toOutboundEvent(event, context)),
      { signal: context.signal },
    );
    return {
      confirmed: [...response.confirmed],
      failed: [...(response.failed ?? [])],
      tooLarge: [],
    };
  } catch (error) {
    if (httpStatusOf(error) !== 413) return { confirmed: [], failed: [], tooLarge: [], error };
    if (groups.length === 1) return { confirmed: [], failed: [], tooLarge: events };
    const middle = Math.ceil(groups.length / 2);
    const first = await sendGroups(context, groups.slice(0, middle));
    if (first.error !== undefined) return first;
    const second = await sendGroups(context, groups.slice(middle));
    return {
      confirmed: [...first.confirmed, ...second.confirmed],
      failed: [...first.failed, ...second.failed],
      tooLarge: [...first.tooLarge, ...second.tooLarge],
      error: second.error,
    };
  }
}

/** The server's order for confirmed events becomes the rows' watermark. */
async function raiseWatermarks(
  tx: SqlExecutor,
  confirmed: ReadonlyArray<{ event: OutboxEvent; globalSeq: number }>,
): Promise<void> {
  const newestSeqByCollection = new Map<string, Array<[OutboxEvent["key"], number]>>();
  for (const { event, globalSeq } of confirmed) {
    const pairs = newestSeqByCollection.get(event.collectionId) ?? [];
    newestSeqByCollection.set(event.collectionId, pairs);
    pairs.push([event.key, globalSeq]);
  }
  for (const [collectionId, pairs] of newestSeqByCollection) {
    const table = rowTable(collectionId);
    await tx.execute(
      `UPDATE ${table} SET global_seq = MAX(COALESCE(${table}.global_seq, 0), confirmed.global_seq)
       FROM (
         SELECT json_extract(value, '$[0]') AS key, json_extract(value, '$[1]') AS global_seq
         FROM json_each(?)
       ) AS confirmed
       WHERE ${table}.key = confirmed.key`,
      [JSON.stringify(pairs)],
    );
  }
}

async function moveToDeadLetters(
  tx: SqlExecutor,
  event: OutboxEvent,
  reason: DeadLetterReason,
  message: string,
  code: string | null,
  attemptCount: number,
  now: number,
): Promise<void> {
  await tx.execute(
    `INSERT INTO es_deadletter(event_id, direction, reason, message, code, failed_at, attempt_count, event)
     VALUES (?, 'outbound', ?, ?, ?, ?, ?, ?)
     ON CONFLICT(event_id) DO UPDATE SET reason = excluded.reason, message = excluded.message,
       code = excluded.code, failed_at = excluded.failed_at`,
    [event.eventId, reason, message, code, now, attemptCount, JSON.stringify(event)],
  );
  await tx.execute(`DELETE FROM es_outbox WHERE event_id = ?`, [event.eventId]);
  // The server never got this version, so neither the row nor an edit that is
  // already queued may claim to build on it.
  await tx.execute(
    `UPDATE es_outbox SET base_version = ?
     WHERE collection_id = ? AND key = ? AND is_synced = 0 AND base_version = ?`,
    [event.baseVersion, event.collectionId, event.key, event.eventId],
  );
  await tx.execute(
    `UPDATE ${rowTable(event.collectionId)} SET version = ? WHERE key = ? AND version = ?`,
    [event.baseVersion, event.key, event.eventId],
  );
}

function backoffDelay(attemptCount: number, retry: Required<RetryOptions>): number {
  return Math.min(retry.maxDelayMs, retry.baseDelayMs * 2 ** Math.max(0, attemptCount - 1));
}

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

/** Stores the server's answer to one request in one transaction. */
async function recordAnswer(
  context: PushContext,
  sentEvents: ReadonlyArray<OutboxEvent>,
  answer: SendResult,
): Promise<{ pushed: number; deadLettered: number; mustStop: boolean }> {
  const { retry } = context;
  const now = context.now();
  const eventById = new Map(sentEvents.map((event) => [event.eventId, event]));
  const confirmed: Array<{ event: OutboxEvent; globalSeq: number }> = [];
  for (const { eventId, globalSeq } of answer.confirmed) {
    const event = eventById.get(eventId);
    if (event) confirmed.push({ event, globalSeq });
  }

  const failures = answer.failed.filter((failure) => eventById.has(failure.eventId));
  const status = httpStatusOf(answer.error);
  if (status !== null) {
    // The server answered, so this counts as an attempt for what it did not confirm.
    const settled = new Set(confirmed.map(({ event }) => event.eventId));
    for (const failure of failures) settled.add(failure.eventId);
    for (const event of answer.tooLarge) settled.add(event.eventId);
    for (const event of sentEvents) {
      if (settled.has(event.eventId)) continue;
      const { message } = toError(answer.error);
      failures.push({ eventId: event.eventId, message, retryable: true });
    }
  }

  let deadLettered = 0;
  // An event the server did not mention is still pending. Sending a later event
  // of the same row first would let the older one win when it is sent again.
  const mentionedCount = confirmed.length + failures.length + answer.tooLarge.length;
  let mustStop = answer.error !== undefined || mentionedCount < sentEvents.length;
  await context.commit(async (tx, apply) => {
    if (confirmed.length > 0) {
      await markSynced(
        tx,
        confirmed.map(({ event, globalSeq }) => ({ eventId: event.eventId, globalSeq })),
      );
      await raiseWatermarks(tx, confirmed);
    }
    for (const failure of failures) {
      const event = eventById.get(failure.eventId)!;
      const attemptCount = event.attemptCount + 1;
      if (failure.retryable === true && attemptCount < retry.maxAttempts) {
        await tx.execute(
          // `maybe_sent` stays: a 502 or 504 can come after the server stored it.
          `UPDATE es_outbox SET attempt_count = ?, next_attempt_at = ?, last_error = ?
           WHERE event_id = ?`,
          [attemptCount, now + backoffDelay(attemptCount, retry), failure.message, event.eventId],
        );
        mustStop = true;
        continue;
      }
      let reason: DeadLetterReason = "rejected";
      if (failure.retryable === true) reason = "maxAttemptsExceeded";
      else if (failure.code === CONFLICT_CODE) reason = "conflict";
      await moveToDeadLetters(
        tx,
        event,
        reason,
        failure.message,
        failure.code ?? null,
        attemptCount,
        now,
      );
      deadLettered += 1;
    }
    for (const event of answer.tooLarge) {
      await moveToDeadLetters(
        tx,
        event,
        "rejected",
        "The server refused this transaction as too large.",
        PAYLOAD_TOO_LARGE_CODE,
        event.attemptCount + 1,
        now,
      );
      deadLettered += 1;
    }
    await applyReadyParkedEvents(tx, apply, "pendingLocal");
  });
  return { pushed: confirmed.length, deadLettered, mustStop };
}

/** Sends everything that is due, oldest first. */
export async function pushPending(context: PushContext): Promise<PushOutcome> {
  const outcome: PushOutcome = { pushed: 0, deadLettered: 0 };
  const blockedRows = new Set<string>();
  let afterLocalSeq = 0;
  try {
    for (;;) {
      const queued = await readQueueWindow(context, afterLocalSeq);
      if (queued.length === 0) return outcome;
      afterLocalSeq = queued.at(-1)!.localSeq;
      const dueGroups = selectDueGroups(queued, blockedRows, context.now());
      for (const batch of packBatches(dueGroups, context.batchSize)) {
        const events = batch.flat();
        const answer = await sendGroups(context, batch);
        const recorded = await recordAnswer(context, events, answer);
        outcome.pushed += recorded.pushed;
        outcome.deadLettered += recorded.deadLettered;
        for (const event of events) context.eventsBeingSent.delete(event.eventId);
        if (answer.error !== undefined) outcome.error = toError(answer.error);
        if (recorded.mustStop) return outcome;
        if (recorded.deadLettered > 0) {
          // Later events of the refused rows now build on another version. Read them again.
          afterLocalSeq = events.at(-1)!.localSeq;
          break;
        }
      }
      for (const event of queued) context.eventsBeingSent.delete(event.eventId);
    }
  } finally {
    context.eventsBeingSent.clear();
  }
}
