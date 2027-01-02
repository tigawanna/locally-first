import { applyServerEvents, type AppliedRows, type ApplyContext } from "./apply-remote";
import { type EventLogDatabase, run, type Steps } from "./database";
import type { CreateId } from "./event-ids";
import { confirmEvents, takeQueueWindow } from "./outbox";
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

export type PushContext = {
  database: EventLogDatabase;
  apply: ApplyContext;
  clientId: string;
  createId: CreateId;
  send: (
    events: ReadonlyArray<OutboundEvent>,
    options?: SyncRequestOptions,
  ) => Promise<PushResponse>;
  batchSize: number;
  retry: Required<RetryOptions>;
  sendPrevious: boolean;
  conflictDetection: boolean;
  now: () => number;
  /** Fails when another sync took over. Runs first in every transaction. */
  assertLock: () => Steps<void>;
  /** Rows that changed because the server refused a local edit of them. */
  onApplied: (rows: AppliedRows) => void;
  signal?: AbortSignal;
};

export type PushOutcome = { pushed: number; deadLettered: number; error?: Error };

type TransactionGroup = OutboxEvent[];

export function toOutboundEvent(
  event: OutboxEvent,
  options: Pick<PushContext, "sendPrevious" | "conflictDetection" | "clientId">,
): OutboundEvent {
  const outbound: OutboundEvent = {
    eventId: event.eventId,
    collectionId: event.collectionId,
    type: event.type,
    key: event.key,
    payload: event.payload,
    txId: event.txId,
    clientId: options.clientId,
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

function* moveToDeadLetters(
  event: OutboxEvent,
  reason: DeadLetterReason,
  message: string,
  code: string | null,
  now: number,
): Steps<void> {
  yield* run(
    `INSERT INTO es_deadletter(event_id, direction, reason, message, code, failed_at, attempt_count, event)
     VALUES (?, 'outbound', ?, ?, ?, ?, ?, ?)
     ON CONFLICT(event_id) DO UPDATE SET reason = excluded.reason, message = excluded.message,
       code = excluded.code, failed_at = excluded.failed_at`,
    [event.eventId, reason, message, code, now, event.attemptCount + 1, JSON.stringify(event)],
  );
  yield* run(`DELETE FROM es_outbox WHERE event_id = ?`, [event.eventId]);
  // The server never got this version, so an edit that already has its id and
  // waits behind it may not claim to build on it.
  yield* run(
    `UPDATE es_outbox SET base_version = ?
     WHERE collection_id = ? AND key = ? AND is_synced = 0 AND base_version = ?`,
    [event.baseVersion, event.collectionId, event.key, event.eventId],
  );
}

function backoffDelay(attemptCount: number, retry: Required<RetryOptions>): number {
  return Math.min(retry.maxDelayMs, retry.baseDelayMs * 2 ** Math.max(0, attemptCount - 1));
}

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

type RecordedAnswer = { pushed: number; deadLettered: number; mustStop: boolean };

/** Stores the server's answer to one request in one transaction. */
async function recordAnswer(
  context: PushContext,
  sentEvents: ReadonlyArray<OutboxEvent>,
  answer: SendResult,
): Promise<RecordedAnswer> {
  const { retry } = context;
  const now = context.now();
  const eventById = new Map(sentEvents.map((event) => [event.eventId, event]));
  const confirmed = answer.confirmed.filter(({ eventId }) => eventById.has(eventId));
  const failures = answer.failed.filter(({ eventId }) => eventById.has(eventId));
  if (httpStatusOf(answer.error) !== null) {
    // The server answered, so this counts as an attempt for what it did not confirm.
    const settled = new Set([...confirmed, ...failures, ...answer.tooLarge].map((e) => e.eventId));
    const { message } = toError(answer.error);
    for (const { eventId } of sentEvents) {
      if (!settled.has(eventId)) failures.push({ eventId, message, retryable: true });
    }
  }

  // An event the server did not mention is still pending. Sending a later event
  // of the same row first would let the older one win when it is sent again.
  const mentionedCount = confirmed.length + failures.length + answer.tooLarge.length;
  const isIncomplete = answer.error !== undefined || mentionedCount < sentEvents.length;
  const recorded: RecordedAnswer = { pushed: 0, deadLettered: 0, mustStop: false };

  function* storeAnswer(): Steps<void> {
    yield* context.assertLock();
    // The transaction can run more than once, so the counts start here.
    Object.assign(recorded, { pushed: confirmed.length, deadLettered: 0, mustStop: isIncomplete });
    yield* confirmEvents(confirmed);
    for (const failure of failures) {
      const event = eventById.get(failure.eventId)!;
      const attemptCount = event.attemptCount + 1;
      if (failure.retryable === true && attemptCount < retry.maxAttempts) {
        yield* run(
          `UPDATE es_outbox SET attempt_count = ?, next_attempt_at = ?, last_error = ?
           WHERE event_id = ?`,
          [attemptCount, now + backoffDelay(attemptCount, retry), failure.message, event.eventId],
        );
        recorded.mustStop = true;
        continue;
      }
      let reason: DeadLetterReason = "rejected";
      if (failure.retryable === true) reason = "maxAttemptsExceeded";
      else if (failure.code === CONFLICT_CODE) reason = "conflict";
      yield* moveToDeadLetters(event, reason, failure.message, failure.code ?? null, now);
      recorded.deadLettered += 1;
    }
    for (const event of answer.tooLarge) {
      const message = "The server refused this transaction as too large.";
      yield* moveToDeadLetters(event, "rejected", message, PAYLOAD_TOO_LARGE_CODE, now);
      recorded.deadLettered += 1;
    }
  }

  const applied = await applyServerEvents(context.apply, {
    before: storeAnswer,
    events: [],
    retry: "pendingLocal",
  });
  context.onApplied(applied.rows);
  return recorded;
}

/**
 * Sends everything that is due, oldest first. Edits made meanwhile are left for
 * the next time: an app that writes faster than it can send would otherwise
 * never see the end of a sync.
 */
export async function pushPending(context: PushContext): Promise<PushOutcome> {
  const outcome: PushOutcome = { pushed: 0, deadLettered: 0 };
  const blockedRows = new Set<string>();
  const [newest] = await context.database.execute<{ local_seq: number | null }>(
    `SELECT MAX(local_seq) AS local_seq FROM es_outbox`,
  );
  const upTo = newest?.local_seq ?? 0;
  let afterLocalSeq = 0;
  for (;;) {
    const queued = await context.database.transaction(function* () {
      yield* context.assertLock();
      return yield* takeQueueWindow({ after: afterLocalSeq, upTo }, context);
    });
    if (queued.length === 0) return outcome;
    afterLocalSeq = queued.at(-1)!.localSeq;
    const dueGroups = selectDueGroups(queued, blockedRows, context.now());
    for (const batch of packBatches(dueGroups, context.batchSize)) {
      const events = batch.flat();
      const answer = await sendGroups(context, batch);
      const recorded = await recordAnswer(context, events, answer);
      outcome.pushed += recorded.pushed;
      outcome.deadLettered += recorded.deadLettered;
      if (answer.error !== undefined) outcome.error = toError(answer.error);
      if (recorded.mustStop) return outcome;
      if (recorded.deadLettered > 0) {
        // Later events of the refused rows now build on another version. Read them again.
        afterLocalSeq = events.at(-1)!.localSeq;
        break;
      }
    }
  }
}
