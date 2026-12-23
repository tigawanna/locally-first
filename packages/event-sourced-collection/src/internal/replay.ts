import type { Collection } from "@tanstack/db";

import type {
  DeadLetterEntry,
  InboxEntry,
  MutationType,
  RowVersionEntry,
  SyncOptions,
  UpcastableEvent,
} from "../core/types";
import { throwIfAborted } from "./abort";
import { pendingInboxEntries } from "./collection-queries";
import { DEFAULT_EVENT_SCHEMA_VERSION, RESERVED_IDS } from "./constants";
import { runCollectionTransaction } from "./outbox-transaction";
import { deleteRowsById, lookUpRows, type RowLookup, type StoredRows } from "./stored-rows";
import type {
  AcceptMutationsCollection,
  ReplayableEvent,
  ReplayContext,
  ReplayMutation,
  ReplayOutcome,
} from "./types";

export type ReplaySummary = { applied: number; skipped: number; deadLettered: number };

export function rowVersionId(collectionId: string, key: string | number): string {
  return `${collectionId}::${String(key)}`;
}

export type RowVersionChange = {
  collectionId: string;
  key: string | number;
  version: string;
  globalSeq: number | null;
  /** Needed when `globalSeq` is null: what the row already contained. */
  appliedGlobalSeq?: number | null;
};

/** Highest server sequence that a row at this version already contains. */
export function appliedGlobalSeqOf(head: RowVersionEntry | undefined): number | null {
  return head?.appliedGlobalSeq ?? head?.globalSeq ?? null;
}

/**
 * Records the version each row is now at. Used to stamp `baseVersion` on future
 * local mutations so the server can detect writes authored against stale state.
 *
 * All rows go to disk in one transaction. A transaction per row was most of the
 * cost of a bulk insert. When a row appears twice, the last change wins.
 */
export async function recordRowVersions(
  rowversions: Collection<RowVersionEntry, string>,
  changes: ReadonlyArray<RowVersionChange>,
): Promise<void> {
  if (changes.length === 0) return;

  const latestById = new Map<string, RowVersionEntry>();
  for (const change of changes) {
    const id = rowVersionId(change.collectionId, change.key);
    const appliedGlobalSeq = change.globalSeq ?? change.appliedGlobalSeq ?? null;
    latestById.set(id, { id, ...change, appliedGlobalSeq });
  }

  // A stored row that is not in memory counts as new. The insert replaces it.
  const newRows: RowVersionEntry[] = [];
  const existingIds: string[] = [];
  for (const [id, row] of latestById) {
    if (rowversions.has(id)) existingIds.push(id);
    else newRows.push(row);
  }

  await runCollectionTransaction(rowversions, () => {
    if (newRows.length > 0) rowversions.insert(newRows);
    if (existingIds.length > 0) {
      rowversions.update(existingIds, (drafts) => {
        for (const draft of drafts) {
          const latest = latestById.get(draft.id)!;
          draft.version = latest.version;
          draft.globalSeq = latest.globalSeq;
          draft.appliedGlobalSeq = latest.appliedGlobalSeq;
        }
      });
    }
  });
}

/** Records the version of one row. See {@link recordRowVersions}. */
export function recordRowVersion(
  rowversions: Collection<RowVersionEntry, string>,
  collectionId: string,
  key: string | number,
  version: string,
  globalSeq: number | null,
): Promise<void> {
  return recordRowVersions(rowversions, [{ collectionId, key, version, globalSeq }]);
}

/** Reads the watermarks of these rows, from disk when they are not in memory. */
export function lookUpRowVersions(
  rowversions: Collection<RowVersionEntry, string>,
  rows: ReadonlyArray<{ collectionId: string; key: string | number }>,
  storedRows: StoredRows | undefined,
): Promise<RowLookup<RowVersionEntry>> {
  const ids = rows.map(({ collectionId, key }) => rowVersionId(collectionId, key));
  return lookUpRows(rowversions, ids, storedRows);
}

/**
 * Restores a predecessor only when `expectedVersion` is still the row head.
 * A newer local mutation may have been authored while the rejected event was in
 * flight; unconditional rollback would clobber that newer head.
 */
export async function restoreRowVersionIfHead(
  rowversions: Collection<RowVersionEntry, string>,
  collectionId: string,
  key: string | number,
  expectedVersion: string,
  baseVersion: string | null,
  storedRows?: StoredRows,
): Promise<void> {
  const id = rowVersionId(collectionId, key);
  const readHead = await lookUpRows(rowversions, [id], storedRows);
  const head = readHead(id);
  if (head?.version !== expectedVersion) return;
  // The server has this event after all: it came back in a pull.
  if (head.globalSeq !== null) return;

  if (baseVersion === null) {
    await deleteRowsById(rowversions, [id], storedRows);
    return;
  }

  await recordRowVersions(rowversions, [
    {
      collectionId,
      key,
      version: baseVersion,
      globalSeq: null,
      appliedGlobalSeq: appliedGlobalSeqOf(head),
    },
  ]);
}

/** True when the row already contains this event or a later one, also below a local edit. */
export function isEventAlreadyApplied(
  readHead: RowLookup<RowVersionEntry>,
  collectionId: string,
  key: string | number,
  globalSeq: number | null | undefined,
): boolean {
  if (globalSeq === null || globalSeq === undefined) return false;
  const applied = appliedGlobalSeqOf(readHead(rowVersionId(collectionId, key)));
  return applied !== null && applied >= globalSeq;
}

type PreparedReplay =
  | {
      status: "ready";
      target: AcceptMutationsCollection;
      /** What the event did. The mutation writes the whole row either way. */
      type: MutationType;
      mutation: ReplayMutation;
      event: ReplayableEvent;
    }
  | { status: "done"; outcome: ReplayOutcome };

/** Decides what replaying `event` means for this client. Writes nothing. */
function prepareReplay(
  context: ReplayContext,
  event: ReplayableEvent,
  readHead: RowLookup<RowVersionEntry>,
): PreparedReplay {
  const { targets, log } = context;
  const { eventId, collectionId } = event;

  // A reserved target can never become valid, so retrying it would wedge the
  // pipeline forever. Unknown collections can become valid after a client
  // upgrade, so those honour unknownEventHandling.
  if (RESERVED_IDS.has(collectionId)) {
    const reason = `reserved collection "${collectionId}"`;
    log.warn("replay skipped: reserved collection", {
      eventId,
      collectionId,
      type: event.type,
      key: event.key,
    });
    context.emit("onEventSkipped", { eventId, collectionId, reason });
    return { status: "done", outcome: { status: "skipped", reason } };
  }

  if (context.localOnlyIds.has(collectionId)) {
    const reason = `local-only collection "${collectionId}"`;
    log.debug("replay skipped: local-only collection", { eventId, collectionId });
    context.emit("onEventSkipped", { eventId, collectionId, reason });
    return { status: "done", outcome: { status: "skipped", reason } };
  }

  const migrated = upcast(context, event);
  if (migrated.status !== "ok") return { status: "done", outcome: migrated.outcome };

  const target = targets[collectionId];
  if (!target) {
    const outcome = unresolvable(context, event, `unknown collection "${collectionId}"`, {
      knownCollections: Object.keys(targets).filter((id) => !RESERVED_IDS.has(id)),
    });
    return { status: "done", outcome };
  }

  if (!target.utils.acceptMutations) {
    const outcome = unresolvable(
      context,
      event,
      `collection "${collectionId}" is missing acceptMutations`,
      { targetId: target.id },
    );
    return { status: "done", outcome };
  }

  if (isEventAlreadyApplied(readHead, collectionId, event.key, event.globalSeq)) {
    const reason = `event ${event.globalSeq} is older than the row watermark`;
    log.debug("replay skipped: stale event", {
      eventId,
      collectionId,
      key: event.key,
      globalSeq: event.globalSeq,
    });
    return { status: "done", outcome: { status: "skipped", reason } };
  }

  const { type, key, payload } = migrated.event;
  return {
    status: "ready",
    target,
    event,
    type,
    mutation: {
      mutationId: eventId,
      // A payload is the full row. TanStack merges an "update" into the stored
      // row, which would bring back a field that the edit had removed.
      type: type === "delete" ? "delete" : "insert",
      key,
      modified: payload,
      original: payload,
      changes: payload,
      collection: target,
    },
  };
}

type ReadyReplay = Extract<PreparedReplay, { status: "ready" }>;

/** Applies prepared events: one domain write per collection, then every row watermark. */
async function applyPrepared(
  context: ReplayContext,
  prepared: ReadonlyArray<ReadyReplay>,
): Promise<void> {
  const mutationsByTarget = new Map<AcceptMutationsCollection, ReplayMutation[]>();
  for (const { target, mutation } of prepared) {
    const mutations = mutationsByTarget.get(target) ?? [];
    mutations.push(mutation);
    mutationsByTarget.set(target, mutations);
  }

  for (const [target, mutations] of mutationsByTarget) {
    await target.utils.acceptMutations!({ mutations });
  }

  await recordRowVersions(
    context.rowversions,
    prepared.map(({ event, mutation }) => ({
      collectionId: event.collectionId,
      key: mutation.key,
      version: event.eventId,
      globalSeq: event.globalSeq ?? null,
    })),
  );

  for (const { event, type, mutation } of prepared) {
    const { key } = mutation;
    const { eventId, collectionId } = event;
    context.log.info("replay mutation accepted", { eventId, collectionId, type, key });
    context.emit("onEventApplied", { eventId, collectionId, type, key });
  }
}

export async function replayEvent(
  context: ReplayContext,
  event: ReplayableEvent,
): Promise<ReplayOutcome> {
  const readHead = await lookUpRowVersions(context.rowversions, [event], context.storedRows);
  const prepared = prepareReplay(context, event, readHead);
  if (prepared.status === "done") return prepared.outcome;

  const { eventId, collectionId } = event;
  const { type } = prepared;
  const { key } = prepared.mutation;
  context.log.debug("replay applying mutation", { eventId, collectionId, type, key });

  try {
    await prepared.target.utils.acceptMutations!({ mutations: [prepared.mutation] });
  } catch (err) {
    const error = err instanceof Error ? err : new Error(String(err));
    context.log.error("replay mutation failed", {
      eventId,
      collectionId,
      type,
      key,
      message: error.message,
    });
    // Reported rather than thrown: one unapplicable event must not be able to
    // wedge the pull pipeline behind it forever.
    return { status: "failed", error };
  }

  await recordRowVersion(context.rowversions, collectionId, key, eventId, event.globalSeq ?? null);

  context.log.info("replay mutation accepted", { eventId, collectionId, type, key });
  context.emit("onEventApplied", { eventId, collectionId, type, key });

  return { status: "applied" };
}

/** Rows replayed per transaction. Keeps one huge page from becoming one huge write. */
export const REPLAY_CHUNK_SIZE = 500;

/**
 * The longest run of events from `start` in which no row appears twice. Each
 * event then depends only on state written before the run, so the whole run can
 * be judged and written together without reordering any row's history.
 */
export function takeDistinctRows<TEvent extends ReplayableEvent>(
  events: ReadonlyArray<TEvent>,
  start: number,
): TEvent[] {
  const run: TEvent[] = [];
  const rowIds = new Set<string>();
  const eventIds = new Set<string>();
  for (let index = start; index < events.length && run.length < REPLAY_CHUNK_SIZE; index++) {
    const event = events[index]!;
    const rowId = rowVersionId(event.collectionId, event.key);
    if (rowIds.has(rowId) || eventIds.has(event.eventId)) break;
    rowIds.add(rowId);
    eventIds.add(event.eventId);
    run.push(event);
  }
  return run;
}

/**
 * Replays events for distinct rows (see {@link takeDistinctRows}) in one write
 * per collection. Returns one outcome per event attempted, in order. The list
 * is shorter than `events` when an event halted or failed: that event is the
 * last outcome, and nothing after it has been recorded as applied.
 */
export async function replayDistinctRows(
  context: ReplayContext,
  events: ReadonlyArray<ReplayableEvent>,
): Promise<ReplayOutcome[]> {
  const outcomes: ReplayOutcome[] = [];
  const ready: ReadyReplay[] = [];
  const readHead = await lookUpRowVersions(context.rowversions, events, context.storedRows);

  for (const event of events) {
    const prepared = prepareReplay(context, event, readHead);
    if (prepared.status === "done") {
      outcomes.push(prepared.outcome);
      if (prepared.outcome.status === "halted") break;
      continue;
    }
    outcomes.push({ status: "applied" });
    ready.push(prepared);
  }

  if (ready.length === 0) return outcomes;

  try {
    await applyPrepared(context, ready);
    return outcomes;
  } catch (err) {
    context.log.warn("bulk replay failed; replaying one event at a time", {
      eventCount: ready.length,
      message: err instanceof Error ? err.message : String(err),
    });
  }

  // One bad event fails the whole write. Go one by one to find it, so it can be
  // retried or dead-lettered on its own. Writing a row twice is harmless.
  const readyEvents = new Set(ready.map((item) => item.event));
  for (let index = 0; index < outcomes.length; index++) {
    const event = events[index]!;
    if (!readyEvents.has(event)) continue;
    const outcome = await replayEvent(context, event);
    outcomes[index] = outcome;
    if (outcome.status === "failed" || outcome.status === "halted") {
      return outcomes.slice(0, index + 1);
    }
  }
  return outcomes;
}

type UpcastResult =
  | { status: "ok"; event: UpcastableEvent }
  | { status: "blocked"; outcome: ReplayOutcome };

/**
 * Brings an event authored under a different schema version into the current
 * shape. Without an upcaster, older events are applied as-is (best effort) but
 * newer ones are refused, since this build cannot know what the fields mean.
 */
function upcast(context: ReplayContext, event: ReplayableEvent): UpcastResult {
  const version = event.schemaVersion ?? DEFAULT_EVENT_SCHEMA_VERSION;

  const current: UpcastableEvent = {
    eventId: event.eventId,
    collectionId: event.collectionId,
    type: event.type,
    key: event.key,
    payload: event.payload,
    previous: event.previous ?? null,
    schemaVersion: version,
  };

  if (version === context.eventSchemaVersion) {
    return { status: "ok", event: current };
  }

  if (context.upcastEvent) {
    const migrated = context.upcastEvent(current);

    if (!migrated) {
      const reason = `upcaster dropped schema version ${version}`;
      context.log.warn("replay skipped: upcaster dropped event", {
        eventId: event.eventId,
        collectionId: event.collectionId,
        schemaVersion: version,
      });
      context.emit("onEventSkipped", {
        eventId: event.eventId,
        collectionId: event.collectionId,
        reason,
      });
      return { status: "blocked", outcome: { status: "skipped", reason } };
    }

    return { status: "ok", event: migrated };
  }

  if (version > context.eventSchemaVersion) {
    return {
      status: "blocked",
      outcome: unresolvable(
        context,
        event,
        `event schema version ${version} is newer than supported version ${context.eventSchemaVersion}`,
        {},
      ),
    };
  }

  context.log.warn("replaying older event schema version without an upcaster", {
    eventId: event.eventId,
    collectionId: event.collectionId,
    schemaVersion: version,
    currentVersion: context.eventSchemaVersion,
  });

  return { status: "ok", event: current };
}

function unresolvable(
  context: ReplayContext,
  event: ReplayableEvent,
  reason: string,
  details: Record<string, unknown>,
): ReplayOutcome {
  const halt = context.unknownEventHandling === "fail";

  context.log.warn(halt ? "replay halted" : "replay skipped", {
    eventId: event.eventId,
    collectionId: event.collectionId,
    type: event.type,
    key: event.key,
    reason,
    ...details,
  });

  if (halt) return { status: "halted", reason };

  context.emit("onEventSkipped", {
    eventId: event.eventId,
    collectionId: event.collectionId,
    reason,
  });

  return { status: "skipped", reason };
}

/**
 * What to do after a replay threw: come back to it next sync, or give up and
 * park it in the dead-letter queue.
 */
export type ReplayFailureResolution = "retry" | "deadLettered";

/**
 * Records a failed replay against its inbox row and, once the attempt budget is
 * spent, moves the event to the dead-letter queue and resolves the inbox row so
 * the cursor can advance past it. Otherwise a single event the local schema
 * cannot accept blocks every event behind it, permanently.
 */
export async function handleReplayFailure(
  context: ReplayContext,
  inbox: Collection<InboxEntry, string>,
  event: ReplayableEvent,
  error: Error,
  now: number,
): Promise<ReplayFailureResolution> {
  const { deadletter, maxReplayAttempts, log } = context;
  const existing = inbox.get(event.eventId);
  const attemptCount = (existing?.attemptCount ?? 0) + 1;

  if (existing) {
    await inbox
      .update(event.eventId, (draft) => {
        draft.attemptCount = attemptCount;
        draft.lastError = error.message;
      })
      .when("settled");
  }

  if (attemptCount < maxReplayAttempts) {
    log.warn("replay failed; retrying on a later sync", {
      eventId: event.eventId,
      collectionId: event.collectionId,
      attemptCount,
      maxReplayAttempts,
      message: error.message,
    });

    return "retry";
  }

  const reason = `replay failed after ${attemptCount} attempts: ${error.message}`;

  if (!deadletter.has(event.eventId)) {
    const record: DeadLetterEntry = {
      eventId: event.eventId,
      collectionId: event.collectionId,
      type: event.type,
      key: event.key,
      payload: event.payload,
      previous: event.previous ?? null,
      txId: null,
      clientId: existing?.clientId ?? null,
      schemaVersion: event.schemaVersion ?? DEFAULT_EVENT_SCHEMA_VERSION,
      timestamp: existing?.timestamp ?? now,
      localSeq: null,
      globalSeq: event.globalSeq ?? null,
      direction: "inbound",
      reason: "replayFailed",
      message: error.message,
      code: null,
      attemptCount,
      failedAt: now,
    };

    await deadletter.insert(record).when("settled");
    context.emit("onDeadLetter", record);
  }

  if (existing) {
    await resolveInboxEntry(inbox, event.eventId, { status: "skipped", reason });
  }

  log.warn("inbound event dead-lettered", {
    eventId: event.eventId,
    collectionId: event.collectionId,
    attemptCount,
    message: error.message,
  });

  return "deadLettered";
}

type ResolvedOutcome = Extract<ReplayOutcome, { status: "applied" | "skipped" }>;

/**
 * Marks inbox rows as resolved — either applied or deliberately skipped.
 * Skipped rows still count as resolved so the pull cursor can move past them.
 */
export async function resolveInboxEntries(
  inbox: Collection<InboxEntry, string>,
  outcomeById: ReadonlyMap<string, ResolvedOutcome>,
): Promise<void> {
  if (outcomeById.size === 0) return;
  await inbox
    .update([...outcomeById.keys()], (drafts) => {
      for (const draft of drafts) {
        const outcome = outcomeById.get(draft.eventId)!;
        draft.sync = true;
        draft.skipped = outcome.status === "skipped";
        draft.skipReason = outcome.status === "skipped" ? outcome.reason : null;
      }
    })
    .when("settled");
}

/** Marks one inbox row as resolved. See {@link resolveInboxEntries}. */
export function resolveInboxEntry(
  inbox: Collection<InboxEntry, string>,
  eventId: string,
  outcome: ResolvedOutcome,
): Promise<void> {
  return resolveInboxEntries(inbox, new Map([[eventId, outcome]]));
}

/** Pairs each attempted event with its outcome, keeping only the resolved ones. */
export function resolvedOutcomes(
  events: ReadonlyArray<ReplayableEvent>,
  outcomes: ReadonlyArray<ReplayOutcome>,
): Map<string, ResolvedOutcome> {
  const outcomeById = new Map<string, ResolvedOutcome>();
  outcomes.forEach((outcome, index) => {
    if (outcome.status === "applied" || outcome.status === "skipped") {
      outcomeById.set(events[index]!.eventId, outcome);
    }
  });
  return outcomeById;
}

export async function replayInbox(
  inbox: Collection<InboxEntry, string>,
  context: ReplayContext,
  options: SyncOptions = {},
): Promise<ReplaySummary> {
  const { log } = context;

  throwIfAborted(options.signal);
  const pending = await pendingInboxEntries(inbox);

  log.info("pending inbox replay started", { pendingCount: pending.length });

  let applied = 0;
  let skipped = 0;
  let deadLettered = 0;

  let index = 0;
  while (index < pending.length) {
    throwIfAborted(options.signal);
    const chunk = takeDistinctRows(pending, index);
    const outcomes = await replayDistinctRows(context, chunk);
    index += outcomes.length;

    const resolved = resolvedOutcomes(chunk, outcomes);
    await resolveInboxEntries(inbox, resolved);
    for (const outcome of resolved.values()) {
      if (outcome.status === "applied") applied++;
      else skipped++;
    }

    const last = outcomes.at(-1);
    if (last?.status === "halted") break;
    if (last?.status === "failed") {
      const failedEntry = chunk[outcomes.length - 1]!;
      const resolution = await handleReplayFailure(
        context,
        inbox,
        failedEntry,
        last.error,
        Date.now(),
      );

      // Still retryable: stop here so events stay in order until it resolves.
      if (resolution === "retry") break;
      deadLettered++;
    }
  }

  log.info("pending inbox replay finished", { applied, skipped, deadLettered });

  return { applied, skipped, deadLettered };
}
