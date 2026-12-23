import type { Collection } from "@tanstack/db";

import type { OutboxEntry, RowVersionEntry } from "../core/types";
import { preparedOutboxEntries, unsyncedOutboxEntries } from "./collection-queries";
import { rowShowsEvent } from "./json-equal";
import { runCollectionTransaction } from "./outbox-transaction";
import {
  appliedGlobalSeqOf,
  lookUpRowVersions,
  recordRowVersions,
  rowVersionId,
  type RowVersionChange,
} from "./replay";
import { deleteRowsById, type RowLookup, type StoredRows } from "./stored-rows";
import type { AcceptMutationsCollection } from "./types";

/** Durable write-ahead record for a fold that replaces an existing outbox chain. */
export type OutboxJournalEntry = {
  id: string;
  replacement: OutboxEntry;
  replaced: OutboxEntry[];
  createdAt: number;
};

/**
 * True when another device's event replaced the row after this edit. `foldedIds`
 * are the events folded into this one: when the server sent one of those back,
 * it is this device's own earlier edit and overwrote nothing.
 */
function wasOverwrittenByServer(
  entry: OutboxEntry,
  readHead: RowLookup<RowVersionEntry>,
  foldedIds?: ReadonlySet<string>,
): boolean {
  const head = readHead(rowVersionId(entry.collectionId, entry.key));
  return (
    head !== undefined &&
    head.globalSeq !== null &&
    head.version !== entry.eventId &&
    head.version !== entry.baseVersion &&
    !foldedIds?.has(head.version)
  );
}

/** Current domain row of an outbox event, or `undefined` when it really does not exist. */
type ReadDomainRow = (entry: OutboxEntry) => Record<string, unknown> | undefined;

/**
 * Looks rows up in memory, except for on-demand collections: there a row that
 * is not loaded would look deleted and its event would be thrown away, so the
 * rows of all `entries` are read from disk first.
 */
async function prepareDomainRows(
  entries: ReadonlyArray<OutboxEntry>,
  targets: Record<string, AcceptMutationsCollection>,
  storedRows: StoredRows | undefined,
): Promise<ReadDomainRow> {
  const keysByCollection = new Map<string, Set<string | number>>();
  for (const { collectionId, key } of entries) {
    if (!storedRows?.isOnDemand(collectionId)) continue;
    const keys = keysByCollection.get(collectionId) ?? new Set<string | number>();
    keys.add(key);
    keysByCollection.set(collectionId, keys);
  }

  const storedByCollection = new Map<string, Map<string | number, Record<string, unknown>>>();
  if (storedRows && keysByCollection.size > 0) {
    await storedRows.waitForWrites();
    for (const [collectionId, keys] of keysByCollection) {
      storedByCollection.set(collectionId, await storedRows.readRows(collectionId, [...keys]));
    }
  }

  return ({ collectionId, key }) => {
    const stored = storedByCollection.get(collectionId);
    if (stored) return stored.get(key);
    return targets[collectionId]?.get?.(key);
  };
}

function matchesDomainState(
  entry: OutboxEntry,
  targets: Record<string, AcceptMutationsCollection>,
  readHead: RowLookup<RowVersionEntry>,
  readDomainRow: ReadDomainRow,
  foldedIds?: ReadonlySet<string>,
): boolean {
  if (wasOverwrittenByServer(entry, readHead, foldedIds)) return true;
  if (!targets[entry.collectionId]?.get) return false;
  return rowShowsEvent(readDomainRow(entry), entry);
}

/**
 * Adds the write-ahead records before outbox chains are replaced, one record
 * per row, all in one transaction. Each row may appear once.
 */
export async function journalOutboxReplacements(
  journal: Collection<OutboxJournalEntry, string>,
  replacements: ReadonlyArray<{ replaced: readonly OutboxEntry[]; replacement: OutboxEntry }>,
  now = Date.now(),
): Promise<void> {
  if (replacements.length === 0) return;

  const newRecords: OutboxJournalEntry[] = [];
  const updatedById = new Map<string, OutboxJournalEntry>();
  for (const { replaced, replacement } of replacements) {
    const id = rowVersionId(replacement.collectionId, replacement.key);
    const existing = journal.get(id);
    if (!existing) {
      newRecords.push({ id, replacement, replaced: [...replaced], createdAt: now });
      continue;
    }
    if (!replaced.some((entry) => entry.eventId === existing.replacement.eventId)) {
      // The earlier fold stays in the outbox as an event of its own.
      updatedById.set(id, { id, replacement, replaced: [...replaced], createdAt: now });
      continue;
    }
    const merged = new Map(existing.replaced.map((entry) => [entry.eventId, entry]));
    for (const entry of replaced) merged.set(entry.eventId, entry);
    updatedById.set(id, { id, replacement, replaced: [...merged.values()], createdAt: now });
  }

  await runCollectionTransaction(journal, () => {
    if (newRecords.length > 0) journal.insert(newRecords);
    if (updatedById.size > 0) {
      journal.update([...updatedById.keys()], (drafts) => {
        for (const draft of drafts) Object.assign(draft, updatedById.get(draft.id)!);
      });
    }
  });
}

/**
 * What was queued just before the last fold. When a fold was folded again, the
 * record holds the parts of both. The parts of the first one must stay away:
 * the server would get the same edits twice.
 */
function queuedBeforeLastFold(
  record: OutboxJournalEntry,
  readDomainRow: ReadDomainRow,
): OutboxEntry[] {
  const { replaced } = record;
  const row = readDomainRow(record.replacement);
  let lastShown = replaced.length - 1;
  while (lastShown >= 0 && !rowShowsEvent(row, replaced[lastShown]!)) lastShown--;
  // The row shows none of them when another device's edit replaced it.
  if (lastShown < 0) lastShown = replaced.length - 1;
  while (lastShown > 0 && !replaced[lastShown]!.compaction) lastShown--;
  return replaced.slice(lastShown);
}

async function restoreMissing(
  outbox: Collection<OutboxEntry, string>,
  entries: readonly OutboxEntry[],
): Promise<void> {
  const missing = entries.filter((entry) => !outbox.has(entry.eventId));
  if (missing.length === 0) return;
  await runCollectionTransaction(outbox, () => {
    outbox.insert(missing);
  });
}

function queuedEventsPerRow(outbox: Collection<OutboxEntry, string>): Map<string, OutboxEntry[]> {
  const eventsByRow = new Map<string, OutboxEntry[]>();
  for (const entry of unsyncedOutboxEntries(outbox)) {
    const id = rowVersionId(entry.collectionId, entry.key);
    const events = eventsByRow.get(id) ?? [];
    events.push(entry);
    eventsByRow.set(id, events);
  }
  return eventsByRow;
}

/** For each row, the newest queued event whose domain write is known to have happened. */
function lastConfirmedLocalSeqs(outbox: Collection<OutboxEntry, string>): Map<string, number> {
  const lastSeqByRow = new Map<string, number>();
  for (const entry of unsyncedOutboxEntries(outbox)) {
    if (entry.syncStatus === "prepared") continue;
    const id = rowVersionId(entry.collectionId, entry.key);
    lastSeqByRow.set(id, Math.max(entry.localSeq, lastSeqByRow.get(id) ?? -1));
  }
  return lastSeqByRow;
}

/**
 * A row with queued edits shows the newest of them, so its version must name
 * that event. A crash can come between the write to the outbox and the write of
 * the version. The next edit would then be based on an event that is gone, and
 * a server with conflict detection would refuse it.
 */
async function pointHeadsAtQueuedEdits(
  outbox: Collection<OutboxEntry, string>,
  rowversions: Collection<RowVersionEntry, string>,
  recovered: ReadonlyArray<OutboxEntry>,
  storedRows: StoredRows | undefined,
): Promise<void> {
  const newestQueued = [...queuedEventsPerRow(outbox).values()].map((events) =>
    events.reduce((newest, entry) => (entry.localSeq > newest.localSeq ? entry : newest)),
  );
  if (newestQueued.length === 0) return;

  const recoveredIds = new Set(recovered.map((entry) => entry.eventId));
  const readHead = await lookUpRowVersions(rowversions, newestQueued, storedRows);
  const staleHeads: RowVersionChange[] = [];
  for (const { collectionId, key, eventId } of newestQueued) {
    const head = readHead(rowVersionId(collectionId, key));
    if (head?.version === eventId) continue;
    // Another device's event may cover a queued edit. That is not a crash.
    const isServerVersion = head !== undefined && head.globalSeq !== null;
    if (isServerVersion && !recoveredIds.has(eventId)) continue;
    const appliedGlobalSeq = appliedGlobalSeqOf(head);
    staleHeads.push({ collectionId, key, version: eventId, globalSeq: null, appliedGlobalSeq });
  }
  await recordRowVersions(rowversions, staleHeads);
}

/**
 * Reconciles prepared outbox rows with materialized domain state and finishes
 * or rolls back journaled folds. Safe to run repeatedly after a crash.
 */
export async function recoverOutbox(input: {
  journal: Collection<OutboxJournalEntry, string>;
  outbox: Collection<OutboxEntry, string>;
  targets: Record<string, AcceptMutationsCollection>;
  rowversions: Collection<RowVersionEntry, string>;
  /** Needed when some collections are loaded on demand. */
  storedRows?: StoredRows;
}): Promise<{ recovered: number; discarded: number; journalsCompleted: number }> {
  const { journal, outbox, targets, rowversions, storedRows } = input;
  let recovered = 0;
  let discarded = 0;
  let journalsCompleted = 0;

  const journals = [...journal.state.values()].sort((a, b) => a.createdAt - b.createdAt);
  // Recovery never writes domain rows, so one read covers every step below.
  const unconfirmed = [
    ...journals.map((record) => record.replacement),
    ...preparedOutboxEntries(outbox),
  ];
  const readDomainRow = await prepareDomainRows(unconfirmed, targets, storedRows);
  let readHead = await lookUpRowVersions(rowversions, unconfirmed, storedRows);
  const queuedByRow =
    journals.length > 0 ? queuedEventsPerRow(outbox) : new Map<string, OutboxEntry[]>();
  for (const record of journals) {
    const replacement = outbox.get(record.replacement.eventId);
    const foldedIds = new Set(record.replaced.map((entry) => entry.eventId));
    // The row may show a later edit by now. That edit was made on top of the
    // folded one, so the folded one happened too.
    const committed =
      replacement !== undefined &&
      (queuedByRow.get(record.id) ?? []).some(
        (entry) =>
          entry.localSeq >= replacement.localSeq &&
          matchesDomainState(entry, targets, readHead, readDomainRow, foldedIds),
      );

    if (replacement && committed) {
      await runCollectionTransaction(outbox, () => {
        outbox.update(replacement.eventId, (draft) => {
          draft.syncStatus = "pending";
        });
        const leftovers = record.replaced.filter(
          (entry) => !entry.sync && outbox.has(entry.eventId),
        );
        if (leftovers.length > 0) outbox.delete(leftovers.map((entry) => entry.eventId));
      });
      recovered++;
    } else {
      await restoreMissing(outbox, queuedBeforeLastFold(record, readDomainRow));
      if (replacement) {
        await runCollectionTransaction(outbox, () => {
          outbox.delete(replacement.eventId);
        });
      }
      discarded++;
    }

    await journal.delete(record.id).when("settled");
    journalsCompleted++;
  }

  // A later successful mutation can make an earlier prepared payload differ
  // from current state. Discard only transactions that contain the *latest*
  // prepared event for a row and still do not match the materialized state,
  // then repeat so rolled-back tails expose their predecessors.
  const lastConfirmedSeqByRow = lastConfirmedLocalSeqs(outbox);
  while (true) {
    const prepared = preparedOutboxEntries(outbox);
    if (prepared.length === 0) break;

    const lastByRow = new Map<string, OutboxEntry>();
    for (const entry of prepared) {
      lastByRow.set(rowVersionId(entry.collectionId, entry.key), entry);
    }
    const failedTxIds = new Set(
      [...lastByRow]
        .filter(([id, entry]) => {
          // The row shows a later edit that did happen, so it cannot be
          // compared with this one.
          if ((lastConfirmedSeqByRow.get(id) ?? -1) > entry.localSeq) return false;
          return !matchesDomainState(entry, targets, readHead, readDomainRow);
        })
        .map(([, entry]) => entry.txId),
    );
    if (failedTxIds.size === 0) break;

    const failed = prepared.filter((entry) => failedTxIds.has(entry.txId));
    await runCollectionTransaction(outbox, () => {
      outbox.delete(failed.map((entry) => entry.eventId));
    });
    discarded += failed.length;

    const firstByRow = new Map<string, OutboxEntry>();
    for (const entry of failed.sort((a, b) => a.localSeq - b.localSeq)) {
      const id = rowVersionId(entry.collectionId, entry.key);
      if (!firstByRow.has(id)) firstByRow.set(id, entry);
    }
    const failedEventIds = new Set(failed.map((entry) => entry.eventId));
    const headsToDelete: string[] = [];
    const headsToRestore: RowVersionChange[] = [];
    for (const [id, first] of firstByRow) {
      const head = readHead(id);
      if (!head || !failedEventIds.has(head.version)) continue;
      const { collectionId, key } = first;
      const baseVersion = first.baseVersion ?? null;
      if (baseVersion === null) headsToDelete.push(id);
      else {
        const appliedGlobalSeq = appliedGlobalSeqOf(head);
        const version = baseVersion;
        headsToRestore.push({ collectionId, key, version, globalSeq: null, appliedGlobalSeq });
      }
    }
    await deleteRowsById(rowversions, headsToDelete, storedRows);
    await recordRowVersions(rowversions, headsToRestore);
    readHead = await lookUpRowVersions(rowversions, unconfirmed, storedRows);
  }

  const prepared = preparedOutboxEntries(outbox);
  if (prepared.length > 0) {
    await runCollectionTransaction(outbox, () => {
      // One call for all rows: each call recomputes every pending mutation in
      // the transaction, so one call per row takes minutes after a big import.
      outbox.update(
        prepared.map((entry) => entry.eventId),
        (drafts) => {
          for (const draft of drafts) draft.syncStatus = "pending";
        },
      );
    });
    recovered += prepared.length;
  }

  await pointHeadsAtQueuedEdits(outbox, rowversions, prepared, storedRows);

  return { recovered, discarded, journalsCompleted };
}
