import type { Collection } from "@tanstack/db";

import type { OutboxEntry, RowVersionEntry } from "../core/types";
import { runOutboxTransaction } from "./outbox-transaction";
import { recordRowVersion, rowVersionId, restoreRowVersionIfHead } from "./replay";
import type { AcceptMutationsCollection } from "./types";

/** Durable write-ahead record for a fold that replaces an existing outbox chain. */
export type OutboxJournalEntry = {
  id: string;
  replacement: OutboxEntry;
  replaced: OutboxEntry[];
  createdAt: number;
};

function jsonEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (typeof left !== typeof right || left === null || right === null) return false;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) {
      return false;
    }
    return left.every((value, index) => jsonEqual(value, right[index]));
  }
  if (typeof left !== "object" || typeof right !== "object") return false;

  const leftRecord = left as Record<string, unknown>;
  const rightRecord = right as Record<string, unknown>;
  const leftKeys = Object.keys(leftRecord);
  return leftKeys.every(
    (key) =>
      Object.prototype.hasOwnProperty.call(rightRecord, key) &&
      jsonEqual(leftRecord[key], rightRecord[key]),
  );
}

function wasOverwrittenByServer(
  entry: OutboxEntry,
  rowversions: Collection<RowVersionEntry, string>,
): boolean {
  const head = rowversions.get(rowVersionId(entry.collectionId, entry.key));
  return (
    head !== undefined &&
    head.globalSeq !== null &&
    head.version !== entry.eventId &&
    head.version !== entry.baseVersion
  );
}

function matchesDomainState(
  entry: OutboxEntry,
  targets: Record<string, AcceptMutationsCollection>,
  rowversions: Collection<RowVersionEntry, string>,
): boolean {
  if (wasOverwrittenByServer(entry, rowversions)) return true;
  const target = targets[entry.collectionId];
  if (!target?.get) return false;
  const current = target.get(entry.key);
  if (entry.type === "delete") return current === undefined;
  return current !== undefined && jsonEqual(entry.payload, current);
}

/** Adds the write-ahead record before an outbox chain is replaced. */
export async function journalOutboxReplacement(
  journal: Collection<OutboxJournalEntry, string>,
  replaced: readonly OutboxEntry[],
  replacement: OutboxEntry,
  now = Date.now(),
): Promise<void> {
  const id = rowVersionId(replacement.collectionId, replacement.key);
  const existing = journal.get(id);
  if (existing) {
    const merged = new Map(existing.replaced.map((entry) => [entry.eventId, entry]));
    for (const entry of replaced) merged.set(entry.eventId, entry);
    await journal
      .update(id, (draft) => {
        draft.replacement = replacement;
        draft.replaced = [...merged.values()];
        draft.createdAt = now;
      })
      .when("settled");
    return;
  }

  await journal
    .insert({
      id,
      replacement,
      replaced: [...replaced],
      createdAt: now,
    })
    .when("settled");
}

async function restoreMissing(
  outbox: Collection<OutboxEntry, string>,
  entries: readonly OutboxEntry[],
): Promise<void> {
  const missing = entries.filter((entry) => !outbox.has(entry.eventId));
  if (missing.length === 0) return;
  await runOutboxTransaction(outbox, () => {
    for (const entry of missing) outbox.insert(entry);
  });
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
}): Promise<{ recovered: number; discarded: number; journalsCompleted: number }> {
  const { journal, outbox, targets, rowversions } = input;
  let recovered = 0;
  let discarded = 0;
  let journalsCompleted = 0;

  const journals = [...journal.state.values()].sort((a, b) => a.createdAt - b.createdAt);
  for (const record of journals) {
    const replacement = outbox.get(record.replacement.eventId);
    const committed =
      replacement !== undefined && matchesDomainState(replacement, targets, rowversions);

    if (replacement && committed) {
      await runOutboxTransaction(outbox, () => {
        outbox.update(replacement.eventId, (draft) => {
          draft.syncStatus = "pending";
        });
        for (const entry of record.replaced) {
          if (!entry.sync && outbox.has(entry.eventId)) outbox.delete(entry.eventId);
        }
      });
      recovered++;
    } else {
      await restoreMissing(outbox, record.replaced);
      if (replacement) {
        await runOutboxTransaction(outbox, () => {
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
  while (true) {
    const prepared = [...outbox.state.values()].filter(
      (entry) => !entry.sync && entry.syncStatus === "prepared",
    );
    if (prepared.length === 0) break;

    const lastByRow = new Map<string, OutboxEntry>();
    for (const entry of prepared) {
      lastByRow.set(rowVersionId(entry.collectionId, entry.key), entry);
    }
    const failedTxIds = new Set(
      [...lastByRow.values()]
        .filter((entry) => !matchesDomainState(entry, targets, rowversions))
        .map((entry) => entry.txId),
    );
    if (failedTxIds.size === 0) break;

    const failed = prepared.filter((entry) => failedTxIds.has(entry.txId));
    await runOutboxTransaction(outbox, () => {
      for (const entry of failed) outbox.delete(entry.eventId);
    });
    discarded += failed.length;

    const firstByRow = new Map<string, OutboxEntry>();
    for (const entry of failed.sort((a, b) => a.localSeq - b.localSeq)) {
      const id = rowVersionId(entry.collectionId, entry.key);
      if (!firstByRow.has(id)) firstByRow.set(id, entry);
    }
    for (const [id, first] of firstByRow) {
      const head = rowversions.get(id);
      if (head && failed.some((entry) => entry.eventId === head.version)) {
        await restoreRowVersionIfHead(
          rowversions,
          first.collectionId,
          first.key,
          head.version,
          first.baseVersion,
        );
      }
    }
  }

  const prepared = [...outbox.state.values()].filter(
    (entry) => !entry.sync && entry.syncStatus === "prepared",
  );
  if (prepared.length > 0) {
    await runOutboxTransaction(outbox, () => {
      for (const entry of prepared) {
        outbox.update(entry.eventId, (draft) => {
          draft.syncStatus = "pending";
        });
      }
    });
    recovered += prepared.length;

    const lastPreparedByRow = new Map<string, OutboxEntry>();
    for (const entry of prepared) {
      lastPreparedByRow.set(rowVersionId(entry.collectionId, entry.key), entry);
    }
    for (const entry of lastPreparedByRow.values()) {
      if (rowversions.get(rowVersionId(entry.collectionId, entry.key))?.version !== entry.eventId) {
        await recordRowVersion(rowversions, entry.collectionId, entry.key, entry.eventId, null);
      }
    }
  }

  return { recovered, discarded, journalsCompleted };
}
