import type { Collection } from "@tanstack/db";

import {
  allocateLocalSeq,
  anchorFoldedEvent,
  countEventsByTxId,
  eventsAfterLastDelete,
  foldableTail,
  mayBeOnServer,
  foldedOutboxBody,
  unpushedOutboxEventsForKey,
  unpushedOutboxEventsForKeys,
} from "../../internal/compact-outbox";
import type { EmitHook } from "../../internal/hooks";
import type { OutboxWriteGate } from "../../internal/outbox-gate";
import { journalOutboxReplacements, type OutboxJournalEntry } from "../../internal/outbox-recovery";
import { runCollectionTransaction } from "../../internal/outbox-transaction";
import type { StoredRows } from "../../internal/stored-rows";
import type { MutationHookParams } from "../../internal/types";
import {
  appliedGlobalSeqOf,
  lookUpRowVersions,
  recordRowVersions,
  rowVersionId,
} from "../../internal/replay";
import type { EventSourcedLogger } from "../../utils/logger";
import { generateEventId } from "../../utils/uuid";
import type { MutationType, OutboxEntry, RowVersionEntry } from "../types";
import { RowAlreadyExistsError } from "./errors";
import { buildUnsyncedOutboxEntry } from "./outbox-entry";
import type { ClientIdRef, SeqCounter } from "./refs";

export type MutationContext = {
  outbox: Collection<OutboxEntry, string>;
  journal: Collection<OutboxJournalEntry, string>;
  rowversions: Collection<RowVersionEntry, string>;
  collectionId: string;
  type: MutationType;
  seq: SeqCounter;
  clientId: ClientIdRef;
  eventSchemaVersion: number;
  conflictDetection: boolean;
  compactOnWrite: boolean;
  outboxGate: OutboxWriteGate;
  storedRows: StoredRows;
  emit: EmitHook;
  log: EventSourcedLogger;
};

/** Handler for `localOnly` collections: persist locally, author no event. */
export async function noOutboxHook(): Promise<void> {}

/**
 * For on-demand collections. Records the write until it is on disk, and refuses
 * an insert whose key is already stored: TanStack only sees loaded rows, so it
 * would accept the insert and silently overwrite the stored row.
 */
async function guardOnDemandWrite(
  storedRows: StoredRows,
  collectionId: string,
  type: MutationType,
  params: MutationHookParams,
): Promise<void> {
  if (!storedRows.isOnDemand(collectionId)) return;
  if (type === "insert") {
    // A delete of the same key may still be on its way to disk.
    await storedRows.waitForWrites();
    const keys = params.transaction.mutations.map((rowChange) => rowChange.key);
    const [existingKey] = (await storedRows.readRows(collectionId, keys)).keys();
    if (existingKey !== undefined) throw new RowAlreadyExistsError(collectionId, existingKey);
  }
  storedRows.trackWrite(params.transaction.when("settled"));
}

/** Hook for a `localOnly` collection that is loaded on demand. */
export function createLocalOnlyOnDemandHook(
  context: Pick<MutationContext, "storedRows" | "collectionId" | "type" | "outboxGate">,
) {
  const { storedRows, collectionId, type, outboxGate } = context;
  return (params: MutationHookParams): Promise<void> =>
    outboxGate.run(() => guardOnDemandWrite(storedRows, collectionId, type, params));
}

type StagedOutboxWrite = {
  deletes: OutboxEntry[];
  entry: OutboxEntry;
};

/** Collection `onInsert` / `onUpdate` / `onDelete` hook that writes one outbox event per mutation. */
export function createMutationHook(context: MutationContext) {
  const {
    outbox,
    journal,
    rowversions,
    collectionId,
    type,
    seq,
    clientId,
    eventSchemaVersion,
    compactOnWrite,
    conflictDetection,
    outboxGate,
    storedRows,
    emit,
    log,
  } = context;

  /** Unpushed events of every row in this edit, oldest first. */
  async function readUnpushedEvents(
    rowKeys: ReadonlyArray<string | number>,
  ): Promise<ReadonlyMap<string | number, OutboxEntry[]>> {
    if (!compactOnWrite || type !== "update") return new Map();
    if (rowKeys.length > 1) {
      return unpushedOutboxEventsForKeys(outbox, collectionId, new Set(rowKeys));
    }
    const eventsByKey = new Map<string | number, OutboxEntry[]>();
    for (const key of rowKeys) {
      eventsByKey.set(key, await unpushedOutboxEventsForKey(outbox, collectionId, key));
    }
    return eventsByKey;
  }

  /**
   * With conflict detection, a sent event without an answer has to stay. If the
   * server took it, a fold based on the version before it would be refused.
   * Without conflict detection the fold simply replaces it on the server.
   */
  function mustNotFold(event: OutboxEntry): boolean {
    return outboxGate.isReserved(event.eventId) || (conflictDetection && mayBeOnServer(event));
  }

  return (params: MutationHookParams): Promise<void> =>
    outboxGate.run(async () => {
      await guardOnDemandWrite(storedRows, collectionId, type, params);
      const txId = generateEventId();
      const timestamp = Date.now();
      // A transaction that writes several rows has to stay one `txId`. Folding
      // one of those rows back into an older chain would pull it out of this
      // transaction, so only a single-row edit keeps the chain's old identity.
      const preservePlace = params.transaction.mutations.length === 1;
      const writes: StagedOutboxWrite[] = [];
      const unpushedByKey = await readUnpushedEvents(
        params.transaction.mutations.map((rowChange) => rowChange.key),
      );
      const readHead = await lookUpRowVersions(
        rowversions,
        params.transaction.mutations.map(({ key }) => ({ collectionId, key })),
        storedRows,
      );
      // Read at most once per edit, and only when some row folds.
      let eventCountByTxId: ReadonlyMap<string, number> | null = null;

      // Each item is one row change from the TanStack transaction: its key, the row before, and the row after.
      for (const rowChange of params.transaction.mutations) {
        const eventId = generateEventId();

        // Unsynced insert/update suffix for this row. Empty when a push of this
        // row is in flight, or when the chain is not a foldable insert/update run.
        let foldTail: OutboxEntry[] = [];
        const unpushedForRow = unpushedByKey.get(rowChange.key);
        if (unpushedForRow) {
          const tail = foldableTail(eventsAfterLastDelete(unpushedForRow), mustNotFold);
          if (
            tail.length > 0 &&
            tail.every((event) => event.type === "insert" || event.type === "update")
          ) {
            foldTail = tail;
          }
        }

        let outboxRow: OutboxEntry;
        // Fold that insert/update chain into one event and drop the rows it replaces.
        if (foldTail.length > 0) {
          eventCountByTxId ??= countEventsByTxId(outbox);
          const anchor = anchorFoldedEvent(foldTail, eventCountByTxId);
          outboxRow = buildUnsyncedOutboxEntry({
            identity: {
              collectionId,
              key: rowChange.key,
              clientId: clientId.value,
              schemaVersion: eventSchemaVersion,
            },
            body: foldedOutboxBody({
              unpushedEvents: foldTail,
              latest: rowChange.modified,
              now: timestamp,
            }),
            ids: preservePlace
              ? {
                  seq,
                  // A changed payload always gets a fresh identity. Another tab
                  // may already have pushed the anchor's old payload.
                  eventId,
                  txId: anchor.txId,
                  timestamp: anchor.timestamp,
                  localSeq: anchor.localSeq,
                }
              : { seq, eventId, txId, timestamp },
          });
          writes.push({ deletes: foldTail, entry: outboxRow });
        } else {
          // Otherwise write one pending event: deletes store the old row, inserts have no previous.
          let payload = rowChange.modified;
          let previous: Record<string, unknown> | null = rowChange.original;
          if (type === "delete") payload = rowChange.original;
          if (type === "insert") previous = null;

          outboxRow = {
            eventId,
            collectionId,
            type,
            key: rowChange.key,
            payload,
            previous,
            txId,
            clientId: clientId.value,
            schemaVersion: eventSchemaVersion,
            // Captured even when conflict detection is off so recovery can
            // restore the previous watermark if the domain write rolls back.
            baseVersion: readHead(rowVersionId(collectionId, rowChange.key))?.version ?? null,
            timestamp,
            localSeq: allocateLocalSeq(seq),
            globalSeq: null,
            sync: false,
            syncStatus: "prepared",
            attemptCount: 0,
            lastAttemptAt: null,
            nextAttemptAt: null,
            lastError: null,
            lastErrorCode: null,
            retryable: null,
          };
          writes.push({ deletes: [], entry: outboxRow });
        }
      }

      // Journal every fold before swapping the chain. If the domain write later
      // rolls back, recovery can restore the exact events that were replaced.
      const folds = writes.filter((write) => write.deletes.length > 0);
      await journalOutboxReplacements(
        journal,
        folds.map((fold) => ({ replaced: fold.deletes, replacement: fold.entry })),
        timestamp,
      );

      // One durable outbox transaction per domain transaction. A failure part
      // way through a multi-row mutation cannot leave phantom events behind.
      const replacedIds = folds.flatMap((fold) => fold.deletes.map((event) => event.eventId));
      await runCollectionTransaction(outbox, () => {
        if (replacedIds.length > 0) outbox.delete(replacedIds);
        outbox.insert(writes.map((write) => write.entry));
      });

      // The row watermark is maintained for every synced collection. The
      // conflictDetection flag controls only whether its id is sent upstream.
      await recordRowVersions(
        rowversions,
        writes.map(({ entry }) => ({
          collectionId,
          key: entry.key,
          version: entry.eventId,
          globalSeq: null,
          appliedGlobalSeq: appliedGlobalSeqOf(readHead(rowVersionId(collectionId, entry.key))),
        })),
      );

      for (const { entry: outboxRow } of writes) {
        log.debug("outbox entry created", {
          eventId: outboxRow.eventId,
          collectionId,
          type: outboxRow.type,
          key: outboxRow.key,
          localSeq: outboxRow.localSeq,
          txId: outboxRow.txId,
        });

        emit("onMutation", outboxRow);
      }
    });
}
