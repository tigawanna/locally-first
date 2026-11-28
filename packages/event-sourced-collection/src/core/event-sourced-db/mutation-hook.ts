import type { Collection } from "@tanstack/db";

import {
  allocateLocalSeq,
  anchorFoldedEvent,
  eventsAfterLastDelete,
  foldableTail,
  foldedOutboxBody,
  unpushedOutboxEventsForKey,
} from "../../internal/compact-outbox";
import type { EmitHook } from "../../internal/hooks";
import type { OutboxWriteGate } from "../../internal/outbox-gate";
import { journalOutboxReplacement, type OutboxJournalEntry } from "../../internal/outbox-recovery";
import { runOutboxTransaction } from "../../internal/outbox-transaction";
import type { MutationHookParams } from "../../internal/types";
import { readRowVersion, recordRowVersion } from "../../internal/replay";
import type { EventSourcedLogger } from "../../utils/logger";
import { generateEventId } from "../../utils/uuid";
import type { MutationType, OutboxEntry, RowVersionEntry } from "../types";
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
  emit: EmitHook;
  log: EventSourcedLogger;
};

/** Handler for `localOnly` collections: persist locally, author no event. */
export async function noOutboxHook(): Promise<Record<string, unknown>> {
  return {};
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
    outboxGate,
    emit,
    log,
  } = context;

  return (params: MutationHookParams): Promise<Record<string, unknown>> =>
    outboxGate.run(async () => {
      const txId = generateEventId();
      const timestamp = Date.now();
      // A transaction that writes several rows has to stay one `txId`. Folding
      // one of those rows back into an older chain would pull it out of this
      // transaction, so only a single-row edit keeps the chain's old identity.
      const preservePlace = params.transaction.mutations.length === 1;
      const writes: StagedOutboxWrite[] = [];

      // Each item is one row change from the TanStack transaction: its key, the row before, and the row after.
      for (const rowChange of params.transaction.mutations) {
        const eventId = generateEventId();

        // Unsynced insert/update suffix for this row. Empty when a push of this
        // row is in flight, or when the chain is not a foldable insert/update run.
        let foldTail: OutboxEntry[] = [];
        if (compactOnWrite && type === "update") {
          const unpushedForRow = await unpushedOutboxEventsForKey(
            outbox,
            collectionId,
            rowChange.key,
          );
          const tail = foldableTail(eventsAfterLastDelete(unpushedForRow), (id) =>
            outboxGate.isReserved(id),
          );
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
          const anchor = anchorFoldedEvent(foldTail, outbox);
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
                  outbox,
                  seq,
                  // A changed payload always gets a fresh identity. Another tab
                  // may already have pushed the anchor's old payload.
                  eventId,
                  txId: anchor.txId,
                  timestamp: anchor.timestamp,
                  localSeq: anchor.localSeq,
                }
              : { outbox, seq, eventId, txId, timestamp },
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
            baseVersion: readRowVersion(rowversions, collectionId, rowChange.key),
            timestamp,
            localSeq: allocateLocalSeq(outbox, seq),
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
      for (const write of writes) {
        if (write.deletes.length > 0) {
          await journalOutboxReplacement(journal, write.deletes, write.entry, timestamp);
        }
      }

      // One durable outbox transaction per domain transaction. A failure part
      // way through a multi-row mutation cannot leave phantom events behind.
      await runOutboxTransaction(outbox, () => {
        for (const write of writes) {
          for (const existing of write.deletes) outbox.delete(existing.eventId);
          outbox.insert(write.entry);
        }
      });

      for (const write of writes) {
        const outboxRow = write.entry;
        // The row watermark is maintained for every synced collection. The
        // conflictDetection flag controls only whether its id is sent upstream.
        await recordRowVersion(rowversions, collectionId, outboxRow.key, outboxRow.eventId, null);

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

      return {};
    });
}
