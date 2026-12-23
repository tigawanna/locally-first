import { rowVersionMetaKey } from "./constants";
import type { DrizzleAdapter, OutboxRow } from "./types";

export async function readRowVersion(
  adapter: DrizzleAdapter,
  collectionId: string,
  key: string,
): Promise<string | null> {
  const value = await adapter.readMeta(rowVersionMetaKey(collectionId, key));
  return value ? value : null;
}

export async function writeRowVersion(
  adapter: DrizzleAdapter,
  collectionId: string,
  key: string,
  eventId: string,
): Promise<void> {
  await adapter.writeMeta(rowVersionMetaKey(collectionId, key), eventId);
}

/**
 * Called when the server refused `rejected` and it left the outbox. Later edits
 * must not be based on it, or the server would refuse them as stale. Queued
 * edits, also those in `pushing`, move to the version the rejected event was
 * based on. So does the row, unless it already shows a newer edit.
 */
export async function removeRejectedVersion(
  adapter: DrizzleAdapter,
  rejected: OutboxRow,
  pushing: readonly OutboxRow[],
): Promise<void> {
  const { eventId, collectionId, key, baseVersion } = rejected;
  // The server has this event after all: it came back in a pull.
  if (await adapter.getInboxRow(eventId)) return;

  if ((await readRowVersion(adapter, collectionId, key)) === eventId) {
    await adapter.writeMeta(rowVersionMetaKey(collectionId, key), baseVersion ?? "");
  }

  const allQueued = await adapter.queryDueOutbox(Number.MAX_SAFE_INTEGER);
  for (const queued of allQueued) {
    if (queued.baseVersion === eventId) {
      await adapter.updateOutbox(queued.eventId, { baseVersion });
    }
  }
  for (const entry of pushing) {
    if (entry.baseVersion === eventId) entry.baseVersion = baseVersion;
  }
}

export function pendingRowVersion(
  tx: { entries: Array<{ outboxRow: { collectionId: string; key: string; eventId: string } }> },
  collectionId: string,
  key: string,
): string | null {
  for (let i = tx.entries.length - 1; i >= 0; i--) {
    const row = tx.entries[i]!.outboxRow;
    if (row.collectionId === collectionId && row.key === key) return row.eventId;
  }
  return null;
}
