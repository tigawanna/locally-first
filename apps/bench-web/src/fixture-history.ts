import type { InboxEntry, OutboxEntry, RowVersionEntry } from "event-sourced-collection";

import type { FixtureHistory } from "./benchmark-step.ts";
import type { LibraryItem } from "./library-item.ts";

/** One event and one row version per item, exactly as the library stores them. */
export function makeEventHistory(
  items: LibraryItem[],
  history: FixtureHistory,
  clientId: string | null,
): { eventRows: Array<OutboxEntry | InboxEntry>; rowVersions: RowVersionEntry[] } {
  const isConfirmed = history !== "unpushed";
  const eventRows: Array<OutboxEntry | InboxEntry> = [];
  const rowVersions: RowVersionEntry[] = [];

  for (const [index, item] of items.entries()) {
    const eventId = `event-${String(index).padStart(8, "0")}`;
    const globalSeq = isConfirmed ? index + 1 : null;
    const event = {
      eventId,
      collectionId: "items",
      type: "insert" as const,
      key: item.id,
      payload: item,
      previous: null,
      schemaVersion: 1,
      timestamp: item.createdAt,
      lastError: null,
    };
    if (history === "pulled") {
      eventRows.push({
        ...event,
        globalSeq: index + 1,
        clientId: "another-device",
        sync: true,
        skipped: false,
        skipReason: null,
        attemptCount: 0,
      });
    } else {
      eventRows.push({
        ...event,
        // Imports write 500 rows per transaction.
        txId: `transaction-${Math.floor(index / 500)}`,
        clientId: clientId ?? "this-device",
        baseVersion: null,
        localSeq: index,
        globalSeq,
        sync: isConfirmed,
        syncStatus: isConfirmed ? "synced" : "pending",
        attemptCount: isConfirmed ? 1 : 0,
        lastAttemptAt: null,
        nextAttemptAt: null,
        lastErrorCode: null,
        retryable: null,
      });
    }
    rowVersions.push({
      id: `items::${item.id}`,
      collectionId: "items",
      key: item.id,
      version: eventId,
      globalSeq,
    });
  }
  return { eventRows, rowVersions };
}
