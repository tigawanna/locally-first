import { eq, queryOnce, type Collection } from "@tanstack/db";

import type { InboxEntry, OutboxEntry } from "../core/types";

function unwrapQueryRow<T>(row: unknown, isRow: (value: unknown) => value is T): T | null {
  if (isRow(row)) return row;
  if (typeof row === "object" && row !== null) {
    for (const value of Object.values(row)) {
      if (isRow(value)) return value;
    }
  }
  return null;
}

export function readOutboxEntry(row: unknown): OutboxEntry | null {
  return unwrapQueryRow(row, isOutboxEntry);
}

function isOutboxEntry(value: unknown): value is OutboxEntry {
  if (typeof value !== "object" || value === null) return false;
  const row = value as { eventId?: unknown; localSeq?: unknown; sync?: unknown };
  return (
    typeof row.eventId === "string" &&
    typeof row.localSeq === "number" &&
    typeof row.sync === "boolean"
  );
}

function isInboxEntry(value: unknown): value is InboxEntry {
  if (typeof value !== "object" || value === null) return false;
  const row = value as { eventId?: unknown; globalSeq?: unknown; sync?: unknown };
  return (
    typeof row.eventId === "string" &&
    typeof row.globalSeq === "number" &&
    typeof row.sync === "boolean"
  );
}

function takenRows<T>(rows: ReadonlyArray<unknown>, isRow: (value: unknown) => value is T): T[] {
  return rows.flatMap((row) => {
    const entry = unwrapQueryRow(row, isRow);
    return entry ? [entry] : [];
  });
}

/**
 * Outbox rows that have not been pushed, in no set order. Read from memory:
 * unfinished events are always loaded, and a query would copy each one.
 */
export function unsyncedOutboxEntries(outbox: Collection<OutboxEntry, string>): OutboxEntry[] {
  return [...outbox.values()].filter((entry) => !entry.sync);
}

async function inboxEntriesBySync(
  inbox: Collection<InboxEntry, string>,
  sync: boolean,
): Promise<InboxEntry[]> {
  const rows: ReadonlyArray<unknown> = await queryOnce((q) =>
    q.from({ event: inbox }).where(({ event }) => eq(event.sync, sync)),
  );
  return takenRows(rows, isInboxEntry);
}

/** UUIDv7 event ids break ties when two tabs handed out the same `localSeq`. */
function byLocalSeq(a: OutboxEntry, b: OutboxEntry): number {
  return a.localSeq - b.localSeq || (a.eventId < b.eventId ? -1 : 1);
}

/** Unsynced outbox rows whose backoff has elapsed, oldest `localSeq` first. */
export function dueOutboxEntries(
  outbox: Collection<OutboxEntry, string>,
  now: number,
): OutboxEntry[] {
  return unsyncedOutboxEntries(outbox)
    .filter((entry) => {
      if (entry.syncStatus === "prepared") return false;
      if (entry.syncStatus === "failed" && entry.retryable !== true) return false;
      return (entry.nextAttemptAt ?? 0) <= now;
    })
    .sort(byLocalSeq);
}

/**
 * Outbox rows whose domain write is not confirmed yet, oldest `localSeq` first.
 */
export function preparedOutboxEntries(outbox: Collection<OutboxEntry, string>): OutboxEntry[] {
  return unsyncedOutboxEntries(outbox)
    .filter((entry) => entry.syncStatus === "prepared")
    .sort(byLocalSeq);
}

/** Unsynced inbox rows in `globalSeq` order, ready to replay. */
export async function pendingInboxEntries(
  inbox: Collection<InboxEntry, string>,
): Promise<InboxEntry[]> {
  const pending = await inboxEntriesBySync(inbox, false);
  return pending.sort((a, b) => a.globalSeq - b.globalSeq);
}

/**
 * Outbox rows the server has already accepted, in no set order. A query,
 * because finished events may not be in memory.
 */
export async function syncedOutboxEntries(
  outbox: Collection<OutboxEntry, string>,
): Promise<OutboxEntry[]> {
  const rows: ReadonlyArray<unknown> = await queryOnce((q) =>
    q.from({ event: outbox }).where(({ event }) => eq(event.sync, true)),
  );
  return takenRows(rows, isOutboxEntry);
}

/** Synced outbox rows at or before `cutoff`, oldest `localSeq` first. */
export async function syncedOutboxBefore(
  outbox: Collection<OutboxEntry, string>,
  cutoff: number,
): Promise<OutboxEntry[]> {
  const synced = await syncedOutboxEntries(outbox);
  return synced.filter((entry) => entry.timestamp <= cutoff).sort(byLocalSeq);
}

/** Synced inbox rows at or before `cutoff`, oldest `globalSeq` first. */
export async function syncedInboxBefore(
  inbox: Collection<InboxEntry, string>,
  cutoff: number,
): Promise<InboxEntry[]> {
  const synced = await inboxEntriesBySync(inbox, true);
  return synced
    .filter((entry) => entry.timestamp <= cutoff)
    .sort((a, b) => a.globalSeq - b.globalSeq);
}

/** Unsynced outbox rows for collections that no longer sync. */
export function pendingLocalOnlyOutbox(
  outbox: Collection<OutboxEntry, string>,
  collectionIds: readonly string[],
): OutboxEntry[] {
  if (collectionIds.length === 0) return [];
  return unsyncedOutboxEntries(outbox).filter((entry) =>
    collectionIds.includes(entry.collectionId),
  );
}
