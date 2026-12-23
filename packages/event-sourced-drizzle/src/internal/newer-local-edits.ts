import { SYNCMETA_KEY_BACKEND_RESET_AT } from "./constants";
import type { DrizzleAdapter, OutboxRow, UpcastableEvent } from "./types";

/** Every outbox event of one row that the adapter can return, oldest first. */
async function readRowOutbox(
  adapter: DrizzleAdapter,
  collectionId: string,
  key: string,
): Promise<OutboxRow[]> {
  if (adapter.queryRowOutbox) return adapter.queryRowOutbox(collectionId, key);
  // An adapter written before `queryRowOutbox` existed: only unsent events.
  const queued = await adapter.queryDueOutbox(Number.MAX_SAFE_INTEGER);
  return queued.filter((entry) => entry.collectionId === collectionId && entry.key === key);
}

/**
 * This device's edits of a row that come after the pulled event `globalSeq` in
 * the server's order. They are already in the row, so the pulled event must not
 * undo them. An unsent edit counts too: the server will place it later.
 */
export async function findNewerLocalEdits(
  adapter: DrizzleAdapter,
  event: { collectionId: string; key: string; globalSeq: number },
  conflictDetection: boolean,
): Promise<OutboxRow[]> {
  const rowOutbox = await readRowOutbox(adapter, event.collectionId, String(event.key));
  const queued = rowOutbox.filter((entry) => !entry.sync);
  let pushed = rowOutbox.filter(
    (entry) => entry.sync && entry.globalSeq !== null && entry.globalSeq > event.globalSeq,
  );
  if (pushed.length > 0) {
    // A sequence number given by a previous server says nothing about this one.
    const resetAt = Number((await adapter.readMeta(SYNCMETA_KEY_BACKEND_RESET_AT)) ?? 0);
    pushed = pushed.filter((entry) => (entry.lastAttemptAt ?? 0) > resetAt);
  }
  // With conflict detection the server refuses a queued edit that was made
  // without knowing this event, so the event wins.
  if (conflictDetection && pushed.length === 0) return [];
  return [...pushed, ...queued];
}

/**
 * What is left of a pulled event below newer local edits. Null when nothing is.
 * An update keeps the fields that no newer edit has set.
 */
export function withoutOverwrittenFields(
  event: UpcastableEvent,
  newerLocalEdits: readonly OutboxRow[],
): UpcastableEvent | null {
  if (event.type === "insert") return event;
  if (newerLocalEdits.some((edit) => edit.type === "insert")) return null;
  if (event.type === "delete") return event;

  const overwritten = new Set(newerLocalEdits.flatMap((edit) => Object.keys(edit.payload)));
  const remaining = Object.entries(event.payload).filter(([field]) => !overwritten.has(field));
  if (remaining.length === 0 && newerLocalEdits.length > 0) return null;
  return { ...event, payload: Object.fromEntries(remaining) };
}
