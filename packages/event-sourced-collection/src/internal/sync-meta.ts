import type { Collection } from "@tanstack/db";

import type { InboxEntry, SyncMetaEntry } from "../core/types";
import { SYNCMETA_KEY } from "./constants";
import type { StoredRows } from "./stored-rows";

const EMPTY: SyncMetaEntry = {
  id: SYNCMETA_KEY,
  backendId: null,
  clientId: null,
  pullCursor: 0,
  syncEnabled: null,
  lastSyncAt: null,
  lastError: null,
};

export function readSyncMeta(syncmeta: Collection<SyncMetaEntry, string>): SyncMetaEntry {
  return syncmeta.get(SYNCMETA_KEY) ?? EMPTY;
}

export async function ensureSyncMeta(syncmeta: Collection<SyncMetaEntry, string>): Promise<void> {
  if (syncmeta.has(SYNCMETA_KEY)) return;
  await syncmeta.insert({ ...EMPTY }).when("settled");
}

async function patch(
  syncmeta: Collection<SyncMetaEntry, string>,
  apply: (draft: SyncMetaEntry) => void,
): Promise<void> {
  await ensureSyncMeta(syncmeta);
  await syncmeta.update(SYNCMETA_KEY, apply).when("settled");
}

export function readBackendId(syncmeta: Collection<SyncMetaEntry, string>): string | null {
  return readSyncMeta(syncmeta).backendId;
}

/**
 * Resolves this device's identity, persisting it on first run so it survives
 * reloads. Without that, a client stops recognising its own pulled-back events
 * as soon as the outbox is pruned and will replay its own history as if it were
 * someone else's.
 *
 * Preference: explicit `configured` id, then the stored `syncmeta.clientId`,
 * then `generate()`.
 *
 * @example First open generates and stores an id; the next open reuses it
 * ```ts
 * import { resolveClientId } from "./sync-meta"
 *
 * const clientId = await resolveClientId(
 *   db.collections.syncmeta,
 *   undefined,
 *   () => crypto.randomUUID(),
 * )
 * // later, after close + reopen on the same file:
 * const again = await resolveClientId(db.collections.syncmeta, undefined, () => {
 *   throw new Error("should not generate a second id")
 * })
 * // again === clientId
 * ```
 */
export async function resolveClientId(
  syncmeta: Collection<SyncMetaEntry, string>,
  configured: string | undefined,
  generate: () => string,
): Promise<string> {
  const stored = readSyncMeta(syncmeta).clientId ?? null;
  const clientId = configured ?? stored ?? generate();

  if (stored !== clientId) {
    await patch(syncmeta, (draft) => {
      draft.clientId = clientId;
    });
  }

  return clientId;
}

/**
 * Highest server sequence this device has resolved. The cursor lives in
 * `syncmeta` so the inbox can be pruned freely. {@link ensurePullCursor} raises
 * it once per open, so reading it never scans the inbox.
 *
 * @example
 * ```ts
 * import { readPullCursor } from "./sync-meta"
 *
 * const since = readPullCursor(db.collections.syncmeta)
 * const page = await transport.pull(since)
 * ```
 */
export function readPullCursor(syncmeta: Collection<SyncMetaEntry, string>): number {
  return readSyncMeta(syncmeta).pullCursor;
}

/**
 * Raises the stored cursor to the highest resolved inbox sequence. Needed for
 * databases older than the stored cursor, and after a crash between resolving a
 * page and saving its cursor.
 */
export async function ensurePullCursor(
  syncmeta: Collection<SyncMetaEntry, string>,
  inbox: Collection<InboxEntry, string>,
  storedRows: StoredRows,
): Promise<void> {
  const stored = readPullCursor(syncmeta);
  let cursor = stored;
  let inboxRows: Iterable<InboxEntry> = inbox.values();
  if (storedRows.isOnDemand(inbox.id)) {
    // Reading the whole inbox is what loading on demand avoids. A cursor that
    // is a page behind only makes the next pull fetch that page again, so look
    // through the inbox only when there is no cursor at all.
    if (stored > 0) return;
    const rows = await storedRows.readAllRows(inbox.id);
    inboxRows = rows.values() as Iterable<InboxEntry>;
  }
  for (const entry of inboxRows) {
    if (entry.sync && entry.globalSeq > cursor) cursor = entry.globalSeq;
  }
  if (cursor > stored) await writePullCursor(syncmeta, cursor);
}

export async function writePullCursor(
  syncmeta: Collection<SyncMetaEntry, string>,
  cursor: number,
): Promise<void> {
  await patch(syncmeta, (draft) => {
    draft.pullCursor = cursor;
  });
}

export async function writeBackendId(
  syncmeta: Collection<SyncMetaEntry, string>,
  backendId: string,
): Promise<void> {
  await patch(syncmeta, (draft) => {
    draft.backendId = backendId;
  });
}

/** Commits backend identity and cursor as one durable state transition. */
export async function writeBackendReset(
  syncmeta: Collection<SyncMetaEntry, string>,
  backendId: string,
  clientId: string,
): Promise<void> {
  await patch(syncmeta, (draft) => {
    draft.backendId = backendId;
    draft.clientId = clientId;
    draft.pullCursor = 0;
    draft.lastError = null;
  });
}

export async function writeSyncEnabled(
  syncmeta: Collection<SyncMetaEntry, string>,
  enabled: boolean,
): Promise<void> {
  await patch(syncmeta, (draft) => {
    draft.syncEnabled = enabled;
  });
}

/**
 * Records the outcome of a sync. `lastSyncAt` is left untouched when it is
 * `null`, so a failed or held push does not restart the `syncBatch` delay.
 */
export async function writeSyncOutcome(
  syncmeta: Collection<SyncMetaEntry, string>,
  lastSyncAt: number | null,
  lastError: string | null,
  nextLocalSeq: number,
): Promise<void> {
  await patch(syncmeta, (draft) => {
    if (lastSyncAt !== null) draft.lastSyncAt = lastSyncAt;
    draft.lastError = lastError;
    draft.nextLocalSeq = nextLocalSeq;
  });
}
