import type { ManualSyncResult, SyncOptions, SyncResult } from "event-sourced-collection";

import { ensureDb } from "./collections";

export async function syncEvents(options?: SyncOptions): Promise<SyncResult> {
  const database = await ensureDb();
  return database.sync(options);
}

export async function manualSyncEvents(options?: SyncOptions): Promise<ManualSyncResult> {
  const database = await ensureDb();
  return database.manualSync(options);
}
