import { useCallback, useEffect, useState } from "react";

import type { ManualSyncResult } from "../core/types";
import { formatManualSyncMessage } from "./format-manual-sync-message";
import { useDbSyncEnabled, type SyncEnabledSource } from "./use-db-sync-enabled";
import type { SyncStatusSource } from "./use-sync-status";

export type UseDbManualSyncOptions = {
  db: SyncStatusSource & SyncEnabledSource;
  sync: () => Promise<ManualSyncResult>;
  disabledMessage?: string;
};

export type UseDbManualSyncReturn = {
  syncEnabled: boolean;
  syncing: boolean;
  syncMessage: string | null;
  runSync: () => Promise<ManualSyncResult | undefined>;
};

/** Manual-sync UI state backed by engine state rather than a domain settings row. */
export function useDbManualSync({
  db,
  sync,
  disabledMessage = "Sync is disabled.",
}: UseDbManualSyncOptions): UseDbManualSyncReturn {
  const syncEnabled = useDbSyncEnabled(db);
  const [syncing, setSyncing] = useState(() => db.getSyncStatus().isSyncing);
  const [syncMessage, setSyncMessage] = useState<string | null>(null);

  useEffect(() => db.subscribeSyncStatus((status) => setSyncing(status.isSyncing)), [db]);

  const runSync = useCallback(async (): Promise<ManualSyncResult | undefined> => {
    if (!syncEnabled) {
      setSyncMessage(disabledMessage);
      return undefined;
    }
    setSyncMessage(null);
    try {
      const result = await sync();
      setSyncMessage(formatManualSyncMessage(result));
      return result;
    } catch (error) {
      setSyncMessage(error instanceof Error ? error.message : "Sync failed");
      return undefined;
    }
  }, [disabledMessage, sync, syncEnabled]);

  return { syncEnabled, syncing, syncMessage, runSync };
}
