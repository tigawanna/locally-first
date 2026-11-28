import { useCallback, useSyncExternalStore } from "react";

export type SyncEnabledSource = {
  getSyncEnabled: () => boolean;
  subscribeSyncEnabled: (listener: (enabled: boolean) => void) => () => void;
};

/** React binding for the engine-owned, durable sync preference. */
export function useDbSyncEnabled(db: SyncEnabledSource): boolean {
  const subscribe = useCallback(
    (listener: () => void) => db.subscribeSyncEnabled(() => listener()),
    [db],
  );
  const getSnapshot = useCallback(() => db.getSyncEnabled(), [db]);
  return useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
}
