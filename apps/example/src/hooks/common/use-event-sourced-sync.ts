import { useEffect } from "react";

import { ensureAppSettings } from "@/data-access-layer/app-settings";
import type { AppDb } from "@/data-access-layer/collections";

/** Start engine-owned automatic sync for the lifetime of the calling component. */
export function useEventSourcedSync(): void {
  useEffect(() => {
    let cancelled = false;
    let autoSync: ReturnType<AppDb["startAutoSync"]> | undefined;

    void ensureAppSettings().then((database) => {
      if (cancelled) return;
      autoSync = database.startAutoSync({
        intervalMs: 60_000,
        debounceMs: 250,
        isOnline: () => navigator.onLine,
      });
    });

    return () => {
      cancelled = true;
      autoSync?.stop();
    };
  }, []);
}
