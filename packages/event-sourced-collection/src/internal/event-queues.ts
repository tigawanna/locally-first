import { createLiveQueryCollection, eq, type Collection } from "@tanstack/db";

import type { InboxEntry, OutboxEntry } from "../core/types";
import type { StoredRows } from "./stored-rows";

/** Keeps every unfinished event in memory for as long as the database is open. */
export type EventQueues = {
  load: () => Promise<void>;
  dispose: () => void;
};

/**
 * With `eventHistory: "all"` the collections hold everything already. With
 * `"onDemand"`, one live query per collection asks for the rows that are not
 * synced yet. TanStack keeps rows of an active query loaded, so the engine can
 * go on reading pending work from the collections directly.
 */
export function createEventQueues(
  outbox: Collection<OutboxEntry, string>,
  inbox: Collection<InboxEntry, string>,
  storedRows: StoredRows,
): EventQueues {
  if (!storedRows.isOnDemand(outbox.id)) {
    return {
      async load() {
        await outbox.preload();
        await inbox.preload();
      },
      dispose() {},
    };
  }

  const unsyncedOutbox = createLiveQueryCollection({
    query: (q) => q.from({ event: outbox }).where(({ event }) => eq(event.sync, false)),
    startSync: true,
    gcTime: Number.POSITIVE_INFINITY,
  });
  const unresolvedInbox = createLiveQueryCollection({
    query: (q) => q.from({ event: inbox }).where(({ event }) => eq(event.sync, false)),
    startSync: true,
    gcTime: Number.POSITIVE_INFINITY,
  });
  const subscriptions = [
    unsyncedOutbox.subscribeChanges(() => {}),
    unresolvedInbox.subscribeChanges(() => {}),
  ];

  return {
    async load() {
      await Promise.all([unsyncedOutbox.preload(), unresolvedInbox.preload()]);
    },
    dispose() {
      for (const subscription of subscriptions) subscription.unsubscribe();
      void unsyncedOutbox.cleanup();
      void unresolvedInbox.cleanup();
    },
  };
}
