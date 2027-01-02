/** Opens this package for the histories it shares with `event-sourced-collection`. */
import {
  SimulatedOutage,
  type Note,
  type OpenLibrary,
} from "../../../../event-sourced-collection/src/__tests__/oracles/sync-histories";
import { betterSqlite3 } from "../../adapters";
import { openEventLog } from "../../event-log";
import type { OutboundEvent } from "../../types";

/** A column without a value is `null` in events. The histories leave the field out. */
function withoutNullColor(event: OutboundEvent): OutboundEvent {
  if (event.payload.color !== null) return event;
  const { color: _color, ...payload } = event.payload;
  return { ...event, payload };
}

/** And back: an event without a color of these histories means that the color was removed. */
function withColor<T extends { type: string; payload: Record<string, unknown> }>(event: T): T {
  return { ...event, payload: { color: null, ...event.payload } };
}

/**
 * Rows are written and read with plain SQL on the app's own table.
 * `recordLocalEchoes` and `eventHistory` have no counterpart here, and folding
 * happens in every sync, so `compact` has nothing to do.
 */
export const openSqliteLibrary: OpenLibrary = async (sqlite, sync, options) => {
  const { compactOnWrite, conflictDetection, pullOverlap, pushBatchSize } = options;
  const events = await openEventLog({
    db: betterSqlite3(sqlite),
    migrate: {
      version: "1",
      run: () =>
        sqlite.exec(
          `CREATE TABLE IF NOT EXISTS notes (id TEXT PRIMARY KEY, title TEXT NOT NULL, color TEXT)`,
        ),
    },
    tables: { notes: {} },
    sync: {
      push: (outbound) => sync.push(outbound.map(withoutNullColor)),
      pull: async (since) => {
        const answer = await sync.pull(since);
        return { ...answer, events: answer.events.map(withColor) };
      },
    },
    foldPendingUpdates: compactOnWrite,
    conflictDetection,
    pullOverlap,
    pushBatchSize,
    retry: { baseDelayMs: 0, maxDelayMs: 0 },
  });
  // A killed sync leaves its lock behind. Waiting until it expires would need a short
  // expiry, whose heartbeats add commits at random moments. sync.test.ts covers the wait.
  sqlite.exec(`UPDATE es_syncmeta SET lock_owner = NULL`);

  /** One edit of several rows is one transaction. One row needs nothing special. */
  async function write(notes: ReadonlyArray<unknown>, work: () => void): Promise<void> {
    if (notes.length > 1) await events.transaction(work);
    else work();
  }

  return {
    rows: () => {
      const rows = sqlite.prepare(`SELECT * FROM notes`).all() as Array<
        Omit<Note, "color"> & { color: string | null }
      >;
      return Object.fromEntries(
        rows.map(({ id, title, color }) => [
          id,
          color === null ? { id, title } : { id, title, color },
        ]),
      );
    },
    insert: (notes) =>
      write(notes, () => {
        const insert = sqlite.prepare(`INSERT INTO notes(id, title, color) VALUES (?, ?, ?)`);
        for (const { id, title, color } of notes) insert.run(id, title, color ?? null);
      }),
    replace: (notes) =>
      write(notes, () => {
        const update = sqlite.prepare(`UPDATE notes SET title = ?, color = ? WHERE id = ?`);
        for (const { id, title, color } of notes) update.run(title, color ?? null, id);
      }),
    remove: (ids) =>
      write(ids, () => {
        const remove = sqlite.prepare(`DELETE FROM notes WHERE id = ?`);
        for (const id of ids) remove.run(id);
      }),
    // An outage during the pull is thrown here, not returned as a result.
    sync: async () => {
      try {
        await events.sync();
      } catch (error) {
        if (!(error instanceof SimulatedOutage)) throw error;
      }
    },
    compact: async () => {},
    prune: async () => void (await events.prune()),
    queued: async () => (await events.pendingEvents()).length,
    parked: async () =>
      (await events.deadLetters()).map(({ type, key, reason }) => `${type} ${key}: ${reason}`),
    close: () => {},
  };
};
