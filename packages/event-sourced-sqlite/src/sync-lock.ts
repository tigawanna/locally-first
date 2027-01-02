import { type EventLogDatabase, run, type Steps } from "./database";
import type { CreateId } from "./event-ids";
import { SyncBusyError, SyncLockLostError } from "./errors";

/**
 * Lets one sync of a database file run at a time, also when the app and a
 * background task have it open. The lock is a row with an expiry time, so a
 * process that was killed blocks others for a short while only.
 */
export type SyncLock = {
  /** Fails when another sync took over, and extends the lock otherwise. */
  assertHeld: () => Steps<void>;
  release: () => Promise<void>;
};

export type SyncLockOptions = {
  /** How long a sync that shows no sign of life keeps others out. */
  expiresAfterMs: number;
  /** How long to wait for another sync to finish. */
  waitMs: number;
  signal?: AbortSignal;
  createId: CreateId;
};

const POLL_MS = 100;

export async function acquireSyncLock(
  database: EventLogDatabase,
  { expiresAfterMs, waitMs, signal, createId }: SyncLockOptions,
): Promise<SyncLock> {
  const owner = createId();
  const deadline = Date.now() + waitMs;
  for (;;) {
    signal?.throwIfAborted();
    const now = Date.now();
    const taken = await database.transaction(() =>
      run(
        // An expiry far in the future means that the clock was set back.
        `UPDATE es_syncmeta SET lock_owner = ?, lock_until = ?
         WHERE id = 1 AND (lock_owner IS NULL OR lock_until < ? OR lock_until > ?) RETURNING 1`,
        [owner, now + expiresAfterMs, now, now + 10 * 60_000],
      ),
    );
    if (taken.length > 0) break;
    if (Date.now() >= deadline) throw new SyncBusyError();
    await new Promise((resolve) => setTimeout(resolve, Math.min(POLL_MS, expiresAfterMs)));
  }

  function* assertHeld(): Steps<void> {
    const held = yield* run(
      `UPDATE es_syncmeta SET lock_until = ? WHERE id = 1 AND lock_owner = ? RETURNING 1`,
      [Date.now() + expiresAfterMs, owner],
    );
    if (held.length === 0) throw new SyncLockLostError();
  }

  // Waiting for the server can take longer than the lock lasts.
  const heartbeat = setInterval(() => {
    database.transaction(assertHeld).catch(() => {
      // The next commit of this sync finds out and stops.
    });
  }, expiresAfterMs / 3);

  return {
    assertHeld,
    release: async () => {
      clearInterval(heartbeat);
      await database.transaction(() =>
        run(`UPDATE es_syncmeta SET lock_owner = NULL WHERE id = 1 AND lock_owner = ?`, [owner]),
      );
    },
  };
}
