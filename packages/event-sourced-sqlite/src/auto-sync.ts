import { SyncBusyError } from "./errors";
import type { EventLog, SyncOptions } from "./event-log";
import type { SyncResult } from "./types";

/**
 * Fixed times at which every device syncs: multiples of `everyMs` since the Unix
 * epoch, which are the same moments in every time zone. A server that sleeps when
 * idle then wakes up once for all devices.
 */
export type SyncSlots = {
  /** `15 * 60_000` means :00, :15, :30 and :45. */
  everyMs: number;
  /** Moves every slot by this much. */
  offsetMs?: number;
};

export type AutoSyncOptions = {
  slots: SyncSlots & {
    /** Starts each run up to this long after its slot, so devices do not all arrive at once. */
    jitterMs?: number;
  };
  /** Checked before every run, for example whether someone is signed in. */
  canSync?: () => boolean | Promise<boolean>;
  onResult?: (result: SyncResult) => void;
  onError?: (error: Error) => void;
};

export type AutoSync = {
  /**
   * Does not wait for a slot, and sends everything written before the call. `null`
   * when `canSync` says no.
   */
  syncNow: () => Promise<SyncResult | null>;
  /**
   * Runs a slot that passed while the app was asleep. Call it when the app comes
   * to the foreground, because timers do not run in the background.
   */
  recheck: () => void;
  nextRunAt: () => number;
  /** Stops the schedule and a running sync. Await it before `events.close()`. */
  stop: () => Promise<void>;
};

/** Timers of a sleeping device fire late, so the clock is compared at least this often. */
const LONGEST_TIMER_MS = 60_000;

/** The newest slot at or before `now`. */
export function currentSlot({ everyMs, offsetMs = 0 }: SyncSlots, now = Date.now()): number {
  if (!(everyMs > 0)) throw new RangeError("Sync slots need `everyMs` above 0.");
  const shift = offsetMs % everyMs;
  return Math.floor((now - shift) / everyMs) * everyMs + shift;
}

/** The first slot after `now`. */
export function nextSlot(slots: SyncSlots, now = Date.now()): number {
  return currentSlot(slots, now) + slots.everyMs;
}

/**
 * Syncs once at the start and then at every slot. Edits wait for the next slot,
 * and so does the retry of a failed sync.
 *
 * @example
 * ```ts
 * const autoSync = startAutoSync(events, {
 *   slots: { everyMs: 15 * 60_000, jitterMs: 30_000 },
 *   canSync: () => isSignedIn(),
 * })
 * AppState.addEventListener("change", (state) => {
 *   if (state === "active") autoSync.recheck()
 * })
 * ```
 */
export function startAutoSync(
  events: Pick<EventLog, "sync">,
  { slots, canSync, onResult, onError }: AutoSyncOptions,
): AutoSync {
  const jitterMs = Math.max(0, slots.jitterMs ?? 0);
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const running = new Set<Promise<SyncResult | null>>();
  let runAt = pickRunTime();

  function pickRunTime(): number {
    return nextSlot(slots) + Math.floor(Math.random() * (jitterMs + 1));
  }

  async function syncWhenAllowed(options: SyncOptions): Promise<SyncResult | null> {
    if (canSync && !(await canSync())) return null;
    if (controller.signal.aborted) return null;
    const result = await events.sync({ ...options, signal: controller.signal });
    onResult?.(result);
    if (result.pushError) onError?.(result.pushError);
    return result;
  }

  function start(options: SyncOptions): Promise<SyncResult | null> {
    if (controller.signal.aborted) return Promise.resolve(null);
    const run = syncWhenAllowed(options).finally(() => running.delete(run));
    running.add(run);
    return run;
  }

  function runInBackground(): void {
    if (running.size > 0) return;
    start({ waitMs: 0 }).catch((error: unknown) => {
      // Someone else is syncing this file, which is just as good.
      if (controller.signal.aborted || error instanceof SyncBusyError) return;
      onError?.(error instanceof Error ? error : new Error(String(error)));
    });
  }

  function recheck(): void {
    if (controller.signal.aborted) return;
    clearTimeout(timer);
    if (Date.now() >= runAt) {
      runAt = pickRunTime();
      runInBackground();
    } else if (runAt - Date.now() > slots.everyMs + jitterMs) {
      // The clock was set back.
      runAt = pickRunTime();
    }
    timer = setTimeout(recheck, Math.min(runAt - Date.now(), LONGEST_TIMER_MS));
  }

  runInBackground();
  recheck();
  return {
    syncNow: () => start({}),
    recheck,
    nextRunAt: () => runAt,
    stop: async () => {
      clearTimeout(timer);
      controller.abort();
      await Promise.allSettled(running);
    },
  };
}

export type SyncIfDueOptions = SyncOptions & {
  /**
   * Only syncs this soon after a slot. The system decides when a background task
   * runs, so without a window the devices spread over the whole time between slots.
   * A device that missed the previous slot too syncs at any time: some phones run
   * a task so rarely that it might never hit the window.
   */
  windowMs?: number;
};

/**
 * For background tasks, which the system starts whenever it likes: syncs unless
 * this device already did since the last slot. Resolves to `null` when it is not
 * due, or when the app is syncing right now.
 *
 * @example
 * ```ts
 * // Hourly, in the first 20 minutes. The task itself runs about every 15 minutes.
 * await syncIfDue(events, { everyMs: 60 * 60_000 }, { windowMs: 20 * 60_000 })
 * ```
 */
export async function syncIfDue(
  events: Pick<EventLog, "sync" | "state">,
  slots: SyncSlots,
  { windowMs = Infinity, ...options }: SyncIfDueOptions = {},
): Promise<SyncResult | null> {
  const now = Date.now();
  const slot = currentSlot(slots, now);
  const { lastSyncAt } = await events.state();
  const isInWindow = now - slot <= windowMs;
  const oldestAllowed = isInWindow ? slot : slot - slots.everyMs;
  // A time in the future means that the clock was set back.
  if (lastSyncAt !== null && lastSyncAt >= oldestAllowed && lastSyncAt <= now) return null;
  try {
    return await events.sync({ waitMs: 0, ...options });
  } catch (error) {
    if (error instanceof SyncBusyError) return null;
    throw error;
  }
}
