import type { Collection } from "@tanstack/db";

import { startSlotClock, type SlotClock } from "./auto-sync-align";
import type { OutboxEntry } from "./types";
import type { AutoSyncController, AutoSyncOptions, SyncOptions, SyncResult } from "./types";

type AutoSyncDb = {
  sync: (options?: SyncOptions) => Promise<SyncResult>;
  getSyncEnabled: () => boolean;
  subscribeSyncEnabled?: (listener: (enabled: boolean) => void) => () => void;
  collections: { outbox: Collection<OutboxEntry, string> };
};

const EMPTY_RESULT: SyncResult = {
  pushed: 0,
  pulled: 0,
  skipped: 0,
  deadLettered: 0,
  deferred: false,
  batchHold: null,
  errors: [],
};

/** Framework-neutral sync scheduling shared by browser, Node, and React Native. */
export function createAutoSyncController(
  db: AutoSyncDb,
  options: AutoSyncOptions = {},
  onStop: () => void = () => {},
): AutoSyncController {
  const debounceMs = Math.max(0, options.debounceMs ?? 250);
  const align = options.align && options.align.everyMs > 0 ? options.align : null;
  const intervalMs = align ? 0 : Math.max(0, options.intervalMs ?? 0);
  const retryDelayMs = Math.max(0, options.retryDelayMs ?? 5_000);
  const isOnline = options.isOnline ?? (() => true);
  const waiters = new Set<(result: SyncResult) => void>();

  let stopped = false;
  let running: Promise<SyncResult> | null = null;
  let needsRun = false;
  let scheduledTimer: ReturnType<typeof setTimeout> | null = null;
  let intervalTimer: ReturnType<typeof setInterval> | null = null;
  let slots: SlotClock | null = null;
  /** Aligned: the server asked us to wait until then; slot runs before it are skipped. */
  let holdUntil = 0;
  let controller = new AbortController();

  const clearScheduled = (): void => {
    if (scheduledTimer !== null) {
      clearTimeout(scheduledTimer);
      scheduledTimer = null;
    }
  };

  const schedule = (delayMs: number): void => {
    if (stopped) return;
    clearScheduled();
    scheduledTimer = setTimeout(() => {
      scheduledTimer = null;
      void run();
    }, delayMs);
  };

  /** Aligned: the next slot is the retry, so a failing server is not hit between slots. */
  const scheduleRetry = (): void => {
    if (!slots) schedule(retryDelayMs);
  };

  /** Aligned: a hold that ends before the next slot is covered by that slot's run. */
  const scheduleHold = (holdMs: number): void => {
    if (slots && holdMs <= slots.untilSlot()) return;
    holdUntil = Date.now() + holdMs;
    schedule(holdMs);
  };

  /** Automatic triggers wait for the next slot when aligned, else run after `delayMs`. */
  const trigger = (delayMs: number): void => {
    if (slots) slots.recheck();
    else schedule(delayMs);
  };

  const canRun = (): boolean => {
    if (stopped || options.signal?.aborted) return false;
    if (!db.getSyncEnabled()) return false;
    try {
      return isOnline();
    } catch {
      return false;
    }
  };

  const finishWaiters = (result: SyncResult): void => {
    for (const resolve of waiters) resolve(result);
    waiters.clear();
  };

  const run = (): Promise<SyncResult> => {
    if (running) {
      needsRun = true;
      return running;
    }
    if (!canRun()) {
      const result = { ...EMPTY_RESULT };
      finishWaiters(result);
      return Promise.resolve(result);
    }

    controller = new AbortController();
    const externalAbort = (): void => controller.abort(options.signal?.reason);
    options.signal?.addEventListener("abort", externalAbort, { once: true });

    running = (async () => {
      let result = EMPTY_RESULT;
      try {
        result = await db.sync({ signal: controller.signal });
        if (result.errors.length > 0 && !controller.signal.aborted) {
          options.onError?.(result);
          scheduleRetry();
        } else if (result.batchHold) {
          scheduleHold(Math.max(0, result.batchHold.delayRemainingMs ?? 0));
        }
      } catch (error) {
        if (!controller.signal.aborted) {
          options.onError?.({
            ...EMPTY_RESULT,
            errors: [error instanceof Error ? error : new Error(String(error))],
          });
          scheduleRetry();
        }
      } finally {
        options.signal?.removeEventListener("abort", externalAbort);
        running = null;
        finishWaiters(result);
        if (needsRun && !stopped) {
          needsRun = false;
          schedule(0);
        }
      }
      return result;
    })();

    return running;
  };

  const pendingSubscription =
    options.onPending === false
      ? null
      : db.collections.outbox.subscribeChanges((changes) => {
          const hasNewPendingEvent = changes.some(
            (change) => change.type === "insert" && !change.value.sync,
          );
          if (hasNewPendingEvent) trigger(debounceMs);
        });
  const unsubscribePending = (): void => pendingSubscription?.unsubscribe();
  const unsubscribeEnabled = db.subscribeSyncEnabled?.((enabled) => {
    if (enabled) schedule(0);
  });

  if (align) {
    slots = startSlotClock({
      align,
      onSlot: () => {
        if (Date.now() < holdUntil) return;
        clearScheduled();
        void run();
      },
    });
  } else if (intervalMs > 0) {
    intervalTimer = setInterval(() => schedule(0), intervalMs);
  }

  const browserWindow = typeof window === "undefined" ? null : window;
  const browserDocument = typeof document === "undefined" ? null : document;
  const onOnline = (): void => trigger(0);
  const onVisibility = (): void => {
    if (browserDocument?.visibilityState === "visible") trigger(0);
  };
  browserWindow?.addEventListener("online", onOnline);
  browserDocument?.addEventListener("visibilitychange", onVisibility);

  const onExternalAbort = (): void => stop();
  if (options.signal?.aborted) {
    stop();
  } else {
    options.signal?.addEventListener("abort", onExternalAbort, { once: true });
  }

  function stop(): void {
    if (stopped) return;
    stopped = true;
    clearScheduled();
    if (intervalTimer !== null) {
      clearInterval(intervalTimer);
      intervalTimer = null;
    }
    slots?.stop();
    slots = null;
    unsubscribePending();
    unsubscribeEnabled?.();
    browserWindow?.removeEventListener("online", onOnline);
    browserDocument?.removeEventListener("visibilitychange", onVisibility);
    options.signal?.removeEventListener("abort", onExternalAbort);
    controller.abort();
    finishWaiters(EMPTY_RESULT);
    onStop();
  }

  schedule(0);
  return {
    stop,
    syncNow: () =>
      new Promise<SyncResult>((resolve) => {
        if (stopped) {
          resolve(EMPTY_RESULT);
          return;
        }
        if (running) {
          resolve(running);
          return;
        }
        if (!canRun()) {
          resolve(EMPTY_RESULT);
          return;
        }
        waiters.add(resolve);
        schedule(0);
      }),
  };
}
