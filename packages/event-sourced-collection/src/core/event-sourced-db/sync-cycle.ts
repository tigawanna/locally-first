import { throwIfAborted } from "../../internal/abort";
import { dueOutboxEntries } from "../../internal/collection-queries";
import { pullInbox } from "../../internal/pull";
import { pushOutbox } from "../../internal/push";
import { replayInbox } from "../../internal/replay";
import { readPullCursor, readSyncMeta, writeSyncOutcome } from "../../internal/sync-meta";
import type { ManualSyncResult, SyncOptions, SyncResult, SyncStatus, SyncTrigger } from "../types";
import { emptyResult, SyncBatchLimitError, toError } from "./errors";
import { decideSyncBatch } from "./sync-batch";
import type { SyncRuntime } from "./runtime";

/** Push, pull, status, and the cross-context lock around one sync. */
export function createSyncCycle(deps: SyncRuntime) {
  const {
    outbox,
    inbox,
    deadletter,
    rowversions,
    syncmeta,
    transport,
    backendGuard,
    clientId,
    replayContext,
    replayTargets,
    syncedCollections,
    storedRows,
    recoverPreparedWrites,
    loadEventQueues,
    emit,
    log,
    retry,
    pullOverlap,
    maxPullPages,
    recordLocalEchoes,
    sendPrevious,
    backendMismatch,
    conflictDetection,
    lock,
    lockName,
    runExclusive,
    outboxGate,
    getSyncEnabled,
    getPushLimits,
    syncBatch,
    isSyncing,
    setSyncing,
    notifyStatus,
    statusListeners,
    getOutboxCounts,
    seq,
  } = deps;

  /** Logs a sync failure, emits `onSyncError`, and returns it as an `Error`. */
  function recordError(phase: "push" | "pull" | "replay", label: string, err: unknown): Error {
    const error = toError(err);
    log.error(`${label} ${phase} failed`, { message: error.message });
    emit("onSyncError", { phase, error });
    return error;
  }

  /** `syncBatch` verdict for the current outbox. Pull is never held by this. */
  function readBatchVerdict() {
    let pendingCount = 0;
    let oldestPendingAt: number | null = null;
    for (const entry of outbox.values()) {
      if (entry.sync) continue;
      pendingCount++;
      if (oldestPendingAt === null || entry.timestamp < oldestPendingAt) {
        oldestPendingAt = entry.timestamp;
      }
    }
    return decideSyncBatch({
      batch: syncBatch,
      pendingCount,
      lastSyncAt: readSyncMeta(syncmeta).lastSyncAt,
      oldestPendingAt,
      now: Date.now(),
    });
  }

  function hasEventsToPush(): boolean {
    return dueOutboxEntries(outbox, Date.now()).some(
      (entry) => !replayContext.localOnlyIds.has(entry.collectionId),
    );
  }

  /** Pushes the outbox, pulls the inbox, and pushes again if a backend reset requeued history. */
  async function pushPull(label: string, options: SyncOptions = {}): Promise<SyncResult> {
    throwIfAborted(options.signal);
    await loadEventQueues();
    await outboxGate.run(recoverPreparedWrites);

    const errors: Error[] = [];
    let pushed = 0;
    let pulled = 0;
    let skipped = 0;
    let deadLettered = 0;
    let pushAttempted = false;
    let pushFailed = false;
    let batchHold: SyncBatchLimitError | null = null;

    async function runPush(): Promise<void> {
      if (!backendGuard.push) {
        log.debug(`${label} push skipped: no push transport configured`);
        return;
      }

      pushAttempted = true;
      try {
        const outcome = await pushOutbox({
          outbox,
          deadletter,
          rowversions,
          push: backendGuard.push,
          batchSize: getPushLimits().pushBatchSize,
          maxBytes: getPushLimits().maxPushBytes,
          retry,
          now: Date.now(),
          emit,
          log,
          outboxGate,
          sendPrevious,
          sendBaseVersion: conflictDetection,
          replayContext,
          storedRows,
          excludedCollectionIds: replayContext.localOnlyIds,
          signal: options.signal,
        });
        pushed += outcome.pushed;
        deadLettered += outcome.deadLettered;
        if (outcome.error) {
          pushFailed = true;
          errors.push(recordError("push", label, outcome.error));
        }
      } catch (err) {
        pushFailed = true;
        errors.push(recordError("push", label, err));
      }
    }

    const verdict = readBatchVerdict();
    let backendVerified = true;
    if (verdict.allowed) {
      try {
        if (hasEventsToPush()) await backendGuard.verifyBeforePush(options.signal);
      } catch (err) {
        // The pull would ask the same server the same question.
        backendVerified = false;
        errors.push(recordError("pull", label, err));
      }
      if (backendVerified) await runPush();
    } else {
      batchHold = new SyncBatchLimitError(verdict);
      log.info("push held by syncBatch", {
        pendingCount: verdict.pendingCount,
        minEvents: verdict.minEvents,
        delayRemainingMs: verdict.delayRemainingMs,
      });
    }

    let requeued = 0;

    try {
      if (!backendVerified) {
        log.debug(`${label} pull skipped: the backend could not be verified`);
      } else if (transport?.pull) {
        const outcome = await pullInbox({
          outbox,
          inbox,
          syncmeta,
          pull: transport.pull,
          clientId,
          pullOverlap,
          maxPullPages,
          recordLocalEchoes,
          backendMismatch,
          context: replayContext,
          syncedCollections,
          replayTargets,
          storedRows,
          signal: options.signal,
        });
        pulled = outcome.pulled;
        skipped = outcome.skipped;
        deadLettered += outcome.deadLettered;
        requeued = outcome.requeued;
      } else {
        log.debug(`${label} pull skipped: no pull transport configured`);
      }
    } catch (err) {
      errors.push(recordError("pull", label, err));
    }

    // A backend reset is only discovered during pull, by which point this
    // sync's push has already run. Upload the requeued history now so a single
    // sync is enough to recover rather than leaving the gap open until the next.
    if (requeued > 0) {
      const again = readBatchVerdict();
      if (again.allowed) {
        log.info(`${label} re-pushing history after backend reset`, { requeued });
        await runPush();
      } else {
        batchHold ??= new SyncBatchLimitError(again);
        log.info("re-push held by syncBatch", { requeued });
      }
    }

    // A failed or held push must not move lastSyncAt, or delayMinutes starts over.
    const stampLastSync = pushAttempted && !pushFailed;
    if (stampLastSync || errors.length > 0) {
      await writeSyncOutcome(
        syncmeta,
        stampLastSync ? Date.now() : null,
        errors[0]?.message ?? null,
        seq.value,
      );
    }

    return { pushed, pulled, skipped, deadLettered, deferred: false, batchHold, errors };
  }

  /** Runs `fn` under the cross-context lock when one is configured. */
  async function withLock<T>(fn: () => Promise<T>, deferred: T): Promise<T> {
    if (!lock) return fn();

    const outcome = await lock.tryRun(lockName, fn);

    if (!outcome.acquired) {
      log.debug("sync deferred: lock held by another context", { lockName });
      return deferred;
    }

    return outcome.result;
  }

  /** Marks the runtime syncing, emits start and complete, then clears the flag. */
  async function tracked<T extends SyncResult>(
    trigger: SyncTrigger,
    fn: () => Promise<T>,
  ): Promise<T> {
    setSyncing(true);
    notifyStatus();
    emit("onSyncStart", { trigger });

    try {
      const result = await fn();
      emit("onSyncComplete", { trigger, result });
      return result;
    } finally {
      setSyncing(false);
      notifyStatus();
    }
  }

  /** Pushes then pulls when sync and a transport are both configured. */
  function sync(options: SyncOptions = {}): Promise<SyncResult> {
    return runExclusive(async () => {
      throwIfAborted(options.signal);
      if (!getSyncEnabled()) {
        log.debug("sync skipped: sync disabled");
        return emptyResult();
      }

      if (!transport) {
        log.warn("sync skipped: no transport configured");
        return emptyResult();
      }

      await loadEventQueues();

      return withLock(
        () =>
          tracked("sync", async () => {
            log.info("sync started");
            throwIfAborted(options.signal);
            const result = await pushPull("sync", options);
            log.info("sync finished", {
              pushed: result.pushed,
              pulled: result.pulled,
              skipped: result.skipped,
              deadLettered: result.deadLettered,
              errorCount: result.errors.length,
            });
            return result;
          }),
        emptyResult({ deferred: true }),
      );
    });
  }

  /** Same as `sync`, then replays the inbox even when automatic sync is off. */
  function manualSync(options: SyncOptions = {}): Promise<ManualSyncResult> {
    return runExclusive(async () => {
      throwIfAborted(options.signal);
      await loadEventQueues();

      return withLock<ManualSyncResult>(
        () =>
          tracked("manualSync", async () => {
            log.info("manual sync started");

            await loadEventQueues();
            await outboxGate.run(recoverPreparedWrites);

            let result: SyncResult = emptyResult();

            throwIfAborted(options.signal);
            if (getSyncEnabled() && transport) {
              result = await pushPull("manual sync", options);
            } else if (!getSyncEnabled()) {
              log.debug("manual sync push/pull skipped: sync disabled");
            } else {
              log.warn("manual sync: no transport configured, skipping push/pull");
            }

            const errors = [...result.errors];
            let replayed = 0;

            try {
              throwIfAborted(options.signal);
              const outcome = await replayInbox(inbox, replayContext, options);
              replayed = outcome.applied;
              result = {
                ...result,
                skipped: result.skipped + outcome.skipped,
                deadLettered: result.deadLettered + outcome.deadLettered,
              };
            } catch (err) {
              errors.push(recordError("replay", "manual sync", err));
            }

            log.info("manual sync finished", {
              pushed: result.pushed,
              pulled: result.pulled,
              skipped: result.skipped,
              deadLettered: result.deadLettered,
              replayed,
              errorCount: errors.length,
            });

            return { ...result, replayed, errors };
          }),
        { ...emptyResult({ deferred: true }), replayed: 0 },
      );
    });
  }

  /** Counts pending and failed outbox rows and reads the stored cursor and last error. */
  function getSyncStatus(): SyncStatus {
    const { pending: pendingCount, failed: failedCount } = getOutboxCounts();
    const stored = readSyncMeta(syncmeta);

    return {
      isSyncing: isSyncing(),
      isSynced: pendingCount === 0,
      pendingCount,
      failedCount,
      deadLetterCount: deadletter.size,
      pullCursor: readPullCursor(syncmeta),
      backendId: stored.backendId,
      lastSyncAt: stored.lastSyncAt,
      lastError: stored.lastError,
    };
  }

  /** Calls `listener` with the current status now and again whenever it changes. */
  function subscribeSyncStatus(listener: (status: SyncStatus) => void): () => void {
    statusListeners.add(listener);
    listener(getSyncStatus());
    return () => statusListeners.delete(listener);
  }

  return { sync, manualSync, getSyncStatus, subscribeSyncStatus, withLock };
}
