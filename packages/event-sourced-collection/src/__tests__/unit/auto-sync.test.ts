import type { Collection } from "@tanstack/db";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import { createAutoSyncController } from "../../core/auto-sync";
import type { OutboxEntry, SyncResult } from "../../core/types";

const result: SyncResult = {
  pushed: 0,
  pulled: 0,
  skipped: 0,
  deadLettered: 0,
  deferred: false,
  batchHold: null,
  errors: [],
};

afterEach(() => {
  vi.useRealTimers();
});

describe("auto sync", () => {
  it("coalesces pending changes and respects the sync-enabled gate", async () => {
    vi.useFakeTimers();
    let enabled = true;
    let onPending:
      | ((
          changes: Array<{
            type: string;
            value: { sync: boolean };
            previousValue?: { sync: boolean };
          }>,
        ) => void)
      | undefined;
    const sync = vi.fn(async () => result);
    const outbox = {
      subscribeChanges: (
        listener: (
          changes: Array<{
            type: string;
            value: { sync: boolean };
            previousValue?: { sync: boolean };
          }>,
        ) => void,
      ) => {
        onPending = listener;
        return { unsubscribe: () => undefined };
      },
    } as unknown as Collection<OutboxEntry, string>;

    const controller = createAutoSyncController(
      {
        sync,
        getSyncEnabled: () => enabled,
        collections: { outbox },
      },
      { debounceMs: 250 },
    );

    await vi.runOnlyPendingTimersAsync();
    expect(sync).toHaveBeenCalledTimes(1);

    onPending?.([{ type: "update", value: { sync: true }, previousValue: { sync: false } }]);
    await vi.advanceTimersByTimeAsync(250);
    expect(sync).toHaveBeenCalledTimes(1);

    onPending?.([{ type: "insert", value: { sync: false } }]);
    onPending?.([{ type: "insert", value: { sync: false } }]);
    await vi.advanceTimersByTimeAsync(249);
    expect(sync).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(sync).toHaveBeenCalledTimes(2);

    enabled = false;
    await controller.syncNow();
    expect(sync).toHaveBeenCalledTimes(2);
    controller.stop();
  });

  it("retries failed automatic syncs after the configured delay", async () => {
    vi.useFakeTimers();
    const sync = vi
      .fn<() => Promise<SyncResult>>()
      .mockResolvedValueOnce({ ...result, errors: [new Error("offline")] })
      .mockResolvedValue(result);
    const outbox = {
      subscribeChanges: () => ({ unsubscribe: () => undefined }),
    } as unknown as Collection<OutboxEntry, string>;
    const onError = vi.fn();
    const controller = createAutoSyncController(
      { sync, getSyncEnabled: () => true, collections: { outbox } },
      { retryDelayMs: 1000, onError },
    );

    await vi.runOnlyPendingTimersAsync();
    expect(onError).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(999);
    expect(sync).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(sync).toHaveBeenCalledTimes(2);
    controller.stop();
  });
});
