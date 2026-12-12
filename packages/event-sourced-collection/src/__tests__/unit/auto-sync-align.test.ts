import type { Collection } from "@tanstack/db";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { nextAlignedSlot } from "../../core/auto-sync-align";
import { createAutoSyncController } from "../../core/auto-sync";
import type { OutboxEntry, SyncResult } from "../../core/types";

const MINUTE = 60_000;
const SLOT = 15 * MINUTE;
const at = (iso: string): number => Date.parse(iso);

const ok: SyncResult = {
  pushed: 0,
  pulled: 0,
  skipped: 0,
  deadLettered: 0,
  deferred: false,
  batchHold: null,
  errors: [],
};

type PendingListener = (changes: Array<{ type: string; value: { sync: boolean } }>) => void;

function harness(params: { sync: () => Promise<SyncResult> }) {
  let onPending: PendingListener | undefined;
  const outbox = {
    subscribeChanges: (listener: PendingListener) => {
      onPending = listener;
      return { unsubscribe: () => undefined };
    },
  } as unknown as Collection<OutboxEntry, string>;
  const db = { sync: params.sync, getSyncEnabled: () => true, collections: { outbox } };
  return { db, edit: () => onPending?.([{ type: "insert", value: { sync: false } }]) };
}

describe("nextAlignedSlot", () => {
  it.each([
    ["just before a slot", "2026-12-12T12:14:59Z", 0, "2026-12-12T12:15:00Z"],
    ["exactly on a slot goes to the next one", "2026-12-12T12:15:00Z", 0, "2026-12-12T12:30:00Z"],
    ["crosses the hour", "2026-12-12T12:59:59Z", 0, "2026-12-12T13:00:00Z"],
    ["time zones do not matter", "2026-12-12T15:14:59+03:00", 0, "2026-12-12T12:15:00Z"],
    ["offset shifts the slot", "2026-12-12T12:14:00Z", 2 * MINUTE, "2026-12-12T12:17:00Z"],
    ["offset wraps past the period", "2026-12-12T12:14:00Z", 17 * MINUTE, "2026-12-12T12:17:00Z"],
  ])("%s", (_name, now, offsetMs, want) => {
    expect(nextAlignedSlot({ nowMs: at(now), everyMs: SLOT, offsetMs })).toBe(at(want));
  });
});

describe("aligned auto sync", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(at("2026-12-12T12:10:00Z"));
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("runs at once, then on each slot, batching edits into the slot run", async () => {
    const sync = vi.fn(async () => ok);
    const { db, edit } = harness({ sync });
    const controller = createAutoSyncController(db, {
      align: { everyMs: SLOT },
      intervalMs: 1_000,
    });

    await vi.advanceTimersByTimeAsync(0);
    expect(sync).toHaveBeenCalledTimes(1); // start-up run is immediate

    edit();
    edit();
    await vi.advanceTimersByTimeAsync(4 * MINUTE + 59_000); // 12:14:59
    expect(sync).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(1_000); // 12:15:00
    expect(sync).toHaveBeenCalledTimes(2);
    expect(Date.now()).toBe(at("2026-12-12T12:15:00Z"));

    await vi.advanceTimersByTimeAsync(SLOT); // 12:30:00, with nothing pending
    expect(sync).toHaveBeenCalledTimes(3);
    controller.stop();
  });

  it("retries a failed run at the next slot, not after retryDelayMs", async () => {
    const failed: SyncResult = { ...ok, errors: [new Error("server down")] };
    const sync = vi.fn(async () => failed);
    const onError = vi.fn();
    const { db } = harness({ sync });
    const controller = createAutoSyncController(db, {
      align: { everyMs: SLOT },
      retryDelayMs: 1_000,
      onError,
    });

    await vi.advanceTimersByTimeAsync(4 * MINUTE + 59_000);
    expect(sync).toHaveBeenCalledTimes(1);
    expect(onError).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(sync).toHaveBeenCalledTimes(2);
    controller.stop();
  });

  it("keeps syncNow immediate", async () => {
    const sync = vi.fn(async () => ok);
    const { db } = harness({ sync });
    const controller = createAutoSyncController(db, { align: { everyMs: SLOT } });
    await vi.advanceTimersByTimeAsync(0);

    const pending = controller.syncNow();
    await vi.advanceTimersByTimeAsync(0);
    await pending;
    expect(sync).toHaveBeenCalledTimes(2);
    controller.stop();
  });

  it("honours a batch hold that outlasts the next slot", async () => {
    const held: SyncResult = {
      ...ok,
      batchHold: { delayRemainingMs: 7 * MINUTE } as SyncResult["batchHold"],
    };
    const sync = vi.fn(async () => held);
    const { db } = harness({ sync });
    vi.setSystemTime(at("2026-12-12T12:14:00Z"));
    const controller = createAutoSyncController(db, { align: { everyMs: SLOT } });

    await vi.advanceTimersByTimeAsync(0); // 12:14 run asks to wait 7 min (until 12:21)
    sync.mockResolvedValue(ok);
    await vi.advanceTimersByTimeAsync(MINUTE); // 12:15: inside the hold, so the slot is skipped
    expect(sync).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(6 * MINUTE); // 12:21: the hold ends and runs
    expect(sync).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(9 * MINUTE); // 12:30: back on slots
    expect(sync).toHaveBeenCalledTimes(3);
    controller.stop();
  });

  it("spreads slot runs over the jitter window", async () => {
    vi.spyOn(Math, "random").mockReturnValue(0.5);
    const sync = vi.fn(async () => ok);
    const { db } = harness({ sync });
    const controller = createAutoSyncController(db, { align: { everyMs: SLOT, jitterMs: 30_000 } });
    await vi.advanceTimersByTimeAsync(5 * MINUTE + 14_000);
    expect(sync).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1_000); // 12:15:15
    expect(sync).toHaveBeenCalledTimes(2);
    controller.stop();
  });
});
