import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { createMockSyncBackend } from "../../../event-sourced-collection/src/testing/mock-sync-backend";
import { nextSlot, startAutoSync, syncIfDue } from "../auto-sync";
import { SyncBusyError } from "../errors";
import type { SyncResult } from "../types";
import { openDevice } from "./helpers";

const MINUTE = 60_000;
const quarters = { everyMs: 15 * MINUTE };
const at = (time: string) => Date.parse(`2026-12-24T${time}Z`);
const synced: SyncResult = { pushed: 0, pulled: 0, applied: 0, heldBack: 0, deadLettered: 0 };

describe("nextSlot", () => {
  it.each([
    ["just before a slot", "12:14:59", 0, "12:15:00"],
    ["on a slot goes to the next one", "12:15:00", 0, "12:30:00"],
    ["just after a slot", "12:15:00.001", 0, "12:30:00"],
    ["crosses the hour", "12:59:59", 0, "13:00:00"],
    ["offset", "12:14:00", 2 * MINUTE, "12:17:00"],
    ["offset past the period", "12:14:00", 17 * MINUTE, "12:17:00"],
    ["negative offset", "12:14:00", -MINUTE, "12:29:00"],
  ])("%s", (_, now, offsetMs, expected) => {
    expect(nextSlot({ ...quarters, offsetMs }, at(now))).toBe(at(expected));
  });

  it("refuses slots without a length", () => {
    expect(() => nextSlot({ everyMs: 0 })).toThrow(RangeError);
  });
});

describe("startAutoSync", () => {
  beforeEach(() => {
    vi.useFakeTimers({ now: at("12:07:00") });
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("syncs at the start and then once per slot, on every device at the same time", async () => {
    const times: string[] = [];
    const sync = async () => {
      times.push(new Date().toISOString().slice(11, 19));
      return synced;
    };
    const first = startAutoSync({ sync }, { slots: quarters });
    await vi.advanceTimersByTimeAsync(4 * MINUTE);
    const second = startAutoSync({ sync }, { slots: quarters });
    await vi.advanceTimersByTimeAsync(20 * MINUTE);
    expect(times).toEqual(["12:07:00", "12:11:00", "12:15:00", "12:15:00", "12:30:00", "12:30:00"]);
    await first.stop();
    await second.stop();
    await vi.advanceTimersByTimeAsync(60 * MINUTE);
    expect(times).toHaveLength(6);
  });

  it("spreads runs over the jitter and never runs twice in a slot", async () => {
    const sync = vi.fn(async () => synced);
    const autoSync = startAutoSync({ sync }, { slots: { ...quarters, jitterMs: 30_000 } });
    for (let slot = 1; slot <= 20; slot++) {
      const late = autoSync.nextRunAt() - nextSlot(quarters);
      expect(late).toBeGreaterThanOrEqual(0);
      expect(late).toBeLessThanOrEqual(30_000);
      await vi.advanceTimersByTimeAsync(autoSync.nextRunAt() - Date.now());
      expect(sync).toHaveBeenCalledTimes(1 + slot);
    }
    await autoSync.stop();
  });

  it("syncNow starts a run of its own, and a slot does not", async () => {
    const finish: (() => void)[] = [];
    const sync = vi.fn(
      () => new Promise<SyncResult>((resolve) => finish.push(() => resolve(synced))),
    );
    const autoSync = startAutoSync({ sync }, { slots: quarters });
    await vi.advanceTimersByTimeAsync(0);
    const asked = autoSync.syncNow();
    await vi.advanceTimersByTimeAsync(0);
    expect(sync).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(10 * MINUTE);
    expect(sync).toHaveBeenCalledTimes(2);
    let stopped = false;
    const stopping = autoSync.stop().then(() => (stopped = true));
    finish[0]!();
    await vi.advanceTimersByTimeAsync(0);
    expect(stopped).toBe(false);
    finish[1]!();
    await stopping;
    await expect(asked).resolves.toBe(synced);
  });

  it("waits for the next slot after a failure", async () => {
    const sync = vi.fn(async (): Promise<SyncResult> => {
      throw new Error("server down");
    });
    const onError = vi.fn();
    const autoSync = startAutoSync({ sync }, { slots: quarters, onError });
    await vi.advanceTimersByTimeAsync(7 * MINUTE);
    expect(sync).toHaveBeenCalledTimes(1);
    expect(onError).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(2 * MINUTE);
    expect(sync).toHaveBeenCalledTimes(2);
    await expect(autoSync.syncNow()).rejects.toThrow("server down");
    await autoSync.stop();
  });

  it("is quiet when another process is syncing", async () => {
    const onError = vi.fn();
    const sync = async () => {
      throw new SyncBusyError();
    };
    const autoSync = startAutoSync({ sync }, { slots: quarters, onError });
    await vi.advanceTimersByTimeAsync(20 * MINUTE);
    expect(onError).not.toHaveBeenCalled();
    await autoSync.stop();
  });

  it("asks canSync before every run", async () => {
    const sync = vi.fn(async () => synced);
    let isSignedIn = false;
    const autoSync = startAutoSync({ sync }, { slots: quarters, canSync: () => isSignedIn });
    await vi.advanceTimersByTimeAsync(10 * MINUTE);
    expect(await autoSync.syncNow()).toBeNull();
    expect(sync).not.toHaveBeenCalled();
    isSignedIn = true;
    expect(await autoSync.syncNow()).toEqual(synced);
    await autoSync.stop();
  });

  it("catches up on a missed slot after a sleep, once", async () => {
    const sync = vi.fn(async () => synced);
    const autoSync = startAutoSync({ sync }, { slots: quarters });
    await vi.advanceTimersByTimeAsync(0);
    vi.setSystemTime(at("14:40:00"));
    autoSync.recheck();
    autoSync.recheck();
    await vi.advanceTimersByTimeAsync(0);
    expect(sync).toHaveBeenCalledTimes(2);
    expect(autoSync.nextRunAt()).toBe(at("14:45:00"));
    vi.setSystemTime(at("09:01:00"));
    autoSync.recheck();
    expect(autoSync.nextRunAt()).toBe(at("09:15:00"));
    await autoSync.stop();
  });
});

describe("syncIfDue", () => {
  it("syncs once per slot, however often the task runs", async () => {
    const backend = createMockSyncBackend();
    const device = await openDevice({ sync: backend });
    const slots = { everyMs: 24 * 60 * MINUTE };
    expect(await syncIfDue(device.events, slots)).not.toBeNull();
    expect(await syncIfDue(device.events, slots)).toBeNull();
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(await syncIfDue(device.events, { everyMs: 50 })).not.toBeNull();
  });

  it.each([
    ["in the window, synced before the slot", 20, 50, true],
    ["in the window, synced since the slot", 20, 10, false],
    ["after the window, synced in the previous slot", 40, 50, false],
    ["after the window, missed the previous slot too", 40, 101, true],
    ["after the window, never synced", 40, null, true],
    ["the clock was set back", 40, -5, true],
  ])("hourly with a window: %s", async (_, minutesIntoSlot, minutesSinceSync, isDue) => {
    // Half a minute of slack, because the clock runs on during the test.
    const slots = {
      everyMs: 60 * MINUTE,
      offsetMs: (Date.now() % (60 * MINUTE)) - (minutesIntoSlot - 0.5) * MINUTE,
    };
    let lastSyncAt: number | null = null;
    if (minutesSinceSync !== null) lastSyncAt = Date.now() - minutesSinceSync * MINUTE;
    const events = {
      state: async () => ({ clientId: "", backendId: null, pullCursor: 0, lastSyncAt }),
      sync: async () => synced,
    };
    const result = await syncIfDue(events, slots, { windowMs: 20 * MINUTE });
    expect(result).toEqual(isDue ? synced : null);
  });

  it("does nothing while the app syncs, and reports real failures", async () => {
    const state = async () => ({ clientId: "", backendId: null, pullCursor: 0, lastSyncAt: null });
    const failWith = (error: Error) => async () => {
      throw error;
    };
    expect(await syncIfDue({ state, sync: failWith(new SyncBusyError()) }, quarters)).toBeNull();
    const offline = syncIfDue({ state, sync: failWith(new Error("offline")) }, quarters);
    await expect(offline).rejects.toThrow("offline");
  });
});
