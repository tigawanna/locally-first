import type { AutoSyncAlign } from "./types";

/**
 * Longest single wait. Timers in a suspended laptop or a throttled background
 * tab fire late, so the clock re-checks the wall clock at least this often and
 * notices a missed slot within this window.
 */
const SLOT_RECHECK_MS = 60_000;

/**
 * First slot strictly after `nowMs`. Slots are multiples of `everyMs` since the
 * Unix epoch, shifted by `offsetMs`; epoch multiples are UTC wall-clock times,
 * so every device picks the same :00/:15/:30/:45 without time-zone handling.
 */
export function nextAlignedSlot(params: {
  nowMs: number;
  everyMs: number;
  offsetMs?: number;
}): number {
  const { nowMs, everyMs } = params;
  const shift = (params.offsetMs ?? 0) % everyMs;
  return (Math.floor((nowMs - shift) / everyMs) + 1) * everyMs + shift;
}

export type SlotClock = {
  /** Milliseconds until the next slot run. */
  untilSlot: () => number;
  /** Re-check the wall clock now, e.g. after the tab becomes visible again. */
  recheck: () => void;
  stop: () => void;
};

/** Calls `onSlot` once per aligned slot, with optional random jitter per run. */
export function startSlotClock(params: { align: AutoSyncAlign; onSlot: () => void }): SlotClock {
  const { align, onSlot } = params;
  const jitterMs = Math.max(0, align.jitterMs ?? 0);
  let target = 0;
  let timer: ReturnType<typeof setTimeout> | null = null;

  const arm = (nowMs: number): void => {
    target =
      nextAlignedSlot({ nowMs, everyMs: align.everyMs, offsetMs: align.offsetMs }) +
      Math.floor(Math.random() * (jitterMs + 1));
    wait(nowMs);
  };

  const wait = (nowMs: number): void => {
    if (timer !== null) clearTimeout(timer);
    timer = setTimeout(check, Math.min(target - nowMs, SLOT_RECHECK_MS));
  };

  function check(): void {
    const nowMs = Date.now();
    if (nowMs < target) {
      wait(nowMs);
      return;
    }
    arm(nowMs);
    onSlot();
  }

  arm(Date.now());
  return {
    untilSlot: () => target - Date.now(),
    recheck: check,
    stop: () => {
      if (timer !== null) clearTimeout(timer);
      timer = null;
    },
  };
}
