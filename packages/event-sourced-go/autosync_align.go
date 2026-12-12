package eventsourced

import (
	"math/rand/v2"
	"time"
)

// slotRecheck caps how long the slot clock sleeps in one go. Go timers count
// monotonic time, which stops while a laptop is suspended, so one long timer
// would fire late and off-slot after a wake. Waking at least this often to
// compare against the wall clock notices a missed slot within this window.
const slotRecheck = time.Minute

// nextAlignedSlot returns the first slot strictly after now. Slots are
// multiples of every since the Unix epoch, shifted by offset. Epoch multiples
// are UTC wall-clock times, so every device picks the same :00/:15/:30/:45
// without any time-zone handling.
func nextAlignedSlot(now time.Time, every, offset time.Duration) time.Time {
	step := int64(every)
	shift := int64(offset) % step
	ns := now.UnixNano() - shift
	slot := floorDiv(ns, step)
	return time.Unix(0, (slot+1)*step+shift).UTC()
}

// floorDiv rounds toward negative infinity. Go's / truncates toward zero,
// which would pick the wrong slot for times before the offset at the epoch.
func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// slotClock fires once per aligned slot. It is owned by the AutoSync loop
// goroutine alone, so it needs no mutex: only that goroutine reads or resets it.
type slotClock struct {
	every, offset, jitter time.Duration
	target                time.Time // wall-clock time of the next run
	timer                 *time.Timer
}

func newSlotClock(opts AutoSyncOptions) *slotClock {
	clock := &slotClock{every: opts.Align, offset: opts.AlignOffset, jitter: max(opts.AlignJitter, 0)}
	clock.timer = time.NewTimer(time.Hour) // replaced by arm at once
	clock.arm(wallNow())
	return clock
}

// wallNow drops the monotonic reading, so Sub and Before compare wall-clock
// time. That is what a slot is defined by, including across a suspend.
func wallNow() time.Time { return time.Now().Round(0) }

// arm picks the next slot after now, adds this run's random jitter, and sleeps
// toward it.
func (c *slotClock) arm(now time.Time) {
	c.target = nextAlignedSlot(now, c.every, c.offset)
	if c.jitter > 0 {
		c.target = c.target.Add(rand.N(c.jitter + 1)) // rand.N works on any integer type, Duration included
	}
	c.wait(now)
}

func (c *slotClock) wait(now time.Time) {
	// Reset straight after a receive from timer.C is safe: the channel is
	// already drained, so no stale tick can follow.
	c.timer.Reset(min(c.target.Sub(now), slotRecheck))
}

// due runs after each timer fire. It reports whether the slot has arrived and,
// either way, arms the next wait.
func (c *slotClock) due() bool {
	now := wallNow()
	if now.Before(c.target) {
		c.wait(now) // an early recheck: keep sleeping toward the same slot
		return false
	}
	c.arm(now)
	return true
}

// untilSlot is how long until the next slot run.
func (c *slotClock) untilSlot() time.Duration { return c.target.Sub(wallNow()) }

func (c *slotClock) stop() { c.timer.Stop() }
