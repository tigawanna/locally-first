package eventsourced

import (
	"context"
	"sync"
	"time"
)

// AutoSync schedules Sync calls for an engine. Stop it before closing the
// engine, or cancel the context passed to StartAutoSync.
type AutoSync struct {
	engine *Engine
	opts   AutoSyncOptions
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	stopped bool
	waiters []chan SyncResult
	notify  chan struct{}
}

// StartAutoSync schedules an initial run, then syncs on the optional interval
// or aligned slots, after failures, and on explicit SyncNow calls.
func (e *Engine) StartAutoSync(parent context.Context, opts AutoSyncOptions) (*AutoSync, error) {
	if e.isClosed() {
		return nil, ErrClosed
	}
	if parent == nil {
		parent = context.Background()
	}
	if opts.Debounce < 0 {
		opts.Debounce = 0
	}
	if opts.Debounce == 0 {
		opts.Debounce = 250 * time.Millisecond
	}
	if opts.RetryDelay < 0 {
		opts.RetryDelay = 0
	}
	if opts.RetryDelay == 0 {
		opts.RetryDelay = 5 * time.Second
	}
	if opts.IsOnline == nil {
		opts.IsOnline = func() bool { return true }
	}

	ctx, cancel := context.WithCancel(parent)
	controller := &AutoSync{
		engine: e, opts: opts, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), notify: make(chan struct{}, 1),
	}
	go controller.loop()
	return controller, nil
}

func (a *AutoSync) loop() {
	defer close(a.done)

	timer := time.NewTimer(0) // initial run
	defer timer.Stop()
	var ticker *time.Ticker
	var ticks <-chan time.Time
	// A nil channel blocks forever in select, so whichever schedule is off
	// simply never fires: no extra flags needed.
	var slots *slotClock
	var slotTicks <-chan time.Time
	var holdUntil time.Time // aligned: the server asked us to wait until then
	if a.opts.Align > 0 {
		slots = newSlotClock(a.opts)
		slotTicks = slots.timer.C
		defer slots.stop()
	} else if a.opts.Interval > 0 {
		ticker = time.NewTicker(a.opts.Interval)
		ticks = ticker.C
		defer ticker.Stop()
	}

	reset := func(delay time.Duration) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(delay)
	}

	for {
		select {
		case <-a.ctx.Done():
			a.finishWaiters(SyncResult{})
			return
		case <-a.notify:
			reset(a.opts.Debounce)
		case <-ticks:
			reset(0)
		case <-slotTicks:
			// A slot inside a server batch hold is skipped; the hold's own
			// timer runs the sync when it ends.
			if slots.due() && !wallNow().Before(holdUntil) {
				reset(0)
			}
		case <-timer.C:
			// Offline: skip this run and release SyncNow callers; the next
			// tick, local edit or SyncNow tries again.
			if !a.opts.IsOnline() {
				a.finishWaiters(SyncResult{})
				continue
			}
			result, err := a.engine.Sync(a.ctx)

			if err != nil || len(result.Errors) > 0 {
				if a.ctx.Err() == nil {
					if a.opts.OnError != nil {
						a.opts.OnError(result)
					}
					// Aligned: the next slot is the retry, so a failing
					// server is not hit between slots.
					if slots == nil {
						reset(a.opts.RetryDelay)
					}
				}
			} else if hold := result.BatchHold; hold != nil && hold.DelayRemaining > 0 {
				// Aligned: a hold that ends before the next slot is covered
				// by that slot's run.
				if slots == nil || hold.DelayRemaining > slots.untilSlot() {
					holdUntil = wallNow().Add(hold.DelayRemaining)
					reset(hold.DelayRemaining)
				}
			}
			a.finishWaiters(result)
		}
	}
}

func (a *AutoSync) finishWaiters(result SyncResult) {
	a.mu.Lock()
	waiters := a.waiters
	a.waiters = nil
	a.mu.Unlock()
	for _, waiter := range waiters {
		waiter <- result
	}
}

// SyncNow schedules a sync and coalesces with one already running or queued.
func (a *AutoSync) SyncNow(ctx context.Context) (SyncResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	waiter := make(chan SyncResult, 1)
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return SyncResult{}, nil
	}
	a.waiters = append(a.waiters, waiter)
	a.mu.Unlock()

	select {
	case a.notify <- struct{}{}:
	default:
	}
	select {
	case result := <-waiter:
		return result, nil
	case <-ctx.Done():
		return SyncResult{}, ctx.Err()
	case <-a.ctx.Done():
		return SyncResult{}, nil
	}
}

// Stop cancels queued work and waits for the scheduling goroutine to exit.
func (a *AutoSync) Stop() {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return
	}
	a.stopped = true
	a.mu.Unlock()
	a.cancel()
	<-a.done
}
