package eventsourced

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Sync pushes the outbox and pulls the inbox, in that order. One sync runs at
// a time; overlapping callers wait on a context-cancellable gate.
func (e *Engine) Sync(ctx context.Context) (SyncResult, error) {
	var result SyncResult
	if e.isClosed() {
		return result, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.acquireSyncGate(ctx); err != nil {
		return result, err
	}
	defer e.releaseSyncGate()

	e.setSyncing(true, ctx)
	defer e.setSyncing(false, ctx)
	e.emitHook("onSyncStart", func() {
		if e.cfg.Hooks.OnSyncStart != nil {
			e.cfg.Hooks.OnSyncStart(ctx, TriggerSync)
		}
	})

	result = e.pushPull(ctx)
	e.emitHook("onSyncComplete", func() {
		if e.cfg.Hooks.OnSyncComplete != nil {
			e.cfg.Hooks.OnSyncComplete(ctx, TriggerSync, result)
		}
	})
	return result, errors.Join(result.Errors...)
}

// ManualSync also drains unresolved inbox rows even when sync is disabled.
func (e *Engine) ManualSync(ctx context.Context) (ManualSyncResult, error) {
	var combined ManualSyncResult
	if e.isClosed() {
		return combined, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.acquireSyncGate(ctx); err != nil {
		return combined, err
	}
	defer e.releaseSyncGate()

	e.setSyncing(true, ctx)
	defer e.setSyncing(false, ctx)
	e.emitHook("onSyncStart", func() {
		if e.cfg.Hooks.OnSyncStart != nil {
			e.cfg.Hooks.OnSyncStart(ctx, TriggerManualSync)
		}
	})

	enabled, err := e.SyncEnabled(ctx)
	if err != nil {
		return combined, err
	}
	if enabled && e.cfg.Transport != nil {
		combined.SyncResult = e.pushPull(ctx)
	}
	summary, err := e.drainInbox(ctx)
	if err != nil {
		combined.Errors = append(combined.Errors, err)
	} else {
		combined.Replayed = summary.Applied
		combined.Skipped += summary.Skipped
		combined.DeadLettered += summary.DeadLettered
	}
	e.emitHook("onSyncComplete", func() {
		if e.cfg.Hooks.OnSyncComplete != nil {
			e.cfg.Hooks.OnSyncComplete(ctx, TriggerManualSync, combined.SyncResult)
		}
	})
	return combined, errors.Join(combined.Errors...)
}

func (e *Engine) setSyncing(syncing bool, ctx context.Context) {
	e.mu.Lock()
	e.syncing = syncing
	e.mu.Unlock()
	e.notifyStatus(ctx)
}

func (e *Engine) pushPull(ctx context.Context) SyncResult {
	var result SyncResult
	enabled, err := e.SyncEnabled(ctx)
	if err != nil {
		result.Errors = append(result.Errors, err)
		return result
	}
	if !enabled || e.cfg.Transport == nil {
		return result
	}

	pushAttempted := false
	pushFailed := false
	allowed, hold := e.batchVerdict(ctx)
	if !allowed {
		result.BatchHold = hold
		e.log.Info("push held by syncBatch", "pending", hold.PendingCount)
	} else {
		pushAttempted = true
		pushOutcome, err := e.pushOutbox(ctx, e.cfg.Transport)
		result.Pushed = pushOutcome.Pushed
		result.DeadLettered += pushOutcome.DeadLettered
		if err != nil {
			pushFailed = true
			result.Errors = append(result.Errors, err)
			for _, phaseError := range pushOutcome.Errors {
				if !errors.Is(err, phaseError) {
					result.Errors = append(result.Errors, phaseError)
				}
			}
		}
	}

	pullOutcome, err := e.pullInbox(ctx, e.cfg.Transport)
	if err != nil {
		result.Errors = append(result.Errors, err)
	} else {
		result.Pulled = pullOutcome.Pulled
		result.Skipped += pullOutcome.Skipped
		result.DeadLettered += pullOutcome.DeadLettered
	}

	// A backend reset requeues retained history during pull. Upload it in the
	// same sync so recovery does not wait for another cycle.
	if pullOutcome.Requeued > 0 {
		againAllowed, againHold := e.batchVerdict(ctx)
		if againAllowed {
			pushAttempted = true
			pushOutcome, err := e.pushOutbox(ctx, e.cfg.Transport)
			result.Pushed += pushOutcome.Pushed
			result.DeadLettered += pushOutcome.DeadLettered
			if err != nil {
				pushFailed = true
				result.Errors = append(result.Errors, err)
			}
		} else if result.BatchHold == nil {
			result.BatchHold = againHold
		}
	}

	// A held or failed push must not restart the delayMinutes clock.
	stamp := pushAttempted && !pushFailed
	var lastError string
	if len(result.Errors) > 0 {
		lastError = result.Errors[0].Error()
	}
	if err := e.writeSyncOutcome(ctx, stamp, lastError); err != nil {
		result.Errors = append(result.Errors, err)
	}
	return result
}

func (e *Engine) batchVerdict(ctx context.Context) (bool, *BatchHold) {
	if e.cfg.SyncBatch == nil {
		return true, nil
	}
	row, err := scanRow(ctx, e.db,
		"SELECT COUNT(*) AS pending, MIN(timestamp) AS oldest FROM "+
			quoteIdent(e.schema.Outbox())+" WHERE is_synced = 0")
	if err != nil {
		return false, &BatchHold{Message: err.Error()}
	}
	pending := int(intValue(row, "pending"))
	if pending == 0 {
		return true, nil
	}
	hold := &BatchHold{PendingCount: pending, MinEvents: e.cfg.SyncBatch.MinEvents}

	if hold.MinEvents > 0 && pending >= hold.MinEvents {
		return true, nil
	}
	if e.cfg.SyncBatch.Delay > 0 {
		anchor := intValue(row, "oldest")
		meta, err := scanRow(ctx, e.db,
			"SELECT last_sync_at FROM "+quoteIdent(e.schema.SyncMeta())+" WHERE id = 1")
		if err != nil {
			return false, &BatchHold{Message: err.Error()}
		}
		if lastSync := intValue(meta, "last_sync_at"); lastSync > 0 {
			anchor = lastSync
		}
		if anchor > 0 {
			elapsed := e.now().Sub(time.UnixMilli(anchor))
			if elapsed >= e.cfg.SyncBatch.Delay {
				return true, nil
			}
			hold.DelayRemaining = e.cfg.SyncBatch.Delay - elapsed
		}
	}
	hold.Message = fmt.Sprintf("push held: %d pending event(s); %d required", pending, hold.MinEvents)
	return false, hold
}

func (e *Engine) writeSyncOutcome(ctx context.Context, stamp bool, lastError string) error {
	return e.db.Write(ctx, func(tx Executor) error {
		patch := map[string]any{}
		if lastError == "" {
			patch["last_error"] = nil
		} else {
			patch["last_error"] = lastError
		}
		if stamp {
			patch["last_sync_at"] = e.now().UnixMilli()
		}
		return execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1), patch)
	})
}
