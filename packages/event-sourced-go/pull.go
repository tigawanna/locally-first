package eventsourced

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// PullOutcome reports one pull pass.
type PullOutcome struct {
	Pulled       int
	Skipped      int
	DeadLettered int
	Requeued     int
}

// pullInbox pages through server events, records them in the inbox and replays
// them into domain tables. The cursor only moves past resolved events.
func (e *Engine) pullInbox(ctx context.Context, transport Transport) (PullOutcome, error) {
	var outcome PullOutcome
	if transport == nil {
		return outcome, nil
	}
	cursor, err := e.readPullCursor(ctx)
	if err != nil {
		return outcome, err
	}
	cursor -= int64(e.cfg.PullOverlap)
	if cursor < 0 {
		cursor = 0
	}

	identityChecked := false
	hasMore := true
	for page := 0; hasMore; page++ {
		if err := ctx.Err(); err != nil {
			return outcome, err
		}
		if page >= e.cfg.MaxPullPages {
			return outcome, &PullPageLimitError{MaxPages: e.cfg.MaxPullPages}
		}

		response, err := transport.Pull(ctx, cursor)
		if err != nil {
			return outcome, err
		}
		if !identityChecked && response.BackendID != nil {
			identityChecked = true
			reset, requeued, err := e.reconcileBackend(ctx, *response.BackendID)
			if err != nil {
				return outcome, err
			}
			if reset {
				outcome.Requeued += requeued
				cursor = 0
				continue
			}
		}
		if len(response.Events) == 0 {
			break
		}

		events := append([]ServerEvent(nil), response.Events...)
		sort.SliceStable(events, func(i, j int) bool { return events[i].GlobalSeq < events[j].GlobalSeq })
		halted := false
		for _, event := range events {
			if err := ctx.Err(); err != nil {
				return outcome, err
			}
			input := serverEventToReplay(event)
			localOrigin, err := e.isLocalOrigin(ctx, event)
			if err != nil {
				return outcome, err
			}
			applied, err := e.isAlreadyApplied(ctx, event)
			if err != nil {
				return outcome, err
			}
			contained := false
			if localOrigin && !applied {
				contained, err = e.keepNewerQueuedEdit(ctx, event)
				if err != nil {
					return outcome, err
				}
			}
			if localOrigin && (applied || contained) {
				if e.cfg.RecordLocalEchoes {
					// Recorded already resolved, like the TypeScript engine's
					// markInboxEventResolved: the row watermark proves it is applied.
					if err := e.db.Write(ctx, func(tx Executor) error {
						if err := e.insertInbox(ctx, tx, input); err != nil {
							return err
						}
						return e.resolveInbox(ctx, tx, input.EventID, false, "")
					}); err != nil {
						return outcome, err
					}
				}
				continue
			}
			if localOrigin && !e.cfg.RecordLocalEchoes {
				result, err := e.replayDetached(ctx, input)
				if err != nil {
					return outcome, err
				}
				if result.Status == "halted" {
					halted = true
					break
				}
				outcome.apply(result)
				continue
			}

			result, err := e.applyInboxEvent(ctx, inboxFromReplayInput(input))
			if err != nil {
				return outcome, err
			}
			if result.Status == "halted" {
				halted = true
				break
			}
			outcome.apply(result)
		}
		if halted {
			break
		}

		next := cursor
		for _, event := range events {
			if event.GlobalSeq > next {
				next = event.GlobalSeq
			}
		}
		if response.Cursor != "" {
			var serverCursor int64
			_, err := fmt.Sscan(response.Cursor, &serverCursor)
			if err == nil && serverCursor > next {
				next = serverCursor
			}
		}
		if next <= cursor {
			e.log.Warn("pull stopped: cursor did not advance", "cursor", cursor)
			break
		}
		cursor = next
		if err := e.writePullCursor(ctx, cursor); err != nil {
			return outcome, err
		}
		hasMore = response.HasMore
	}
	return outcome, nil
}

func (outcome *PullOutcome) apply(result ReplayOutcome) {
	switch result.Status {
	case "applied":
		outcome.Pulled++
	case "skipped":
		outcome.Skipped++
	case "deadLettered":
		outcome.DeadLettered++
	}
}

func serverEventToReplay(event ServerEvent) replayEventInput {
	version := 1
	if event.SchemaVersion != nil {
		version = *event.SchemaVersion
	}
	var previous Payload
	if event.Previous != nil {
		previous = *event.Previous
	}
	return replayEventInput{
		EventID: event.EventID, CollectionID: event.CollectionID, Type: event.Type,
		Key: event.Key, Payload: event.Payload, Previous: previous, SchemaVersion: version,
		GlobalSeq: event.GlobalSeq, ClientID: event.ClientID, Timestamp: event.Timestamp,
	}
}

// isLocalOrigin is true when this device authored the event. An event that was
// still queued is marked synced, because the pull proves the server has it.
func (e *Engine) isLocalOrigin(ctx context.Context, event ServerEvent) (bool, error) {
	queued, err := scanRow(ctx, e.db,
		"SELECT is_synced FROM "+quoteIdent(e.schema.Outbox())+" WHERE event_id = ? LIMIT 1", event.EventID)
	if err != nil {
		return false, err
	}
	if queued != nil {
		if boolValue(queued, "is_synced") {
			return true, nil
		}
		// The server has the event although the answer to its push was lost.
		// Sending it again is not needed and a strict server might refuse it.
		return true, e.db.Write(ctx, func(tx Executor) error {
			return e.markOutboxSynced(ctx, tx, event.EventID, event.GlobalSeq)
		})
	}
	e.mu.Lock()
	clientID := e.clientID
	e.mu.Unlock()
	return event.ClientID != nil && *event.ClientID == clientID, nil
}

func (e *Engine) isAlreadyApplied(ctx context.Context, event ServerEvent) (bool, error) {
	watermark, err := e.readGlobalSeq(ctx, e.db, event.CollectionID, event.Key)
	if err != nil {
		return false, err
	}
	return watermark != nil && *watermark >= event.GlobalSeq, nil
}

// keepNewerQueuedEdit handles this device's own event coming back while the row
// shows a newer edit that is still queued. That happens when the server took
// the event but its answer was lost. It returns true when the event must not be
// applied, because the edit already contains it.
func (e *Engine) keepNewerQueuedEdit(ctx context.Context, event ServerEvent) (bool, error) {
	var hasNewerEdit bool
	err := e.db.Write(ctx, func(tx Executor) error {
		var err error
		hasNewerEdit, err = e.showsNewerQueuedEdit(ctx, tx, event.CollectionID, event.Key, event.EventID)
		if err != nil || !hasNewerEdit {
			return err
		}
		return e.markContained(ctx, tx, event.CollectionID, event.Key, event.GlobalSeq)
	})
	return hasNewerEdit, err
}

// replayDetached is the recordLocalEchoes=false path: replay without adding an
// inbox row, unless the replay fails and the attempt must be recorded.
func (e *Engine) replayDetached(ctx context.Context, event replayEventInput) (ReplayOutcome, error) {
	var outcome ReplayOutcome
	err := e.db.Write(ctx, func(tx Executor) error {
		outcome = e.replayEvent(ctx, tx, event)
		if outcome.Status == "failed" {
			return errReplayFailed
		}
		return nil
	})
	if err == nil {
		e.emitReplayHooks(ctx, InboxEntry{
			EventID: event.EventID, CollectionID: event.CollectionID, Type: event.Type,
			Key: event.Key, Payload: event.Payload, GlobalSeq: event.GlobalSeq,
		}, outcome)
		return outcome, nil
	}
	if !errors.Is(err, errReplayFailed) {
		return outcome, err
	}
	return e.applyInboxEvent(ctx, inboxFromReplayInput(event))
}

func inboxFromReplayInput(event replayEventInput) InboxEntry {
	return InboxEntry{
		EventID: event.EventID, GlobalSeq: event.GlobalSeq, CollectionID: event.CollectionID,
		Type: event.Type, Key: event.Key, Payload: event.Payload, Previous: event.Previous,
		ClientID: event.ClientID, SchemaVersion: event.SchemaVersion, Timestamp: event.Timestamp,
	}
}

func (e *Engine) writePullCursor(ctx context.Context, cursor int64) error {
	return e.db.Write(ctx, func(tx Executor) error {
		return execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1),
			map[string]any{"pull_cursor": cursor})
	})
}

// reconcileBackend detects a wiped or swapped server. resetCursor rebuilds the
// local replica in one transaction, so there is no separate commit marker.
func (e *Engine) reconcileBackend(ctx context.Context, received string) (bool, int, error) {
	var reset bool
	var requeued int
	err := e.db.Write(ctx, func(tx Executor) error {
		row, err := scanRow(ctx, tx, "SELECT backend_id FROM "+quoteIdent(e.schema.SyncMeta())+" WHERE id = 1")
		if err != nil {
			return err
		}
		stored := nullableText(row, "backend_id")
		if stored != nil && *stored == received {
			return nil
		}
		if stored == nil {
			return execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1),
				map[string]any{"backend_id": received})
		}

		e.emitHook("onBackendMismatch", func() {
			if e.cfg.Hooks.OnBackendMismatch != nil {
				e.cfg.Hooks.OnBackendMismatch(ctx, stored, received, e.cfg.BackendMismatch)
			}
		})
		if e.cfg.BackendMismatch == "fail" {
			return &BackendMismatchError{Expected: *stored, Received: received}
		}
		if e.cfg.BackendMismatch == "ignore" {
			e.log.Warn("backend identity changed; ignoring", "expected", *stored, "received", received)
			return nil
		}
		if e.cfg.BackendMismatch != "resetCursor" {
			return fmt.Errorf("es: unknown backendMismatch policy %q", e.cfg.BackendMismatch)
		}

		// Authoritative rebuild, in one transaction. No separate commit marker
		// is needed: either all of this happened or none of it did.
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+quoteIdent(e.schema.Inbox())); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+quoteIdent(e.schema.RowVersions())); err != nil {
			return err
		}
		for _, id := range e.order {
			store := e.stores[id]
			if store.IsLocalOnly() {
				continue
			}
			keys, err := e.storeKeys(ctx, tx, id)
			if err != nil {
				return err
			}
			for _, key := range keys {
				if _, err := store.Delete(ctx, tx, key); err != nil {
					return err
				}
			}
		}

		nextClientID := e.newID()
		e.mu.Lock()
		e.clientID = nextClientID
		e.mu.Unlock()

		synced, err := scanRows(ctx, tx,
			"SELECT event_id, collection_id FROM "+quoteIdent(e.schema.Outbox())+" WHERE is_synced = 1")
		if err != nil {
			return err
		}
		for _, row := range synced {
			collection := textValue(row, "collection_id")
			store, registered := e.stores[collection]
			if !registered || store.IsLocalOnly() {
				continue
			}
			if err := execPatch(ctx, tx, e.schema.Outbox(), "event_id", textValue(row, "event_id"), map[string]any{
				"is_synced": int64(0), "sync_status": "pending", "global_seq": nil,
				"base_version": nil, "attempt_count": 0, "next_attempt_at": nil,
				"last_error": nil, "last_error_code": nil, "retryable": nil,
			}); err != nil {
				return err
			}
			requeued++
		}

		if err := execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1), map[string]any{
			"backend_id": received, "client_id": nextClientID,
			"pull_cursor": 0, "last_error": nil,
		}); err != nil {
			return err
		}
		reset = true
		return nil
	})
	return reset, requeued, err
}
