package eventsourced

import (
	"context"
	"fmt"
)

func deadLetterFromRow(row map[string]any, keyColumn string) DeadLetterEntry {
	entry := DeadLetterEntry{
		EventID: textValue(row, "event_id"), Direction: textValue(row, "direction"),
		Reason: textValue(row, "reason"), Message: textValue(row, "message"),
		Code: nullableText(row, "code"), AttemptCount: int(intValue(row, "attempt_count")),
		FailedAt: intValue(row, "failed_at"), CollectionID: textValue(row, "collection_id"),
		Type: MutationType(textValue(row, "type")), Key: rowKey(row, "payload", keyColumn),
		Payload: payloadValue(row, "payload"), Previous: payloadValue(row, "previous"),
		ClientID: nullableText(row, "client_id"), SchemaVersion: int(intValue(row, "schema_version")),
		BaseVersion: nullableText(row, "base_version"), Timestamp: intValue(row, "timestamp"),
		LocalSeq: nullableInt(row, "local_seq"), GlobalSeq: nullableInt(row, "global_seq"),
	}
	if value := nullableText(row, "tx_id"); value != nil {
		entry.TxID = value
	}
	return entry
}

// DeadLetters lists parked events, oldest first. An empty eventID means all.
func (e *Engine) DeadLetters(ctx context.Context) ([]DeadLetterEntry, error) {
	rows, err := scanRows(ctx, e.db,
		"SELECT * FROM "+quoteIdent(e.schema.DeadLetter())+
			" ORDER BY COALESCE(local_seq, global_seq, 0), event_id")
	if err != nil {
		return nil, err
	}
	entries := make([]DeadLetterEntry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, deadLetterFromRow(row, e.keyColumn(textValue(row, "collection_id"))))
	}
	return entries, nil
}

func (e *Engine) selectedDeadLetters(ctx context.Context, tx Executor, eventID string) ([]DeadLetterEntry, error) {
	query := "SELECT * FROM " + quoteIdent(e.schema.DeadLetter()) +
		" ORDER BY COALESCE(local_seq, global_seq, 0), event_id"
	args := []any{}
	if eventID != "" {
		query = "SELECT * FROM " + quoteIdent(e.schema.DeadLetter()) + " WHERE event_id = ?"
		args = append(args, eventID)
	}
	rows, err := scanRows(ctx, tx, query, args...)
	if err != nil {
		return nil, err
	}
	entries := make([]DeadLetterEntry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, deadLetterFromRow(row, e.keyColumn(textValue(row, "collection_id"))))
	}
	return entries, nil
}

// RetryDeadLetter returns outbound entries to the server and inbound entries
// to the inbox. Empty eventID retries everything. Superseded entries are
// discarded instead of overwriting newer state.
func (e *Engine) RetryDeadLetter(ctx context.Context, eventID string) (int, error) {
	if e.isClosed() {
		return 0, ErrClosed
	}
	var cleared int
	var outbound []DeadLetterEntry
	err := e.db.Write(ctx, func(tx Executor) error {
		entries, err := e.selectedDeadLetters(ctx, tx, eventID)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.Direction == "inbound" {
				input := replayEventInput{
					EventID: entry.EventID, CollectionID: entry.CollectionID, Type: entry.Type,
					Key: entry.Key, Payload: entry.Payload, Previous: entry.Previous,
					SchemaVersion: entry.SchemaVersion, GlobalSeq: valueOrZero(entry.GlobalSeq),
					ClientID: entry.ClientID, Timestamp: entry.Timestamp,
				}
				if err := e.insertInbox(ctx, tx, input); err != nil {
					return err
				}
				if err := e.deleteDeadLetterRow(ctx, tx, entry.EventID); err != nil {
					return err
				}
				cleared++
				continue
			}
			if e.isSuperseded(ctx, tx, entry) {
				if err := e.deleteDeadLetterRow(ctx, tx, entry.EventID); err != nil {
					return err
				}
				cleared++
				continue
			}
			outbound = append(outbound, entry)
		}
		return nil
	})
	if err != nil {
		return cleared, err
	}
	if len(outbound) > 0 {
		if e.cfg.Transport == nil {
			return cleared, ErrNoTransport
		}
		events := make([]OutboundEvent, 0, len(outbound))
		for _, entry := range outbound {
			events = append(events, toOutboundEvent(OutboxEntry{
				EventID: entry.EventID, CollectionID: entry.CollectionID, Type: entry.Type,
				Key: entry.Key, Payload: entry.Payload, Previous: entry.Previous,
				TxID: valueOrZeroString(entry.TxID), ClientID: valueOrZeroString(entry.ClientID),
				SchemaVersion: entry.SchemaVersion, BaseVersion: entry.BaseVersion, Timestamp: entry.Timestamp,
			}, e.cfg.SendPrevious, e.cfg.ConflictDetection))
		}
		response, err := e.cfg.Transport.Push(ctx, events)
		if err != nil {
			return cleared, err
		}
		confirmed := make(map[string]int64, len(response.Confirmed))
		for _, item := range response.Confirmed {
			confirmed[item.EventID] = item.GlobalSeq
		}
		err = e.db.Write(ctx, func(tx Executor) error {
			for _, entry := range outbound {
				seq, ok := confirmed[entry.EventID]
				if !ok {
					for _, failure := range response.Failed {
						if failure.EventID == entry.EventID {
							return execPatch(ctx, tx, e.schema.DeadLetter(), "event_id", entry.EventID, map[string]any{
								"attempt_count": entry.AttemptCount + 1, "message": failure.Message,
								"failed_at": e.now().UnixMilli(),
							})
						}
					}
					continue
				}
				if err := e.deleteDeadLetterRow(ctx, tx, entry.EventID); err != nil {
					return err
				}
				hasNewerEdit, err := e.showsNewerQueuedEdit(ctx, tx, entry.CollectionID, entry.Key, entry.EventID)
				if err != nil {
					return err
				}
				if hasNewerEdit {
					if err := e.markContained(ctx, tx, entry.CollectionID, entry.Key, seq); err != nil {
						return err
					}
					continue
				}
				outcome := e.replayEvent(ctx, tx, replayEventInput{
					EventID: entry.EventID, CollectionID: entry.CollectionID, Type: entry.Type,
					Key: entry.Key, Payload: entry.Payload, Previous: entry.Previous,
					SchemaVersion: entry.SchemaVersion, GlobalSeq: seq, Timestamp: entry.Timestamp,
				})
				if outcome.Status == "failed" {
					e.log.Warn("retried dead letter could not be re-applied", "eventId", entry.EventID)
				}
				cleared++
			}
			return nil
		})
		if err != nil {
			return cleared, err
		}
	}
	if cleared > 0 {
		e.notifyStatus(ctx)
	}
	return cleared, nil
}

func (e *Engine) isSuperseded(ctx context.Context, tx Executor, entry DeadLetterEntry) bool {
	store, ok := e.stores[entry.CollectionID]
	if ok && store.IsLocalOnly() {
		return true
	}
	rows, err := scanRows(ctx, tx,
		"SELECT local_seq FROM "+quoteIdent(e.schema.Outbox())+
			" WHERE collection_id = ? AND key = ?", entry.CollectionID, KeyString(entry.Key))
	if err != nil {
		return false
	}
	for _, row := range rows {
		if intValue(row, "local_seq") > valueOrZero(entry.LocalSeq) {
			return true
		}
	}
	headVersion, err := e.readRowVersion(ctx, tx, entry.CollectionID, entry.Key)
	if err != nil || headVersion == nil || *headVersion == entry.EventID {
		return false
	}
	// Rejecting the event put the row back at its base; nothing newer arrived.
	if entry.BaseVersion != nil && *headVersion == *entry.BaseVersion {
		return false
	}
	headSeq, err := e.readGlobalSeq(ctx, tx, entry.CollectionID, entry.Key)
	return err == nil && headSeq != nil
}

func (e *Engine) deleteDeadLetterRow(ctx context.Context, tx Executor, eventID string) error {
	_, err := tx.ExecContext(ctx,
		"DELETE FROM "+quoteIdent(e.schema.DeadLetter())+" WHERE event_id = ?", eventID)
	return err
}

// DiscardDeadLetter permanently drops parked events. Empty eventID drops all.
func (e *Engine) DiscardDeadLetter(ctx context.Context, eventID string) (int, error) {
	if e.isClosed() {
		return 0, ErrClosed
	}
	var count int
	err := e.db.Write(ctx, func(tx Executor) error {
		statement := "DELETE FROM " + quoteIdent(e.schema.DeadLetter())
		args := []any{}
		if eventID != "" {
			statement += " WHERE event_id = ?"
			args = append(args, eventID)
		}
		result, err := tx.ExecContext(ctx, statement, args...)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		count = int(affected)
		return err
	})
	if err == nil && count > 0 {
		e.notifyStatus(ctx)
	}
	return count, err
}

// PruneSyncedEvents deletes confirmed outbox rows and resolved inbox rows older
// than the cutoff, always keeping the newest KeepLast per queue.
func (e *Engine) PruneSyncedEvents(ctx context.Context, options PruneOptions) (PruneResult, error) {
	var result PruneResult
	if e.isClosed() {
		return result, ErrClosed
	}
	cutoff := e.now().Add(-options.OlderThan).UnixMilli()
	err := e.db.Write(ctx, func(tx Executor) error {
		outboxRows, err := scanRows(ctx, tx,
			"SELECT event_id FROM "+quoteIdent(e.schema.Outbox())+
				" WHERE is_synced = 1 AND timestamp <= ? ORDER BY local_seq", cutoff)
		if err != nil {
			return err
		}
		inboxRows, err := scanRows(ctx, tx,
			"SELECT event_id FROM "+quoteIdent(e.schema.Inbox())+
				" WHERE is_synced = 1 AND timestamp <= ? ORDER BY global_seq", cutoff)
		if err != nil {
			return err
		}
		for _, row := range trimKeepLast(outboxRows, options.KeepLast) {
			if err := e.deleteOutbox(ctx, tx, textValue(row, "event_id")); err != nil {
				return err
			}
			result.Outbox++
		}
		for _, row := range trimKeepLast(inboxRows, options.KeepLast) {
			_, err := tx.ExecContext(ctx,
				"DELETE FROM "+quoteIdent(e.schema.Inbox())+" WHERE event_id = ?", textValue(row, "event_id"))
			if err != nil {
				return err
			}
			result.Inbox++
		}
		return nil
	})
	return result, err
}

func trimKeepLast(rows []map[string]any, keepLast int) []map[string]any {
	if keepLast <= 0 || len(rows) <= keepLast {
		return rows
	}
	return rows[:len(rows)-keepLast]
}

// ResetLocalReplica empties this device's copy so the next sync rebuilds it
// from the server. No delete events are authored.
func (e *Engine) ResetLocalReplica(ctx context.Context, options ResetOptions) (ResetResult, error) {
	var result ResetResult
	if e.isClosed() {
		return result, ErrClosed
	}
	err := e.db.Write(ctx, func(tx Executor) error {
		rows, err := scanRows(ctx, tx,
			"SELECT event_id FROM "+quoteIdent(e.schema.Outbox())+" WHERE is_synced = 0")
		if err != nil {
			return err
		}
		if len(rows) > 0 && !options.DiscardPending {
			return fmt.Errorf("%w: %d event(s)", ErrUnsyncedChanges, len(rows))
		}
		result.DiscardedPending = len(rows)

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
				result.RemovedRows++
			}
		}
		for _, table := range []string{
			e.schema.Outbox(), e.schema.Inbox(), e.schema.DeadLetter(), e.schema.RowVersions(),
		} {
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+quoteIdent(table)); err != nil {
				return err
			}
		}

		nextClientID := e.newID()
		e.mu.Lock()
		e.clientID = nextClientID
		e.mu.Unlock()
		result.ClientID = nextClientID
		return execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1), map[string]any{
			"client_id": nextClientID, "pull_cursor": 0, "backend_id": nil, "last_error": nil,
		})
	})
	if err == nil {
		e.notifyStatus(ctx)
	}
	return result, err
}

// PushLimits returns a copy of the current push limits.
func (e *Engine) PushLimits() PushLimits {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pushLimits
}

// SetPushLimits changes the limits for future batches and returns the resolved
// values. The batch in flight is unaffected.
func (e *Engine) SetPushLimits(limits PushLimits) PushLimits {
	resolved := PushLimits{BatchSize: limits.BatchSize, MaxBytes: limits.MaxBytes}
	if resolved.BatchSize <= 0 {
		resolved.BatchSize = 20
	}
	if resolved.BatchSize > 100 {
		resolved.BatchSize = 100
	}
	if resolved.MaxBytes < 0 {
		resolved.MaxBytes = 0
	}
	e.mu.Lock()
	e.pushLimits = resolved
	e.mu.Unlock()
	return resolved
}

func valueOrZero(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func valueOrZeroString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
