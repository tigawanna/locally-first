package eventsourced

import (
	"context"
	"fmt"
)

func inboxFromRow(row map[string]any, keyColumn string) InboxEntry {
	return InboxEntry{
		EventID:       textValue(row, "event_id"),
		GlobalSeq:     intValue(row, "global_seq"),
		CollectionID:  textValue(row, "collection_id"),
		Type:          MutationType(textValue(row, "type")),
		Key:           rowKey(row, "payload", keyColumn),
		Payload:       payloadValue(row, "payload"),
		Previous:      payloadValue(row, "previous"),
		ClientID:      nullableText(row, "client_id"),
		SchemaVersion: int(intValue(row, "schema_version")),
		Timestamp:     intValue(row, "timestamp"),
		IsSynced:      boolValue(row, "is_synced"),
		IsSkipped:     boolValue(row, "is_skipped"),
		SkipReason:    nullableText(row, "skip_reason"),
		AttemptCount:  int(intValue(row, "attempt_count")),
		LastError:     nullableText(row, "last_error"),
	}
}

// insertInbox records a pulled event. Insert-or-ignore makes replay and pull
// idempotent when pages overlap.
func (e *Engine) insertInbox(ctx context.Context, tx Executor, event replayEventInput) error {
	payload, err := event.Payload.JSON()
	if err != nil {
		return err
	}
	var previous any
	if len(event.Previous) > 0 {
		previous, err = event.Previous.JSON()
		if err != nil {
			return err
		}
	}
	statement := "INSERT OR IGNORE INTO " + quoteIdent(e.schema.Inbox()) + " (" +
		"event_id, global_seq, collection_id, type, key, payload, previous, client_id, " +
		"schema_version, timestamp, is_synced, is_skipped, skip_reason, attempt_count, last_error" +
		") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, NULL, 0, NULL)"
	_, err = tx.ExecContext(ctx, statement,
		event.EventID, event.GlobalSeq, event.CollectionID, string(event.Type),
		KeyString(event.Key), payload, previous, event.ClientID, event.SchemaVersion, event.Timestamp,
	)
	if err != nil {
		return fmt.Errorf("es: record inbox event: %w", err)
	}
	return nil
}

func (e *Engine) resolveInbox(ctx context.Context, tx Executor, eventID string, skipped bool, reason string) error {
	patch := map[string]any{"is_synced": int64(1), "is_skipped": boolToInt(skipped), "skip_reason": nil}
	if skipped {
		patch["skip_reason"] = reason
	}
	return execPatch(ctx, tx, e.schema.Inbox(), "event_id", eventID, patch)
}

func (e *Engine) recordInboxFailure(ctx context.Context, eventID, message string) (int, error) {
	var attempts int
	err := e.db.Write(ctx, func(tx Executor) error {
		row, err := scanRow(ctx, tx,
			"SELECT attempt_count FROM "+quoteIdent(e.schema.Inbox())+" WHERE event_id = ?", eventID)
		if err != nil || row == nil {
			return err
		}
		attempts = int(intValue(row, "attempt_count")) + 1
		return execPatch(ctx, tx, e.schema.Inbox(), "event_id", eventID, map[string]any{
			"attempt_count": attempts,
			"last_error":    message,
		})
	})
	return attempts, err
}

func (e *Engine) unresolvedInbox(ctx context.Context, tx Executor) ([]InboxEntry, error) {
	rows, err := scanRows(ctx, tx,
		"SELECT * FROM "+quoteIdent(e.schema.Inbox())+" WHERE is_synced = 0 ORDER BY global_seq")
	if err != nil {
		return nil, err
	}
	entries := make([]InboxEntry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, inboxFromRow(row, e.keyColumn(textValue(row, "collection_id"))))
	}
	return entries, nil
}

func (e *Engine) insertDeadLetter(ctx context.Context, tx Executor, entry DeadLetterEntry) error {
	payload, err := entry.Payload.JSON()
	if err != nil {
		return err
	}
	var previous any
	if len(entry.Previous) > 0 {
		previous, err = entry.Previous.JSON()
		if err != nil {
			return err
		}
	}
	statement := "INSERT OR IGNORE INTO " + quoteIdent(e.schema.DeadLetter()) + " (" +
		"event_id, direction, reason, message, code, attempt_count, failed_at, collection_id, " +
		"type, key, payload, previous, tx_id, client_id, schema_version, base_version, " +
		"timestamp, local_seq, global_seq" +
		") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	_, err = tx.ExecContext(ctx, statement,
		entry.EventID, entry.Direction, entry.Reason, entry.Message, entry.Code,
		entry.AttemptCount, entry.FailedAt, entry.CollectionID, string(entry.Type),
		KeyString(entry.Key), payload, previous, entry.TxID, entry.ClientID,
		entry.SchemaVersion, entry.BaseVersion, entry.Timestamp, entry.LocalSeq, entry.GlobalSeq,
	)
	if err != nil {
		return fmt.Errorf("es: record dead letter: %w", err)
	}
	return nil
}

func deadLetterFromInbox(entry InboxEntry, reason, message string, attempts int, now int64) DeadLetterEntry {
	return DeadLetterEntry{
		EventID:       entry.EventID,
		Direction:     "inbound",
		Reason:        reason,
		Message:       message,
		AttemptCount:  attempts,
		FailedAt:      now,
		CollectionID:  entry.CollectionID,
		Type:          entry.Type,
		Key:           entry.Key,
		Payload:       entry.Payload,
		Previous:      entry.Previous,
		ClientID:      entry.ClientID,
		SchemaVersion: entry.SchemaVersion,
		Timestamp:     entry.Timestamp,
		GlobalSeq:     &entry.GlobalSeq,
	}
}
