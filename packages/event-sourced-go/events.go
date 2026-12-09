package eventsourced

import (
	"context"
	"strings"
)

// Outbox returns every locally authored event, oldest first. History views use
// it together with Inbox; push and compaction keep using their own queries.
func (e *Engine) Outbox(ctx context.Context) ([]OutboxEntry, error) {
	if e.isClosed() {
		return nil, ErrClosed
	}
	rows, err := scanRows(ctx, e.db,
		"SELECT * FROM "+quoteIdent(e.schema.Outbox())+" ORDER BY local_seq, event_id")
	if err != nil {
		return nil, err
	}
	entries := make([]OutboxEntry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, outboxFromRow(row, e.keyColumn(textValue(row, "collection_id"))))
	}
	return entries, nil
}

// Inbox returns every pulled event still kept on this device, in server order.
func (e *Engine) Inbox(ctx context.Context) ([]InboxEntry, error) {
	if e.isClosed() {
		return nil, ErrClosed
	}
	rows, err := scanRows(ctx, e.db,
		"SELECT * FROM "+quoteIdent(e.schema.Inbox())+" ORDER BY global_seq")
	if err != nil {
		return nil, err
	}
	entries := make([]InboxEntry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, inboxFromRow(row, e.keyColumn(textValue(row, "collection_id"))))
	}
	return entries, nil
}

// ForgetResult counts the events ForgetEvents removed.
type ForgetResult struct {
	Outbox  int `json:"outbox"`
	Inbox   int `json:"inbox"`
	Skipped int `json:"skipped"`
}

// ForgetEvents removes the named events from this device's history. Only
// events that are already safe to lose are removed: synced outbox events and
// resolved inbox events. Unsynced outbox events and unresolved inbox events
// are skipped and counted. The server keeps its own copy, and row watermarks
// (es_rowversions) keep stale replays out, so domain state does not change.
func (e *Engine) ForgetEvents(ctx context.Context, eventIDs []string) (ForgetResult, error) {
	var result ForgetResult
	if e.isClosed() {
		return result, ErrClosed
	}
	if len(eventIDs) == 0 {
		return result, nil
	}
	// An echoed event has the same id in the outbox and the inbox, so skipped
	// counts distinct ids removed from neither table.
	removed := make(map[string]bool, len(eventIDs))
	err := e.db.Write(ctx, func(tx Executor) error {
		for _, chunk := range chunkStrings(eventIDs, 500) {
			args := make([]any, len(chunk))
			for index, id := range chunk {
				args[index] = id
			}
			in := "(" + strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",") + ")"
			for _, table := range []string{e.schema.Outbox(), e.schema.Inbox()} {
				rows, err := scanRows(ctx, tx,
					"SELECT event_id FROM "+quoteIdent(table)+" WHERE is_synced = 1 AND event_id IN "+in, args...)
				if err != nil {
					return err
				}
				if len(rows) == 0 {
					continue
				}
				if _, err := tx.ExecContext(ctx,
					"DELETE FROM "+quoteIdent(table)+" WHERE is_synced = 1 AND event_id IN "+in, args...); err != nil {
					return err
				}
				for _, row := range rows {
					removed[textValue(row, "event_id")] = true
				}
				if table == e.schema.Outbox() {
					result.Outbox += len(rows)
				} else {
					result.Inbox += len(rows)
				}
			}
		}
		return nil
	})
	if err != nil {
		return ForgetResult{}, err
	}
	distinct := make(map[string]bool, len(eventIDs))
	for _, id := range eventIDs {
		distinct[id] = true
	}
	for id := range distinct {
		if !removed[id] {
			result.Skipped++
		}
	}
	return result, nil
}

func chunkStrings(values []string, size int) [][]string {
	var chunks [][]string
	for start := 0; start < len(values); start += size {
		end := min(start+size, len(values))
		chunks = append(chunks, values[start:end])
	}
	return chunks
}
