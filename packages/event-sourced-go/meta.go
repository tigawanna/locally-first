package eventsourced

import (
	"context"
	"sort"
	"strings"
)

// execPatch applies a small UPDATE with only the named columns. Keeping the
// column list explicit preserves any extra columns the host app added.
func execPatch(ctx context.Context, tx Executor, table, keyColumn string, key any, patch map[string]any) error {
	if len(patch) == 0 {
		return nil
	}
	columns := make([]string, 0, len(patch))
	for column := range patch {
		columns = append(columns, column)
	}
	sort.Strings(columns)

	assignments := make([]string, len(columns))
	args := make([]any, 0, len(columns)+1)
	for index, column := range columns {
		assignments[index] = quoteIdent(column) + " = ?"
		args = append(args, patch[column])
	}
	args = append(args, key)
	statement := "UPDATE " + quoteIdent(table) + " SET " + strings.Join(assignments, ", ") +
		" WHERE " + quoteIdent(keyColumn) + " = ?"
	_, err := tx.ExecContext(ctx, statement, args...)
	return err
}

// scanRows reads all rows of a query into maps. Internal columns are simple
// TEXT and INTEGER, so ScanValue with no declared type produces the right Go
// types. Rows are always fully consumed and closed (the Turso write rule).
func scanRows(ctx context.Context, tx Executor, query string, args ...any) ([]map[string]any, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	result := make([]map[string]any, 0)
	for rows.Next() {
		raw := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range raw {
			pointers[index] = &raw[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for index, column := range columns {
			row[column] = ScanValue(raw[index], "")
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func scanRow(ctx context.Context, tx Executor, query string, args ...any) (map[string]any, error) {
	rows, err := scanRows(ctx, tx, query, args...)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return rows[0], nil
}

func textValue(row map[string]any, column string) string {
	if value, ok := row[column].(string); ok {
		return value
	}
	return ""
}

func intValue(row map[string]any, column string) int64 {
	if value, ok := row[column].(int64); ok {
		return value
	}
	return 0
}

func boolValue(row map[string]any, column string) bool {
	return intValue(row, column) != 0
}

func nullableText(row map[string]any, column string) *string {
	if value, ok := row[column].(string); ok {
		return &value
	}
	return nil
}

func nullableInt(row map[string]any, column string) *int64 {
	if value, ok := row[column].(int64); ok {
		return &value
	}
	return nil
}

func nullableBool(row map[string]any, column string) *bool {
	value, ok := row[column].(int64)
	if !ok {
		return nil
	}
	result := value != 0
	return &result
}

func payloadValue(row map[string]any, column string) Payload {
	text := textValue(row, column)
	if text == "" {
		return Payload{}
	}
	payload, err := ParsePayload(text)
	if err != nil {
		return Payload{}
	}
	return payload
}

func rowKey(row map[string]any, column, keyColumn string) Key {
	payload := payloadValue(row, column)
	if keyColumn != "" {
		if value, ok := payload[keyColumn]; ok {
			if key, err := NormalizeKey(value); err == nil {
				return key
			}
		}
	}
	return textValue(row, "key")
}

func outboxFromRow(row map[string]any, keyColumn string) OutboxEntry {
	return OutboxEntry{
		EventID:       textValue(row, "event_id"),
		CollectionID:  textValue(row, "collection_id"),
		Type:          MutationType(textValue(row, "type")),
		Key:           rowKey(row, "payload", keyColumn),
		Payload:       payloadValue(row, "payload"),
		Previous:      payloadValue(row, "previous"),
		TxID:          textValue(row, "tx_id"),
		ClientID:      textValue(row, "client_id"),
		SchemaVersion: int(intValue(row, "schema_version")),
		BaseVersion:   nullableText(row, "base_version"),
		Timestamp:     intValue(row, "timestamp"),
		LocalSeq:      intValue(row, "local_seq"),
		GlobalSeq:     nullableInt(row, "global_seq"),
		IsSynced:      boolValue(row, "is_synced"),
		SyncStatus:    textValue(row, "sync_status"),
		AttemptCount:  int(intValue(row, "attempt_count")),
		LastAttemptAt: nullableInt(row, "last_attempt_at"),
		NextAttemptAt: nullableInt(row, "next_attempt_at"),
		LastError:     nullableText(row, "last_error"),
		LastErrorCode: nullableText(row, "last_error_code"),
		Retryable:     nullableBool(row, "retryable"),
		IsCompaction:  boolValue(row, "is_compaction"),
		CompactedAt:   nullableInt(row, "compacted_at"),
	}
}

func rowVersionFromRow(row map[string]any) RowVersionEntry {
	return RowVersionEntry{
		CollectionID: textValue(row, "collection_id"),
		Key:          textValue(row, "key"),
		Version:      textValue(row, "version"),
		GlobalSeq:    nullableInt(row, "global_seq"),
	}
}

func syncMetaFromRow(row map[string]any) SyncMetaEntry {
	clientID := textValue(row, "client_id")
	return SyncMetaEntry{
		ClientID:    clientID,
		BackendID:   nullableText(row, "backend_id"),
		PullCursor:  intValue(row, "pull_cursor"),
		SyncEnabled: boolValue(row, "is_sync_enabled"),
		LastSyncAt:  nullableInt(row, "last_sync_at"),
		LastError:   nullableText(row, "last_error"),
	}
}
