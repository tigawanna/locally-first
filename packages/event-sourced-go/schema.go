package eventsourced

import (
	"context"
	"fmt"
	"strings"
	"unicode"
)

// DefaultSchemaPrefix is prepended to every internal table name.
const DefaultSchemaPrefix = "es_"

var reservedCollectionIDs = map[string]bool{
	"outbox":        true,
	"inbox":         true,
	"deadletter":    true,
	"syncmeta":      true,
	"rowversions":   true,
	"outboxjournal": true,
}

// Schema names the internal tables the engine reads and writes.
type Schema struct{ Prefix string }

func (s Schema) Outbox() string      { return s.Prefix + "outbox" }
func (s Schema) Inbox() string       { return s.Prefix + "inbox" }
func (s Schema) DeadLetter() string  { return s.Prefix + "deadletter" }
func (s Schema) RowVersions() string { return s.Prefix + "rowversions" }
func (s Schema) SyncMeta() string    { return s.Prefix + "syncmeta" }

// SchemaSQL returns the DDL for the internal tables, for use in your migration
// tool. Execute the statements one at a time: some drivers bind arguments only
// to the first statement in a batch.
func SchemaSQL(prefix string) ([]string, error) {
	if !validSchemaPrefix(prefix) {
		return nil, fmt.Errorf("es: invalid schema prefix %q", prefix)
	}
	schema := Schema{Prefix: prefix}
	outbox := schema.Outbox()
	inbox := schema.Inbox()
	deadletter := schema.DeadLetter()
	rowVersions := schema.RowVersions()
	syncMeta := schema.SyncMeta()

	return []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  event_id        TEXT PRIMARY KEY,
  collection_id   TEXT NOT NULL CHECK (collection_id <> ''),
  type            TEXT NOT NULL CHECK (type IN ('insert','update','delete')),
  key             TEXT NOT NULL,
  payload         TEXT NOT NULL CHECK (json_valid(payload)),
  previous        TEXT,
  tx_id           TEXT NOT NULL,
  client_id       TEXT NOT NULL,
  schema_version  INTEGER NOT NULL DEFAULT 1,
  base_version    TEXT,
  timestamp       INTEGER NOT NULL,
  local_seq       INTEGER NOT NULL UNIQUE,
  global_seq      INTEGER,
  is_synced       INTEGER NOT NULL DEFAULT 0 CHECK (is_synced IN (0,1)),
  sync_status     TEXT NOT NULL DEFAULT 'pending' CHECK (sync_status IN ('pending','synced','failed')),
  attempt_count   INTEGER NOT NULL DEFAULT 0,
  last_attempt_at INTEGER,
  next_attempt_at INTEGER,
  last_error      TEXT,
  last_error_code TEXT,
  retryable       INTEGER CHECK (retryable IN (0,1) OR retryable IS NULL),
  is_compaction   INTEGER NOT NULL DEFAULT 0 CHECK (is_compaction IN (0,1)),
  compacted_at    INTEGER
)`, outbox),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_due ON %s (is_synced, next_attempt_at, local_seq)`, outbox, outbox),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_row ON %s (collection_id, key, local_seq)`, outbox, outbox),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_tx ON %s (tx_id)`, outbox, outbox),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  event_id       TEXT PRIMARY KEY,
  global_seq     INTEGER NOT NULL,
  collection_id  TEXT NOT NULL,
  type           TEXT NOT NULL CHECK (type IN ('insert','update','delete')),
  key            TEXT NOT NULL,
  payload        TEXT NOT NULL CHECK (json_valid(payload)),
  previous       TEXT,
  client_id      TEXT,
  schema_version INTEGER NOT NULL DEFAULT 1,
  timestamp      INTEGER NOT NULL,
  is_synced      INTEGER NOT NULL DEFAULT 0 CHECK (is_synced IN (0,1)),
  is_skipped     INTEGER NOT NULL DEFAULT 0 CHECK (is_skipped IN (0,1)),
  skip_reason    TEXT,
  attempt_count  INTEGER NOT NULL DEFAULT 0,
  last_error     TEXT
)`, inbox),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_pending ON %s (is_synced, global_seq)`, inbox, inbox),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  event_id       TEXT PRIMARY KEY,
  direction      TEXT NOT NULL CHECK (direction IN ('outbound','inbound')),
  reason         TEXT NOT NULL,
  message        TEXT NOT NULL,
  code           TEXT,
  attempt_count  INTEGER NOT NULL,
  failed_at      INTEGER NOT NULL,
  collection_id  TEXT NOT NULL,
  type           TEXT NOT NULL,
  key            TEXT NOT NULL,
  payload        TEXT NOT NULL CHECK (json_valid(payload)),
  previous       TEXT,
  tx_id          TEXT,
  client_id      TEXT,
  schema_version INTEGER NOT NULL DEFAULT 1,
  base_version   TEXT,
  timestamp      INTEGER NOT NULL,
  local_seq      INTEGER,
  global_seq     INTEGER
)`, deadletter),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  collection_id TEXT NOT NULL,
  key           TEXT NOT NULL,
  version       TEXT NOT NULL,
  global_seq    INTEGER,
  PRIMARY KEY (collection_id, key)
)`, rowVersions),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  client_id       TEXT NOT NULL,
  backend_id      TEXT,
  pull_cursor     INTEGER NOT NULL DEFAULT 0,
  is_sync_enabled INTEGER NOT NULL DEFAULT 1 CHECK (is_sync_enabled IN (0,1)),
  last_sync_at    INTEGER,
  last_error      TEXT
)`, syncMeta),
	}, nil
}

// EnsureSchema is a convenience for prototypes. Production apps should put
// SchemaSQL into their own migration pipeline.
func EnsureSchema(ctx context.Context, db Executor, prefix string) error {
	statements, err := SchemaSQL(prefix)
	if err != nil {
		return err
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("es: apply schema: %w", err)
		}
	}
	return nil
}

type columnInfo struct {
	Name       string
	Declared   string
	PrimaryKey bool
}

var requiredColumns = map[string][]string{
	"outbox": {
		"event_id", "collection_id", "type", "key", "payload", "previous",
		"tx_id", "client_id", "schema_version", "base_version", "timestamp",
		"local_seq", "global_seq", "is_synced", "sync_status", "attempt_count",
		"last_attempt_at", "next_attempt_at", "last_error", "last_error_code",
		"retryable", "is_compaction", "compacted_at",
	},
	"inbox": {
		"event_id", "global_seq", "collection_id", "type", "key", "payload",
		"previous", "client_id", "schema_version", "timestamp", "is_synced",
		"is_skipped", "skip_reason", "attempt_count", "last_error",
	},
	"deadletter": {
		"event_id", "direction", "reason", "message", "code", "attempt_count",
		"failed_at", "collection_id", "type", "key", "payload", "previous",
		"tx_id", "client_id", "schema_version", "base_version", "timestamp",
		"local_seq", "global_seq",
	},
	"rowversions": {"collection_id", "key", "version", "global_seq"},
	"syncmeta": {
		"id", "client_id", "backend_id", "pull_cursor", "is_sync_enabled",
		"last_sync_at", "last_error",
	},
}

// verifySchema checks the internal tables and every declared domain table, and
// records each domain column's declared type for the codec.
func verifySchema(ctx context.Context, db Executor, prefix string, tables []*Table) error {
	if !validSchemaPrefix(prefix) {
		return fmt.Errorf("es: invalid schema prefix %q", prefix)
	}
	schema := Schema{Prefix: prefix}
	named := map[string]string{
		"outbox":      schema.Outbox(),
		"inbox":       schema.Inbox(),
		"deadletter":  schema.DeadLetter(),
		"rowversions": schema.RowVersions(),
		"syncmeta":    schema.SyncMeta(),
	}
	withoutRowID, err := tableWithoutRowID(ctx, db)
	if err != nil {
		return err
	}

	for role, table := range named {
		info, err := readTableInfo(ctx, db, table)
		if err != nil {
			return err
		}
		if len(info) == 0 {
			return &SchemaError{Table: table, Reason: "table does not exist"}
		}
		for _, column := range requiredColumns[role] {
			if _, ok := info[column]; !ok {
				return &SchemaError{Table: table, Column: column, Reason: "missing required column"}
			}
		}
	}

	for _, table := range tables {
		compiled, err := compileTable(table)
		if err != nil {
			return err
		}
		if withoutRowID[table.Name] {
			return &SchemaError{Table: table.Name, Reason: "WITHOUT ROWID tables are not writable"}
		}
		info, err := readTableInfo(ctx, db, table.Name)
		if err != nil {
			return err
		}
		if len(info) == 0 {
			return &SchemaError{Table: table.Name, Reason: "table does not exist"}
		}

		primaryKeys := make([]string, 0, 1)
		for name, column := range info {
			if column.PrimaryKey {
				primaryKeys = append(primaryKeys, name)
			}
		}
		if len(primaryKeys) != 1 || primaryKeys[0] != table.Key {
			return &SchemaError{Table: table.Name, Column: table.Key, Reason: "must be the single primary key column"}
		}
		for _, column := range compiled.columns {
			found, ok := info[column]
			if !ok {
				return &SchemaError{Table: table.Name, Column: column, Reason: "missing column"}
			}
			table.declared[column] = strings.ToUpper(found.Declared)
		}
	}
	return nil
}

func readTableInfo(ctx context.Context, db Executor, table string) (map[string]columnInfo, error) {
	rows, err := db.QueryContext(ctx, "PRAGMA table_info("+quoteIdent(table)+")")
	if err != nil {
		return nil, fmt.Errorf("es: inspect table %s: %w", table, err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("es: inspect table %s: %w", table, err)
	}
	info := make(map[string]columnInfo)
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, fmt.Errorf("es: inspect table %s: %w", table, err)
		}
		name := fmt.Sprint(values[1])
		info[name] = columnInfo{
			Name:       name,
			Declared:   fmt.Sprint(values[2]),
			PrimaryKey: asInt64(values[5]) > 0,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("es: inspect table %s: %w", table, err)
	}
	return info, nil
}

func tableWithoutRowID(ctx context.Context, db Executor) (map[string]bool, error) {
	result := make(map[string]bool)
	rows, err := db.QueryContext(ctx, "PRAGMA table_list")
	if err != nil {
		// Older engines do not have table_list. The table_info checks still
		// run; only the WITHOUT ROWID check is skipped.
		return result, nil
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return result, nil
	}
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for index := range values {
			pointers[index] = &values[index]
		}
		if err := rows.Scan(pointers...); err != nil {
			return result, nil
		}
		if len(values) > 4 {
			result[fmt.Sprint(values[1])] = asInt64(values[4]) > 0
		}
	}
	return result, nil
}

func asInt64(value any) int64 {
	switch typed := value.(type) {
	case int64:
		return typed
	case int:
		return int64(typed)
	case bool:
		if typed {
			return 1
		}
		return 0
	case string:
		var result int64
		_, _ = fmt.Sscan(typed, &result)
		return result
	default:
		return 0
	}
}

func validSchemaPrefix(prefix string) bool {
	if prefix == "" {
		return true
	}
	for index, character := range prefix {
		if character != '_' && !unicode.IsLetter(character) && !unicode.IsDigit(character) {
			return false
		}
		if index == 0 && unicode.IsDigit(character) {
			return false
		}
	}
	return true
}
