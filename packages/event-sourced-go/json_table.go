package eventsourced

import (
	"context"
	"fmt"
)

// JSONTable stores each row of a collection as one JSON document, keyed by the
// row's key. Use it when rows have nested objects or arrays, or when the app
// already validates rows (for example with a schema library on the frontend)
// and does not want a column per field. Payloads round-trip exactly.
//
// Create the table with JSONTableSQL in your migrations (or EnsureJSONTables
// for prototypes) and pass a pointer to Open.
type JSONTable struct {
	// Name is the SQL table name.
	Name string
	// Collection is the synced collection id; defaults to Name.
	Collection string
	// Key is the payload field that holds the row key; defaults to "id".
	Key string
	// LocalOnly keeps the collection out of sync.
	LocalOnly bool
}

const (
	jsonTableKeyColumn     = "row_key"
	jsonTablePayloadColumn = "payload"
)

// JSONTableSQL returns the CREATE TABLE statement for a JSONTable.
func JSONTableSQL(name string) (string, error) {
	if !validIdent(name) {
		return "", fmt.Errorf("es: invalid table name %q", name)
	}
	return "CREATE TABLE IF NOT EXISTS " + quoteIdent(name) + " (" +
		jsonTableKeyColumn + " TEXT PRIMARY KEY, " +
		jsonTablePayloadColumn + " TEXT NOT NULL CHECK (json_valid(" + jsonTablePayloadColumn + ")))", nil
}

// EnsureJSONTables creates every table that does not exist yet. Prefer running
// JSONTableSQL in a migration pipeline for production schemas.
func EnsureJSONTables(ctx context.Context, db Executor, tables ...*JSONTable) error {
	for _, table := range tables {
		if table == nil {
			return fmt.Errorf("es: nil JSONTable")
		}
		statement, err := JSONTableSQL(table.Name)
		if err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("es: create %s: %w", table.Name, err)
		}
	}
	return nil
}

func (t *JSONTable) CollectionID() string {
	if t.Collection != "" {
		return t.Collection
	}
	return t.Name
}

func (t *JSONTable) KeyColumn() string {
	if t.Key != "" {
		return t.Key
	}
	return "id"
}

func (t *JSONTable) IsLocalOnly() bool { return t.LocalOnly }

func (t *JSONTable) Get(ctx context.Context, tx Executor, key Key) (Payload, error) {
	rows, err := tx.QueryContext(ctx,
		"SELECT "+jsonTablePayloadColumn+" FROM "+quoteIdent(t.Name)+" WHERE "+jsonTableKeyColumn+" = ? LIMIT 1",
		KeyString(key))
	if err != nil {
		return nil, fmt.Errorf("es: read %s: %w", t.Name, err)
	}
	if !rows.Next() {
		err := rows.Err()
		_ = rows.Close()
		return nil, err
	}
	var text string
	if err := rows.Scan(&text); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("es: scan %s: %w", t.Name, err)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return ParsePayload(text)
}

func (t *JSONTable) Put(ctx context.Context, tx Executor, row Payload, mode PutMode) error {
	rawKey, ok := row[t.KeyColumn()]
	if !ok {
		return fmt.Errorf("es: %s row has no %q field", t.Name, t.KeyColumn())
	}
	key, err := NormalizeKey(rawKey)
	if err != nil {
		return err
	}
	text, err := row.JSON()
	if err != nil {
		return err
	}
	table := quoteIdent(t.Name)
	var statement string
	args := []any{KeyString(key), text}
	switch mode {
	case PutInsert:
		statement = "INSERT INTO " + table + " (" + jsonTableKeyColumn + ", " + jsonTablePayloadColumn + ") VALUES (?, ?)"
	case PutUpsert:
		statement = "INSERT INTO " + table + " (" + jsonTableKeyColumn + ", " + jsonTablePayloadColumn + ") VALUES (?, ?) " +
			"ON CONFLICT(" + jsonTableKeyColumn + ") DO UPDATE SET " + jsonTablePayloadColumn + " = excluded." + jsonTablePayloadColumn
	case PutUpdate:
		statement = "UPDATE " + table + " SET " + jsonTablePayloadColumn + " = ? WHERE " + jsonTableKeyColumn + " = ?"
		args = []any{text, KeyString(key)}
	default:
		return fmt.Errorf("es: unknown PutMode %d", mode)
	}
	result, err := tx.ExecContext(ctx, statement, args...)
	if err != nil {
		if mode == PutInsert && isConstraintError(err) {
			return fmt.Errorf("%w: %s", ErrDuplicateKey, t.Name)
		}
		return fmt.Errorf("es: write %s: %w", t.Name, err)
	}
	if mode == PutUpdate {
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("es: check %s update: %w", t.Name, err)
		}
		if affected == 0 {
			return fmt.Errorf("%w: %s/%s", ErrNotFound, t.CollectionID(), KeyString(key))
		}
	}
	return nil
}

func (t *JSONTable) Delete(ctx context.Context, tx Executor, key Key) (bool, error) {
	result, err := tx.ExecContext(ctx,
		"DELETE FROM "+quoteIdent(t.Name)+" WHERE "+jsonTableKeyColumn+" = ?", KeyString(key))
	if err != nil {
		return false, fmt.Errorf("es: delete %s: %w", t.Name, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("es: check %s delete: %w", t.Name, err)
	}
	return affected > 0, nil
}

// Keys implements KeyLister. KeyColumn names the payload field; the SQL key
// column is row_key, so the engine can't select keys by KeyColumn here.
func (t *JSONTable) Keys(ctx context.Context, tx Executor) ([]Key, error) {
	rows, err := tx.QueryContext(ctx, "SELECT "+jsonTableKeyColumn+" FROM "+quoteIdent(t.Name))
	if err != nil {
		return nil, fmt.Errorf("es: list keys of %s: %w", t.Name, err)
	}
	defer rows.Close()
	var keys []Key
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("es: scan %s key: %w", t.Name, err)
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

// List returns every row in key order. Hosts use it to hydrate a frontend
// cache; writes still go through the engine.
func (t *JSONTable) List(ctx context.Context, db Executor) ([]Payload, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT "+jsonTablePayloadColumn+" FROM "+quoteIdent(t.Name)+" ORDER BY "+jsonTableKeyColumn)
	if err != nil {
		return nil, fmt.Errorf("es: list %s: %w", t.Name, err)
	}
	defer rows.Close()
	var out []Payload
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			return nil, fmt.Errorf("es: scan %s: %w", t.Name, err)
		}
		payload, err := ParsePayload(text)
		if err != nil {
			return nil, err
		}
		out = append(out, payload)
	}
	return out, rows.Err()
}

// verifyJSONTables checks each JSONTable has the expected two columns.
func verifyJSONTables(ctx context.Context, db Executor, tables []*JSONTable) error {
	for _, table := range tables {
		if !validIdent(table.Name) {
			return fmt.Errorf("es: invalid table name %q", table.Name)
		}
		info, err := readTableInfo(ctx, db, table.Name)
		if err != nil {
			return err
		}
		if len(info) == 0 {
			return &SchemaError{Table: table.Name, Reason: "table does not exist"}
		}
		key, ok := info[jsonTableKeyColumn]
		if !ok || !key.PrimaryKey {
			return &SchemaError{Table: table.Name, Column: jsonTableKeyColumn, Reason: "must be the primary key column"}
		}
		if _, ok := info[jsonTablePayloadColumn]; !ok {
			return &SchemaError{Table: table.Name, Column: jsonTablePayloadColumn, Reason: "missing column"}
		}
	}
	return nil
}
