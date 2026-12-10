package eventsourced

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// PutMode selects how a row is written.
type PutMode uint8

const (
	// PutInsert writes only the supplied columns and fails on a duplicate key,
	// leaving SQL defaults to fill in the rest.
	PutInsert PutMode = iota
	// PutUpsert writes the full row, used when replaying remote events.
	PutUpsert
	// PutUpdate writes all non-key columns and reports a missing row as ErrNotFound.
	PutUpdate
)

// RowStore is how the engine reads and writes one table. Table implements it
// with generated SQL; implement it yourself for custom column handling.
type RowStore interface {
	CollectionID() string
	KeyColumn() string
	IsLocalOnly() bool
	Get(ctx context.Context, tx Executor, key Key) (Payload, error)
	Put(ctx context.Context, tx Executor, row Payload, mode PutMode) error
	Delete(ctx context.Context, tx Executor, key Key) (bool, error)
}

// KeyLister is optional for a custom RowStore. The engine lists a store's keys
// when it rebuilds the local replica (ResetLocalReplica, an authoritative
// pull). Without it the engine selects KeyColumn() from a table named after
// the collection, which only holds for Table.
type KeyLister interface {
	Keys(ctx context.Context, tx Executor) ([]Key, error)
}

// Table describes one synced table. Create the table in your own migrations and
// pass the descriptor to Open.
type Table struct {
	Name       string
	Key        string
	Collection string
	Columns    []string
	LocalOnly  bool

	declared map[string]string
	compiled *compiledTable
}

func (t *Table) CollectionID() string {
	if t.Collection != "" {
		return t.Collection
	}
	return t.Name
}

func (t *Table) KeyColumn() string { return t.Key }

func (t *Table) IsLocalOnly() bool { return t.LocalOnly }

func (t *Table) Get(ctx context.Context, tx Executor, key Key) (Payload, error) {
	if t.compiled == nil {
		return nil, fmt.Errorf("es: table %s was not compiled", t.Name)
	}
	return t.compiled.Get(ctx, tx, key)
}

func (t *Table) Put(ctx context.Context, tx Executor, row Payload, mode PutMode) error {
	if t.compiled == nil {
		return fmt.Errorf("es: table %s was not compiled", t.Name)
	}
	return t.compiled.Put(ctx, tx, row, mode)
}

func (t *Table) Delete(ctx context.Context, tx Executor, key Key) (bool, error) {
	if t.compiled == nil {
		return false, fmt.Errorf("es: table %s was not compiled", t.Name)
	}
	return t.compiled.Delete(ctx, tx, key)
}

type compiledTable struct {
	table     *Table
	columns   []string
	nonKey    []string
	upsertSQL string
	updateSQL string
	getSQL    string
	deleteSQL string
	columnSet map[string]bool
}

func compileTable(table *Table) (*compiledTable, error) {
	if table == nil {
		return nil, fmt.Errorf("es: nil table descriptor")
	}
	if !validIdent(table.Name) {
		return nil, fmt.Errorf("es: invalid table name %q", table.Name)
	}
	if !validIdent(table.Key) {
		return nil, fmt.Errorf("es: invalid key column %q", table.Key)
	}
	if len(table.Columns) == 0 {
		return nil, fmt.Errorf("es: table %s has no columns", table.Name)
	}

	columns := make([]string, 0, len(table.Columns))
	nonKey := make([]string, 0, len(table.Columns))
	columnSet := make(map[string]bool, len(table.Columns))
	hasKey := false
	for _, column := range table.Columns {
		if !validIdent(column) {
			return nil, fmt.Errorf("es: invalid column name %q in table %s", column, table.Name)
		}
		if columnSet[column] {
			return nil, fmt.Errorf("es: duplicate column %q in table %s", column, table.Name)
		}
		columnSet[column] = true
		columns = append(columns, column)
		if column == table.Key {
			hasKey = true
		} else {
			nonKey = append(nonKey, column)
		}
	}
	if !hasKey {
		return nil, fmt.Errorf("es: key column %q is not in Columns for table %s", table.Key, table.Name)
	}
	if table.declared == nil {
		table.declared = make(map[string]string, len(columns))
	}

	quotedName := quoteIdent(table.Name)
	quotedKey := quoteIdent(table.Key)
	compiled := &compiledTable{
		table:     table,
		columns:   columns,
		nonKey:    nonKey,
		columnSet: columnSet,
		getSQL: "SELECT " + quotedList(columns) + " FROM " + quotedName +
			" WHERE " + quotedKey + " = ? LIMIT 1",
		deleteSQL: "DELETE FROM " + quotedName + " WHERE " + quotedKey + " = ?",
		updateSQL: "UPDATE " + quotedName + " SET " + assignments(nonKey) +
			" WHERE " + quotedKey + " = ?",
		upsertSQL: "INSERT INTO " + quotedName + " (" + quotedList(columns) + ") VALUES (" +
			placeholders(len(columns)) + ") ON CONFLICT(" + quotedKey + ") DO UPDATE SET " +
			excludedAssignments(nonKey),
	}
	table.compiled = compiled
	return compiled, nil
}

func (c *compiledTable) Get(ctx context.Context, tx Executor, key Key) (Payload, error) {
	rows, err := tx.QueryContext(ctx, c.getSQL, SQLValue(key, ""))
	if err != nil {
		return nil, fmt.Errorf("es: read %s: %w", c.table.Name, err)
	}
	if !rows.Next() {
		err := rows.Err()
		_ = rows.Close()
		return nil, err
	}

	raw := make([]any, len(c.columns))
	pointers := make([]any, len(c.columns))
	for index := range raw {
		pointers[index] = &raw[index]
	}
	if err := rows.Scan(pointers...); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("es: scan %s: %w", c.table.Name, err)
	}
	scanErr := rows.Err()
	closeErr := rows.Close()
	if scanErr != nil {
		return nil, scanErr
	}
	if closeErr != nil {
		return nil, closeErr
	}

	payload := make(Payload, len(c.columns))
	for index, column := range c.columns {
		payload[column] = ScanValue(raw[index], c.table.declared[column])
	}
	return payload, nil
}

func (c *compiledTable) Put(ctx context.Context, tx Executor, row Payload, mode PutMode) error {
	for column, value := range row {
		if !c.columnSet[column] {
			return fmt.Errorf("%w: %s.%s", ErrUnknownColumn, c.table.Name, column)
		}
		if isStructured(value) && !isJSONColumn(c.table.declared[column]) {
			return fmt.Errorf("%w: %s.%s", ErrStructuredValue, c.table.Name, column)
		}
	}

	var statement string
	var args []any
	switch mode {
	case PutInsert:
		columns := make([]string, 0, len(c.columns))
		for _, column := range c.columns {
			if _, ok := row[column]; ok {
				columns = append(columns, column)
			}
		}
		if len(columns) == 0 {
			return fmt.Errorf("es: insert into %s has no columns", c.table.Name)
		}
		statement = "INSERT INTO " + quoteIdent(c.table.Name) + " (" + quotedList(columns) +
			") VALUES (" + placeholders(len(columns)) + ")"
		for _, column := range columns {
			args = append(args, SQLValue(row[column], c.table.declared[column]))
		}
	case PutUpsert:
		statement = c.upsertSQL
		for _, column := range c.columns {
			args = append(args, SQLValue(row[column], c.table.declared[column]))
		}
	case PutUpdate:
		statement = c.updateSQL
		for _, column := range c.nonKey {
			args = append(args, SQLValue(row[column], c.table.declared[column]))
		}
		args = append(args, SQLValue(row[c.table.Key], c.table.declared[c.table.Key]))
	default:
		return fmt.Errorf("es: unknown PutMode %d", mode)
	}

	result, err := tx.ExecContext(ctx, statement, args...)
	if err != nil {
		if mode == PutInsert && isConstraintError(err) {
			return fmt.Errorf("%w: %s", ErrDuplicateKey, c.table.Name)
		}
		return fmt.Errorf("es: write %s: %w", c.table.Name, err)
	}
	if mode == PutUpdate {
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("es: check %s update: %w", c.table.Name, err)
		}
		if affected == 0 {
			return fmt.Errorf("%w: %s/%v", ErrNotFound, c.table.CollectionID(), row[c.table.Key])
		}
	}
	return nil
}

func (c *compiledTable) Delete(ctx context.Context, tx Executor, key Key) (bool, error) {
	result, err := tx.ExecContext(ctx, c.deleteSQL, SQLValue(key, ""))
	if err != nil {
		return false, fmt.Errorf("es: delete %s: %w", c.table.Name, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("es: check %s delete: %w", c.table.Name, err)
	}
	return affected > 0, nil
}

func isConstraintError(err error) bool {
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "unique constraint") ||
		strings.Contains(message, "primary key") ||
		strings.Contains(message, "constraint failed")
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func quotedList(columns []string) string {
	quoted := make([]string, len(columns))
	for index, column := range columns {
		quoted[index] = quoteIdent(column)
	}
	return strings.Join(quoted, ", ")
}

func placeholders(count int) string {
	if count == 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?, ", count), ", ")
}

func assignments(columns []string) string {
	if len(columns) == 0 {
		return "rowid = rowid"
	}
	parts := make([]string, len(columns))
	for index, column := range columns {
		parts[index] = quoteIdent(column) + " = ?"
	}
	return strings.Join(parts, ", ")
}

func excludedAssignments(columns []string) string {
	if len(columns) == 0 {
		return "rowid = excluded.rowid"
	}
	parts := make([]string, len(columns))
	for index, column := range columns {
		parts[index] = quoteIdent(column) + " = excluded." + quoteIdent(column)
	}
	return strings.Join(parts, ", ")
}

func validIdent(name string) bool {
	if name == "" {
		return false
	}
	for index, character := range name {
		letter := character == '_' || (character >= 'a' && character <= 'z') ||
			(character >= 'A' && character <= 'Z')
		digit := character >= '0' && character <= '9'
		if !letter && !(digit && index > 0) {
			return false
		}
	}
	return true
}

func isNotFound(err error) bool  { return errors.Is(err, ErrNotFound) }
func isDuplicate(err error) bool { return errors.Is(err, ErrDuplicateKey) }
