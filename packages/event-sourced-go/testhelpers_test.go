package eventsourced

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
)

var testDBPaths sync.Map

func testDBPath(t *testing.T, db *sql.DB) string {
	t.Helper()
	value, ok := testDBPaths.Load(db)
	if !ok {
		t.Fatal("database was not opened by openTestEngine")
	}
	return value.(string)
}

func openTestEngine(t *testing.T, configure func(*Config), stores ...RowStore) (*Engine, *sql.DB) {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "app.db")

	pool, err := OpenSQLPool(ConnOptions{
		Driver:       testDriverName(),
		DSN:          path,
		Pragmas:      []string{"PRAGMA foreign_keys = ON"},
		MaxOpenConns: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	testDBPaths.Store(pool, path)
	if err := EnsureSchema(ctx, pool, DefaultSchemaPrefix); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `CREATE TABLE todos (
		id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', done BOOLEAN NOT NULL DEFAULT 0
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `CREATE TABLE settings (
		id TEXT PRIMARY KEY, value TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}

	config := DefaultConfig()
	if configure != nil {
		configure(&config)
	}
	engine, err := Open(ctx, NewDB(pool), config, stores...)
	if err != nil {
		pool.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = engine.Close()
		_ = pool.Close()
	})
	return engine, pool
}

func todoTable() *Table {
	return &Table{
		Name:       "todos",
		Key:        "id",
		Collection: "todos",
		Columns:    []string{"id", "title", "status", "done"},
	}
}

func settingTable(localOnly bool) *Table {
	return &Table{
		Name:       "settings",
		Key:        "id",
		Collection: "settings",
		Columns:    []string{"id", "value"},
		LocalOnly:  localOnly,
	}
}

func testRows(t *testing.T, db *sql.DB, query string, args ...any) []map[string]any {
	t.Helper()
	rows, err := scanRows(context.Background(), db, query, args...)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func testRow(t *testing.T, db *sql.DB, query string, args ...any) map[string]any {
	t.Helper()
	rows := testRows(t, db, query, args...)
	if len(rows) != 1 {
		t.Fatalf("expected one row from %q, got %d", query, len(rows))
	}
	return rows[0]
}

func countRows(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	row := testRow(t, db, "SELECT COUNT(*) AS total FROM "+table)
	return int(intValue(row, "total"))
}
