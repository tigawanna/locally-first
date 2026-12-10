package eventsourced

import (
	"context"
	"path/filepath"
	"testing"
)

// ResetLocalReplica must clear a JSONTable even though its KeyColumn (the
// payload field "id") is not its SQL key column (row_key).
func TestResetLocalReplicaClearsJSONTables(t *testing.T) {
	ctx := context.Background()
	pool, err := OpenSQLPool(ConnOptions{
		Driver:       testDriverName(),
		DSN:          filepath.Join(t.TempDir(), "app.db"),
		MaxOpenConns: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	if err := EnsureSchema(ctx, pool, DefaultSchemaPrefix); err != nil {
		t.Fatal(err)
	}
	table := &JSONTable{Name: "todo_rows", Collection: "todos"}
	if err := EnsureJSONTables(ctx, pool, table); err != nil {
		t.Fatal(err)
	}
	engine, err := Open(ctx, NewDB(pool), DefaultConfig(), table)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })

	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	result, err := engine.ResetLocalReplica(ctx, ResetOptions{DiscardPending: true})
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedRows != 1 || countRows(t, pool, "todo_rows") != 0 {
		t.Fatalf("reset left rows behind: %+v", result)
	}
}
