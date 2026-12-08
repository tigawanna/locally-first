package eventsourced

import (
	"strings"
	"testing"
)

func TestSchemaSQL(t *testing.T) {
	statements, err := SchemaSQL("es_")
	if err != nil {
		t.Fatal(err)
	}
	if len(statements) != 9 {
		t.Fatalf("expected 5 tables and 4 indexes, got %d", len(statements))
	}
	joined := strings.Join(statements, "\n")
	for _, name := range []string{"es_outbox", "es_inbox", "es_deadletter", "es_rowversions", "es_syncmeta"} {
		if !strings.Contains(joined, name) {
			t.Errorf("missing table %s", name)
		}
	}
	if strings.Contains(joined, "WITHOUT ROWID") {
		t.Error("WITHOUT ROWID tables are rejected by Turso for updates and deletes")
	}
	if strings.Contains(joined, " FILTER ") {
		t.Error("aggregate FILTER clauses are not supported by Turso")
	}
}

func TestSchemaSQLRejectsUnsafePrefix(t *testing.T) {
	for _, prefix := range []string{"es outbox", "a;b", "1x", "x--"} {
		if _, err := SchemaSQL(prefix); err == nil {
			t.Errorf("prefix %q should be rejected", prefix)
		}
	}
}

func TestCompileTableGeneratesSafeSQL(t *testing.T) {
	table := &Table{
		Name:       "todos",
		Key:        "id",
		Collection: "todos",
		Columns:    []string{"id", "title", "done"},
	}
	compiled, err := compileTable(table)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(compiled.upsertSQL, `ON CONFLICT("id") DO UPDATE SET`) {
		t.Errorf("unexpected upsert: %s", compiled.upsertSQL)
	}
	if !strings.Contains(compiled.updateSQL, `SET "title" = ?, "done" = ? WHERE "id" = ?`) {
		t.Errorf("unexpected update: %s", compiled.updateSQL)
	}
	if !strings.Contains(compiled.getSQL, `SELECT "id", "title", "done" FROM "todos"`) {
		t.Errorf("unexpected get: %s", compiled.getSQL)
	}
	if table.CollectionID() != "todos" {
		t.Errorf("collection id should default to the table name")
	}
}

func TestCompileTableRejectsBadDescriptors(t *testing.T) {
	cases := []Table{
		{Name: "bad;table", Key: "id", Columns: []string{"id"}},
		{Name: "t", Key: "missing", Columns: []string{"id"}},
		{Name: "t", Key: "id", Columns: []string{"id", "id"}},
		{Name: "t", Key: "id", Columns: nil},
	}
	for _, table := range cases {
		descriptor := table
		if _, err := compileTable(&descriptor); err == nil {
			t.Errorf("expected error for %+v", descriptor)
		}
	}
}

func (c *compiledTable) collectionID() string { return c.table.CollectionID() }
