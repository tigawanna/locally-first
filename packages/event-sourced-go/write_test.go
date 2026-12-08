package eventsourced

import (
	"context"
	"errors"
	"testing"
)

func TestInsertAuthorsEventAndRowVersion(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable())
	ctx := context.Background()

	err := engine.Insert(ctx, "todos", map[string]any{
		"id": "t1", "title": "Ship", "done": false,
	})
	if err != nil {
		t.Fatal(err)
	}

	row := testRow(t, pool, "SELECT * FROM todos WHERE id = ?", "t1")
	if row["title"] != "Ship" || row["status"] != "pending" {
		t.Fatalf("unexpected domain row: %v", row)
	}
	if countRows(t, pool, "es_outbox") != 1 {
		t.Fatalf("expected one outbox event, got %d", countRows(t, pool, "es_outbox"))
	}
	entry := testRow(t, pool, "SELECT * FROM es_outbox")
	if textValue(entry, "type") != "insert" || textValue(entry, "sync_status") != "pending" {
		t.Fatalf("unexpected outbox row: %v", entry)
	}
	if textValue(entry, "key") != "t1" || intValue(entry, "local_seq") != 0 {
		t.Fatalf("unexpected identity: %v", entry)
	}
	if boolValue(entry, "is_synced") {
		t.Error("a fresh event must not be marked synced")
	}
	payload := payloadValue(entry, "payload")
	if payload["title"] != "Ship" || payload["status"] != "pending" || payload["done"] != false {
		t.Fatalf("event payload should be the full row: %v", payload)
	}
	if countRows(t, pool, "es_rowversions") != 1 {
		t.Error("the row version should be recorded")
	}
}

func TestUpdateFoldsUnpushedChainIntoOneFullRowEvent(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable())
	ctx := context.Background()

	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "Before", "done": false}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, "todos", "t1", map[string]any{"title": "After"}); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "es_outbox") != 1 {
		t.Fatalf("compactOnWrite should fold two edits into one event, got %d", countRows(t, pool, "es_outbox"))
	}

	entry := testRow(t, pool, "SELECT * FROM es_outbox")
	if textValue(entry, "type") != "insert" || !boolValue(entry, "is_compaction") {
		t.Fatalf("the folded event should stay an insert: %v", entry)
	}
	payload := payloadValue(entry, "payload")
	if payload["title"] != "After" || payload["status"] != "pending" {
		t.Fatalf("folded payload should keep every field: %v", payload)
	}
	row := testRow(t, pool, "SELECT * FROM todos WHERE id = ?", "t1")
	if row["title"] != "After" {
		t.Fatalf("domain row was not updated: %v", row)
	}
}

func TestCompactOnWriteOffKeepsEveryUpdateAndPrevious(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.CompactOnWrite = false
	}, todoTable())
	ctx := context.Background()

	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "Before"}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, "todos", "t1", map[string]any{"title": "After"}); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "es_outbox") != 2 {
		t.Fatalf("expected two events, got %d", countRows(t, pool, "es_outbox"))
	}
	entry := testRow(t, pool, "SELECT * FROM es_outbox WHERE type = 'update'")
	if textValue(entry, "type") != "update" {
		t.Fatal("update event missing")
	}
	previous := payloadValue(entry, "previous")
	if previous["title"] != "Before" {
		t.Fatalf("previous should be the full row before the edit: %v", previous)
	}
	payload := payloadValue(entry, "payload")
	if payload["title"] != "After" || payload["status"] != "pending" {
		t.Fatalf("payload should be the full row after the edit: %v", payload)
	}
}

func TestWriteSessionSharesOneTransactionID(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.CompactOnWrite = false
	}, todoTable(), settingTable(false))
	ctx := context.Background()

	err := engine.Write(ctx, func(writer *Writer) error {
		if err := writer.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "One"}); err != nil {
			return err
		}
		return writer.Insert(ctx, "todos", map[string]any{"id": "t2", "title": "Two"})
	})
	if err != nil {
		t.Fatal(err)
	}

	rows := testRows(t, pool, "SELECT tx_id FROM es_outbox ORDER BY local_seq")
	if len(rows) != 2 || textValue(rows[0], "tx_id") != textValue(rows[1], "tx_id") {
		t.Fatalf("one session should produce one txId: %v", rows)
	}
}

func TestFailedSessionRollsBackEverything(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable())
	ctx := context.Background()
	sentinel := errors.New("stop here")

	err := engine.Write(ctx, func(writer *Writer) error {
		if err := writer.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "Doomed"}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected the session error, got %v", err)
	}
	if countRows(t, pool, "todos") != 0 || countRows(t, pool, "es_outbox") != 0 || countRows(t, pool, "es_rowversions") != 0 {
		t.Fatal("a failed session left data behind")
	}
}

func TestDeleteRecordsFullObject(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.CompactOnWrite = false
	}, todoTable())
	ctx := context.Background()

	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "Gone", "done": true}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Delete(ctx, "todos", "t1"); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "todos") != 0 {
		t.Fatal("domain row was not deleted")
	}
	entry := testRow(t, pool, "SELECT * FROM es_outbox WHERE type = 'delete'")
	payload := payloadValue(entry, "payload")
	if payload["title"] != "Gone" || payload["done"] != true {
		t.Fatalf("delete should carry the full object: %v", payload)
	}
}

func TestLocalOnlyWritesNoEvent(t *testing.T) {
	engine, pool := openTestEngine(t, nil, settingTable(true))
	ctx := context.Background()

	if err := engine.Insert(ctx, "settings", map[string]any{"id": "theme", "value": "dark"}); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "settings") != 1 {
		t.Fatal("local-only row was not written")
	}
	if countRows(t, pool, "es_outbox") != 0 {
		t.Fatal("local-only rows must not author events")
	}
}

func TestWriteErrors(t *testing.T) {
	engine, _ := openTestEngine(t, nil, todoTable())
	ctx := context.Background()

	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "again"}); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey, got %v", err)
	}
	if err := engine.Update(ctx, "todos", "missing", map[string]any{"title": "x"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if err := engine.Update(ctx, "unknown", "t1", map[string]any{"title": "x"}); !errors.Is(err, ErrUnknownCollection) {
		t.Fatalf("expected ErrUnknownCollection, got %v", err)
	}
}

func TestChangeAndMutationHooksFireAfterCommit(t *testing.T) {
	var changes []Change
	var mutations int
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Hooks.OnMutation = func(context.Context, OutboxEntry) { mutations++ }
	}, todoTable())
	engine.SubscribeChanges(func(change Change) { changes = append(changes, change) })

	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	if mutations != 1 || len(changes) != 1 {
		t.Fatalf("expected one hook and one change, got %d and %d", mutations, len(changes))
	}
	if changes[0].Collection != "todos" || changes[0].Origin != "local" || changes[0].Type != "insert" {
		t.Fatalf("unexpected change: %+v", changes[0])
	}
}

func TestReopenKeepsClientIDAndData(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.ClientID = "device-1"
	}, todoTable())
	ctx := context.Background()
	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "persist"}); err != nil {
		t.Fatal(err)
	}
	path := testDBPath(t, pool)

	secondPool, err := OpenSQLPool(ConnOptions{Driver: testDriverName(), DSN: path})
	if err != nil {
		t.Fatal(err)
	}
	defer secondPool.Close()
	second, err := Open(ctx, NewDB(secondPool), DefaultConfig(), todoTable())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	if second.clientID != "device-1" {
		t.Fatalf("client id was not persisted: %s", second.clientID)
	}
	if countRows(t, secondPool, "todos") != 1 || countRows(t, secondPool, "es_outbox") != 1 {
		t.Fatal("rows did not survive a reopen")
	}
}
