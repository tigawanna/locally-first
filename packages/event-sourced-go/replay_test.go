package eventsourced

import (
	"context"
	"testing"
)

func seedInboxEvent(t *testing.T, engine *Engine, event replayEventInput) {
	t.Helper()
	if err := engine.db.Write(context.Background(), func(tx Executor) error {
		return engine.insertInbox(context.Background(), tx, event)
	}); err != nil {
		t.Fatal(err)
	}
}

func remoteInsert(collection, key, title string, seq int64) replayEventInput {
	return replayEventInput{
		EventID:       "remote-" + key + "-" + itoa64(seq),
		CollectionID:  collection,
		Type:          MutationInsert,
		Key:           key,
		Payload:       Payload{"id": key, "title": title, "status": "pending", "done": false},
		SchemaVersion: 1,
		GlobalSeq:     seq,
		ClientID:      stringPointer("other-device"),
		Timestamp:     100 + seq,
	}
}

func itoa64(value int64) string {
	if value == 0 {
		return "0"
	}
	digits := make([]byte, 0, 20)
	for value > 0 {
		digits = append([]byte{byte('0' + value%10)}, digits...)
		value /= 10
	}
	return string(digits)
}

func TestReplayAppliesRemoteEventsAndResolvesInbox(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable())
	ctx := context.Background()

	seedInboxEvent(t, engine, remoteInsert("todos", "t1", "Remote", 1))
	summary, err := engine.drainInbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Applied != 1 {
		t.Fatalf("expected one applied event, got %+v", summary)
	}
	if countRows(t, pool, "todos") != 1 {
		t.Fatal("remote row was not materialised")
	}
	inbox := testRow(t, pool, "SELECT * FROM es_inbox WHERE event_id = ?", "remote-t1-1")
	if !boolValue(inbox, "is_synced") || boolValue(inbox, "is_skipped") {
		t.Fatalf("inbox row should be resolved and applied: %v", inbox)
	}
	version := testRow(t, pool, "SELECT * FROM es_rowversions WHERE collection_id = ? AND key = ?", "todos", "t1")
	if intValue(version, "global_seq") != 1 {
		t.Fatalf("watermark was not advanced: %v", version)
	}
}

func TestReplaySkipsStaleAndLocalOnlyEvents(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable(), settingTable(true))
	ctx := context.Background()

	seedInboxEvent(t, engine, remoteInsert("todos", "t1", "First", 10))
	if _, err := engine.drainInbox(ctx); err != nil {
		t.Fatal(err)
	}
	seedInboxEvent(t, engine, remoteInsert("todos", "t1", "Stale", 5))
	seedInboxEvent(t, engine, replayEventInput{
		EventID: "remote-setting", CollectionID: "settings", Type: MutationInsert,
		Key: "theme", Payload: Payload{"id": "theme", "value": "light"},
		SchemaVersion: 1, GlobalSeq: 11,
	})
	summary, err := engine.drainInbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Applied != 0 || summary.Skipped != 2 {
		t.Fatalf("expected two skips, got %+v", summary)
	}
	if countRows(t, pool, "settings") != 0 {
		t.Fatal("local-only table must not accept remote events")
	}
	row := testRow(t, pool, "SELECT title FROM todos WHERE id = ?", "t1")
	if row["title"] != "First" {
		t.Fatalf("a stale event overwrote a newer row: %v", row)
	}
}

func TestReplayHaltsOnUnknownCollectionWhenConfigured(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.UnknownEventHandling = "fail"
	}, todoTable())
	ctx := context.Background()

	seedInboxEvent(t, engine, replayEventInput{
		EventID: "unknown", CollectionID: "not-registered", Type: MutationInsert,
		Key: "x", Payload: Payload{"id": "x"}, SchemaVersion: 1, GlobalSeq: 1,
	})
	summary, err := engine.drainInbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Applied != 0 || summary.Skipped != 0 {
		t.Fatalf("an unresolvable event must halt: %+v", summary)
	}
	inbox := testRow(t, pool, "SELECT is_synced FROM es_inbox WHERE event_id = ?", "unknown")
	if boolValue(inbox, "is_synced") {
		t.Fatal("a halted event must stay unresolved")
	}
}

func TestReplayFailureRetriesThenDeadLettersAndDrainsLaterEvents(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Retry.MaxAttempts = 2
	}, todoTable())
	ctx := context.Background()

	bad := remoteInsert("todos", "bad", "", 1)
	bad.Payload = Payload{"id": "bad"} // title is NOT NULL: replay will fail
	seedInboxEvent(t, engine, bad)
	seedInboxEvent(t, engine, remoteInsert("todos", "good", "Fine", 2))

	first, err := engine.drainInbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.Applied != 0 {
		t.Fatalf("the first event should block the queue: %+v", first)
	}
	second, err := engine.drainInbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.DeadLettered != 1 || second.Applied != 1 {
		t.Fatalf("expected a dead letter and then progress: %+v", second)
	}
	if countRows(t, pool, "es_deadletter") != 1 {
		t.Fatal("failed event was not parked")
	}
	if countRows(t, pool, "todos") != 1 {
		t.Fatal("the event behind the failure did not land")
	}
	dead := testRow(t, pool, "SELECT * FROM es_deadletter")
	if textValue(dead, "direction") != "inbound" || textValue(dead, "reason") != "replayFailed" {
		t.Fatalf("unexpected dead letter: %v", dead)
	}
}

func TestUpcastRewritesOlderPayloads(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.EventSchemaVersion = 2
		config.UpcastEvent = func(event Upcastable) (Upcastable, bool) {
			if event.SchemaVersion >= 2 {
				return event, true
			}
			event.Payload["title"] = "upcast"
			event.SchemaVersion = 2
			return event, true
		}
	}, todoTable())
	ctx := context.Background()

	event := remoteInsert("todos", "t1", "old", 1)
	event.SchemaVersion = 1
	seedInboxEvent(t, engine, event)
	if _, err := engine.drainInbox(ctx); err != nil {
		t.Fatal(err)
	}
	row := testRow(t, pool, "SELECT title FROM todos WHERE id = ?", "t1")
	if row["title"] != "upcast" {
		t.Fatalf("upcaster did not rewrite the payload: %v", row)
	}
}

func TestStartupDrainsUnresolvedInbox(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable())
	seedInboxEvent(t, engine, remoteInsert("todos", "t1", "On boot", 1))
	path := testDBPath(t, pool)

	secondPool, err := OpenSQLPool(ConnOptions{Driver: testDriverName(), DSN: path})
	if err != nil {
		t.Fatal(err)
	}
	defer secondPool.Close()
	second, err := Open(context.Background(), NewDB(secondPool), DefaultConfig(), todoTable())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	row := testRow(t, secondPool, "SELECT title FROM todos WHERE id = ?", "t1")
	if row["title"] != "On boot" {
		t.Fatalf("startup replay did not apply the pending event: %v", row)
	}
}
