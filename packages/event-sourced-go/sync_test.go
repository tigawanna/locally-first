package eventsourced

import (
	"context"
	"errors"
	"testing"
)

func TestSyncCarriesEventsBetweenDevices(t *testing.T) {
	backend := newStubTransport()
	configure := func(config *Config) {
		config.Transport = backend
		config.CompactOnWrite = false
	}
	first, _ := openTestEngine(t, configure, todoTable())
	if err := first.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "From A"}); err != nil {
		t.Fatal(err)
	}
	result, err := first.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Pushed != 1 {
		t.Fatalf("first device did not push: %+v", result)
	}

	second, pool := openTestEngine(t, configure, todoTable())
	result, err = second.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Pulled != 1 {
		t.Fatalf("second device did not pull: %+v", result)
	}
	row := testRow(t, pool, "SELECT * FROM todos WHERE id = ?", "t1")
	if row["title"] != "From A" {
		t.Fatalf("remote row did not land: %v", row)
	}
}

func TestOverlappingPagesDoNotApplyEventsTwice(t *testing.T) {
	backend := newStubTransport()
	backend.SetPageSize(1)
	backend.Seed("todos", "t1", "One")
	backend.Seed("todos", "t2", "Two")
	backend.Seed("todos", "t3", "Three")

	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "todos") != 3 {
		t.Fatalf("expected three rows, got %d", countRows(t, pool, "todos"))
	}
	if backend.PullCalls() != 3 {
		t.Fatalf("expected three pages, got %d", backend.PullCalls())
	}
	status, err := engine.SyncStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.PullCursor != 3 {
		t.Fatalf("cursor should be at 3, got %d", status.PullCursor)
	}
}

func TestBackendResetRebuildsLocalReplica(t *testing.T) {
	backend := newStubTransport()
	backend.SetBackendID("one")
	backend.Seed("todos", "old", "From old backend")
	configure := func(config *Config) {
		config.Transport = backend
		config.CompactOnWrite = false
	}
	engine, pool := openTestEngine(t, configure, todoTable())
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "todos") != 1 {
		t.Fatal("event from the old backend was not materialised")
	}
	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "local", "title": "Kept"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	oldClientID := engine.clientID

	backend.Reset()
	backend.SetBackendID("two")
	backend.Seed("todos", "fresh", "From new backend")
	_, err := engine.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "es_rowversions WHERE key = 'old'") != 0 {
		t.Fatal("the replaced backend's watermark survived the reset")
	}
	if countRows(t, pool, "es_rowversions WHERE key = 'fresh'") != 1 {
		t.Fatal("the restored history did not get a watermark")
	}
	row := testRow(t, pool, "SELECT * FROM todos WHERE id = ?", "fresh")
	if row["title"] != "From new backend" {
		t.Fatalf("new backend history was not pulled: %v", row)
	}
	if countRows(t, pool, "todos WHERE id = 'old'") != 0 {
		t.Fatal("rows from the replaced backend were not removed")
	}
	if engine.clientID == oldClientID {
		t.Fatal("backend reset should issue a new client id")
	}
	status, err := engine.SyncStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.BackendID == nil || *status.BackendID != "two" {
		t.Fatalf("backend id was not recorded: %v", status.BackendID)
	}
}

func TestBackendMismatchFailLeavesStateAlone(t *testing.T) {
	backend := newStubTransport()
	backend.SetBackendID("one")
	backend.Seed("todos", "old", "First")
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = backend
		config.BackendMismatch = "fail"
	}, todoTable())
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	cursorBefore, err := engine.readPullCursor(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	backend.Reset()
	backend.SetBackendID("two")
	backend.Seed("todos", "new", "Second")
	_, err = engine.Sync(context.Background())
	var mismatch *BackendMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("expected a BackendMismatchError, got %v", err)
	}
	if countRows(t, pool, "todos WHERE id = 'old'") != 1 {
		t.Fatal("fail policy must leave local state alone")
	}
	cursorAfter, err := engine.readPullCursor(context.Background())
	if err != nil || cursorAfter != cursorBefore {
		t.Fatalf("fail policy must leave the cursor alone: %d -> %d (%v)", cursorBefore, cursorAfter, err)
	}
}

func TestPullPageLimit(t *testing.T) {
	backend := newStubTransport()
	backend.SetPageSize(1)
	backend.Seed("todos", "t1", "One")
	backend.Seed("todos", "t2", "Two")
	backend.Seed("todos", "t3", "Three")
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
		config.MaxPullPages = 2
	}, todoTable())

	_, err := engine.Sync(context.Background())
	var limit *PullPageLimitError
	if !errors.As(err, &limit) {
		t.Fatalf("expected PullPageLimitError, got %v", err)
	}
	cursor, err := engine.readPullCursor(context.Background())
	if err != nil || cursor != 2 {
		t.Fatalf("completed pages should keep their progress: %d (%v)", cursor, err)
	}
}

func TestManualSyncDrainsInboxWithSyncDisabled(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		syncDisabled := false
		config.SyncEnabled = &syncDisabled
	}, todoTable())
	seedInboxEvent(t, engine, remoteInsert("todos", "t1", "Manual", 1))

	result, err := engine.ManualSync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Replayed != 1 {
		t.Fatalf("manual sync should drain the inbox: %+v", result)
	}
	if countRows(t, pool, "todos") != 1 {
		t.Fatal("inbox event was not applied")
	}
}

func TestSyncBatchHoldsPushButStillPulls(t *testing.T) {
	backend := newStubTransport()
	backend.Seed("todos", "remote", "Pulled anyway")
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
		config.SyncBatch = &SyncBatchOptions{MinEvents: 5}
	}, todoTable())
	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "Held"}); err != nil {
		t.Fatal(err)
	}

	result, err := engine.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.BatchHold == nil || result.Pushed != 0 {
		t.Fatalf("push should be held: %+v", result)
	}
	if result.Pulled != 1 {
		t.Fatalf("pull should still run: %+v", result)
	}
	if len(backend.BatchSizes()) != 0 {
		t.Fatalf("no push should have reached the transport: %v", backend.BatchSizes())
	}
}

func TestStatusCountsPendingAndSynced(t *testing.T) {
	backend := newStubTransport()
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	status, err := engine.SyncStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.PendingCount != 1 || status.IsSynced {
		t.Fatalf("unexpected pending status: %+v", status)
	}
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	status, err = engine.SyncStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !status.IsSynced || status.PendingCount != 0 || status.LastSyncAt == nil {
		t.Fatalf("unexpected synced status: %+v", status)
	}
}
