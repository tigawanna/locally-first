package eventsourced

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestCompactFoldsUnsyncedChain(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.CompactOnWrite = false
	}, todoTable())
	ctx := context.Background()
	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "v0"}); err != nil {
		t.Fatal(err)
	}
	for index := range 5 {
		if err := engine.Update(ctx, "todos", "t1", map[string]any{"title": "v" + itoa64(int64(index+1))}); err != nil {
			t.Fatal(err)
		}
	}
	if countRows(t, pool, "es_outbox") != 6 {
		t.Fatal("expected six events before compaction")
	}
	result, err := engine.Compact(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Compacted != 1 || result.Removed != 5 {
		t.Fatalf("unexpected compaction: %+v", result)
	}
	if countRows(t, pool, "es_outbox") != 1 {
		t.Fatal("chain was not folded into one event")
	}
	entry := testRow(t, pool, "SELECT * FROM es_outbox")
	if !boolValue(entry, "is_compaction") {
		t.Fatalf("replacement should be marked as compacted: %v", entry)
	}
	if payloadValue(entry, "payload")["title"] != "v5" {
		t.Fatalf("folded payload should be the latest row: %v", entry)
	}
}

func TestCompactDropsLifeTheServerNeverSaw(t *testing.T) {
	engine, pool := openTestEngine(t, func(config *Config) {
		config.CompactOnWrite = false
	}, todoTable())
	ctx := context.Background()
	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, "todos", "t1", map[string]any{"title": "y"}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Delete(ctx, "todos", "t1"); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Compact(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Removed != 3 || countRows(t, pool, "es_outbox") != 0 {
		t.Fatalf("a complete unseen life should be dropped: %+v", result)
	}
}

func TestPruneSyncedEventsKeepsNewest(t *testing.T) {
	backend := newStubTransport()
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = backend
		config.CompactOnWrite = false
	}, todoTable())
	insertTodos(t, engine, 3)
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	result, err := engine.PruneSyncedEvents(context.Background(), PruneOptions{KeepLast: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outbox != 2 || countRows(t, pool, "es_outbox") != 1 {
		t.Fatalf("unexpected prune: %+v", result)
	}
}

func TestResetLocalReplicaNeedsDiscardAndKeepsLocalOnly(t *testing.T) {
	engine, pool := openTestEngine(t, nil, todoTable(), settingTable(true))
	ctx := context.Background()
	if err := engine.Insert(ctx, "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Insert(ctx, "settings", map[string]any{"id": "theme", "value": "dark"}); err != nil {
		t.Fatal(err)
	}
	oldClientID := engine.clientID
	if _, err := engine.ResetLocalReplica(ctx, ResetOptions{}); !errors.Is(err, ErrUnsyncedChanges) {
		t.Fatalf("expected ErrUnsyncedChanges, got %v", err)
	}
	result, err := engine.ResetLocalReplica(ctx, ResetOptions{DiscardPending: true})
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedRows != 1 || result.DiscardedPending != 1 {
		t.Fatalf("unexpected reset: %+v", result)
	}
	if engine.clientID == oldClientID || countRows(t, pool, "todos") != 0 {
		t.Fatal("reset did not clear the replica or rotate the client id")
	}
	if countRows(t, pool, "settings") != 1 {
		t.Fatal("local-only collection should survive a reset")
	}
}

func TestRetryDeadLetterPushesAgain(t *testing.T) {
	backend := newStubTransport()
	backend.reject = func(event OutboundEvent, _ int) *PushFailure {
		return &PushFailure{EventID: event.EventID, Message: "invalid", Code: "VALIDATION_ERROR"}
	}
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countRows(t, pool, "es_deadletter") != 1 {
		t.Fatal("rejected event was not parked")
	}

	backend.reject = nil
	cleared, err := engine.RetryDeadLetter(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if cleared != 1 || countRows(t, pool, "es_deadletter") != 0 {
		t.Fatalf("retry did not clear the dead letter: %d", cleared)
	}
	if len(backend.events) != 1 {
		t.Fatal("retried event was not pushed")
	}
}

func TestHTTPTransportTalksToSyncServer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			var events []OutboundEvent
			if err := json.NewDecoder(request.Body).Decode(&events); err != nil {
				t.Error(err)
			}
			response := PushResponse{}
			for index, event := range events {
				response.Confirmed = append(response.Confirmed, PushConfirmation{
					EventID: event.EventID, GlobalSeq: int64(index + 1),
				})
			}
			_ = json.NewEncoder(w).Encode(response)
			return
		}
		if got := request.URL.Query().Get("since"); got != "0" {
			t.Errorf("unexpected since: %q", got)
		}
		_ = json.NewEncoder(w).Encode(PullResponse{Events: []ServerEvent{}, Cursor: "0"})
	}))
	defer server.Close()

	transport := HTTPTransport{
		PushURL: server.URL + "/api/sync/events",
		PullURL: server.URL + "/api/sync/events",
		Headers: func(context.Context) (map[string]string, error) {
			return map[string]string{"Authorization": "Bearer test"}, nil
		},
	}
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = transport
	}, todoTable())
	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "x"}); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Sync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Pushed != 1 {
		t.Fatalf("HTTP push failed: %+v", result)
	}
}

func TestAutoSyncRunsAndStops(t *testing.T) {
	backend := newStubTransport()
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())

	auto, err := engine.StartAutoSync(context.Background(), AutoSyncOptions{
		Debounce: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer auto.Stop()

	result, err := auto.SyncNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Errors) != 0 {
		t.Fatalf("auto sync failed: %+v", result)
	}
	if backend.PullCalls() == 0 {
		t.Fatal("auto sync never pulled")
	}
	auto.Stop()
}

func TestAutoSyncHonoursIsOnline(t *testing.T) {
	backend := newStubTransport()
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	var online atomic.Bool
	auto, err := engine.StartAutoSync(context.Background(), AutoSyncOptions{
		Debounce: 5 * time.Millisecond,
		Interval: 10 * time.Millisecond,
		IsOnline: online.Load,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer auto.Stop()

	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "offline edit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := auto.SyncNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // several ticks
	if backend.PullCalls() != 0 || len(backend.BatchSizes()) != 0 {
		t.Fatalf("offline auto-sync talked to the server: %d pulls, %d pushes", backend.PullCalls(), len(backend.BatchSizes()))
	}

	online.Store(true)
	result, err := auto.SyncNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Pushed != 1 {
		t.Fatalf("online SyncNow pushed %d, want 1", result.Pushed)
	}
}
