package eventsourced

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type stubTransport struct {
	mu          sync.Mutex
	events      []ServerEvent
	batchSizes  []int
	failNext    int
	failWith413 bool
	reject      func(OutboundEvent, int) *PushFailure
	attempts    map[string]int
	backendID   *string
	pageSize    int
	pullCalls   int
}

func newStubTransport() *stubTransport {
	return &stubTransport{attempts: make(map[string]int)}
}

func (s *stubTransport) Push(_ context.Context, batch []OutboundEvent) (PushResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batchSizes = append(s.batchSizes, len(batch))
	if s.failNext > 0 {
		s.failNext--
		return PushResponse{}, errors.New("offline")
	}
	var response PushResponse
	for _, event := range batch {
		s.attempts[event.EventID]++
		if s.reject != nil {
			if failure := s.reject(event, s.attempts[event.EventID]); failure != nil {
				response.Failed = append(response.Failed, *failure)
				continue
			}
		}
		if s.failWith413 && len(batch) > 1 {
			return PushResponse{}, &HTTPError{Status: 413, Body: "too large"}
		}
		seq := int64(len(s.events) + 1)
		version := event.SchemaVersion
		s.events = append(s.events, ServerEvent{
			GlobalSeq: seq, EventID: event.EventID, CollectionID: event.CollectionID,
			Type: event.Type, Key: event.Key, Payload: event.Payload,
			ClientID: &event.ClientID, SchemaVersion: &version,
			Timestamp: event.Timestamp,
		})
		response.Confirmed = append(response.Confirmed, PushConfirmation{EventID: event.EventID, GlobalSeq: seq})
	}
	return response, nil
}

func (s *stubTransport) Pull(_ context.Context, since int64) (PullResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pullCalls++
	newer := make([]ServerEvent, 0)
	for _, event := range s.events {
		if event.GlobalSeq > since {
			newer = append(newer, event)
		}
	}
	limit := s.pageSize
	if limit <= 0 || limit > len(newer) {
		limit = len(newer)
	}
	page := newer[:limit]
	cursor := formatSeq(int64(since))
	if len(page) > 0 {
		cursor = formatSeq(page[len(page)-1].GlobalSeq)
	}
	return PullResponse{Events: page, Cursor: cursor, HasMore: len(page) < len(newer), BackendID: s.backendID}, nil
}

func formatSeq(value int64) string {
	if value == 0 {
		return "0"
	}
	result := ""
	for value > 0 {
		result = string(rune('0'+value%10)) + result
		value /= 10
	}
	return result
}

func (s *stubTransport) Seed(collection, key, title string) ServerEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := int64(len(s.events) + 1)
	clientID := "seed-device"
	event := ServerEvent{
		GlobalSeq: seq, EventID: "seed-" + itoa64(seq), CollectionID: collection,
		Type: MutationInsert, Key: key,
		Payload:  Payload{"id": key, "title": title, "status": "pending", "done": false},
		ClientID: &clientID, SchemaVersion: intPointer(1), Timestamp: seq,
	}
	s.events = append(s.events, event)
	return event
}

func (s *stubTransport) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = nil
	s.attempts = make(map[string]int)
}

func (s *stubTransport) SetBackendID(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.backendID = &id
}

func (s *stubTransport) SetPageSize(size int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pageSize = size
}

func (s *stubTransport) PullCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pullCalls
}

func (s *stubTransport) BatchSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.batchSizes...)
}

func intPointer(value int) *int { return &value }

func insertTodos(t *testing.T, engine *Engine, count int) {
	t.Helper()
	for index := range count {
		if err := engine.Insert(context.Background(), "todos", map[string]any{
			"id": "t" + itoa64(int64(index)), "title": "Task", "done": false,
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPushConfirmsAndMarksRowsSynced(t *testing.T) {
	transport := newStubTransport()
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.CompactOnWrite = false
	}, todoTable())
	insertTodos(t, engine, 3)

	outcome, err := engine.pushOutbox(context.Background(), transport)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Pushed != 3 || len(transport.batchSizes) != 1 {
		t.Fatalf("unexpected push outcome: %+v batches %v", outcome, transport.batchSizes)
	}
	if countRows(t, pool, "es_outbox WHERE is_synced = 1") != 3 {
		t.Fatal("confirmed events were not marked synced")
	}
	status, err := engine.SyncStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !status.IsSynced || status.PendingCount != 0 {
		t.Fatalf("unexpected status: %+v", status)
	}
	row := testRow(t, pool, "SELECT * FROM es_rowversions WHERE collection_id = ? LIMIT 1", "todos")
	if intValue(row, "global_seq") == 0 {
		t.Fatal("push confirmation did not advance the row watermark")
	}
}

func TestPushHonoursBatchSize(t *testing.T) {
	transport := newStubTransport()
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.CompactOnWrite = false
		config.PushBatchSize = 2
	}, todoTable())
	insertTodos(t, engine, 5)

	outcome, err := engine.pushOutbox(context.Background(), transport)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Pushed != 5 {
		t.Fatalf("expected all five events, got %+v", outcome)
	}
	if len(transport.batchSizes) != 3 {
		t.Fatalf("expected three batches, got %v", transport.batchSizes)
	}
	for _, size := range transport.batchSizes {
		if size > 2 {
			t.Fatalf("batch exceeded the limit: %v", transport.batchSizes)
		}
	}
}

func TestPushNonRetryableRejectionDeadLetters(t *testing.T) {
	transport := newStubTransport()
	transport.reject = func(event OutboundEvent, _ int) *PushFailure {
		if KeyString(event.Key) == "t0" {
			return &PushFailure{EventID: event.EventID, Message: "invalid", Code: "VALIDATION_ERROR"}
		}
		return nil
	}
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.CompactOnWrite = false
	}, todoTable())
	insertTodos(t, engine, 1)

	outcome, err := engine.pushOutbox(context.Background(), transport)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.DeadLettered != 1 || outcome.Pushed != 0 {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}
	dead := testRow(t, pool, "SELECT * FROM es_deadletter")
	if textValue(dead, "reason") != "rejected" || textValue(dead, "direction") != "outbound" {
		t.Fatalf("unexpected dead letter: %v", dead)
	}
	if countRows(t, pool, "es_outbox") != 0 {
		t.Fatal("rejected event was not removed from the outbox")
	}
}

func TestPushRetryableFailureDoesNotSpendAttemptsOnOutage(t *testing.T) {
	transport := newStubTransport()
	transport.failNext = 2
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.Retry.BaseDelay = 0
		config.Retry.MaxAttempts = 2
	}, todoTable())
	insertTodos(t, engine, 1)

	for range 2 {
		if _, err := engine.pushOutbox(context.Background(), transport); err == nil {
			t.Fatal("expected a transport error")
		}
	}
	entry := testRow(t, pool, "SELECT * FROM es_outbox")
	if intValue(entry, "attempt_count") != 0 {
		t.Fatalf("offline failures must not charge attempts: %v", entry)
	}
	if textValue(entry, "sync_status") != "failed" || !boolValue(entry, "retryable") {
		t.Fatalf("event should be scheduled for retry: %v", entry)
	}

	if outcome, err := engine.pushOutbox(context.Background(), transport); err != nil || outcome.Pushed != 1 {
		t.Fatalf("retry after the outage failed: %+v %v", outcome, err)
	}
}

func TestPushRetriesThenDeadLettersAtBudget(t *testing.T) {
	transport := newStubTransport()
	transport.reject = func(event OutboundEvent, _ int) *PushFailure {
		return &PushFailure{EventID: event.EventID, Message: "busy", Retryable: boolPointer(true)}
	}
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.Retry.MaxAttempts = 2
		config.Retry.BaseDelay = 0
	}, todoTable())
	insertTodos(t, engine, 1)

	if _, err := engine.pushOutbox(context.Background(), transport); err != nil {
		// A retryable rejection is reported in Errors; the event stays queued.
		_ = err
	}
	entry := testRow(t, pool, "SELECT * FROM es_outbox")
	if intValue(entry, "attempt_count") != 1 || textValue(entry, "sync_status") != "failed" {
		t.Fatalf("first retry should be scheduled: %v", entry)
	}
	if outcome, _ := engine.pushOutbox(context.Background(), transport); outcome.DeadLettered != 1 {
		t.Fatalf("second rejection should park the event: %+v", outcome)
	}
	if countRows(t, pool, "es_deadletter") != 1 {
		t.Fatal("event was not dead-lettered")
	}
}

func TestPushSplitsBatchOnHTTP413(t *testing.T) {
	transport := newStubTransport()
	transport.failWith413 = true
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.CompactOnWrite = false
		config.PushBatchSize = 4
	}, todoTable())
	insertTodos(t, engine, 4)

	outcome, err := engine.pushOutbox(context.Background(), transport)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Pushed != 4 || outcome.DeadLettered != 0 {
		t.Fatalf("expected four events after splitting: %+v", outcome)
	}
	if len(transport.batchSizes) < 3 {
		t.Fatalf("expected the batch to be halved: %v", transport.batchSizes)
	}
}

func TestPushDeadLettersOversizedEvent(t *testing.T) {
	transport := newStubTransport()
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = transport
		config.MaxPushBytes = 10
	}, todoTable())
	insertTodos(t, engine, 1)

	outcome, err := engine.pushOutbox(context.Background(), transport)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.DeadLettered != 1 || len(transport.batchSizes) != 0 {
		t.Fatalf("oversized event should be parked without sending: %+v %v", outcome, transport.batchSizes)
	}
	dead := testRow(t, pool, "SELECT * FROM es_deadletter")
	if textValue(dead, "code") != codePayloadTooLarge {
		t.Fatalf("unexpected code: %v", dead)
	}
}

func TestBackoffDoublesAndCaps(t *testing.T) {
	config := RetryConfig{BaseDelay: time.Second, MaxDelay: 10 * time.Second}
	if got := backoffDelay(1, config); got != time.Second {
		t.Errorf("first delay: %v", got)
	}
	if got := backoffDelay(2, config); got != 2*time.Second {
		t.Errorf("second delay: %v", got)
	}
	if got := backoffDelay(10, config); got != 10*time.Second {
		t.Errorf("cap: %v", got)
	}
}
