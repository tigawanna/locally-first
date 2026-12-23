package eventsourced

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// strictServer stores each event once, by event id, and refuses an edit that is
// not based on the newest version of its row. duringPush runs after the events
// are stored and before the device sees the answer.
type strictServer struct {
	*stubTransport
	isInvalid  func(OutboundEvent) bool
	duringPush func()
	loseAnswer bool
	isDown     bool
}

func newStrictServer() *strictServer {
	return &strictServer{stubTransport: newStubTransport()}
}

func (s *strictServer) Push(ctx context.Context, batch []OutboundEvent) (PushResponse, error) {
	var response PushResponse
	if s.isDown {
		return response, errors.New("server unreachable")
	}
	for _, event := range batch {
		stored, head := s.find(event)
		if stored != nil {
			response.Confirmed = append(response.Confirmed, PushConfirmation{EventID: event.EventID, GlobalSeq: stored.GlobalSeq})
			continue
		}
		if s.isInvalid != nil && s.isInvalid(event) {
			response.Failed = append(response.Failed, PushFailure{EventID: event.EventID, Message: "invalid", Code: "VALIDATION_ERROR"})
			continue
		}
		if event.BaseVersion != nil && (head == nil || head.EventID != *event.BaseVersion) {
			response.Failed = append(response.Failed, PushFailure{EventID: event.EventID, Message: "row changed since this edit", Code: "CONFLICT"})
			continue
		}
		answer, err := s.stubTransport.Push(ctx, []OutboundEvent{event})
		if err != nil {
			return response, err
		}
		response.Confirmed = append(response.Confirmed, answer.Confirmed...)
	}
	if hook := s.duringPush; hook != nil {
		s.duringPush = nil
		hook()
	}
	if s.loseAnswer {
		return PushResponse{}, errors.New("connection reset")
	}
	return response, nil
}

// find returns the stored copy of this event and the newest event of its row.
func (s *strictServer) find(event OutboundEvent) (stored, head *ServerEvent) {
	for _, candidate := range s.stored() {
		if candidate.EventID == event.EventID {
			stored = &candidate
		}
		if candidate.CollectionID == event.CollectionID && KeyString(candidate.Key) == KeyString(event.Key) {
			head = &candidate
		}
	}
	return stored, head
}

func (s *strictServer) stored() []ServerEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ServerEvent(nil), s.events...)
}

func (s *strictServer) expectTypes(t *testing.T, want ...MutationType) {
	t.Helper()
	events := s.stored()
	got := make([]MutationType, 0, len(events))
	for _, event := range events {
		got = append(got, event.Type)
	}
	if len(got) != len(want) {
		t.Fatalf("server has %v, want %v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("server has %v, want %v", got, want)
		}
	}
}

func (s *strictServer) expectLastTitle(t *testing.T, want string) {
	t.Helper()
	events := s.stored()
	if len(events) == 0 {
		t.Fatalf("server has no events, want title %q", want)
	}
	if got := events[len(events)-1].Payload["title"]; got != want {
		t.Fatalf("newest title on the server is %v, want %q", got, want)
	}
}

type testDevice struct {
	t      *testing.T
	engine *Engine
	pool   *sql.DB
}

func openDevice(t *testing.T, server Transport, configure func(*Config)) testDevice {
	t.Helper()
	engine, pool := openTestEngine(t, func(config *Config) {
		config.Transport = server
		config.ConflictDetection = true
		config.CompactOnWrite = false
		config.Retry.BaseDelay = 0
		if configure != nil {
			configure(config)
		}
	}, todoTable())
	return testDevice{t: t, engine: engine, pool: pool}
}

func (d testDevice) check(err error) {
	d.t.Helper()
	if err != nil {
		d.t.Fatal(err)
	}
}

func (d testDevice) insert(title string) {
	d.t.Helper()
	d.check(d.engine.Insert(context.Background(), "todos", map[string]any{"id": "a", "title": title}))
}

func (d testDevice) setTitle(title string) {
	d.t.Helper()
	d.check(d.engine.Update(context.Background(), "todos", "a", map[string]any{"title": title}))
}

func (d testDevice) markDone() {
	d.t.Helper()
	d.check(d.engine.Update(context.Background(), "todos", "a", map[string]any{"done": true}))
}

func (d testDevice) delete() {
	d.t.Helper()
	d.check(d.engine.Delete(context.Background(), "todos", "a"))
}

func (d testDevice) compact() {
	d.t.Helper()
	_, err := d.engine.Compact(context.Background())
	d.check(err)
}

func (d testDevice) pruneSynced() {
	d.t.Helper()
	_, err := d.engine.PruneSyncedEvents(context.Background(), PruneOptions{})
	d.check(err)
	if count := countRows(d.t, d.pool, "es_outbox WHERE is_synced = 1"); count != 0 {
		d.t.Fatalf("%d synced events were not pruned", count)
	}
}

func (d testDevice) sync() {
	d.t.Helper()
	_, err := d.engine.Sync(context.Background())
	d.check(err)
}

// syncWithoutAnswer runs a sync whose push must fail.
func (d testDevice) syncWithoutAnswer() {
	d.t.Helper()
	if _, err := d.engine.Sync(context.Background()); err == nil {
		d.t.Fatal("the push should have failed")
	}
}

// pushWithoutAnswer pushes without the pull that normally follows, so the
// device does not learn that the server stored the events.
func (d testDevice) pushWithoutAnswer(server *strictServer) {
	d.t.Helper()
	server.loseAnswer = true
	defer func() { server.loseAnswer = false }()
	if _, err := d.engine.pushOutbox(context.Background(), server); err == nil {
		d.t.Fatal("the push should have failed")
	}
}

func (d testDevice) expectTitle(want string) {
	d.t.Helper()
	row := testRow(d.t, d.pool, "SELECT title FROM todos WHERE id = 'a'")
	if got := textValue(row, "title"); got != want {
		d.t.Fatalf("the row shows %q, want %q", got, want)
	}
}

func (d testDevice) expectDeadLetters(want int) {
	d.t.Helper()
	letters, err := d.engine.DeadLetters(context.Background())
	d.check(err)
	if len(letters) != want {
		reasons := make([]string, 0, len(letters))
		for _, letter := range letters {
			reasons = append(reasons, letter.Reason)
		}
		d.t.Fatalf("dead letters %v, want %d", reasons, want)
	}
}

func (d testDevice) expectNothingPending() {
	d.t.Helper()
	if count := countRows(d.t, d.pool, "es_outbox WHERE is_synced = 0"); count != 0 {
		d.t.Fatalf("%d events are still queued", count)
	}
}

func TestCompactKeepsDeleteTheServerNeeds(t *testing.T) {
	// Each of these returns a device whose row is on the server.
	pulledFromOtherDevice := func(t *testing.T, server *strictServer) testDevice {
		author := openDevice(t, server, nil)
		author.insert("first")
		author.sync()
		device := openDevice(t, server, nil)
		device.sync()
		return device
	}
	sentThenPruned := func(t *testing.T, server *strictServer) testDevice {
		device := openDevice(t, server, nil)
		device.insert("first")
		device.sync()
		device.pruneSynced()
		return device
	}
	sentWithoutAnswer := func(t *testing.T, server *strictServer) testDevice {
		device := openDevice(t, server, nil)
		device.insert("first")
		device.pushWithoutAnswer(server)
		return device
	}

	cases := []struct {
		name       string
		openSynced func(*testing.T, *strictServer) testDevice
		edit       bool
	}{
		{"row of another device", pulledFromOtherDevice, false},
		{"edited row of another device", pulledFromOtherDevice, true},
		{"own row with pruned events", sentThenPruned, false},
		{"own edited row with pruned events", sentThenPruned, true},
		{"insert sent without an answer", sentWithoutAnswer, false},
		{"insert sent without an answer, then edited", sentWithoutAnswer, true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			server := newStrictServer()
			device := test.openSynced(t, server)
			if test.edit {
				device.setTitle("second")
			}
			device.delete()
			device.compact()
			device.sync()

			server.expectTypes(t, MutationInsert, MutationDelete)
			server.expectLastTitle(t, "first")
			device.expectDeadLetters(0)
			device.expectNothingPending()

			reader := openDevice(t, server, nil)
			reader.sync()
			if countRows(t, reader.pool, "todos") != 0 {
				t.Fatal("the row is still on other devices")
			}
		})
	}
}

func TestCompactDropsRowThatNeverLeftTheDevice(t *testing.T) {
	server := newStrictServer()
	device := openDevice(t, server, nil)
	device.insert("first")
	device.setTitle("second")
	device.delete()
	device.compact()
	device.sync()
	server.expectTypes(t)

	// The dropped events must not be the base of the next one.
	device.insert("again")
	device.sync()
	server.expectTypes(t, MutationInsert)
	device.expectDeadLetters(0)
}

func TestCompactNeverMakesADeviceConflictWithItself(t *testing.T) {
	t.Run("row added again before compact", func(t *testing.T) {
		server := newStrictServer()
		device := openDevice(t, server, nil)
		device.insert("first")
		device.sync()
		device.setTitle("second")
		device.delete()
		device.insert("third")
		device.compact()
		device.setTitle("fourth")
		device.sync()
		device.expectDeadLetters(0)
		server.expectLastTitle(t, "fourth")
	})
	t.Run("row added again after compact", func(t *testing.T) {
		server := newStrictServer()
		device := openDevice(t, server, nil)
		device.insert("first")
		device.sync()
		device.setTitle("second")
		device.delete()
		device.compact()
		device.insert("third")
		device.sync()
		device.expectDeadLetters(0)
		server.expectLastTitle(t, "third")
	})
	t.Run("row that never left, added again before compact", func(t *testing.T) {
		server := newStrictServer()
		device := openDevice(t, server, nil)
		device.insert("first")
		device.delete()
		device.insert("second")
		device.compact()
		device.setTitle("third")
		device.sync()
		device.expectDeadLetters(0)
		server.expectLastTitle(t, "third")
	})
	t.Run("edited after compact merged its edits", func(t *testing.T) {
		server := newStrictServer()
		device := openDevice(t, server, nil)
		device.insert("first")
		device.sync()
		device.setTitle("second")
		device.setTitle("third")
		device.compact()
		device.setTitle("fourth")
		device.sync()
		device.expectDeadLetters(0)
		server.expectLastTitle(t, "fourth")
	})
}

// forEachCompactOnWrite runs a history with and without folding on write.
func forEachCompactOnWrite(t *testing.T, run func(t *testing.T, configure func(*Config))) {
	for name, compactOnWrite := range map[string]bool{"compactOnWrite": true, "every edit kept": false} {
		t.Run(name, func(t *testing.T) {
			run(t, func(config *Config) { config.CompactOnWrite = compactOnWrite })
		})
	}
}

func TestEditMadeDuringPushSurvivesItsEcho(t *testing.T) {
	forEachCompactOnWrite(t, func(t *testing.T, configure func(*Config)) {
		server := newStrictServer()
		device := openDevice(t, server, configure)
		device.insert("start")
		device.sync()
		device.setTitle("old")
		server.duringPush = func() { device.setTitle("new") }
		device.sync()
		device.expectTitle("new")

		device.markDone()
		device.sync()
		device.expectTitle("new")
		server.expectLastTitle(t, "new")
		if done := server.stored()[len(server.stored())-1].Payload["done"]; done != true {
			t.Fatalf("the last edit did not reach the server: %v", done)
		}
		device.expectDeadLetters(0)
		device.expectNothingPending()
	})
}

func TestEditMadeDuringPushSurvivesOlderChangeOfAnotherDevice(t *testing.T) {
	server := newStrictServer()
	server.Seed("todos", "a", "from the laptop")
	device := openDevice(t, server, nil)
	device.insert("old")
	server.duringPush = func() { device.setTitle("new") }
	device.sync()
	device.expectTitle("new")
}

func TestQueuedEditSurvivesEchoOfUnansweredPush(t *testing.T) {
	forEachCompactOnWrite(t, func(t *testing.T, configure func(*Config)) {
		server := newStrictServer()
		device := openDevice(t, server, configure)
		device.insert("start")
		device.sync()
		device.setTitle("old")
		// The edit is queued while the server stores the first one, then the
		// answer is lost and the same sync pulls the echo.
		server.duringPush = func() { device.setTitle("new") }
		server.loseAnswer = true
		device.syncWithoutAnswer()
		device.expectTitle("new")

		device.markDone()
		server.loseAnswer = false
		device.sync()
		device.expectTitle("new")
		server.expectLastTitle(t, "new")
		device.expectDeadLetters(0)
		device.expectNothingPending()
	})
}

// The echo can also arrive one sync later, after the edit was queued.
func TestEditQueuedAfterUnansweredPushSurvivesLateEcho(t *testing.T) {
	forEachCompactOnWrite(t, func(t *testing.T, configure func(*Config)) {
		server := newStrictServer()
		device := openDevice(t, server, configure)
		device.insert("start")
		device.sync()
		device.setTitle("old")
		device.pushWithoutAnswer(server)
		device.setTitle("new")
		server.isDown = true
		device.syncWithoutAnswer()
		device.expectTitle("new")

		server.isDown = false
		device.markDone()
		device.sync()
		device.expectTitle("new")
		server.expectLastTitle(t, "new")
		device.expectDeadLetters(0)
		device.expectNothingPending()
	})
}

func TestEchoOfUnansweredPushMarksTheEventSynced(t *testing.T) {
	server := newStrictServer()
	device := openDevice(t, server, nil)
	device.insert("first")
	server.loseAnswer = true
	device.syncWithoutAnswer()
	server.loseAnswer = false
	device.expectNothingPending()

	device.setTitle("second")
	device.sync()
	device.expectDeadLetters(0)
	server.expectLastTitle(t, "second")
}

func TestEditAfterRejectedEditIsNoConflict(t *testing.T) {
	openWithSyncedRow := func(t *testing.T, configure func(*Config)) (*strictServer, testDevice) {
		server := newStrictServer()
		server.isInvalid = func(event OutboundEvent) bool { return event.Payload["title"] == "too long" }
		device := openDevice(t, server, configure)
		device.insert("first")
		device.sync()
		return server, device
	}

	t.Run("edited after the rejection", func(t *testing.T) {
		server, device := openWithSyncedRow(t, nil)
		device.setTitle("too long")
		device.sync()
		device.expectDeadLetters(1)
		device.setTitle("short")
		device.sync()
		device.expectDeadLetters(1)
		server.expectLastTitle(t, "short")
	})
	t.Run("edited while the rejected edit was being pushed", func(t *testing.T) {
		server, device := openWithSyncedRow(t, nil)
		device.setTitle("too long")
		server.duringPush = func() { device.setTitle("short") }
		device.sync()
		device.sync()
		device.expectDeadLetters(1)
		server.expectLastTitle(t, "short")
	})
	t.Run("both edits queued before the push", func(t *testing.T) {
		server, device := openWithSyncedRow(t, nil)
		device.setTitle("too long")
		device.setTitle("short")
		device.sync()
		device.expectDeadLetters(1)
		server.expectLastTitle(t, "short")
	})
	t.Run("edited after a successful retry", func(t *testing.T) {
		server, device := openWithSyncedRow(t, nil)
		device.setTitle("too long")
		device.sync()
		server.isInvalid = nil
		if cleared, err := device.engine.RetryDeadLetter(context.Background(), ""); err != nil || cleared != 1 {
			t.Fatalf("retry cleared %d: %v", cleared, err)
		}
		server.expectLastTitle(t, "too long")
		device.setTitle("short")
		device.sync()
		device.expectDeadLetters(0)
		server.expectLastTitle(t, "short")
	})
	t.Run("a real conflict is still refused", func(t *testing.T) {
		server, device := openWithSyncedRow(t, nil)
		server.Seed("todos", "a", "from the laptop")
		device.setTitle("stale")
		device.sync()
		device.expectDeadLetters(1)
		server.expectLastTitle(t, "from the laptop")
	})
}
