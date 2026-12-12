package eventsourced

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestNextAlignedSlot(t *testing.T) {
	at := func(value string) time.Time {
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			t.Fatal(err)
		}
		return parsed
	}
	cases := []struct {
		name   string
		now    string
		offset time.Duration
		want   string
	}{
		{"just before a slot", "2026-12-12T12:14:59Z", 0, "2026-12-12T12:15:00Z"},
		{"exactly on a slot goes to the next one", "2026-12-12T12:15:00Z", 0, "2026-12-12T12:30:00Z"},
		{"just after a slot", "2026-12-12T12:15:00.001Z", 0, "2026-12-12T12:30:00Z"},
		{"crosses the hour", "2026-12-12T12:59:59Z", 0, "2026-12-12T13:00:00Z"},
		{"time zones do not matter", "2026-12-12T15:14:59+03:00", 0, "2026-12-12T12:15:00Z"},
		{"offset shifts the slot", "2026-12-12T12:14:00Z", 2 * time.Minute, "2026-12-12T12:17:00Z"},
		{"offset wraps past the period", "2026-12-12T12:14:00Z", 17 * time.Minute, "2026-12-12T12:17:00Z"},
		{"negative offset", "2026-12-12T12:14:00Z", -time.Minute, "2026-12-12T12:29:00Z"},
		{"before the epoch", "1969-12-31T23:50:00Z", 0, "1970-01-01T00:00:00Z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := nextAlignedSlot(at(tc.now), 15*time.Minute, tc.offset)
			if !got.Equal(at(tc.want)) {
				t.Fatalf("next slot after %s = %s, want %s", tc.now, got, tc.want)
			}
		})
	}
}

// timedTransport records when each pull starts, and can fail them.
type timedTransport struct {
	*stubTransport // embedding: Push and the rest come from the stub unchanged
	mu             sync.Mutex
	pulls          []time.Time
	fail           bool
}

func (s *timedTransport) Pull(ctx context.Context, since int64) (PullResponse, error) {
	s.mu.Lock()
	s.pulls = append(s.pulls, time.Now())
	fail := s.fail
	s.mu.Unlock()
	if fail {
		return PullResponse{}, errors.New("server down")
	}
	return s.stubTransport.Pull(ctx, since)
}

func (s *timedTransport) pullTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.pulls...)
}

func TestAutoSyncAlignedRunsOnSlots(t *testing.T) {
	backend := &timedTransport{stubTransport: newStubTransport()}
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	const slot = 200 * time.Millisecond
	auto, err := engine.StartAutoSync(context.Background(), AutoSyncOptions{
		Align:    slot,
		Interval: 5 * time.Millisecond, // ignored while Align is set
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3*slot + slot/2)
	auto.Stop()

	pulls := backend.pullTimes()
	// The first run is immediate; then one per slot.
	if len(pulls) < 3 || len(pulls) > 5 {
		t.Fatalf("got %d pulls in 3.5 slots, want the first run plus one per slot", len(pulls))
	}
	for _, pulledAt := range pulls[1:] {
		late := time.Duration(pulledAt.UnixNano() % int64(slot))
		if late > 50*time.Millisecond {
			t.Fatalf("pull at %s is %s past its slot", pulledAt.Format(time.StampMilli), late)
		}
	}
}

func TestAutoSyncAlignedRetriesAtNextSlot(t *testing.T) {
	backend := &timedTransport{stubTransport: newStubTransport(), fail: true}
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	var failures sync.WaitGroup
	failures.Add(1)
	var once sync.Once
	auto, err := engine.StartAutoSync(context.Background(), AutoSyncOptions{
		Align:      time.Hour,
		RetryDelay: time.Millisecond,
		OnError:    func(SyncResult) { once.Do(failures.Done) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer auto.Stop()
	failures.Wait() // the immediate first run failed
	time.Sleep(50 * time.Millisecond)

	// Without Align a 1 ms RetryDelay would have retried dozens of times.
	if first := len(backend.pullTimes()); first > 3 {
		t.Fatalf("aligned auto-sync retried %d times before the next slot", first)
	}
}

func TestAutoSyncAlignedSyncNowIsImmediate(t *testing.T) {
	backend := &timedTransport{stubTransport: newStubTransport()}
	engine, _ := openTestEngine(t, func(config *Config) {
		config.Transport = backend
	}, todoTable())
	auto, err := engine.StartAutoSync(context.Background(), AutoSyncOptions{
		Align:    time.Hour,
		Debounce: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer auto.Stop()

	if err := engine.Insert(context.Background(), "todos", map[string]any{"id": "t1", "title": "now"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := auto.SyncNow(ctx)
	if err != nil {
		t.Fatalf("SyncNow waited for the slot: %v", err)
	}
	if result.Pushed != 1 {
		t.Fatalf("SyncNow pushed %d, want 1", result.Pushed)
	}
}
