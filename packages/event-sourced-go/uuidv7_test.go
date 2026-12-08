package eventsourced

import (
	"regexp"
	"strings"
	"testing"
)

func TestNewEventIDIsUUIDv7(t *testing.T) {
	pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := make(map[string]bool)
	for range 1000 {
		id := NewEventID()
		if !pattern.MatchString(id) {
			t.Fatalf("not a UUIDv7: %s", id)
		}
		if seen[id] {
			t.Fatalf("duplicate event id: %s", id)
		}
		seen[id] = true
	}
}

func TestNewEventIDIsTimeOrdered(t *testing.T) {
	first, second := NewEventID(), NewEventID()
	if strings.Compare(first[:13], second[:13]) > 0 {
		t.Errorf("timestamps went backwards: %s then %s", first, second)
	}
}
