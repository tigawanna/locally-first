package eventsourced_test

import (
	"context"
	"testing"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
	"github.com/tigawanna/locally-first/packages/event-sourced-go/mocksync"
)

// Server-coordinated compaction appends ordinary update/delete ops signed by
// the "compaction" client, then a marker in the reserved __compaction__
// collection (and admins can append __compaction_request__). A Go device
// replays the ops like any remote change and skips the markers without
// dead-lettering or halting.
func TestServerCompactionEventsReplayAndMarkersSkip(t *testing.T) {
	ctx := context.Background()
	fixture := loadRealFixture(t)
	backend := mocksync.New(mocksync.WithBackendID("v1"))
	configure := func(config *es.Config) { config.Transport = backend }
	names := fixture.collectionNames()

	author := openRealDevice(t, names, configure)
	skills := fixture.Collections["resumeSkill"]
	for _, row := range skills {
		if err := author.engine.Insert(ctx, "resumeSkill", row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := author.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	reader := openRealDevice(t, names, configure)
	if _, err := reader.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	merged := es.Payload{}
	for column, value := range skills[0] {
		merged[column] = value
	}
	merged["name"] = "Merged by compaction"
	duplicate := skills[1]["id"]
	compactor := "compaction"
	if _, err := backend.Push(ctx, []es.OutboundEvent{
		{EventID: "c1", CollectionID: "resumeSkill", Type: es.MutationUpdate, Key: merged["id"], Payload: merged, ClientID: compactor, SchemaVersion: 1, Timestamp: 1},
		{EventID: "c2", CollectionID: "resumeSkill", Type: es.MutationDelete, Key: duplicate, Payload: skills[1], ClientID: compactor, SchemaVersion: 1, Timestamp: 1},
		{EventID: "c3", CollectionID: "__compaction__", Type: es.MutationInsert, Key: "cmp-1", Payload: es.Payload{"id": "cmp-1", "compactionId": "cmp-1", "baseSeq": 1, "prune": false, "events": 2}, ClientID: compactor, SchemaVersion: 1, Timestamp: 1},
		{EventID: "c4", CollectionID: "__compaction_request__", Type: es.MutationInsert, Key: "req-1", Payload: es.Payload{"id": "req-1"}, ClientID: "admin", SchemaVersion: 1, Timestamp: 1},
	}); err != nil {
		t.Fatal(err)
	}

	for _, device := range []realDevice{author, reader} {
		result, err := device.engine.Sync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if result.DeadLettered != 0 || result.BatchHold != nil {
			t.Fatalf("compaction events must not dead-letter or hold: %+v", result)
		}
		rows := device.rows(t, "resumeSkill")
		if rows[es.KeyString(merged["id"])]["name"] != "Merged by compaction" {
			t.Fatal("compaction update did not replay")
		}
		if _, ok := rows[es.KeyString(duplicate)]; ok {
			t.Fatal("compaction delete did not replay")
		}
		letters, err := device.engine.DeadLetters(ctx)
		if err != nil || len(letters) != 0 {
			t.Fatalf("dead letters = %v %v", letters, err)
		}
	}
}
