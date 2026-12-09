package eventsourced_test

import (
	"context"
	"testing"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
	"github.com/tigawanna/locally-first/packages/event-sourced-go/mocksync"
)

func rowVersionCount(t *testing.T, device realDevice) int {
	t.Helper()
	var total int
	if err := device.pool.QueryRow("SELECT COUNT(*) FROM es_rowversions").Scan(&total); err != nil {
		t.Fatal(err)
	}
	return total
}

// The author inserts every real skill, syncs, deletes half and syncs again;
// the reader pulls the whole history.
func retentionScenario(t *testing.T, configure func(*es.Config)) (realDevice, realDevice, *mocksync.Backend, realFixture, int) {
	t.Helper()
	ctx := context.Background()
	fixture := loadRealFixture(t)
	backend := mocksync.New(mocksync.WithPageSize(50), mocksync.WithBackendID("v1"))
	withBackend := func(config *es.Config) {
		config.Transport = backend
		if configure != nil {
			configure(config)
		}
	}
	names := fixture.collectionNames()
	author := openRealDevice(t, names, withBackend)
	skills := fixture.Collections["resumeSkill"]
	for _, row := range skills {
		if err := author.engine.Insert(ctx, "resumeSkill", row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := author.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	deleted := 0
	for index, row := range skills {
		if index%2 == 0 {
			if err := author.engine.Delete(ctx, "resumeSkill", row["id"]); err != nil {
				t.Fatal(err)
			}
			deleted++
		}
	}
	if _, err := author.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	reader := openRealDevice(t, names, withBackend)
	if _, err := reader.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	return author, reader, backend, fixture, deleted
}

func TestPruneRowVersionsDropsOnlyDeletedRows(t *testing.T) {
	ctx := context.Background()
	author, reader, backend, fixture, deleted := retentionScenario(t, nil)
	skills := fixture.Collections["resumeSkill"]
	if got := rowVersionCount(t, reader); got != len(skills) {
		t.Fatalf("before prune: %d watermarks, want %d", got, len(skills))
	}

	result, err := reader.engine.PruneRowVersions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Removed != deleted || result.Kept != len(skills)-deleted {
		t.Fatalf("prune = %+v, want %d removed and %d kept", result, deleted, len(skills)-deleted)
	}
	if got := rowVersionCount(t, reader); got != len(skills)-deleted {
		t.Fatalf("after prune: %d watermarks", got)
	}

	// A backend reset replays the whole history from zero; deleted rows must stay deleted.
	backend.SetBackendID("rebuilt")
	replay, err := reader.engine.Sync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if replay.Pulled != len(skills)+deleted {
		t.Fatalf("reset sync pulled %d events, want the full history of %d", replay.Pulled, len(skills)+deleted)
	}
	want := map[string][]es.Payload{}
	for _, row := range author.rows(t, "resumeSkill") {
		want["resumeSkill"] = append(want["resumeSkill"], row)
	}
	assertCollectionsEqual(t, want, reader)
}

func TestPruneRowVersionsRespectsPullOverlap(t *testing.T) {
	_, reader, _, _, _ := retentionScenario(t, func(config *es.Config) {
		config.PullOverlap = 1 << 30
	})
	result, err := reader.engine.PruneRowVersions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Removed != 0 {
		t.Fatalf("an overlap larger than the cursor must keep everything, removed %d", result.Removed)
	}
}

// A device's own events come back on pull; with RecordLocalEchoes (the
// default) they are recorded already resolved, as in the TypeScript engine,
// so the inbox holds no unresolved rows the cursor has passed.
func TestLocalEchoesAreRecordedResolved(t *testing.T) {
	ctx := context.Background()
	fixture := loadRealFixture(t)
	backend := mocksync.New(mocksync.WithBackendID("v1"))
	device := openRealDevice(t, fixture.collectionNames(), func(config *es.Config) { config.Transport = backend })
	for _, row := range fixture.Collections["resumeSkill"][:5] {
		if err := device.engine.Insert(ctx, "resumeSkill", row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := device.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	inbox, err := device.engine.Inbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(inbox) != 5 {
		t.Fatalf("want 5 recorded echoes, got %d", len(inbox))
	}
	for _, entry := range inbox {
		if !entry.IsSynced || entry.IsSkipped {
			t.Fatalf("echo %s not recorded as resolved: %+v", entry.EventID, entry)
		}
	}
}
