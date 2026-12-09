package eventsourced_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
	"github.com/tigawanna/locally-first/packages/event-sourced-go/mocksync"
)

// Rows written through JSONTable come back byte-for-byte equal, including the
// nested résumé layout, accented text, nulls and millisecond timestamps.
func TestRealLibraryRoundTripsThroughJSONTables(t *testing.T) {
	ctx := context.Background()
	fixture := loadRealFixture(t)
	device := openRealDevice(t, fixture.collectionNames(), nil)

	err := device.engine.Write(ctx, func(w *es.Writer) error {
		for name, rows := range fixture.Collections {
			for _, row := range rows {
				if err := w.Insert(ctx, name, row); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	assertCollectionsEqual(t, fixture.Collections, device)
}

// Events authored by the TypeScript engine, pushed to a sync server and pulled
// by a Go device, rebuild exactly the state the TypeScript engine ended with.
func TestTypeScriptEventsReplayIntoTheSameState(t *testing.T) {
	ctx := context.Background()
	fixture := loadRealFixture(t)
	backend := mocksync.New(mocksync.WithPageSize(25))

	batch := make([]es.OutboundEvent, 0, len(fixture.Outbox))
	for _, event := range fixture.Outbox {
		batch = append(batch, es.OutboundEvent{
			EventID: event.EventID, CollectionID: event.CollectionID, Type: event.Type,
			Key: event.Key, Payload: event.Payload, Previous: event.Previous,
			TxID: event.TxID, ClientID: event.ClientID, SchemaVersion: event.SchemaVersion,
			BaseVersion: event.BaseVersion, Timestamp: event.Timestamp,
		})
	}
	if _, err := backend.Push(ctx, batch); err != nil {
		t.Fatal(err)
	}

	device := openRealDevice(t, fixture.collectionNames(), func(config *es.Config) {
		config.Transport = backend
	})
	result, err := device.engine.Sync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Pulled != len(fixture.Outbox) {
		t.Fatalf("pulled %d events, want %d", result.Pulled, len(fixture.Outbox))
	}
	assertCollectionsEqual(t, fixture.Collections, device)
}

// Two Go devices converge on the real library, and an update to a nested
// object travels as an object (not as JSON text) in the event payload.
func TestRealLibraryConvergesAcrossGoDevices(t *testing.T) {
	ctx := context.Background()
	fixture := loadRealFixture(t)
	backend := mocksync.New(mocksync.WithPageSize(40))
	configure := func(config *es.Config) { config.Transport = backend }
	names := fixture.collectionNames()
	first := openRealDevice(t, names, configure)

	err := first.engine.Write(ctx, func(w *es.Writer) error {
		for name, rows := range fixture.Collections {
			for _, row := range rows {
				if err := w.Insert(ctx, name, row); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	resume := first.rows(t, "resume")["resume-frontend"]
	layout, ok := resume["layout"].(map[string]any)
	if !ok {
		t.Fatalf("layout is %T, want an object", resume["layout"])
	}
	layout["contacts"] = []any{}
	if err := first.engine.Update(ctx, "resume", "resume-frontend", map[string]any{"layout": layout}); err != nil {
		t.Fatal(err)
	}
	outbox, err := first.engine.Outbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	last := outbox[len(outbox)-1]
	if last.Type != es.MutationUpdate {
		t.Fatalf("last event is %s, want update", last.Type)
	}
	if _, ok := last.Payload["layout"].(map[string]any); !ok {
		t.Fatalf("update payload layout is %T, want an object", last.Payload["layout"])
	}
	if _, err := first.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	second := openRealDevice(t, names, configure)
	if _, err := second.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	want := make(map[string][]es.Payload, len(names))
	for _, name := range names {
		for _, row := range first.rows(t, name) {
			want[name] = append(want[name], row)
		}
	}
	assertCollectionsEqual(t, want, second)
}

// History reads and ForgetEvents work on real data: synced and resolved events
// can be forgotten, unsynced ones are kept, and rows are untouched.
func TestHistoryReadsAndForgetEvents(t *testing.T) {
	ctx := context.Background()
	fixture := loadRealFixture(t)
	backend := mocksync.New()
	configure := func(config *es.Config) { config.Transport = backend }
	names := fixture.collectionNames()

	author := openRealDevice(t, names, configure)
	for _, row := range fixture.Collections["resumeSkill"] {
		if err := author.engine.Insert(ctx, "resumeSkill", row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := author.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	skill := fixture.Collections["resumeSkill"][0]
	if err := author.engine.Update(ctx, "resumeSkill", skill["id"], map[string]any{"name": "Go"}); err != nil {
		t.Fatal(err)
	}

	outbox, err := author.engine.Outbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(outbox))
	unsynced := 0
	for _, entry := range outbox {
		ids = append(ids, entry.EventID)
		if !entry.IsSynced {
			unsynced++
		}
	}
	if unsynced != 1 {
		t.Fatalf("want one unsynced event, got %d", unsynced)
	}
	forgot, err := author.engine.ForgetEvents(ctx, ids)
	if err != nil {
		t.Fatal(err)
	}
	// Synced events are echoed into the inbox under the same id; both copies go.
	if forgot.Outbox != len(ids)-1 || forgot.Inbox != len(ids)-1 || forgot.Skipped != 1 {
		t.Fatalf("forget = %+v, want %d removed from each table and 1 skipped", forgot, len(ids)-1)
	}
	if got := author.rows(t, "resumeSkill")[es.KeyString(skill["id"])]["name"]; got != "Go" {
		t.Fatalf("forgetting history changed the row: name = %v", got)
	}

	reader := openRealDevice(t, names, configure)
	if _, err := reader.engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	inbox, err := reader.engine.Inbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(inbox) != len(fixture.Collections["resumeSkill"]) {
		t.Fatalf("inbox has %d events, want %d", len(inbox), len(fixture.Collections["resumeSkill"]))
	}
	encoded, err := json.Marshal(inbox[0])
	if err != nil {
		t.Fatal(err)
	}
	var shape map[string]any
	_ = json.Unmarshal(encoded, &shape)
	for _, field := range []string{"eventId", "globalSeq", "collectionId", "sync", "skipped", "payload"} {
		if _, ok := shape[field]; !ok {
			t.Fatalf("inbox entry JSON lacks %q (TypeScript InboxEntry field): %s", field, encoded)
		}
	}
	inboxIDs := make([]string, 0, len(inbox))
	for _, entry := range inbox {
		inboxIDs = append(inboxIDs, entry.EventID)
	}
	forgot, err = reader.engine.ForgetEvents(ctx, inboxIDs)
	if err != nil {
		t.Fatal(err)
	}
	if forgot.Inbox != len(inboxIDs) {
		t.Fatalf("forget inbox = %+v, want %d", forgot, len(inboxIDs))
	}
	if len(reader.rows(t, "resumeSkill")) != len(fixture.Collections["resumeSkill"]) {
		t.Fatal("forgetting the inbox removed rows")
	}
}

// Typed tables: JSON-declared columns round-trip nested values, and an object
// written to a non-JSON column is rejected instead of turning into text.
func TestTypedTableJSONColumns(t *testing.T) {
	ctx := context.Background()
	pool, err := es.OpenSQLPool(es.ConnOptions{Driver: realDataDriver(), DSN: filepath.Join(t.TempDir(), "typed.db")})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := es.EnsureSchema(ctx, pool, es.DefaultSchemaPrefix); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx,
		`CREATE TABLE resume (id TEXT PRIMARY KEY, name TEXT, layout JSON, tags JSON, note TEXT)`); err != nil {
		t.Fatal(err)
	}
	table := &es.Table{Name: "resume", Key: "id", Columns: []string{"id", "name", "layout", "tags", "note"}}
	engine, err := es.Open(ctx, es.NewDB(pool), es.DefaultConfig(), table)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	fixture := loadRealFixture(t)
	resume := fixture.Collections["resume"][0]
	row := map[string]any{"id": "r1", "name": "Real", "layout": resume["layout"], "tags": []any{"go", 7, true}, "note": "plain"}
	if err := engine.Insert(ctx, "resume", row); err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, "resume", "r1", map[string]any{"name": "Renamed"}); err != nil {
		t.Fatal(err)
	}
	outbox, err := engine.Outbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload := outbox[len(outbox)-1].Payload
	if !es.PayloadsEqual(es.Payload{"layout": payload["layout"]}, es.Payload{"layout": resume["layout"]}) {
		t.Fatalf("layout did not round-trip: %v", payload["layout"])
	}
	if tags, ok := payload["tags"].([]any); !ok || len(tags) != 3 {
		t.Fatalf("tags did not round-trip: %#v", payload["tags"])
	}

	err = engine.Update(ctx, "resume", "r1", map[string]any{"note": map[string]any{"nested": true}})
	if !errors.Is(err, es.ErrStructuredValue) {
		t.Fatalf("object into TEXT column: err = %v, want ErrStructuredValue", err)
	}
}
